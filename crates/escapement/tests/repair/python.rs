//! Histories through the Python pool, with the Python twins of the test
//! functions, agree with the reference executor, failures included; a
//! crash is retried once, and a timeout is recorded.
//!
//! These tests need the environment `uv sync --project crates/python`
//! builds, or an interpreter named by `ESCAPEMENT_PYTHON`, with polars and
//! pyarrow.

use crate::support::MemoryStore;
use crate::support::exec::{MODULE, write_python_functions};
use crate::support::repair::{
    Write, changes, epoch, functions, prepared_plans, sources, with_parameter, without_work, writes,
};
use escapement::exec::reference::Reference;
use escapement::exec::{Attempt, Executor, Held, Pool, Source, Sourced};
use escapement::geometry::Window;
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template,
};
use escapement::repair::{Built, Epoch, Settings, Status};
use escapement::series::{RecordError, Store, Value};
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::TestRunner;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

fn python() -> PathBuf {
    let path = crate::support::exec::python();
    assert!(
        path.is_file(),
        "no Python at {}: run `uv sync --project crates/python`, or set ESCAPEMENT_PYTHON",
        path.display()
    );
    path
}

struct OneFile {
    file: PathBuf,
    digest: String,
    bytes: Vec<u8>,
}

impl Source for OneFile {
    fn version(&self, module: &str, digest: &str) -> Result<Option<Held>, String> {
        Ok((module == MODULE && digest == self.digest).then(|| Held {
            file: self.file.clone(),
            package: false,
            bytes: self.bytes.clone(),
        }))
    }
}

/// A pool of four workers with the twins on its path, and their digest:
/// the twins are one module.
fn pool(edit: impl FnOnce(&mut escapement::exec::Settings)) -> (tempfile::TempDir, Pool, String) {
    let directory = tempfile::tempdir().unwrap();
    let file = write_python_functions(directory.path()).unwrap();
    let bytes = std::fs::read(&file).unwrap();
    let digest = escapement::plan::sha256_hex(&bytes);
    let mut settings = escapement::exec::Settings::new(python());
    settings.path = vec![directory.path().to_owned()];
    settings.source = Some(Sourced(std::sync::Arc::new(OneFile {
        file,
        digest: digest.clone(),
        bytes,
    })));
    settings.workers = 4;
    edit(&mut settings);
    let pool = Pool::new(settings).unwrap();
    (directory, pool, digest)
}

/// `plan` with every function at `digest`.
fn at_digest(mut plan: Plan, digest: &str) -> Plan {
    for t in plan.templates.values_mut() {
        t.function.digest = digest.to_owned();
    }
    plan
}

fn settings() -> Settings {
    Settings {
        threads: 4,
        row_budget: 6,
        ..Settings::default()
    }
}

/// `built` as both executors build it: without the work counts, which
/// differ by executor only in a crash's retry, and without messages, which
/// the twins word apart.
fn comparable(built: Built) -> Built {
    let mut built = without_work(built);
    for record in built.records.values_mut().flatten() {
        if let Some(RecordError::Failed { message, .. }) = &mut record.error {
            message.clear();
        }
    }
    built
}

/// The same history on two stores, one through the pool and one through
/// the reference executor.
struct Twins<'a> {
    pool: &'a Pool,
    reference: Reference,
    ours: MemoryStore,
    theirs: MemoryStore,
}

impl<'a> Twins<'a> {
    fn new(pool: &'a Pool) -> Self {
        let twins = Self {
            pool,
            reference: functions(),
            ours: MemoryStore::new(),
            theirs: MemoryStore::new(),
        };
        sources(&twins.ours);
        sources(&twins.theirs);
        twins
    }

    /// One epoch of `writes`, activating `plan`, on both: what the pool
    /// built, once it is checked to be what the reference built.
    fn epoch(&self, writes: &[Write], plan: Option<&Plan>) -> Built {
        let one = |store: &MemoryStore, executor: &dyn Executor| {
            let mut e = Epoch::new(changes(store, writes));
            if let Some(plan) = plan {
                e = e.activating(plan);
            }
            epoch(store, executor, &settings(), e).unwrap().0
        };
        let ours = one(&self.ours, self.pool);
        let theirs = one(&self.theirs, &self.reference);
        assert_eq!(comparable(ours.clone()), comparable(theirs));
        ours
    }
}

/// The per-window `summary` instances of `plan`, the ones whose twins raise
/// at `raise_at`.
fn summaries(plan: &Plan) -> Vec<InstanceId> {
    plan.instances
        .keys()
        .filter(|id| {
            let f = &plan.templates[&id.template].function;
            f.name == "summary"
        })
        .cloned()
        .collect()
}

/// Random plans and writes; an activation that makes a `summary` instance
/// raise at some anchors, and more writes; the raise lifted, and more.
#[test]
fn histories_agree_with_the_reference() {
    let (_dir, pool, digest) = pool(|_| {});
    let mut runner = TestRunner::deterministic();
    let mut failed = 0;
    for _ in 0..20 {
        let plan = at_digest(
            prepared_plans().new_tree(&mut runner).unwrap().current(),
            &digest,
        );
        let mut w = || writes(12).new_tree(&mut runner).unwrap().current();
        let twins = Twins::new(&pool);
        twins.epoch(&w(), Some(&plan));
        twins.epoch(&w(), None);
        let Some(id) = summaries(&plan).into_iter().next() else {
            continue;
        };
        let ids: BTreeSet<InstanceId> = [id.clone()].into();
        let anchors: Vec<i64> = (-80..160).collect();
        let raising = with_parameter(plan.clone(), &ids, "raise_at", Some(Json::from(anchors)));
        let built = twins.epoch(&w(), Some(&raising));
        failed += usize::from(built.report.instances[&id].status == Status::Failed);
        twins.epoch(&w(), None);
        twins.epoch(&w(), Some(&plan));
        twins.epoch(&w(), None);
    }
    println!("{failed} histories failed");
    assert!(failed >= 5, "{failed} histories failed");
}

/// One instance of a `summary` template reading `src:0` in buckets of 10,
/// with `parameters`.
fn one(digest: &str, parameters: &[(&str, Json)]) -> (Plan, InstanceId) {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: MODULE.into(),
                name: "summary".into(),
                digest: digest.into(),
            },
            window: Window::buckets(0, 10).unwrap(),
            roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["p".to_string()].into(),
            freshness: Freshness::Synchronous,
            annotations: Json::Null,
        },
    );
    let id = InstanceId::new("t", "a");
    let mut instance = Instance {
        outputs: [("p".to_string(), "out".to_string())].into(),
        ..Instance::default()
    };
    instance
        .parameters
        .insert("ports".into(), Json::from(vec!["p"]));
    for (name, value) in parameters {
        instance.parameters.insert((*name).into(), value.clone());
    }
    plan.instances.insert(id.clone(), instance);
    plan.bindings.insert(Binding::new(id.clone(), "x", "src:0"));
    (plan, id)
}

fn some_readings() -> Vec<Write> {
    (0..10)
        .map(|k| Write::Put(0, k * 5, Value::Number(f64::from(k as i32))))
        .collect()
}

/// A worker that exits is retried once, and recorded as a crash.
#[test]
fn a_crash_is_retried_once() {
    let (_dir, pool, digest) = pool(|_| {});
    let (plan, id) = one(&digest, &[("exit", Json::from(true))]);
    let twins = Twins::new(&pool);
    let built = twins.epoch(&some_readings(), Some(&plan));
    let report = &built.report.instances[&id];
    assert_eq!((report.status, report.runs), (Status::Failed, 2));
    let record = built.records[&id].clone().unwrap();
    assert!(
        matches!(&record.error, Some(RecordError::Failed { kind, .. }) if kind == "crashed"),
        "{record:?}"
    );
    assert!(twins.ours.maintenance(2).unwrap().contains_key(&id));
}

/// A run that takes too long is retried once, and recorded as a timeout.
#[test]
fn a_timeout_is_recorded() {
    let (_dir, pool, digest) = pool(|s| {
        s.run_allowance = Duration::from_millis(500);
        s.window_allowance = Duration::from_millis(1);
    });
    let (plan, id) = one(&digest, &[("sleep", Json::from(3))]);
    let store = MemoryStore::new();
    sources(&store);
    let e = Epoch::new(changes(&store, &some_readings())).activating(&plan);
    let (built, n) = epoch(&store, &pool, &settings(), e).unwrap();
    let report = &built.report.instances[&id];
    assert_eq!((report.status, report.runs), (Status::Failed, 2));
    match &store.maintenance(n).unwrap()[&id].error {
        Some(RecordError::Failed { kind, windows, .. }) => {
            assert_eq!(kind, "timed_out");
            assert_eq!(windows, &escapement::geometry::Interval::new(0, 41).into());
        }
        other => panic!("{other:?}"),
    }
}

/// An executor that counts the runs it evaluates.
struct Counting<'a>(&'a Pool, std::sync::atomic::AtomicUsize);

impl Executor for Counting<'_> {
    fn evaluate(&self, run: &escapement::exec::Run) -> escapement::exec::Result<Attempt> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.0.evaluate(run)
    }

    fn parallelism(&self) -> usize {
        self.0.parallelism()
    }
}

/// Instances of one `summary` template, each reading `src:0` in buckets
/// of 10, with their parameters.
fn several(digest: &str, instances: &[(&str, &[(&str, Json)])]) -> Plan {
    let (mut plan, first) = one(digest, &[]);
    plan.instances.clear();
    plan.bindings.clear();
    for (key, parameters) in instances {
        let id = InstanceId::new(&first.template, *key);
        let mut instance = Instance {
            outputs: [("p".to_string(), format!("out:{key}"))].into(),
            ..Instance::default()
        };
        instance
            .parameters
            .insert("ports".into(), Json::from(vec!["p"]));
        for (name, value) in parameters.iter() {
            instance.parameters.insert((*name).into(), value.clone());
        }
        plan.instances.insert(id.clone(), instance);
        plan.bindings.insert(Binding::new(id, "x", "src:0"));
    }
    plan
}

/// `plan` activated with [`some_readings`] through a pool of `workers`
/// workers, with runs of 500 ms and a row budget that holds every
/// instance's run: what was built, the records published, the outputs,
/// and how many runs the pool evaluated.
fn through(
    workers: usize,
    plan: &Plan,
) -> (
    Built,
    escapement::series::Records,
    Vec<crate::support::repair::Series>,
    usize,
) {
    let (_dir, pool, digest) = pool(|s| {
        s.workers = workers;
        s.run_allowance = Duration::from_millis(500);
        s.window_allowance = Duration::from_millis(1);
    });
    let plan = at_digest(plan.clone(), &digest);
    let settings = Settings {
        threads: 2,
        row_budget: 1000,
        ..Settings::default()
    };
    let store = MemoryStore::new();
    sources(&store);
    let counting = Counting(&pool, Default::default());
    let e = Epoch::new(changes(&store, &some_readings())).activating(&plan);
    let (built, n) = epoch(&store, &counting, &settings, e).unwrap();
    let outputs = plan
        .instances
        .values()
        .map(|i| crate::support::repair::stored(&store, n, &i.outputs["p"]))
        .collect();
    // A traceback names the pool's temporary directories, which differ
    // from pool to pool.
    let unplaced = |record: &mut escapement::series::Record| {
        if let Some(RecordError::Failed { message, .. }) = &mut record.error {
            *message = message
                .lines()
                .filter(|l| !l.trim_start().starts_with("File \""))
                .collect::<Vec<_>>()
                .join("\n");
        }
    };
    let mut built = built;
    built.records.values_mut().flatten().for_each(unplaced);
    let mut records = store.maintenance(n).unwrap();
    records.values_mut().for_each(unplaced);
    (built, records, outputs, counting.1.into_inner())
}

/// What `key`'s report and record say: its status, runs, and the kind of
/// its failure.
fn said(built: &Built, records: &escapement::series::Records, key: &str) -> (Status, u64, String) {
    let id = InstanceId::new("t", key);
    let report = &built.report.instances[&id];
    let kind = match records.get(&id).and_then(|r| r.error.as_ref()) {
        Some(RecordError::Failed { kind, .. }) => kind.clone(),
        None => String::new(),
        other => panic!("{key}: {other:?}"),
    };
    (report.status, report.runs, kind)
}

/// One worker message carries three instances, one of which raises. The
/// well two keep their answers from the message; the raising one runs
/// again alone. Every record, report and output is what five workers, one
/// message for each instance, make.
#[test]
fn a_raise_in_a_shared_message() {
    let anchors: Vec<i64> = (-80..160).collect();
    let plan = several(
        "",
        &[
            ("a", &[("raise_at", Json::from(anchors))]),
            ("d", &[]),
            ("e", &[]),
        ],
    );
    let (built, records, outputs, runs) = through(1, &plan);
    // The shared message, and a's run alone.
    assert_eq!(runs, 2);
    assert_eq!(
        said(&built, &records, "a"),
        (Status::Failed, 1, "raised".into())
    );
    for key in ["d", "e"] {
        assert_eq!(
            said(&built, &records, key),
            (Status::Evaluated, 1, "".into())
        );
    }
    let (alone, alone_records, alone_outputs, alone_runs) = through(5, &plan);
    assert_eq!(alone_runs, 3);
    assert_eq!(built, alone);
    assert_eq!(records, alone_records);
    assert_eq!(outputs, alone_outputs);
    assert!(outputs[1..].iter().all(|o| !o.is_empty()));
}

/// One worker message carries five instances: one raises, one crashes its
/// worker, one sleeps past its allowance, and two are well. The crash
/// fails the whole message, so each instance runs again alone and comes
/// to what it comes to alone: the raise once, the crash and the timeout
/// after a second try, the well ones their output. Every record, report
/// and output is what five workers, one message for each instance, make.
#[test]
fn a_raise_a_crash_and_a_timeout_in_a_shared_message() {
    let anchors: Vec<i64> = (-80..160).collect();
    let plan = several(
        "",
        &[
            ("a", &[("raise_at", Json::from(anchors))]),
            ("b", &[("exit", Json::from(true))]),
            ("c", &[("sleep", Json::from(3))]),
            ("d", &[]),
            ("e", &[]),
        ],
    );
    let (built, records, outputs, runs) = through(1, &plan);
    // The shared message; then a's run, b's and c's two each, and d's and
    // e's.
    assert_eq!(runs, 8);
    assert_eq!(
        said(&built, &records, "a"),
        (Status::Failed, 1, "raised".into())
    );
    assert_eq!(
        said(&built, &records, "b"),
        (Status::Failed, 2, "crashed".into())
    );
    assert_eq!(
        said(&built, &records, "c"),
        (Status::Failed, 2, "timed_out".into())
    );
    for key in ["d", "e"] {
        assert_eq!(
            said(&built, &records, key),
            (Status::Evaluated, 1, "".into())
        );
    }
    let (alone, alone_records, alone_outputs, alone_runs) = through(5, &plan);
    assert_eq!(alone_runs, 7);
    assert_eq!(built, alone);
    assert_eq!(records, alone_records);
    assert_eq!(outputs, alone_outputs);
    assert!(outputs[3..].iter().all(|o| !o.is_empty()));
}
