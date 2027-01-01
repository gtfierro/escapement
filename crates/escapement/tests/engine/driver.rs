//! Epoch driver background execution, retries, fault backoff, and shutdown/drain.

use crate::common::faulty::Faulty;
use crate::common::fixture::{
    Builder, Raising, activate, built, executors, numbers_of, put, sums, write,
};
use crate::common::{Backend, eventually, settings};
use crate::support::MemoryStore;
use crate::support::exec::MODULE;
use crate::support::repair::stored;
use escapement::exec::reference::{PerWindow, Raise, Reference};
use escapement::exec::{Attempt, Executor, Run};
use escapement::geometry::Window;
use escapement::plan::{Binding, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template};
use escapement::series::{Epoch, Store, Value};
use escapement::{Engine, Error, Executors, Receipt, RequestId, Row, Settings};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);
const SHORT: Option<Duration> = Some(Duration::from_millis(50));

// ---------------------------------------------------------------------------
// Driver replay, faults & timing reports

#[test]
fn background_replays_pending_requests_and_drains_bounded_epochs() {
    let mut backend = Backend::duckdb();
    let mut settings = settings(true);
    settings.epoch_requests = 1;
    let raising = Raising::default();
    let open = |backend: &Backend, manual| {
        let mut settings = settings.clone();
        settings.manual = manual;
        Engine::open(backend.store(), executors(&raising), settings).unwrap()
    };

    let engine = open(&backend, true);
    activate(&engine, "plan", sums());
    let initial = write(&engine, "initial", vec![put("src", 1, 20.0)]);
    assert_eq!(engine.status().pending(), 2);
    engine.close(false).unwrap();
    backend.reopen();

    let engine = open(&backend, false);
    // `t/a` builds after the pass over the activation.
    let pinned = built(&engine, initial);
    let applying = engine.epochs_of(&[initial]).unwrap()[0].unwrap();
    assert!(pinned.evaluated().unwrap() >= applying);
    assert_eq!(numbers_of(&pinned, "out"), vec![(0, 20.0)]);
    write(&engine, "correct", vec![put("src", 1, 25.0)]);
    let last = write(&engine, "late", vec![put("src", 2, 40.0)]);
    engine.close(true).unwrap();
    assert_eq!(numbers_of(&pinned, "out"), vec![(0, 20.0)]);
    drop(pinned);
    backend.reopen();

    let engine = open(&backend, false);
    assert_eq!(engine.status().pending(), 0);
    assert_eq!(engine.status().applied, last.sequence);
    let applying = engine.epochs_of(&[last]).unwrap()[0].unwrap();
    assert_eq!(engine.snapshot().evaluated().unwrap(), applying);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 65.0)]);
    engine.close(true).unwrap();
}

#[test]
fn failed_prefix_pauses_without_publication_and_retries_after_repair() {
    let backend = Backend::memory();
    let faulty = Faulty::new(backend.store());
    faulty.fail("publish", usize::MAX);
    let engine = Engine::open(
        faulty.clone(),
        executors(&Raising::default()),
        settings(false),
    )
    .unwrap();
    let receipt = write(&engine, "initial", vec![put("src", 1, 20.0)]);
    assert!(eventually(10, || engine.status().fault.is_some()));
    assert!(engine.status().fault.unwrap().contains("publish failed"));
    assert_eq!(engine.snapshot().epoch(), 0);
    assert_eq!(engine.status().pending(), 1);
    assert!(engine.epochs(0, 10).unwrap().is_empty());
    assert!(matches!(
        engine.snapshot_after(receipt, Duration::ZERO),
        Err(Error::Timeout)
    ));

    faulty.heal();
    let snapshot = engine.snapshot_after(receipt, WAIT).unwrap();
    assert_eq!(numbers_of(&snapshot, "src"), vec![(1, 20.0)]);
    assert_eq!(engine.status().fault, None);
    assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(1)]);
    engine.close(true).unwrap();
}

#[test]
fn timing_reports_are_bounded_monotonic_and_independent_of_counters() {
    let backend = Backend::memory();
    let mut settings = settings(true);
    settings.epoch_requests = 1;
    let engine = Engine::open(backend.store(), executors(&Raising::default()), settings).unwrap();
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    write(
        &engine,
        "initial",
        vec![put("src", 1, 20.0), put("src", 2, 30.0)],
    );
    engine.step().unwrap();
    write(&engine, "correct", vec![put("src", 1, 25.0)]);
    engine.step().unwrap();
    engine.close(true).unwrap();

    // After the activation, its pass and the build pass: each write's
    // source epoch, then the pass over it.
    let engine = backend.engine(crate::common::settings(true));
    let records = engine.epochs(3, 4).unwrap();
    assert_eq!(
        records
            .iter()
            .map(|r| (r.epoch, r.requests, r.evaluated))
            .collect::<Vec<_>>(),
        [
            (4, Some((2, 2)), 1),
            (5, None, 4),
            (6, Some((3, 3)), 4),
            (7, None, 6)
        ]
    );
    let notes: Vec<_> = records.iter().map(|r| r.note.as_ref().unwrap()).collect();
    assert!(notes[0].committed > 0);
    assert!(notes.windows(2).all(|n| n[1].committed >= n[0].committed));
    for note in [notes[1], notes[3]] {
        let report = note.report.as_object().unwrap();
        assert_eq!(report["pass"].as_str(), Some("live"));
        let instances = report["instances"].as_object().unwrap();
        let id = InstanceId::new("t", "a").to_string();
        let report = instances[&id].as_object().unwrap();
        assert_eq!(report["evaluated"].as_u64(), Some(1));
        assert_eq!(report["input_rows"].as_u64(), Some(2));
    }
    assert_eq!(engine.epochs(0, 1).unwrap()[0].epoch, 1);
    assert_eq!(engine.epochs(3, 4).unwrap(), records);
    assert_eq!(engine.status().applied, 3);
    assert_eq!(engine.status().pending(), 0);
}

#[test]
fn failed_drain_joins_worker_and_keeps_pending_work_for_restart() {
    let mut backend = Backend::duckdb();
    let faulty = Faulty::new(backend.store());
    faulty.fail("publish", usize::MAX);
    let raising = Raising::default();
    let engine = Engine::open(faulty.clone(), executors(&raising), settings(false)).unwrap();
    activate(&engine, "plan", sums());
    let receipt = write(&engine, "initial", vec![put("src", 1, 20.0)]);
    assert!(matches!(engine.close(true), Err(Error::Fault(why)) if why.contains("publish failed")));
    assert_eq!(faulty.inner.published().unwrap(), 0);
    assert_eq!(faulty.inner.applied().unwrap(), 0);
    drop(faulty);
    backend.reopen();

    let engine = Engine::open(backend.store(), executors(&raising), settings(false)).unwrap();
    let snapshot = built(&engine, receipt);
    assert_eq!(numbers_of(&snapshot, "out"), vec![(0, 20.0)]);
    engine.close(true).unwrap();
}

/// The source epochs that apply `receipts`, numbered from 1.
fn source_epochs(engine: &Engine, receipts: &[Receipt]) -> Vec<usize> {
    let epochs: Vec<Epoch> = (engine.epochs_of(receipts).unwrap())
        .into_iter()
        .map(Option::unwrap)
        .collect();
    let mut distinct = epochs.clone();
    distinct.dedup();
    assert!(distinct.is_sorted(), "{epochs:?}");
    epochs
        .iter()
        .map(|e| distinct.binary_search(e).unwrap() + 1)
        .collect()
}

/// An epoch stops before the request that would take it past `epoch_rows`.
/// A larger request is applied, alone.
#[test]
fn an_epoch_holds_at_most_epoch_rows() {
    for backend in [Backend::memory(), Backend::duckdb()] {
        let mut settings = settings(true);
        settings.epoch_rows = 5;
        let engine =
            Engine::open(backend.store(), executors(&Raising::default()), settings).unwrap();
        let mut time = 0;
        let receipts: Vec<Receipt> = [2, 3, 1, 2, 3, 6, 5, 1, 9]
            .iter()
            .enumerate()
            .map(|(i, &rows)| {
                let rows = (0..rows)
                    .map(|_| {
                        time += 1;
                        put("src", time, time as f64)
                    })
                    .collect();
                write(&engine, &format!("w{i}"), rows)
            })
            .collect();
        while engine.step().unwrap().is_some() {}
        assert_eq!(engine.status().pending(), 0);
        assert_eq!(
            source_epochs(&engine, &receipts),
            [1, 1, 2, 2, 3, 4, 5, 6, 7]
        );
        assert_eq!(numbers_of(&engine.snapshot(), "src").len(), 32);
        engine.close(true).unwrap();
    }
}

/// A failed append may have committed. The requests it left in the store
/// still count towards an epoch's rows.
#[test]
fn an_append_with_a_lost_reply_still_counts() {
    let backend = Backend::duckdb();
    let faulty = Faulty::new(backend.store());
    let mut settings = settings(true);
    settings.epoch_rows = 5;
    let executors = executors(&Raising::default());
    let engine = Engine::open(faulty.clone(), executors, settings).unwrap();
    let rows = |from: i64, n: i64| (from..from + n).map(|t| put("src", t, 1.0)).collect();
    faulty.fail("append_reply", 1);
    let lost = engine.write(RequestId::new("probe", "a"), Vec::new(), rows(0, 3));
    assert!(matches!(lost, Err(Error::Fault(_))), "{lost:?}");
    let b = write(&engine, "b", rows(10, 3));
    let c = write(&engine, "c", rows(20, 2));
    // Resending the lost one finds it.
    let a = write(&engine, "a", rows(0, 3));
    assert_eq!([a.sequence, b.sequence, c.sequence], [1, 2, 3]);
    while engine.step().unwrap().is_some() {}
    assert_eq!(source_epochs(&engine, &[a, b, c]), [1, 2, 2]);
    assert_eq!(numbers_of(&engine.snapshot(), "src").len(), 8);
    engine.close(true).unwrap();
}

/// Both limits apply, whichever a queue meets first, and the rows of the
/// requests waiting in a store are known again after it reopens.
#[test]
fn a_reopened_queue_keeps_both_limits() {
    let mut backend = Backend::duckdb();
    let mut settings = settings(true);
    settings.epoch_requests = 60;
    settings.epoch_rows = 100;
    let open = |backend: &Backend| {
        let executors = executors(&Raising::default());
        Engine::open(backend.store(), executors, settings.clone()).unwrap()
    };
    let engine = open(&backend);
    // Sixty requests of one row, ten of thirty, and one of one.
    let receipts: Vec<Receipt> = (0..71)
        .map(|i| {
            let rows = if (60..70).contains(&i) { 30 } else { 1 };
            let rows = (0..rows).map(|r| put("src", i * 100 + r, 1.0)).collect();
            write(&engine, &format!("w{i}"), rows)
        })
        .collect();
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend);
    assert_eq!(engine.status().pending(), 71);
    while engine.step().unwrap().is_some() {}
    let epochs = source_epochs(&engine, &receipts);
    assert!(epochs[..60].iter().all(|e| *e == 1), "{epochs:?}");
    assert_eq!(epochs[60..], [2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5]);
    engine.close(true).unwrap();
}

#[test]
fn retry_reaches_a_repair_accepted_beyond_one_epoch() {
    let backend = Backend::memory();
    let faulty = Faulty::new(backend.store());
    let raising = Raising::default();
    let mut settings = settings(false);
    settings.epoch_requests = 2;
    let engine = Engine::open(faulty.clone(), executors(&raising), settings).unwrap();
    faulty.fail("publish", usize::MAX);
    let first = write(&engine, "first", vec![put("src", 1, 20.0)]);
    assert!(eventually(10, || engine.status().fault.is_some()));
    let mut receipts = vec![first];
    for i in 0..5 {
        receipts.push(write(
            &engine,
            &format!("more-{i}"),
            vec![put("src", 2, f64::from(i))],
        ));
    }
    let repair = activate(&engine, "deploy", sums());
    let last = write(&engine, "last", vec![put("src", 2, 40.0)]);
    receipts.extend([repair, last]);
    assert_eq!(engine.status().pending(), 8);
    faulty.heal();
    let snapshot = built(&engine, last);
    assert_eq!(numbers_of(&snapshot, "out"), vec![(0, 60.0)]);
    // Two requests a source epoch, the activation ending its own: five
    // source epochs, the repair in the fourth and the last write in the
    // fifth. Pass epochs may come between them, so their numbers are not
    // fixed: the evaluator commits between two source epochs whenever it
    // takes the publication lock before the driver does.
    let epochs: Vec<Epoch> = (engine.epochs_of(&receipts).unwrap())
        .into_iter()
        .map(Option::unwrap)
        .collect();
    let mut sources = epochs.clone();
    sources.dedup();
    assert_eq!(sources.len(), 5, "{epochs:?}");
    assert!(sources.is_sorted(), "{epochs:?}");
    assert_eq!(epochs[0], 1);
    assert_eq!((epochs[6], epochs[7]), (sources[3], sources[4]));
    assert_eq!(engine.status().pending(), 0);
    engine.close(true).unwrap();
}

// ---------------------------------------------------------------------------
// Explicit retry & executor faults

fn sum_fn(raising: Arc<AtomicBool>) -> PerWindow {
    Arc::new(move |call| {
        if raising.load(Ordering::Relaxed) {
            return Err(Raise::Raised("raising".into()));
        }
        let total: f64 = call.rows.iter().filter_map(|r| r.value.as_number()).sum();
        Ok([(
            "p".to_string(),
            vec![(call.body.start, escapement::exec::Value::Number(total))],
        )]
        .into())
    })
}

fn ref_executors(raising: Arc<AtomicBool>) -> Executors {
    Executors::shared(Arc::new(Reference::new().per_window(
        MODULE,
        "sum",
        sum_fn(raising),
    )))
}

fn single_bucket_plan() -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: MODULE.into(),
                name: "sum".into(),
                digest: "0".into(),
            },
            window: Window::buckets(0, 10).unwrap(),
            roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["p".to_string()].into(),
            annotations: Json::Null,
        },
    );
    let id = InstanceId::new("t", "a");
    plan.instances.insert(
        id.clone(),
        Instance {
            outputs: [("p".to_string(), "out".to_string())].into(),
            ..Instance::default()
        },
    );
    plan.bindings.insert(Binding::new(id, "x", "src"));
    plan
}

fn row(stream: &str, time: i64, x: f64) -> Row {
    Row {
        stream: stream.into(),
        time,
        value: Some(Value::Number(x)),
    }
}

fn req_id(n: &str) -> RequestId {
    RequestId::new("test", n)
}

#[test]
fn an_empty_retry_retries_every_failed_instance() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let raising = Arc::new(AtomicBool::new(true));
    let engine = Engine::open(
        store.clone(),
        ref_executors(raising.clone()),
        settings(true),
    )
    .unwrap();
    engine
        .activate(req_id("plan"), single_bucket_plan(), Vec::new())
        .unwrap();
    engine
        .write(req_id("w1"), vec![], vec![row("src", 1, 2.0)])
        .unwrap();
    engine.step().unwrap();
    let n = engine.step().unwrap().unwrap();
    let a = InstanceId::new("t", "a");
    assert!(store.maintenance(n).unwrap()[&a].error.is_some(), "failed");
    raising.store(false, Ordering::Relaxed);
    // An unrelated write leaves the failure kept.
    engine
        .write(req_id("w2"), vec![], vec![row("elsewhere", 1, 2.0)])
        .unwrap();
    let n = engine.step().unwrap().unwrap();
    assert!(store.maintenance(n).unwrap().contains_key(&a), "kept");
    engine.retry(req_id("r"), BTreeSet::new()).unwrap();
    let n = engine.step().unwrap().unwrap();
    assert!(store.maintenance(n).unwrap().is_empty(), "retried");
    assert_eq!(stored(&*store, n, "out"), [(0, Value::Number(2.0))].into());
}

struct Broken {
    inner: Reference,
    failing: Arc<AtomicBool>,
}

impl Executor for Broken {
    fn evaluate(&self, run: &Run) -> escapement::exec::Result<Attempt> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(escapement::exec::Error::Worker("no workers".into()));
        }
        self.inner.evaluate(run)
    }
}

/// An executor's fault stops the evaluator, not the writes: requests are
/// applied, and a snapshot after one waits until a pass can be built.
#[test]
fn an_executor_fault_holds_the_cursor_and_not_the_writes() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let failing = Arc::new(AtomicBool::new(true));
    let raising = Arc::new(AtomicBool::new(false));
    let broken = Broken {
        inner: Reference::new().per_window(MODULE, "sum", sum_fn(raising)),
        failing: failing.clone(),
    };
    let engine = Engine::open(
        store.clone(),
        Executors::shared(Arc::new(broken)),
        settings(false),
    )
    .unwrap();
    // Built before the write: with no readings, it evaluates nothing.
    let plan = engine
        .activate(req_id("plan"), single_bucket_plan(), Vec::new())
        .unwrap();
    built(&engine, plan);
    let w = engine
        .write(req_id("w"), vec![], vec![row("src", 1, 2.0)])
        .unwrap();
    assert!(
        eventually(10, || engine.status().evaluator_fault.is_some()),
        "a fault"
    );
    assert!(eventually(10, || engine.status().pending() == 0));
    let status = engine.status();
    assert_eq!(status.fault, None);
    assert!(status.evaluated < status.published, "{status:?}");
    assert!(matches!(
        engine.snapshot_after(w, Duration::from_millis(20)),
        Err(Error::Timeout)
    ));
    failing.store(false, Ordering::Relaxed);
    let snapshot = engine.snapshot_after(w, WAIT).unwrap();
    assert_eq!(engine.status().evaluator_fault, None);
    assert_eq!(
        stored(&*store, snapshot.epoch(), "out"),
        [(0, Value::Number(2.0))].into()
    );
    engine.close(true).unwrap();
}

// ---------------------------------------------------------------------------
// Closing & draining

struct Gated {
    inner: Arc<dyn Executor>,
    key: Option<&'static str>,
    workers: usize,
    open: Arc<(Mutex<bool>, Condvar)>,
    entered: Mutex<mpsc::Sender<()>>,
}

impl Executor for Gated {
    fn evaluate(&self, run: &Run<'_>) -> escapement::exec::Result<Attempt> {
        if self
            .key
            .is_some_and(|key| !run.windows.iter().any(|window| window.instance == key))
        {
            return self.inner.evaluate(run);
        }
        let _ = self.entered.lock().unwrap().send(());
        let (open, opened) = &*self.open;
        let mut open = open.lock().unwrap();
        while !*open {
            open = opened.wait(open).unwrap();
        }
        drop(open);
        self.inner.evaluate(run)
    }

    fn parallelism(&self) -> usize {
        self.workers
    }
}

struct Gate {
    open: Arc<(Mutex<bool>, Condvar)>,
    entered: mpsc::Receiver<()>,
}

impl Gate {
    fn new(key: Option<&'static str>, workers: usize) -> (Self, Executors) {
        let open = Arc::new((Mutex::new(false), Condvar::new()));
        let (send, entered) = mpsc::channel();
        let mut executors = executors(&Raising::default());
        let gated = Gated {
            inner: Arc::clone(&executors.builds),
            key,
            workers,
            open: open.clone(),
            entered: Mutex::new(send),
        };
        executors.builds = Arc::new(gated);
        (Self { open, entered }, executors)
    }

    fn open(&self) {
        let (open, opened) = &*self.open;
        *open.lock().unwrap() = true;
        opened.notify_all();
    }

    fn entered(&self) {
        self.entered.recv_timeout(WAIT).unwrap();
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.open();
    }
}

/// An engine whose build pass is held in its run over `sums`' first
/// window, with two writes into that window made while it is held, and
/// the receipt of the second. The writes' live passes evaluate nothing,
/// since the window is past the instance's frontier, and commit beside the
/// held build.
///
/// The reading written before the plan is what makes the held pass a build
/// pass. With none, the build pass that follows the activation finds no
/// window, and can end the instance's record before the first write
/// publishes; that write's live pass then evaluates the window itself and
/// is the pass the gate holds, and no later live pass can run.
fn held(backend: &Backend) -> (Gate, Engine, Receipt) {
    let (gate, executors) = Gate::new(None, 1);
    let engine = Engine::open(backend.store(), executors, settings(false)).unwrap();
    write(&engine, "seed", vec![put("src", 0, 0.0)]);
    activate(&engine, "plan", sums());
    gate.entered();
    write(&engine, "first", vec![put("src", 1, 20.0)]);
    let second = write(&engine, "second", vec![put("src", 2, 22.0)]);
    (gate, engine, second)
}

/// An engine whose build pass is held in its first run: two hundred
/// readings of `src`, ten to a window of `sums`, one window a run.
fn building(backend: &Backend, workers: usize) -> (Gate, Engine) {
    let (gate, executors) = Gate::new(None, workers);
    let mut s = settings(false);
    s.repair.pass_rows = 64;
    s.repair.build_threads = 2 * workers;
    let engine = Engine::open(backend.store(), executors, s).unwrap();
    let history: Vec<Row> = (0..200).map(|t| put("src", t, 1.0)).collect();
    write(&engine, "history", history);
    activate(&engine, "plan", sums());
    gate.entered();
    (gate, engine)
}

/// A write does not wait for the build pass in progress: its live pass
/// runs and commits while the build is held in a run, and the build
/// commits after it.
#[test]
fn a_write_does_not_wait_for_the_build_pass() {
    let backend = Backend::memory();
    let (gate, engine) = building(&backend, 1);
    let late = write(&engine, "late", vec![put("src", 500, 5.0)]);
    let at = engine.snapshot_after(late, WAIT).unwrap();
    // `G` covers the write, and the build has committed nothing.
    assert!(at.evaluated().unwrap() >= engine.epochs_of(&[late]).unwrap()[0].unwrap());
    assert!(engine.status().backfilling.is_some());
    assert!(numbers_of(&at, "out").is_empty());
    gate.open();
    let snapshot = built(&engine, late);
    let mut expected: Vec<(i64, f64)> = (0..20).map(|k| (k * 10, 10.0)).collect();
    expected.push((500, 5.0));
    assert_eq!(numbers_of(&snapshot, "out"), expected);
    engine.close(true).unwrap();
}

/// A build pass that read what a live pass then changed commits nothing
/// of it: a correction to a reading the held run had read is in the
/// output once the build is done, as the oracle has it.
#[test]
fn a_build_drops_what_a_live_pass_changed_under_it() {
    let backend = Backend::memory();
    let (gate, engine) = building(&backend, 1);
    let correction = write(&engine, "correction", vec![put("src", 5, 2.0)]);
    engine.snapshot_after(correction, WAIT).unwrap();
    gate.open();
    let snapshot = built(&engine, correction);
    let mut expected: Vec<(i64, f64)> = (0..20).map(|k| (k * 10, 10.0)).collect();
    expected[0].1 = 11.0;
    assert_eq!(numbers_of(&snapshot, "out"), expected);
    engine.close(true).unwrap();
}

/// One instance's slice can keep two workers busy before either answers.
#[test]
fn a_single_build_slice_sends_runs_to_both_workers() {
    let backend = Backend::memory();
    let (gate, engine) = building(&backend, 2);
    gate.entered();
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    gate.open();
    assert!(eventually(10, || numbers_of(&engine.snapshot(), "out")
        .len()
        == 20));
    engine.close(true).unwrap();
}

/// The first root fills its pass with one window and holds one worker.
/// The independent second root can build and publish on the other worker.
#[test]
fn an_independent_build_commits_while_the_first_is_held() {
    let (gate, executors) = Gate::new(Some("a"), 2);
    let mut s = settings(false);
    s.repair.pass_rows = 16;
    s.repair.build_threads = 4;
    let engine = Engine::open(Backend::memory().store(), executors, s).unwrap();
    let mut rows: Vec<Row> = (0..10).map(|t| put("src", t, 1.0)).collect();
    rows.push(put("other", 1, 3.0));
    write(&engine, "seed", rows);
    let plan = Builder(sums())
        .instance("t", "b", &[("p", "b")], &[("x", "other")])
        .build();
    let receipt = activate(&engine, "two", plan);
    gate.entered();
    assert!(eventually(10, || numbers_of(&engine.snapshot(), "b") == [(0, 3.0)]));
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    gate.open();
    let at = built(&engine, receipt);
    assert_eq!(numbers_of(&at, "out"), [(0, 10.0)]);
    assert_eq!(numbers_of(&at, "b"), [(0, 3.0)]);
    engine.close(true).unwrap();
}

/// A run of pending requests does not hold the live passes back until the
/// log is empty: a live pass's commit that is waiting when a source epoch
/// ends publishes before the driver's next one. Each source epoch here
/// takes 150 ms to publish, and the live pass over it is ready to commit
/// long before the next has published, so the epochs go two sources, then
/// a pass after every source. The driver used to retake its lock at once,
/// and published all eight source epochs before the first pass.
#[test]
fn live_passes_commit_between_the_source_epochs_of_pending_requests() {
    let inner = Backend::memory().store();
    let store = Faulty::with_publisher(inner.clone(), move |epoch, publication| {
        if publication.through.is_some() {
            thread::sleep(Duration::from_millis(150));
        }
        inner.publish(epoch, publication)
    });
    let mut s = settings(false);
    s.epoch_requests = 1;
    let engine = Engine::open(store, executors(&Raising::default()), s).unwrap();
    built(&engine, activate(&engine, "plan", sums()));
    let receipts: Vec<Receipt> = (0..8)
        .map(|n| write(&engine, &format!("w{n}"), vec![put("src", n, 1.0)]))
        .collect();
    let last = engine.snapshot_after(receipts[7], WAIT).unwrap();
    let first = engine.epochs_of(&receipts[..1]).unwrap()[0].unwrap();
    let count = usize::try_from(last.epoch() - first + 1).unwrap();
    let records = engine.epochs(first - 1, count).unwrap();
    // `s` a source epoch, `p` a pass.
    let kinds: String = records
        .iter()
        .map(|r| if r.requests.is_some() { 's' } else { 'p' })
        .collect();
    assert_eq!(kinds.matches('s').count(), 8, "{kinds}");
    assert!(!kinds.contains("sss"), "{kinds}");
    // All but the last two passes commit while requests are pending.
    let between = kinds.trim_end_matches('p').matches('p').count();
    assert!(between >= 6, "{kinds}");
    assert_eq!(numbers_of(&last, "out"), [(0, 8.0)]);
    engine.close(true).unwrap();
}

/// An executor that takes `delay` over each run.
struct Slow {
    inner: Arc<dyn Executor>,
    delay: Duration,
}

impl Executor for Slow {
    fn evaluate(&self, run: &Run<'_>) -> escapement::exec::Result<Attempt> {
        thread::sleep(self.delay);
        self.inner.evaluate(run)
    }
}

/// A steady stream of writes does not starve a build. Each write lands in
/// a new window of the built `t/a`, so its live pass runs a window, which
/// takes 5 ms; writes come every millisecond. The build of `t/b` spans
/// several passes, and live passes publish between those builds.
#[test]
fn a_steady_stream_of_writes_does_not_starve_a_build() {
    let slow = Slow {
        inner: executors(&Raising::default()).live,
        delay: Duration::from_millis(5),
    };
    let mut s = settings(false);
    s.repair.pass_rows = 64;
    s.repair.build_bucket = 10;
    let engine = Engine::open(
        Backend::memory().store(),
        Executors::shared(Arc::new(slow)),
        s,
    )
    .unwrap();
    built(&engine, activate(&engine, "plan", sums()));
    let history: Vec<Row> = (0..200).map(|t| put("other", t, 1.0)).collect();
    write(&engine, "history", history);
    let stop = AtomicBool::new(false);
    let (built_at, receipt) = thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut k = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let row = put("src", 1_000 + k * 10, 1.0);
                write(&engine, &format!("w{k}"), vec![row]);
                k += 1;
                thread::sleep(Duration::from_millis(1));
            }
        });
        let plan = Builder(sums())
            .instance("t", "b", &[("p", "b")], &[("x", "other")])
            .build();
        let receipt = activate(&engine, "two", plan);
        let built_at = engine.snapshot_built(receipt, Duration::from_secs(30));
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
        (built_at.unwrap(), receipt)
    });
    let expected: Vec<(i64, f64)> = (0..20).map(|k| (k * 10, 10.0)).collect();
    assert_eq!(numbers_of(&built_at, "b"), expected);
    let activation = engine.epochs_of(&[receipt]).unwrap()[0].unwrap();
    let records = engine
        .epochs(activation, (built_at.epoch() - activation) as usize)
        .unwrap();
    let mut passes = records
        .iter()
        .filter(|r| r.requests.is_none())
        .map(|r| &r.note.as_ref().unwrap().report);
    assert!(passes.by_ref().any(|r| r["pass"] == "build"));
    let live = InstanceId::new("t", "a").to_string();
    assert!(passes.by_ref().any(|r| {
        r["pass"] == "live"
            && r["instances"][&live]["evaluated"]
                .as_u64()
                .is_some_and(|n| n > 0)
    }));
    assert!(passes.any(|r| r["pass"] == "build"));
    engine.close(true).unwrap();
}

#[test]
fn a_close_that_runs_out_of_time_can_be_waited_on_again() {
    let backend = Backend::memory();
    let (gate, engine, second) = held(&backend);
    assert!(!engine.shutdown(true, SHORT).unwrap());
    assert!(matches!(
        engine.write(
            RequestId::new("probe", "late"),
            vec![],
            vec![put("src", 3, 1.0)]
        ),
        Err(Error::Closed)
    ));
    // The drain applies the writes, and their live passes commit: the pass
    // held is a build pass, which a write does not wait for. They may
    // share a pass, or have one each, so the cursor is checked against the
    // second write's epoch, not against the number of epochs.
    engine.snapshot_after(second, WAIT).unwrap();
    assert!(!engine.shutdown(true, Some(Duration::ZERO)).unwrap());
    gate.open();
    assert!(engine.shutdown(true, None).unwrap());
    let status = engine.status();
    assert_eq!((status.pending(), status.applied), (0, 4));
    // The build held committed the sum, or was dropped for the second
    // write's and left to the next open: a drain does not wait for builds.
    let out = numbers_of(&engine.snapshot(), "out");
    assert!(out.is_empty() || out == [(0, 42.0)], "{out:?}");
    assert!(engine.shutdown(true, Some(Duration::ZERO)).unwrap());
}

/// A close without drain gives up a drain, and the pass being built: it
/// commits nothing, and the next pass from the same cursor computes it.
/// The pass held is a build pass; the writes' live passes committed.
#[test]
fn a_close_without_drain_gives_up_a_drain_and_the_pass_being_built() {
    let backend = Backend::memory();
    let (gate, engine, second) = held(&backend);
    // The writes' live passes commit beside the held build. Waited for
    // here, not left to the drain's few milliseconds: the close without
    // drain that follows would give them up too.
    let evaluated = engine.snapshot_after(second, WAIT).unwrap();
    let source = engine.epochs_of(&[second]).unwrap()[0].unwrap();
    assert_eq!(evaluated.evaluated().unwrap(), source);
    assert!(!engine.shutdown(true, SHORT).unwrap());
    assert!(!engine.shutdown(false, SHORT).unwrap());
    gate.open();
    assert!(engine.shutdown(false, None).unwrap());
    // The build gave up: the last epoch is a live pass's, over the second
    // write's source epoch, and nothing was built.
    let status = engine.status();
    assert_eq!(status.evaluated, source);
    let last = engine
        .epochs(status.published - 1, 1)
        .unwrap()
        .pop()
        .unwrap();
    let report = last.note.unwrap().report;
    assert_eq!(report["pass"].as_str(), Some("live"), "{report}");
    assert_eq!(status.applied + status.pending(), 4);
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
}

#[test]
fn dropping_an_engine_after_a_close_ran_out_of_time_does_not_wait() {
    let backend = Backend::memory();
    let (gate, engine, _) = held(&backend);
    assert!(!engine.shutdown(false, SHORT).unwrap());
    let (dropped, done) = mpsc::channel();
    thread::spawn(move || {
        drop(engine);
        dropped.send(()).unwrap();
    });
    done.recv_timeout(Duration::from_secs(5))
        .expect("the drop returned while the epoch was held");
    gate.open();
}

#[test]
fn concurrent_requests_are_admitted_before_close_or_refused() {
    let engine = Backend::memory().engine(settings(false));
    let receipts = Mutex::new(Vec::new());
    thread::scope(|scope| {
        for sender in 0..8 {
            let (engine, receipts) = (&engine, &receipts);
            scope.spawn(move || {
                for n in 0.. {
                    let id = RequestId::new(format!("sender-{sender}"), n.to_string());
                    match engine.write(id, vec![], vec![put("src", n, 1.0)]) {
                        Ok(receipt) => receipts.lock().unwrap().push(receipt.sequence),
                        Err(Error::Closed) => return,
                        Err(Error::Capacity { .. }) => thread::yield_now(),
                        Err(other) => panic!("{other}"),
                    }
                }
            });
        }
        thread::sleep(Duration::from_millis(100));
        assert!(engine.shutdown(true, None).unwrap());
    });
    let receipts: BTreeSet<u64> = receipts.into_inner().unwrap().into_iter().collect();
    let status = engine.status();
    assert!(!receipts.is_empty());
    assert_eq!(receipts, (1..=status.accepted).collect());
    assert_eq!(status.applied, status.accepted);
}

#[test]
fn a_manual_engine_drains_on_the_closing_thread_between_epochs() {
    let engine = Backend::memory().engine(Settings {
        epoch_requests: 1,
        ..settings(true)
    });
    for n in 0..3 {
        write(&engine, &format!("w{n}"), vec![put("src", n, 1.0)]);
    }
    assert!(!engine.shutdown(true, Some(Duration::ZERO)).unwrap());
    assert!(matches!(engine.step(), Err(Error::Closed)));
    assert!(engine.shutdown(true, None).unwrap());
    // Three source epochs, then one pass over them.
    let status = engine.status();
    assert_eq!((status.published, status.pending()), (4, 0));
    assert_eq!(status.evaluated, 3);
}

#[test]
fn closing_without_draining_keeps_requests_pending() {
    let mut backend = Backend::duckdb();
    let raising = Arc::new(AtomicBool::new(false));
    let engine = Engine::open(
        backend.store(),
        ref_executors(raising.clone()),
        settings(true),
    )
    .unwrap();
    engine
        .activate(req_id("plan"), single_bucket_plan(), Vec::new())
        .unwrap();
    engine.step().unwrap();
    let w = engine
        .write(req_id("w"), vec![], vec![row("src", 1, 2.0)])
        .unwrap();
    assert!(matches!(
        engine.snapshot_after(w, Duration::ZERO),
        Err(Error::Timeout)
    ));
    engine.close(false).unwrap();
    backend.reopen();
    let engine = Engine::open(backend.store(), ref_executors(raising), settings(true)).unwrap();
    assert_eq!(engine.status().pending(), 1);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(false));
    let snapshot = engine.snapshot_after(w, WAIT).unwrap();
    assert_eq!(engine.status().pending(), 0);
    assert_eq!(numbers_of(&snapshot, "out"), vec![(0, 2.0)]);
    assert!(engine.step().is_err(), "the threads build epochs");
    engine.close(true).unwrap();
}

#[test]
fn draining_tries_a_paused_pass_again() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let failing = Arc::new(AtomicBool::new(true));
    let broken = Broken {
        inner: Reference::new().per_window(MODULE, "sum", sum_fn(Arc::new(AtomicBool::new(false)))),
        failing: failing.clone(),
    };
    let mut s = settings(false);
    s.fault_backoff = Duration::from_secs(3600);
    let engine = Engine::open(store.clone(), Executors::shared(Arc::new(broken)), s).unwrap();
    let plan = engine
        .activate(req_id("plan"), single_bucket_plan(), Vec::new())
        .unwrap();
    built(&engine, plan);
    engine
        .write(req_id("w"), vec![], vec![row("src", 1, 2.0)])
        .unwrap();
    assert!(
        eventually(10, || engine.status().evaluator_fault.is_some()),
        "a fault"
    );
    // Paused for an hour; a drain tries at once.
    failing.store(false, Ordering::Relaxed);
    engine.close(true).unwrap();
    assert_eq!(store.applied().unwrap(), store.accepted().unwrap());
    let n = store.published().unwrap();
    assert_eq!(stored(&*store, n, "out"), [(0, Value::Number(2.0))].into());
}
