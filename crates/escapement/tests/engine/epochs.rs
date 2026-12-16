//! Publication, independent work, convergence and pinned snapshots.

use crate::common::faulty::Faulty;
use crate::common::fixture::{
    Builder, Raising, activate, delete, executors, numbers_of, put, random, sums, write,
};
use crate::common::{Backend, settings, versions};
use escapement::exec::{Attempt, Executor, Run};
use escapement::plan::{InstanceId, Plan};
use escapement::store::{DuckStore, Options};
use escapement::{Engine, Error, Executors, Receipt, Settings};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

fn open(backend: &Backend, s: Settings) -> Engine {
    Engine::open(backend.store(), executors(&Raising::default()), s).unwrap()
}

fn seed(engine: &Engine) {
    write(
        engine,
        "seed",
        vec![
            put("src", 1, 20.0),
            put("src", 3, 30.0),
            put("src", 12, 10.0),
        ],
    );
    activate(engine, "plan", sums());
    engine.step().unwrap();
}

fn change_plan() -> Plan {
    let mut plan = sums();
    plan.bindings = plan
        .bindings
        .into_iter()
        .map(|b| b.with_context("adjusted calibration"))
        .collect();
    Builder(plan)
        .instance("t", "other", &[("p", "other")], &[("x", "new")])
        .build()
}

#[test]
fn correction_input_change_deletion_and_restart() {
    let mut backend = Backend::duckdb();
    let engine = open(&backend, settings(true));
    seed(&engine);
    let initial = engine.snapshot();
    write(
        &engine,
        "correct",
        vec![put("src", 3, 20.0), put("new", 15, 7.0)],
    );
    engine.step().unwrap();
    activate(&engine, "rebind", change_plan());
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        [(0, 40.0), (10, 10.0)]
    );
    assert_eq!(numbers_of(&engine.snapshot(), "other"), [(10, 7.0)]);
    write(&engine, "delete", vec![delete("src", 12)]);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 40.0)]);
    assert_eq!(numbers_of(&initial, "out"), [(0, 50.0), (10, 10.0)]);
    let history = versions(&engine.snapshot(), None, None);
    drop(initial);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, settings(true));
    assert_eq!(versions(&engine.snapshot(), None, None), history);
    assert_eq!(engine.snapshot().plan().unwrap(), change_plan());
}

/// A source epoch keeps the cursor `G` it found, and the pass after it
/// moves `G` to it, so after each step `G` is the last source epoch:
/// writes, an activation, a deletion, and a restart.
fn evaluated_follows_publication(mut backend: Backend) {
    let s = settings(true);
    let check = |backend: &Backend| {
        let store = backend.store();
        let (mut cursor, mut source) = (0, 0);
        for record in store.epochs(0, usize::MAX).unwrap() {
            let pass = record
                .note
                .as_ref()
                .is_some_and(|n| n.report.get("pass").is_some());
            if pass {
                cursor = source;
            } else {
                source = record.epoch;
            }
            assert_eq!(
                record.evaluated, cursor,
                "{} at {}",
                backend.name, record.epoch
            );
        }
        assert_eq!(store.evaluated().unwrap(), source, "{}", backend.name);
    };
    let engine = open(&backend, s.clone());
    seed(&engine);
    check(&backend);
    write(&engine, "more", vec![put("src", 15, 7.0)]);
    engine.step().unwrap();
    activate(&engine, "rebind", change_plan());
    while engine.step().unwrap().is_some() {}
    check(&backend);
    write(&engine, "delete", vec![delete("src", 12)]);
    engine.step().unwrap();
    check(&backend);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, s);
    write(&engine, "after", vec![put("src", 16, 1.0)]);
    engine.step().unwrap();
    check(&backend);
    // Five source epochs, each with its pass, and the build passes after
    // the two activations.
    assert_eq!(backend.store().published().unwrap(), 12);
}

#[test]
fn evaluated_follows_publication_on_memory() {
    evaluated_follows_publication(Backend::memory());
}

#[test]
fn evaluated_follows_publication_on_duckdb() {
    evaluated_follows_publication(Backend::duckdb());
}

#[cfg(feature = "postgres")]
#[test]
fn evaluated_follows_publication_on_postgres() {
    evaluated_follows_publication(Backend::postgres());
}

/// A reopened evaluator can read at its older cursor without loading a
/// second copy of the current plan. A read before activation still sees
/// the plan that was active then.
fn reopened_store_shares_its_active_plan(mut backend: Backend) {
    let engine = open(&backend, settings(true));
    seed(&engine);
    let activation = activate(&engine, "rebind", change_plan());
    while engine.step().unwrap().is_some() {}
    let activation = engine.epochs_of(&[activation]).unwrap()[0].unwrap();
    engine.close(false).unwrap();
    backend.reopen();

    let store = backend.store();
    let published = store.published().unwrap();
    assert!(published > activation);
    let active = store.active(published).unwrap();
    assert_eq!(active.plan(), &change_plan());
    assert_eq!(store.active(activation - 1).unwrap().plan(), &sums());
    assert!(Arc::ptr_eq(&active, &store.active(activation).unwrap()));
}

#[test]
fn reopened_duckdb_shares_its_active_plan() {
    reopened_store_shares_its_active_plan(Backend::duckdb());
}

#[cfg(feature = "postgres")]
#[test]
fn reopened_postgres_shares_its_active_plan() {
    reopened_store_shares_its_active_plan(Backend::postgres());
}

fn recompute(source: &BTreeMap<i64, f64>) -> Vec<(i64, f64)> {
    let mut sums = BTreeMap::<i64, f64>::new();
    for (&t, &x) in source {
        *sums.entry(t.div_euclid(10) * 10).or_default() += x;
    }
    sums.into_iter().collect()
}

#[test]
fn randomized_incremental_matches_serial_and_full_recompute() {
    let serial = open(
        &Backend::memory(),
        Settings {
            repair: escapement::repair::Settings {
                threads: 1,
                ..settings(true).repair
            },
            ..settings(true)
        },
    );
    let mut backend = Backend::duckdb();
    let mut parallel = open(
        &backend,
        Settings {
            repair: escapement::repair::Settings {
                threads: 4,
                ..settings(true).repair
            },
            ..settings(true)
        },
    );
    for e in [&serial, &parallel] {
        activate(e, "plan", sums());
        e.step().unwrap();
    }
    let mut next = random(31);
    let mut source = BTreeMap::new();
    for epoch in 0..60 {
        let t = (next() % 70) as i64 - 20;
        let r = if next().is_multiple_of(4) {
            source.remove(&t);
            delete("src", t)
        } else {
            let x = (next() % 30) as f64;
            source.insert(t, x);
            put("src", t, x)
        };
        for e in [&serial, &parallel] {
            write(e, &format!("r{epoch}"), vec![r.clone()]);
            e.step().unwrap();
            assert_eq!(numbers_of(&e.snapshot(), "out"), recompute(&source));
        }
        if epoch == 30 {
            parallel.close(false).unwrap();
            backend.reopen();
            let mut s = settings(true);
            s.repair.threads = 4;
            parallel = open(&backend, s);
        }
    }
}

struct Gated {
    inner: Arc<dyn Executor>,
    entered: mpsc::Sender<String>,
    resumes: Mutex<BTreeMap<String, mpsc::Receiver<()>>>,
}

impl Executor for Gated {
    fn evaluate(&self, run: &Run<'_>) -> escapement::exec::Result<Attempt> {
        let key = run.windows[0].instance.clone();
        let resume = self.resumes.lock().unwrap().remove(&key);
        self.entered.send(key).unwrap();
        if let Some(resume) = resume {
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        self.inner.evaluate(run)
    }
}

/// Executors whose first run of each instance key in `keys` waits for its
/// sender: what entered each run, by key, and the senders.
pub(super) fn gated(keys: &[&str]) -> (Executors, mpsc::Receiver<String>, Vec<mpsc::Sender<()>>) {
    gated_with(keys, &Raising::default())
}

/// Use the same barrier while injecting an executor failure by instance.
pub(super) fn gated_with(
    keys: &[&str],
    raising: &Raising,
) -> (Executors, mpsc::Receiver<String>, Vec<mpsc::Sender<()>>) {
    let (entered, waiting) = mpsc::channel();
    let mut resumes = BTreeMap::new();
    let mut release = Vec::new();
    for &key in keys {
        let (send, receive) = mpsc::channel();
        release.push(send);
        resumes.insert(key.to_owned(), receive);
    }
    let inner = executors(raising).live;
    (
        Executors::shared(Arc::new(Gated {
            inner,
            entered,
            resumes: Mutex::new(resumes),
        })),
        waiting,
        release,
    )
}

#[test]
fn shared_sources_run_in_parallel_and_diamond_waits() {
    let (executors, entered, release) = gated(&["a", "b"]);
    let mut s = settings(true);
    s.repair.threads = 2;
    let engine = Engine::open(Backend::memory().store(), executors, s).unwrap();
    let plan = Builder(sums())
        .instance("t", "b", &[("p", "b")], &[("x", "src")])
        .instance("t", "join", &[("p", "join")], &[("x", "out"), ("x", "b")])
        .build();
    write(&engine, "src", vec![put("src", 1, 20.0)]);
    activate(&engine, "plan", plan);
    thread::scope(|scope| {
        let worker = scope.spawn(|| engine.step().unwrap());
        let mut first = [
            entered.recv_timeout(Duration::from_secs(10)).unwrap(),
            entered.recv_timeout(Duration::from_secs(10)).unwrap(),
        ];
        first.sort();
        assert_eq!(first, ["a", "b"]);
        assert!(entered.try_recv().is_err());
        for send in release {
            send.send(()).unwrap();
        }
        assert_eq!(
            entered.recv_timeout(Duration::from_secs(10)).unwrap(),
            "join"
        );
        worker.join().unwrap();
    });
    assert_eq!(numbers_of(&engine.snapshot(), "join"), [(0, 40.0)]);
}

#[test]
fn independent_groups_publish_once_across_executor_batches() {
    let mut s = settings(true);
    s.repair.row_budget = 2;
    let engine = open(&Backend::memory(), s);
    write(
        &engine,
        "many",
        (0..31).map(|t| put("src", 10 * t + 1, t as f64)).collect(),
    );
    activate(&engine, "plan", sums());
    // The source epoch, the pass over it, which gives `t/a` a record, and
    // one build pass, which builds it.
    assert_eq!(engine.step().unwrap(), Some(3));
    let epochs = engine.epochs(0, 10).unwrap();
    assert_eq!(epochs.len(), 3);
    let report = epochs[2].note.as_ref().unwrap().report.as_object().unwrap()["instances"]
        .as_object()
        .unwrap();
    let actual = report[&InstanceId::new("t", "a").to_string()]
        .as_object()
        .unwrap();
    assert_eq!(actual["evaluated"].as_u64(), Some(31));
    assert!(actual["runs"].as_u64().unwrap() > 1);
    assert_eq!(numbers_of(&engine.snapshot(), "out").len(), 31);
}

#[test]
fn ingestion_during_work_is_deferred_and_reads_pin_previous_epoch() {
    let (executors, entered, release) = gated(&["a"]);
    let engine = Engine::open(Backend::memory().store(), executors, settings(true)).unwrap();
    write(&engine, "initial", vec![put("src", 1, 20.0)]);
    let initial = activate(&engine, "plan", sums());
    let pinned = engine.snapshot();
    let second = thread::scope(|scope| {
        let worker = scope.spawn(|| engine.step().unwrap());
        assert_eq!(entered.recv_timeout(Duration::from_secs(10)).unwrap(), "a");
        // The source epoch and the live pass over it are published: the
        // pass gave `t/a` a record, and the build pass that builds it is
        // not.
        assert_eq!(engine.snapshot().epoch(), 2);
        assert!(numbers_of(&engine.snapshot(), "out").is_empty());
        let receipt = write(&engine, "next", vec![put("src", 1, 40.0)]);
        let reached = engine.snapshot_after(initial, Duration::ZERO).unwrap();
        assert!(numbers_of(&reached, "out").is_empty());
        release[0].send(()).unwrap();
        assert_eq!(worker.join().unwrap(), Some(3));
        receipt
    });
    assert_eq!(pinned.epoch(), 0);
    assert!(numbers_of(&pinned, "out").is_empty());
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.0)]);
    assert!(matches!(
        engine.snapshot_after(second, Duration::ZERO),
        Err(Error::Timeout)
    ));
    engine.step().unwrap();
    assert_eq!(
        numbers_of(
            &engine.snapshot_after(second, Duration::ZERO).unwrap(),
            "out"
        ),
        [(0, 40.0)]
    );
}

#[test]
fn rollback_preserves_frontier_feed_outbox_and_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.duckdb");
    let store = || Arc::new(DuckStore::open(&path, &Options::default()).unwrap());
    let inner = store();
    let hook = inner.clone();
    let faulty = Faulty::with_publisher(inner, move |epoch, publication| {
        hook.publish_with(epoch, publication, &mut || {
            // The correction's source epoch, after the seed's, its pass
            // and the build pass.
            if epoch == 4 {
                Err(escapement::series::Error::backend("injected commit fault"))
            } else {
                Ok(())
            }
        })
    });
    let engine = Engine::open(faulty, executors(&Raising::default()), settings(true)).unwrap();
    seed(&engine);
    let before = engine.snapshot();
    let feed = versions(&before, None, None);
    let receipt = write(&engine, "correction", vec![put("src", 3, 20.0)]);
    assert!(engine.step().is_err());
    assert_eq!(engine.snapshot().epoch(), before.epoch());
    assert_eq!(versions(&engine.snapshot(), None, None), feed);
    assert_eq!(engine.epochs(0, 10).unwrap().len(), 3);
    drop(before);
    engine.close(false).unwrap();
    let engine = Engine::open(store(), executors(&Raising::default()), settings(true)).unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        [(0, 50.0), (10, 10.0)]
    );
    engine.step().unwrap();
    assert_eq!(
        numbers_of(
            &engine.snapshot_after(receipt, Duration::ZERO).unwrap(),
            "out"
        ),
        [(0, 40.0), (10, 10.0)]
    );
}

#[test]
fn no_op_epochs_keep_revisions_stable_across_restart() {
    let mut backend = Backend::duckdb();
    let engine = open(&backend, settings(true));
    seed(&engine);
    let seeded = engine.status().published;
    let before = versions(&engine.snapshot(), None, None);
    write(&engine, "up", vec![put("src", 1, 99.0)]);
    write(&engine, "down", vec![put("src", 1, 20.0)]);
    engine.step().unwrap();
    activate(&engine, "same-plan", sums());
    engine.step().unwrap();
    assert!(versions(&engine.snapshot(), None, Some(seeded)).is_empty());
    assert_eq!(versions(&engine.snapshot(), None, None), before);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, settings(true));
    assert_eq!(versions(&engine.snapshot(), None, None), before);
}

#[test]
fn shuffled_distinct_readings_and_epoch_batch_sizes_converge() {
    let source: BTreeMap<_, _> = (0..24).map(|t| (t, (t + 10) as f64)).collect();
    for size in [1, 3, 128] {
        let engine = open(
            &Backend::memory(),
            Settings {
                epoch_requests: size,
                ..settings(true)
            },
        );
        activate(&engine, "plan", sums());
        let mut rows: Vec<_> = source.iter().map(|(&t, &x)| put("src", t, x)).collect();
        if size == 3 {
            rows.reverse();
        }
        if size == 128 {
            rows.rotate_left(7);
        }
        for (i, row) in rows.into_iter().enumerate() {
            write(&engine, &format!("r{i}"), vec![row]);
        }
        while engine.step().unwrap().is_some() {}
        assert_eq!(numbers_of(&engine.snapshot(), "out"), recompute(&source));
    }
}

#[test]
fn queries_at_past_epochs_match_the_snapshots_published_then() {
    let mut backend = Backend::duckdb();
    let engine = open(&backend, settings(true));
    seed(&engine);
    let mut expected = Vec::new();
    for (id, rows) in [
        ("correct", vec![put("src", 3, 20.0)]),
        ("delete", vec![delete("src", 1)]),
        ("late", vec![put("src", 4, 40.0)]),
    ] {
        let snapshot = engine.snapshot();
        expected.push((
            snapshot.epoch(),
            numbers_of(&snapshot, "src"),
            numbers_of(&snapshot, "out"),
        ));
        write(&engine, id, rows);
        engine.step().unwrap();
    }
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, settings(true));
    for (epoch, source, derived) in expected {
        let snapshot = engine.snapshot_at(epoch).unwrap();
        assert_eq!(numbers_of(&snapshot, "src"), source);
        assert_eq!(numbers_of(&snapshot, "out"), derived);
    }
    assert!(engine.snapshot_at(99).is_err());
    let all = versions(&engine.snapshot(), Some(&["out"]), None);
    let history: Vec<_> = all
        .into_iter()
        .filter(|r| r.1 == 0)
        .map(|r| (r.2.as_number().unwrap(), r.3, r.4))
        .collect();
    assert_eq!(
        history,
        // Written by the build pass after the activation's, then by the
        // passes, each after its source epoch.
        [
            (50., 3, Some(5)),
            (40., 5, Some(7)),
            (20., 7, Some(9)),
            (60., 9, None)
        ]
    );
}

#[test]
fn a_request_sequence_maps_to_the_epoch_that_published_it() {
    let mut backend = Backend::duckdb();
    let engine = open(&backend, settings(true));
    let first = write(&engine, "first", vec![put("a", 1, 1.0)]);
    engine.step().unwrap();
    let second = write(&engine, "second", vec![put("a", 2, 2.0)]);
    let third = write(&engine, "third", vec![put("a", 3, 3.0)]);
    engine.step().unwrap();
    let pending = write(&engine, "pending", vec![put("a", 4, 4.0)]);
    let receipts = [Receipt { sequence: 0 }, first, second, third, pending];
    // Each step's source epoch is followed by its pass.
    let expected = [None, Some(1), Some(3), Some(3), None];
    assert_eq!(engine.epochs_of(&receipts).unwrap(), expected);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, settings(true));
    assert_eq!(engine.epochs_of(&receipts).unwrap(), expected);
}
