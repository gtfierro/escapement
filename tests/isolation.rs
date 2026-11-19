#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use support::*;

struct Repairable {
    broken: AtomicBool,
    other_broken: AtomicBool,
    downstream_calls: AtomicUsize,
}

impl Executor for Repairable {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        if (op.id == "R-mean" || (op.id == "running" && input.group >= BASE + 2 * MINUTE))
            && self.broken.load(Ordering::SeqCst)
        {
            return Err(Error::Execution("sensor offline".into()));
        }
        if op.id == "S-mean" && self.other_broken.load(Ordering::SeqCst) {
            return Err(Error::Execution("other sensor offline".into()));
        }
        if op.id == "R-alarm" || op.id == "building" {
            self.downstream_calls.fetch_add(1, Ordering::SeqCst);
        }
        NativeExecutor.evaluate(op, input)
    }
}

#[test]
fn sequential_recovery_rebuilds_state_and_discards_partial_attempts() {
    let exec = executor(false);
    let e = Engine::open(":memory:", Limits::default(), exec.clone()).unwrap();
    let mut p = plan(false);
    p.operators.truncate(1);
    let op = &mut p.operators[0];
    op.id = "running".into();
    op.inputs = vec![Input::new(A, "value")];
    op.window = Window::Pointwise;
    op.function = Function::CumulativeSum {
        port: "mean".into(),
        reset: None,
    };
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    ingest(
        &e,
        "initial",
        vec![put(A, 1, 10.0), put(A, 2, 20.0), put(A, 3, 30.0)],
    );
    e.step().unwrap();
    let good = e.snapshot().unwrap();
    exec.broken.store(true, Ordering::SeqCst);
    ingest(&e, "failed", vec![put(A, 1, 100.0), put(A, 2, 200.0)]);
    e.step().unwrap();
    // The first group succeeded privately; failure in the next discards both.
    for minute in 1..=3 {
        let key = Key::new(R, BASE + minute * MINUTE);
        assert_eq!(
            e.snapshot().unwrap().get(&key).unwrap().unwrap().data,
            good.get(&key).unwrap().unwrap().data
        );
    }
    ingest(&e, "missed", vec![put(A, 0, 1.0), delete(A, 2)]);
    e.step().unwrap();
    exec.broken.store(false, Ordering::SeqCst);
    ingest(&e, "recover", vec![put(A, 4, 40.0)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    assert!(snapshot.failures.is_empty());
    for (minute, expected) in [(0, 1.0), (1, 101.0), (3, 131.0), (4, 171.0)] {
        assert_eq!(
            snapshot
                .get(&Key::new(R, BASE + minute * MINUTE))
                .unwrap()
                .unwrap()
                .data
                .value,
            expected
        );
    }
    assert!(
        snapshot
            .get(&Key::new(R, BASE + 2 * MINUTE))
            .unwrap()
            .is_none()
    );
}

#[test]
fn failure_status_and_raw_data_roll_back_together_on_commit_error() {
    let e = Engine::open(":memory:", Limits::default(), executor(true)).unwrap();
    e.submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&e, "initial", vec![put(A, 1, 20.0)]);
    assert!(
        e.step_at_commit(|| Err(Error::Storage("injected commit failure".into())))
            .is_err()
    );
    assert_eq!(e.snapshot().unwrap().epoch, 0);
    assert!(e.status().unwrap().failures.is_empty());
    assert_eq!(e.status().unwrap().pending_requests, 2);
    e.step().unwrap();
    assert_eq!(e.status().unwrap().failures.len(), 3);
    assert_eq!(e.status().unwrap().pending_requests, 0);
}

#[test]
fn version_eight_migrates_without_losing_history() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legacy.duckdb");
    let e = Engine::open(&path, Limits::default(), executor(false)).unwrap();
    e.submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&e, "initial", vec![put(A, 1, 20.0)]);
    e.step().unwrap();
    drop(e);
    let db = duckdb::Connection::open(&path).unwrap();
    db.execute_batch("UPDATE state SET schema_version=8; DROP TABLE operator_failures")
        .unwrap();
    drop(db);
    let e = Engine::open(&path, Limits::default(), executor(true)).unwrap();
    assert!(e.status().unwrap().failures.is_empty());
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(20.0));
    ingest(&e, "failed", vec![put(A, 1, 40.0)]);
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(20.0));
    assert!(!e.status().unwrap().failures.is_empty());
    drop(e);
    let db = duckdb::Connection::open(&path).unwrap();
    let version: u32 = db
        .query_row("SELECT schema_version FROM state", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 9);
}

fn executor(broken: bool) -> Arc<Repairable> {
    Arc::new(Repairable {
        broken: AtomicBool::new(broken),
        other_broken: AtomicBool::new(false),
        downstream_calls: AtomicUsize::new(0),
    })
}

#[test]
fn a_join_waits_for_every_failed_ancestor_before_recovery() {
    let exec = executor(false);
    let e = Engine::open(":memory:", Limits::default(), exec.clone()).unwrap();
    e.submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&e, "initial", vec![put(A, 1, 20.0), put(C, 1, 24.0)]);
    e.step().unwrap();
    exec.broken.store(true, Ordering::SeqCst);
    exec.other_broken.store(true, Ordering::SeqCst);
    ingest(&e, "failed", vec![put(A, 1, 30.0), put(C, 1, 40.0)]);
    e.step().unwrap();
    let stale_epoch = e.snapshot().unwrap().epoch;
    assert_eq!(
        e.status().unwrap().failures["building"].blocked_by,
        BTreeSet::from(["R-mean".into(), "S-mean".into()])
    );
    exec.broken.store(false, Ordering::SeqCst);
    ingest(&e, "first-recovered", vec![put(A, 1, 35.0)]);
    e.step().unwrap();
    let status = e.status().unwrap();
    assert!(!status.failures.contains_key("R-mean"));
    assert_eq!(
        status.failures["building"].blocked_by,
        BTreeSet::from(["S-mean".into()])
    );
    assert_eq!(status.failures["building"].since_epoch, stale_epoch);
    assert_eq!(value(&e.snapshot().unwrap(), TOTAL), Some(44.0));
    exec.other_broken.store(false, Ordering::SeqCst);
    ingest(&e, "both-recovered", vec![put(C, 1, 50.0)]);
    e.step().unwrap();
    assert!(e.status().unwrap().failures.is_empty());
    assert_eq!(value(&e.snapshot().unwrap(), TOTAL), Some(85.0));
}

#[test]
fn failures_preserve_outputs_and_provenance_while_independent_branches_advance() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("isolated.duckdb");
    let exec = executor(false);
    let e = Engine::open(&path, Limits::default(), exec.clone()).unwrap();
    e.submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(
        &e,
        "initial",
        vec![put(A, 1, 20.0), put(B, 1, 40.0), put(C, 1, 24.0)],
    );
    e.step().unwrap();
    let good = e.snapshot().unwrap();
    let calls = exec.downstream_calls.load(Ordering::SeqCst);
    exec.broken.store(true, Ordering::SeqCst);
    ingest(&e, "broken", vec![put(B, 1, 10.0), put(C, 1, 50.0)]);
    e.step().unwrap();
    let stale = e.snapshot().unwrap();
    assert_eq!(value(&stale, R), value(&good, R));
    assert_eq!(value(&stale, RA), value(&good, RA));
    assert_eq!(value(&stale, TOTAL), value(&good, TOTAL));
    assert_ne!(value(&stale, S), value(&good, S));
    assert_eq!(exec.downstream_calls.load(Ordering::SeqCst), calls);
    assert_eq!(e.status().unwrap().pending_requests, 0);
    assert_eq!(
        stale
            .failures
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["R-mean", "R-alarm", "building"])
    );
    assert!(
        stale.failures["R-mean"]
            .error
            .as_ref()
            .unwrap()
            .contains("sensor offline")
    );
    assert!(stale.failures["building"].error.is_none());
    assert_eq!(
        stale.failures["building"].blocked_by,
        BTreeSet::from(["R-mean".into()])
    );
    let explanation = e.explain(&Key::new(R, BASE), None).unwrap().unwrap();
    assert_eq!(explanation.stale_since_epoch, Some(stale.epoch));
    assert_eq!(
        explanation
            .derivation
            .unwrap()
            .rows
            .iter()
            .map(|r| r.reading.data.value.number().unwrap())
            .sum::<f64>(),
        60.0
    );

    // Failed function replacements must also retain the last successful rows.
    let mut replacement = plan(false);
    replacement.id = "replacement".into();
    replacement.operators[0].version = "2".into();
    e.submit("admin", "replace", Request::Activate { plan: replacement })
        .unwrap();
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), value(&good, R));
    // Changes and deletions missed across epochs must be repaired on recovery.
    ingest(
        &e,
        "deleted",
        vec![delete(A, 1), delete(B, 1), put(C, 2, 60.0)],
    );
    e.step().unwrap();
    let failures = e.status().unwrap().failures;
    drop(e);

    let e = Arc::new(Engine::open(&path, Limits::default(), executor(false)).unwrap());
    assert_eq!(e.status().unwrap().failures, failures);
    assert_eq!(value(&e.snapshot().unwrap(), R), value(&good, R));
    let processor = Processor::start(e.clone(), Duration::from_millis(1)).unwrap();
    processor.retry().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !e.status().unwrap().failures.is_empty() {
        assert!(Instant::now() < deadline, "recovery timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
    let recovered = e.snapshot().unwrap();
    assert_eq!(value(&recovered, R), None);
    assert_eq!(value(&recovered, RA), None);
    assert_eq!(value(&recovered, S), Some(55.0));
    processor.stop(true).unwrap();
}

#[test]
fn first_failure_publishes_raw_and_healthy_results_and_new_inputs_retry_the_branch() {
    let exec = executor(true);
    let e = Engine::open(":memory:", Limits::default(), exec.clone()).unwrap();
    e.submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&e, "initial", vec![put(A, 1, 20.0), put(C, 1, 24.0)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    assert_eq!(value(&snapshot, R), None);
    assert_eq!(value(&snapshot, S), Some(24.0));
    assert_eq!(snapshot.failures.len(), 3);
    exec.broken.store(false, Ordering::SeqCst);
    // An unrelated branch cannot clear the failure or consume stale inputs.
    ingest(&e, "unrelated", vec![put(C, 1, 50.0)]);
    e.step().unwrap();
    assert_eq!(e.snapshot().unwrap().failures.len(), 3);
    ingest(&e, "corrected", vec![put(A, 1, 40.0)]);
    e.step().unwrap();
    assert!(e.snapshot().unwrap().failures.is_empty());
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(40.0));
}
