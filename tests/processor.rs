#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use support::*;

fn wait_for(
    processor: &Processor,
    satisfied: impl Fn(&ProcessorStatus) -> bool,
) -> ProcessorStatus {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = processor.status().unwrap();
        assert!(status.error.is_none(), "{:?}", status.error);
        if satisfied(&status) {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "processor timed out, seal error: {:?}",
            status.seal_error
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn background_seals_by_bytes_and_by_age() {
    for policy in [
        SealPolicy {
            max_bytes: 1,
            max_age: Duration::from_secs(3600),
        },
        SealPolicy {
            max_bytes: usize::MAX,
            max_age: Duration::from_millis(25),
        },
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("automatic.duckdb");
        let limits = Limits {
            seal_policy: Some(policy),
            ..Limits::default()
        };
        let engine = Arc::new(Engine::open(&path, limits, Arc::new(NativeExecutor)).unwrap());
        let processor = Processor::start(engine.clone(), Duration::from_millis(5)).unwrap();
        let first = ingest(&engine, "first", vec![put(A, 1, 10.0)]);
        let pinned = processor.read_after(first, Duration::from_secs(5)).unwrap();
        let seal = wait_for(&processor, |status| {
            status.seal.is_some_and(|seal| seal.sealed_through >= 1)
        });
        assert_eq!(seal.seal.unwrap().unsealed_bytes, 0);
        let correction = ingest(
            &engine,
            "correction",
            vec![put(A, 1, 12.0), put(A, 1441, 30.0)],
        );
        processor
            .read_after(correction, Duration::from_secs(5))
            .unwrap();
        let seal = wait_for(&processor, |status| {
            status.seal.is_some_and(|seal| seal.sealed_through >= 2)
        });
        assert_eq!(seal.seal.unwrap().unsealed_bytes, 0);
        let no_op = ingest(&engine, "no-op", vec![put(A, 1, 12.0)]);
        processor.read_after(no_op, Duration::from_secs(5)).unwrap();
        let seal = wait_for(&processor, |status| {
            status.seal.is_some_and(|seal| seal.sealed_through >= 3)
        });
        assert_eq!(seal.seal.unwrap().unsealed_bytes, 0);
        assert_eq!(pinned.readings(A).unwrap()[0].data, Value::new(10.0));
        processor.stop(true).unwrap();
        assert_eq!(engine.versions(A, Range::default()).unwrap().len(), 3);
    }
}

#[test]
fn background_seal_retries_while_publication_continues() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("blocked.duckdb");
    let blocks = directory.path().join("blocked.duckdb.blocks");
    std::fs::write(&blocks, "").unwrap();
    let limits = Limits {
        seal_policy: Some(SealPolicy {
            max_bytes: 1,
            max_age: Duration::from_secs(3600),
        }),
        ..Limits::default()
    };
    let engine = Arc::new(Engine::open(&path, limits, Arc::new(NativeExecutor)).unwrap());
    let processor = Processor::start(engine.clone(), Duration::from_millis(5)).unwrap();
    let first = ingest(&engine, "first", vec![put(A, 1, 10.0)]);
    processor.read_after(first, Duration::from_secs(5)).unwrap();
    let status = wait_for(&processor, |status| status.seal_error.is_some());
    assert_eq!(status.seal.unwrap().sealed_through, 0);
    let second = ingest(&engine, "second", vec![put(A, 2, 12.0)]);
    processor
        .read_after(second, Duration::from_secs(5))
        .unwrap();
    std::fs::remove_file(blocks).unwrap();
    let status = wait_for(&processor, |status| {
        status.seal_error.is_none() && status.seal.is_some_and(|seal| seal.sealed_through >= 2)
    });
    assert_eq!(status.seal.unwrap().unsealed_bytes, 0);
    processor.stop(true).unwrap();
}

#[test]
fn background_replays_pending_requests_and_drains_bounded_epochs() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sensors.duckdb");
    let limits = Limits {
        epoch_requests: 1,
        ..Limits::default()
    };
    let engine = Engine::open(&path, limits.clone(), Arc::new(NativeExecutor)).unwrap();
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let initial = ingest(&engine, "initial", vec![put(A, 1, 20.0), put(B, 1, 30.0)]);
    assert_eq!(engine.status().unwrap().pending_requests, 2);
    drop(engine);

    let engine = Arc::new(Engine::open(&path, limits, Arc::new(NativeExecutor)).unwrap());
    let processor = Processor::start(engine.clone(), Duration::from_millis(5)).unwrap();
    let pinned = processor
        .read_after(initial, Duration::from_secs(5))
        .unwrap();
    assert_eq!(value(&pinned, R), Some(25.0));
    assert!(matches!(
        Processor::start(engine.clone(), Duration::from_millis(1)),
        Err(Error::Busy)
    ));

    ingest(&engine, "correct", vec![put(B, 1, 20.0)]);
    let last = ingest(&engine, "late", vec![put(A, 2, 40.0)]);
    processor.wake();
    processor.stop(true).unwrap();
    let status = processor.status().unwrap();
    assert!(!status.running);
    assert!(status.error.is_none());
    assert_eq!(status.engine.pending_requests, 0);
    assert_eq!(status.engine.applied, last.sequence);
    assert_eq!(value(&engine.snapshot().unwrap(), R), Some(25.0));
    assert_eq!(value(&pinned, R), Some(25.0));
    assert_eq!(engine.snapshot().unwrap().epoch, 4);
    processor.stop(true).unwrap();
    // Ownership of the driver can be acquired again after its worker joins.
    let second = Processor::start(engine.clone(), Duration::from_millis(1)).unwrap();
    second.stop(false).unwrap();
}

struct Repairable {
    broken: AtomicBool,
    calls: AtomicUsize,
}

impl Executor for Repairable {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.broken.load(Ordering::SeqCst) {
            return Err(Error::Execution("repair test fixture".into()));
        }
        NativeExecutor.evaluate(op, input)
    }
}

#[test]
fn failed_prefix_pauses_without_publication_and_retries_after_repair() {
    let executor = Arc::new(Repairable {
        broken: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    });
    let limits = Limits {
        isolate_failures: false,
        ..Limits::default()
    };
    let engine = Arc::new(Engine::open(":memory:", limits, executor.clone()).unwrap());
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let receipt = ingest(&engine, "initial", vec![put(A, 1, 20.0)]);
    let processor = Processor::start(engine.clone(), Duration::from_millis(1)).unwrap();
    assert!(matches!(
        processor.read_after(receipt, Duration::from_secs(5)),
        Err(Error::Execution(_))
    ));
    assert_eq!(engine.snapshot().unwrap().epoch, 0);
    assert_eq!(engine.status().unwrap().pending_requests, 2);
    let failed = processor.status().unwrap().stats;
    assert_eq!(failed.failed_attempts, 1);
    assert_eq!(failed.completed_epochs, 0);
    assert_eq!(failed.requests, 0);
    assert_eq!(failed.source_mutations, 0);
    assert!(
        processor
            .status()
            .unwrap()
            .error
            .unwrap()
            .contains("repair test fixture")
    );
    let calls = executor.calls.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(executor.calls.load(Ordering::SeqCst), calls);
    executor.broken.store(false, Ordering::SeqCst);
    processor.retry().unwrap();
    let snapshot = processor
        .read_after(receipt, Duration::from_secs(5))
        .unwrap();
    assert_eq!(value(&snapshot, R), Some(20.0));
    processor.stop(true).unwrap();
    let recovered = processor.status().unwrap().stats;
    assert_eq!(recovered.failed_attempts, 1);
    assert_eq!(recovered.completed_epochs, 1);
    assert_eq!(recovered.requests, 2);
    assert_eq!(recovered.source_mutations, 1);
}

#[test]
fn timing_reports_are_bounded_monotonic_and_independent_of_counters() {
    let limits = Limits {
        epoch_requests: 1,
        ..Limits::default()
    };
    let engine = Arc::new(Engine::open(":memory:", limits, Arc::new(NativeExecutor)).unwrap());
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&engine, "initial", vec![put(A, 1, 20.0), put(B, 1, 30.0)]);
    ingest(&engine, "correct", vec![put(B, 1, 20.0)]);
    let processor = Processor::start_with_reports(engine, Duration::from_millis(1), 2).unwrap();
    processor.stop(true).unwrap();
    let after = processor.clock_ns();
    let status = processor.status().unwrap();
    assert_eq!(status.stats.completed_epochs, 3);
    assert_eq!(status.stats.requests, 3);
    assert_eq!(status.stats.source_mutations, 3);
    assert_eq!(status.stats.reports_dropped, 1);
    assert_eq!(status.reports_buffered, 2);
    let reports = processor.take_reports().unwrap();
    assert_eq!(reports[0].report.epoch, 2);
    assert_eq!(reports[1].report.epoch, 3);
    assert!(reports[0].completed_ns > 0);
    assert!(reports[1].completed_ns >= reports[0].completed_ns);
    assert!(reports[1].completed_ns <= after);
    for completed in reports {
        let report = completed.report;
        assert_eq!(report.requests, 1);
        let stages =
            report.timings.prepare_ms + report.timings.compute_ms + report.timings.publish_ms;
        assert!(stages <= report.timings.total_ms);
        assert!(report.timings.prepare_ms >= 0.0);
        assert!(report.timings.compute_ms > 0.0);
        assert!(report.timings.publish_ms > 0.0);
        assert!(!report.operator_ms.is_empty());
        assert!(report.operator_ms.values().all(|ms| *ms >= 0.0));
        assert_eq!(
            report.operator_input_rows.keys().collect::<Vec<_>>(),
            report.operator_ms.keys().collect::<Vec<_>>()
        );
    }
    assert!(processor.take_reports().unwrap().is_empty());
    let drained = processor.status().unwrap();
    assert_eq!(drained.reports_buffered, 0);
    assert_eq!(drained.stats.completed_epochs, 3);
    // Per-operator totals partition the engine-wide group count.
    let operators = &drained.stats.operators;
    assert!(!operators.is_empty());
    assert_eq!(
        operators.values().map(|o| o.groups).sum::<u64>(),
        drained.stats.evaluated_groups
    );
    for operator in operators.values() {
        assert!(operator.epochs >= 1 && operator.groups >= operator.epochs);
        assert!(operator.input_rows > 0 && operator.compute_ms >= 0.0);
    }
}

#[test]
fn failed_drain_joins_worker_and_keeps_pending_work_for_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sensors.duckdb");
    let executor = Arc::new(Repairable {
        broken: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    });
    let limits = Limits {
        isolate_failures: false,
        ..Limits::default()
    };
    let engine = Arc::new(Engine::open(&path, limits, executor).unwrap());
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let receipt = ingest(&engine, "initial", vec![put(A, 1, 20.0)]);
    let processor = Processor::start(engine.clone(), Duration::from_millis(1)).unwrap();
    assert!(matches!(processor.stop(true), Err(Error::Execution(_))));
    assert!(!processor.status().unwrap().running);
    drop(processor);
    drop(engine);
    let engine =
        Arc::new(Engine::open(&path, Limits::default(), Arc::new(NativeExecutor)).unwrap());
    let processor = Processor::start(engine.clone(), Duration::from_millis(1)).unwrap();
    assert_eq!(
        value(
            &processor
                .read_after(receipt, Duration::from_secs(5))
                .unwrap(),
            R
        ),
        Some(20.0)
    );
    processor.stop(true).unwrap();
}

#[test]
fn range_queries_preserve_boundaries_order_samples_and_snapshot_epoch() {
    let engine = Engine::open(":memory:", Limits::default(), Arc::new(NativeExecutor)).unwrap();
    let row = |time, sample| Mutation::Put {
        key: Key {
            stream: A.into(),
            time,
            sample,
        },
        data: Value::new(1.0),
    };
    ingest(
        &engine,
        "range",
        vec![
            row(i64::MIN, 0),
            row(10, i64::MIN),
            row(10, 0),
            row(20, 0),
            row(i64::MAX, 0),
        ],
    );
    engine.step().unwrap();
    let snapshot = engine.snapshot().unwrap();
    let rows = snapshot.query(A, Some(10), Some(20), 10, false).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key.sample, i64::MIN);
    assert_eq!(
        snapshot.query(A, None, None, 1, true).unwrap()[0].key.time,
        i64::MAX
    );
    assert_eq!(
        snapshot.query(A, None, None, 1, false).unwrap()[0].key.time,
        i64::MIN
    );
    assert!(
        snapshot
            .query(A, Some(10), Some(10), 10, false)
            .unwrap()
            .is_empty()
    );
    assert!(snapshot.query(A, None, None, 0, false).unwrap().is_empty());
    assert!(
        snapshot
            .query("missing", Some(20), Some(10), 10, false)
            .is_err()
    );
    ingest(
        &engine,
        "delete",
        vec![Mutation::Delete {
            key: Key::new(A, 10),
        }],
    );
    engine.step().unwrap();
    assert_eq!(
        snapshot
            .query(A, Some(10), Some(20), 10, true)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        engine
            .snapshot()
            .unwrap()
            .query(A, Some(10), Some(20), 10, true)
            .unwrap()
            .len(),
        1
    );
}

/// Fails every operator whose version is "broken"; a plan is repaired by
/// redeploying its operators under another version.
struct BrokenVersion;

impl Executor for BrokenVersion {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        if op.version == "broken" {
            return Err(Error::Execution("broken operator".into()));
        }
        NativeExecutor.evaluate(op, input)
    }
}

#[test]
fn retry_reaches_a_repair_accepted_beyond_one_epoch() {
    let limits = Limits {
        isolate_failures: false,
        epoch_requests: 2,
        ..Limits::default()
    };
    let engine = Arc::new(Engine::open(":memory:", limits, Arc::new(BrokenVersion)).unwrap());
    let mut broken = plan(false);
    broken.id = "broken".into();
    for op in &mut broken.operators {
        op.version = "broken".into();
    }
    engine
        .submit("admin", "broken", Request::Activate { plan: broken })
        .unwrap();
    let first = ingest(&engine, "first", vec![put(A, 1, 20.0)]);
    let processor = Processor::start(engine.clone(), Duration::from_millis(1)).unwrap();
    assert!(matches!(
        processor.read_after(first, Duration::from_secs(5)),
        Err(Error::Execution(_))
    ));
    // Writes keep arriving while the engine is paused, so the repair lands
    // several epochs' worth of requests behind the failure.
    for index in 0..5 {
        ingest(
            &engine,
            &format!("more-{index}"),
            vec![put(B, 1, 30.0 + index as f64)],
        );
    }
    engine
        .submit("admin", "repair", Request::Activate { plan: plan(false) })
        .unwrap();
    let last = ingest(&engine, "last", vec![put(B, 1, 40.0)]);
    processor.retry().unwrap();
    let snapshot = processor.read_after(last, Duration::from_secs(5)).unwrap();
    assert_eq!(value(&snapshot, R), Some(30.0));
    assert_eq!(engine.status().unwrap().pending_requests, 0);
    processor.stop(true).unwrap();
}
