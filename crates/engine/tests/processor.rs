//! The current engine's driver cases, through the engine's own workers.

mod common;

use common::faulty::Faulty;
use common::fixture::{Raising, activate, delete, executors, numbers_of, put, sums, write};
use common::{Backend, decode, eventually, settings};
use escapement_engine::{Engine, Error, Range, Read, Snapshot};
use escapement_plan::InstanceId;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);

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
    let pinned = engine.snapshot_after(initial, WAIT).unwrap();
    assert_eq!(pinned.epoch(), 2);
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
    assert_eq!(engine.snapshot().epoch(), 4);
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
    write(
        &engine,
        "initial",
        vec![put("src", 1, 20.0), put("src", 2, 30.0)],
    );
    write(&engine, "correct", vec![put("src", 1, 25.0)]);
    engine.close(true).unwrap();

    let engine = backend.engine(common::settings(true));
    let records = engine.epochs(1, 2).unwrap();
    assert_eq!(records.iter().map(|r| r.epoch).collect::<Vec<_>>(), [2, 3]);
    assert_eq!(records[0].requests, Some((2, 2)));
    assert_eq!(records[1].requests, Some((3, 3)));
    let notes: Vec<_> = records.iter().map(|r| r.note.as_ref().unwrap()).collect();
    assert!(notes[0].committed > 0 && notes[1].committed >= notes[0].committed);
    for note in notes {
        let instances = note.report.as_object().unwrap()["instances"]
            .as_object()
            .unwrap();
        let id = InstanceId::new("t", "a").to_string();
        let report = instances[&id].as_object().unwrap();
        assert_eq!(report["evaluated"].as_u64(), Some(1));
        assert_eq!(report["input_rows"].as_u64(), Some(2));
    }
    assert_eq!(engine.epochs(0, 1).unwrap()[0].epoch, 1);
    assert_eq!(engine.epochs(1, 2).unwrap(), records);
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
    let snapshot = engine.snapshot_after(receipt, WAIT).unwrap();
    assert_eq!(numbers_of(&snapshot, "out"), vec![(0, 20.0)]);
    engine.close(true).unwrap();
}

fn times(snapshot: &Snapshot, range: Range, limit: usize, newest_first: bool) -> Vec<i64> {
    snapshot
        .read(&Read {
            streams: &["src"],
            range,
            limit: Some(limit),
            newest_first,
            values: None,
        })
        .unwrap()
        .flat_map(|batch| decode(&batch.unwrap()))
        .map(|(_, time, _)| time)
        .collect()
}

#[test]
fn range_queries_preserve_boundaries_order_samples_and_snapshot_epoch() {
    let engine = Backend::memory().engine(settings(true));
    write(
        &engine,
        "range",
        [i64::MIN + 1, 10, 15, 20, i64::MAX - 1]
            .map(|t| put("src", t, 1.0))
            .into(),
    );
    engine.step().unwrap();
    let pinned = engine.snapshot();
    assert_eq!(times(&pinned, Range::new(10, 20), 10, false), [10, 15]);
    assert_eq!(times(&pinned, Range::new(10, 20), 10, true), [15, 10]);
    assert_eq!(times(&pinned, Range::ALL, 1, false), [i64::MIN + 1]);
    assert_eq!(times(&pinned, Range::ALL, 1, true), [i64::MAX - 1]);
    assert!(times(&pinned, Range::new(10, 10), 10, false).is_empty());
    assert!(times(&pinned, Range::ALL, 0, false).is_empty());
    // A name no stream has holds no readings.
    assert_eq!(
        pinned
            .read(&Read {
                streams: &["missing"],
                range: Range::new(20, 10),
                limit: Some(10),
                newest_first: false,
                values: None,
            })
            .unwrap()
            .count(),
        0
    );
    write(&engine, "delete", vec![delete("src", 10)]);
    engine.step().unwrap();
    assert_eq!(times(&pinned, Range::new(10, 20), 10, true), [15, 10]);
    assert_eq!(
        times(&engine.snapshot(), Range::new(10, 20), 10, true),
        [15]
    );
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
    for i in 0..5 {
        write(
            &engine,
            &format!("more-{i}"),
            vec![put("src", 2, f64::from(i))],
        );
    }
    let repair = activate(&engine, "deploy", sums());
    let last = write(&engine, "last", vec![put("src", 2, 40.0)]);
    assert_eq!(engine.status().pending(), 8);
    faulty.heal();
    let snapshot = engine.snapshot_after(last, WAIT).unwrap();
    assert_eq!(numbers_of(&snapshot, "out"), vec![(0, 60.0)]);
    assert_eq!(
        engine.epochs_of(&[first, repair, last]).unwrap(),
        [Some(1), Some(4), Some(5)]
    );
    assert_eq!(engine.status().pending(), 0);
    engine.close(true).unwrap();
}
