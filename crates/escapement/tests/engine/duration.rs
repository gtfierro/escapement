//! Separate the publication clock from the maintenance clock so that
//! cutoff equality and clock jumps have exact, reproducible outcomes.

use crate::common::faulty::Faulty;
use crate::common::fixture::{numbers_of, put, write};
use crate::common::{reference, settings, versions};
use escapement::series::Store;
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy};
use escapement::{Engine, Error, StoreError, Value};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// Advance the maintenance clock and check every surviving version,
/// including the unchanged reading whose start precedes the floor.
fn check(engine: &Engine, clock: &AtomicI64, now: i64, floor: u64) {
    clock.store(now, Ordering::SeqCst);
    engine.flush().unwrap();
    assert_eq!(engine.status().retention, floor, "at {now}");
    if floor > 0 {
        assert!(matches!(
            engine.snapshot_at(floor - 1),
            Err(Error::Store(StoreError::BeforeRetention { epoch, retention }))
                if epoch == floor - 1 && retention == floor
        ));
    }
    for epoch in floor.max(1)..=12 {
        let at = engine.snapshot_at(epoch).unwrap();
        assert_eq!(
            numbers_of(&at, "s"),
            [(0, 99.), (10, epoch.div_ceil(2) as f64)],
            "at {now}, epoch {epoch}"
        );
    }
    let mut expected = vec![("s".into(), 0, Value::Number(99.), 1, None)];
    for n in 1..=6 {
        let since = 2 * n - 1;
        if since + 2 > floor {
            expected.push((
                "s".into(),
                10,
                Value::Number(n as f64),
                since,
                (n < 6).then_some(since + 2),
            ));
        }
    }
    assert_eq!(versions(&engine.snapshot(), Some(&["s"]), None), expected);
}

/// Expiry can only remove a contiguous prefix. A late epoch with an
/// earlier timestamp cannot carry a newer commit across the cutoff.
#[test]
fn duration_retention_respects_ties_clock_jumps_and_leases() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(119));
    let open = |retention| {
        let clock = clock.clone();
        let options = Options {
            retention,
            storage: StoragePolicy {
                seal_after: Some(0),
                ..Default::default()
            },
            hooks: Hooks::new(
                Arc::new(move || clock.load(Ordering::SeqCst)),
                Arc::new(|_| Ok(())),
            ),
            ..Default::default()
        };
        Arc::new(DuckStore::open(dir.path(), &options).unwrap())
    };
    let inner = open(None);
    // The source and evaluator pass share a commit time. Two successive
    // writes also tie, then the clock moves backwards on the fifth.
    let store = Faulty::with_publisher(inner.clone(), move |epoch, publication| {
        let mut note = publication.note.unwrap().clone();
        note.committed = [100, 110, 110, 140, 120, 150][(epoch as usize - 1) / 2];
        inner.publish(epoch, &publication.noting(&note))
    });
    let engine = Engine::open(store, reference(), settings(true)).unwrap();
    for n in 1..=6 {
        let mut rows = vec![put("s", 10, n as f64)];
        if n == 1 {
            rows.push(put("s", 0, 99.));
        }
        write(&engine, &format!("w{n}"), rows);
        assert_eq!(engine.step().unwrap(), Some(2 * n));
    }
    engine.close(false).unwrap();

    let engine = Engine::open(open(None), reference(), settings(true)).unwrap();
    check(&engine, &clock, i64::MAX, 0);
    assert!(engine.status().sealed_files > 0);
    engine.close(false).unwrap();

    clock.store(119, Ordering::SeqCst);
    let timed = || Engine::open(open(Some(20)), reference(), settings(true)).unwrap();
    let engine = timed();
    check(&engine, &clock, 119, 0);
    check(&engine, &clock, 120, 2);
    check(&engine, &clock, 129, 2);
    let held = engine.snapshot_at(3).unwrap();
    check(&engine, &clock, 130, 3);
    assert_eq!(numbers_of(&held, "s"), [(0, 99.), (10, 2.)]);
    drop(held);
    check(&engine, &clock, 130, 6);
    check(&engine, &clock, 140, 6);
    engine.close(false).unwrap();

    clock.store(119, Ordering::SeqCst);
    let engine = timed();
    check(&engine, &clock, 119, 6);
    check(&engine, &clock, 159, 6);
    check(&engine, &clock, 160, 10);
    // The final pass is settled, but the evaluator still needs epoch 11.
    assert_eq!(engine.status().evaluated, 11);
    check(&engine, &clock, 170, 11);
    engine.close(false).unwrap();
}
