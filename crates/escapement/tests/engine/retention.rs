//! Retention that follows publication: an engine opened with
//! `history_epochs` keeps that many epochs readable, prunes as each epoch
//! publishes, and never prunes past what a reader or a refresh holds.

use crate::common::fixture::{numbers_of, put, write};
use crate::common::{Backend, eventually, reference, settings};
use crate::support::MemoryStore;
use escapement::series::Store;
use escapement::{Engine, Error, Range, Read, Settings};
use std::sync::Arc;
use std::time::Duration;

fn keeping(history_epochs: u64, manual: bool) -> Settings {
    Settings {
        history_epochs: Some(history_epochs),
        ..settings(manual)
    }
}

/// Writes a new value of `a` at time 10 and publishes it: each epoch ends
/// the version before, so pruning has history to delete.
fn publish(engine: &Engine, n: u64) -> u64 {
    write(engine, &format!("w{n}"), vec![put("a", 10, n as f64)]);
    engine.step().unwrap().unwrap()
}

fn keeps_the_last_epochs(backend: Backend) {
    let engine = backend.engine(keeping(2, true));
    for n in 1..=5 {
        let epoch = publish(&engine, n);
        let retention = epoch - 1;
        assert_eq!(engine.status().retention, retention, "{}", backend.name);
        assert_eq!(backend.store().retention().unwrap(), retention);
        // The kept epochs read as they did; the one before is refused.
        assert_eq!(
            numbers_of(&engine.snapshot_at(retention).unwrap(), "a"),
            if retention == 0 {
                vec![]
            } else {
                vec![(10, retention as f64)]
            }
        );
        if retention > 0 {
            assert!(matches!(
                engine.snapshot_at(retention - 1),
                Err(Error::Store(_))
            ));
        }
    }
}

#[test]
fn history_epochs_keeps_the_last_epochs_on_memory() {
    keeps_the_last_epochs(Backend::memory());
}

#[test]
fn history_epochs_keeps_the_last_epochs_on_duckdb() {
    keeps_the_last_epochs(Backend::duckdb());
}

#[cfg(feature = "postgres")]
#[test]
fn history_epochs_keeps_the_last_epochs_on_postgres() {
    keeps_the_last_epochs(Backend::postgres());
}

#[test]
fn pins_and_open_reads_hold_retention_until_released() {
    let engine = Backend::memory().engine(keeping(1, true));
    publish(&engine, 1);
    let pinned = engine.snapshot();
    let reading = engine
        .snapshot_at(publish(&engine, 2))
        .unwrap()
        .read(&Read {
            streams: &["a"],
            range: Range::ALL,
            limit: None,
            newest_first: false,
            values: None,
        })
        .unwrap();
    for n in 3..=4 {
        publish(&engine, n);
        assert_eq!(engine.status().retention, 1);
    }
    assert_eq!(numbers_of(&pinned, "a"), [(10, 1.0)]);
    drop(pinned);
    // Released between epochs: retention moves with the next publication,
    // and only as far as the open read allows.
    assert_eq!(engine.status().retention, 1);
    publish(&engine, 5);
    assert_eq!(engine.status().retention, 2);
    assert_eq!(
        reading
            .flat_map(|b| crate::common::decode(&b.unwrap()))
            .map(|(_, t, _)| t)
            .collect::<Vec<_>>(),
        [10]
    );
    publish(&engine, 6);
    assert_eq!(engine.status().retention, 6);
}

#[test]
fn opening_with_less_history_prunes_at_once() {
    let mut backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    for n in 1..=4 {
        publish(&engine, n);
    }
    assert_eq!(engine.status().retention, 0);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = backend.engine(keeping(2, true));
    assert_eq!(engine.status().retention, 3);
    assert_eq!(
        numbers_of(&engine.snapshot_at(3).unwrap(), "a"),
        [(10, 3.0)]
    );
}

#[test]
fn a_failed_prune_is_reported_and_the_next_epoch_tries_again() {
    let store = crate::common::faulty::Faulty::new(Arc::new(MemoryStore::new()));
    let engine = Engine::open(store.clone(), reference(), keeping(1, true)).unwrap();
    publish(&engine, 1);
    assert_eq!(engine.status().retention, 1);
    store.fail("prune", 1);
    // The epoch publishes; only its prune fails, and history stays.
    assert_eq!(publish(&engine, 2), 2);
    let status = engine.status();
    assert!(status.prune_fault.unwrap().contains("prune failed"));
    assert_eq!(status.retention, 1);
    assert_eq!(store.retention().unwrap(), 1);
    assert!(status.fault.is_none());
    publish(&engine, 3);
    let status = engine.status();
    assert_eq!((status.retention, status.prune_fault), (3, None));
}

#[test]
fn history_epochs_must_keep_an_epoch() {
    assert!(matches!(
        Engine::open(Arc::new(MemoryStore::new()), reference(), keeping(0, true)),
        Err(Error::Refused(_))
    ));
}

#[test]
fn the_driver_prunes_after_each_epoch() {
    let engine = Backend::memory().engine(keeping(1, false));
    for n in 1..=3 {
        let receipt = write(&engine, &format!("w{n}"), vec![put("a", 10, n as f64)]);
        let epoch = engine
            .snapshot_after(receipt, Duration::from_secs(10))
            .unwrap()
            .epoch();
        assert!(eventually(10, || engine.status().retention == epoch));
    }
    engine.close(true).unwrap();
}
