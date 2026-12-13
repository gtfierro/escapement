//! Exercise the same maintenance writer through explicit and autonomous
//! scheduling. All cut assertions use real receipt epochs and pass notes.

use super::epochs::gated;
use super::layout10_crash::{fail_once, pause};
use crate::common::fixture::{Builder, activate, numbers_of, put, sums, write};
use crate::common::{eventually, reference, settings};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy};
use escapement::{Engine, Error};
use std::sync::Arc;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(20);

fn options() -> Options {
    Options {
        storage: StoragePolicy {
            partition_interval: 10,
            stream_groups: 2,
            seal_after: Some(1),
            change_log_rows: 1,
        },
        hooks: Hooks::new(Arc::new(|| 1), Arc::new(|_| Ok(()))),
        retention: None,
        ..Options::default()
    }
}

#[test]
fn idle_tail_and_concurrent_correction_settle_without_another_write() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = options();
    let (hook, gate) = pause("settle.cut");
    options.hooks = Hooks::new(Arc::new(|| 1), hook);
    options.storage.change_log_rows = 2;
    let path = dir.path().join("store");
    let store = DuckStore::open(&path, &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(false)).unwrap();
    let first = write(
        &engine,
        "bulk",
        vec![put("s", -2, 8.), put("s", -1, 9.), put("s", 0, 10.)],
    );
    let old = engine.snapshot_after(first, WAIT).unwrap();
    gate.wait();
    let second = write(&engine, "live", vec![put("s", -1, 11.)]);
    let new = engine.snapshot_after(second, WAIT).unwrap();
    assert_eq!(engine.status().change_log, 4);
    gate.resume();
    assert!(
        eventually(20, || {
            let status = engine.status();
            status.settled == new.epoch() && status.change_log == 0 && status.retired_files == 0
        }),
        "{:?}",
        engine.status()
    );
    let status = engine.status();
    assert_eq!(status.sealed_files, 1);
    assert!(status.eligible > status.evaluated);
    assert_eq!(numbers_of(&old, "s"), [(-2, 8.), (-1, 9.), (0, 10.)]);
    assert_eq!(numbers_of(&new, "s"), [(-2, 8.), (-1, 11.), (0, 10.)]);
    drop((old, new));
    engine.close(true).unwrap();
    let store = DuckStore::open(&path, &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(true)).unwrap();
    assert_eq!(engine.status().eligible, status.published);
    assert_eq!(engine.status().settled, status.published);
    engine.close(false).unwrap();
}

#[test]
fn unprocessed_noop_blocks_eligibility_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let (hook, live) = pause("live.pinned");
    let mut options = options();
    options.hooks = Hooks::new(Arc::new(|| 1), hook);
    let store = DuckStore::open(&path, &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(false)).unwrap();
    let receipt = write(
        &engine,
        "empty",
        vec![crate::common::fixture::delete("s", -1)],
    );
    live.wait();
    let applied = engine.snapshot_applied(receipt, WAIT).unwrap().epoch();
    assert_eq!(engine.status().change_log, 0);
    assert_eq!(engine.status().oldest_evaluator_pin, Some(0));
    assert!(matches!(engine.flush(), Err(Error::Refused(_))));
    assert!(!engine.shutdown(false, Some(Duration::ZERO)).unwrap());
    live.resume();
    engine.close(false).unwrap();
    let store = DuckStore::open(&path, &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(true)).unwrap();
    assert_eq!(
        (engine.status().published, engine.status().eligible),
        (applied, 0)
    );
    engine.step().unwrap();
    engine.flush().unwrap();
    assert_eq!(engine.status().settled, engine.status().published);
    engine.close(false).unwrap();
}

#[test]
fn failed_seal_can_retry_without_republishing() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = options();
    options.hooks = Hooks::new(
        Arc::new(|| 1),
        fail_once("stage.written", std::io::ErrorKind::StorageFull),
    );
    let store = DuckStore::open(&dir.path().join("store"), &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(true)).unwrap();
    write(&engine, "w", vec![put("s", -1, 1.)]);
    let p = engine.step().unwrap().unwrap();
    assert!(engine.flush().is_err());
    assert!(engine.status().upkeep_fault.is_some());
    assert_eq!(numbers_of(&engine.snapshot(), "s"), [(-1, 1.)]);
    engine.flush().unwrap();
    let status = engine.status();
    assert_eq!(
        (status.published, status.settled, status.sealed_files),
        (p, p, 1)
    );
    assert!(status.upkeep_fault.is_none());
    engine.close(false).unwrap();
}

#[test]
fn duration_retention_respects_held_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = options();
    options.retention = Some(1);
    options.hooks = Hooks::new(Arc::new(|| i64::MAX), Arc::new(|_| Ok(())));
    let store = DuckStore::open(&dir.path().join("store"), &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(true)).unwrap();
    write(&engine, "w", vec![put("s", -1, 1.)]);
    engine.step().unwrap();
    let old = engine.snapshot();
    write(&engine, "w2", vec![put("s", -1, 2.)]);
    engine.step().unwrap();
    engine.flush().unwrap();
    assert_eq!(engine.status().retention, old.epoch());
    assert_eq!(numbers_of(&old, "s"), [(-1, 1.)]);
    drop(old);
    engine.flush().unwrap();
    assert_eq!(engine.status().retention, engine.status().evaluated);
    assert_eq!(numbers_of(&engine.snapshot(), "s"), [(-1, 2.)]);
    engine.close(false).unwrap();
}

/// One running build may be queued behind the other at the executor.
/// Both must pin their starting E even though progress shows just one.
#[test]
fn both_builds_hold_their_cut_across_a_live_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let (executors, entered, release) = gated(&["a", "b"]);
    let store = DuckStore::open(&dir.path().join("store"), &options()).unwrap();
    let mut settings = settings(false);
    settings.repair.pass_rows = 2;
    let engine = Engine::open(Arc::new(store), executors, settings).unwrap();
    let seed = write(
        &engine,
        "seed",
        vec![put("src", 1, 10.), put("src", 2, 20.)],
    );
    engine.snapshot_after(seed, WAIT).unwrap();
    let two = Builder(sums())
        .instance("t", "b", &[("p", "b")], &[("x", "src")])
        .build();
    let activation = activate(&engine, "plan", two);
    let first = entered.recv_timeout(WAIT).unwrap();
    assert!(
        eventually(5, || engine.status().evaluator_pins == 2),
        "{:?}",
        engine.status()
    );
    let before = engine.status().oldest_evaluator_pin.unwrap();
    let live = write(&engine, "other", vec![put("other", -1, 3.)]);
    engine.snapshot_after(live, WAIT).unwrap();
    assert!(engine.status().eligible > before);
    assert!(matches!(engine.flush(), Err(Error::Refused(_))));
    assert_eq!(engine.status().settled, before);
    let i = usize::from(first == "b");
    release[i].send(()).unwrap();
    assert!(
        eventually(5, || engine.status().evaluator_pins == 1),
        "{:?}",
        engine.status()
    );
    assert_eq!(engine.status().oldest_evaluator_pin, Some(before));
    release[1 - i].send(()).unwrap();
    let done = engine.snapshot_built(activation, WAIT).unwrap();
    assert_eq!(numbers_of(&done, "out"), [(0, 30.)]);
    assert_eq!(numbers_of(&done, "b"), [(0, 30.)]);
    assert!(eventually(5, || engine.status().evaluator_pins == 0));
    engine.flush().unwrap();
    assert_eq!(engine.status().settled, engine.status().published);
    engine.close(true).unwrap();
}

/// With history_epochs, pruning may be requested on the publication
/// turn before the idle worker would have merged any changes.
#[test]
fn synchronous_prune_stays_behind_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let store = DuckStore::open(&dir.path().join("store"), &options()).unwrap();
    let mut settings = settings(true);
    settings.history_epochs = Some(1);
    let engine = Engine::open(Arc::new(store), reference(), settings).unwrap();
    for i in 0..3 {
        write(&engine, &format!("w{i}"), vec![put("s", -1, i as f64)]);
        engine.step().unwrap();
        let status = engine.status();
        assert!(status.prune_fault.is_none());
        assert_eq!(status.retention, status.evaluated);
        assert!(status.retention <= status.settled && status.settled <= status.eligible);
    }
    engine.close(false).unwrap();
}
