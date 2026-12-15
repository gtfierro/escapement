//! Exercise the same maintenance writer through explicit and autonomous
//! scheduling. All cut assertions use real receipt epochs and pass notes.

use super::epochs::gated;
use super::layout10_crash::{fail_once, pause};
use crate::common::fixture::{Builder, activate, numbers_of, put, sums, write};
use crate::common::{eventually, reference, settings};
use escapement::series::StreamKind::{Derived, Source};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy};
use escapement::{Engine, Error, Interval};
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
            settlement_rows: 1,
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
            status.settled == new.epoch()
                && status.change_log == 0
                && status.retired_files == 0
                && status.sealed_files == 1
        }),
        "{:?}",
        engine.status()
    );
    let status = engine.status();
    // The second publication happened after cut selection. Its log
    // entry must prevent an early two-row seal and immediate rewrite.
    assert_eq!(status.upkeep.parquet_rows, 2);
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

/// A fresh eligible prefix that reaches the trigger during the first
/// seal must settle before the next seal, without another write. Pause
/// on either side of that opportunity, independent of elapsed time.
#[cfg(not(feature = "replay-yield"))]
#[test]
fn new_backlog_settles_between_background_seals() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut options = options();
    let (first, a) = pause("stage.written");
    let (second, b) = pause("stage.written");
    let started = AtomicBool::new(false);
    options.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |event| {
            if event == "stage.written" && !started.swap(true, Ordering::SeqCst) {
                first(event)
            } else {
                second(event)
            }
        }),
    );
    let store = DuckStore::open(&dir.path().join("store"), &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(false)).unwrap();
    engine.begin_import(Source, Interval::ALL).unwrap();
    let bulk = write(&engine, "bulk", vec![put("s", -11, 1.), put("s", -1, 2.)]);
    engine.snapshot_after(bulk, WAIT).unwrap();
    engine.flush().unwrap();
    engine.advance_import(Source, i64::MAX).unwrap();
    a.wait();
    let live = write(&engine, "live", vec![put("s", 0, 3.)]);
    let epoch = engine.snapshot_after(live, WAIT).unwrap().epoch();
    assert!(eventually(10, || engine.status().evaluator_pins == 0));
    assert_eq!(engine.status().change_log, 1);
    a.resume();
    b.wait();
    let status = engine.status();
    b.resume();
    assert_eq!(status.sealed_files, 1);
    assert_eq!((status.settled, status.change_log), (epoch, 0));
    engine.close(true).unwrap();
}

/// An input shard ending partway through a span releases only the
/// preceding complete spans. The protected remainder survives a drain,
/// a backup, and a restart even when the change log is empty.
#[test]
fn import_advances_by_complete_span_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store");
    let backup = dir.path().join("backup");
    let open = |path: &std::path::Path| {
        let store = DuckStore::open(path, &options()).unwrap();
        Engine::open(Arc::new(store), reference(), settings(true)).unwrap()
    };
    let engine = open(&path);
    let range = Interval::new(-30, -10);
    assert!(engine.begin_import(Source, Interval::EMPTY).is_err());
    engine.begin_import(Source, range).unwrap();
    assert!(engine.begin_import(Source, range).is_err());
    engine.begin_import(Derived, Interval::ALL).unwrap();
    write(
        &engine,
        "bulk",
        vec![put("s", -21, 1.), put("s", -11, 2.), put("s", -1, 3.)],
    );
    engine.step().unwrap();
    engine.flush().unwrap();
    assert_eq!(engine.status().change_log, 0);
    // The later, unrelated span falls outside the deferral.
    assert_eq!(engine.status().sealed_files, 1);
    engine.advance_import(Source, -15).unwrap();
    assert!(engine.advance_import(Source, -16).is_err());
    assert!(engine.advance_import(Source, 0).is_err());
    engine.flush().unwrap();
    assert_eq!(engine.status().sealed_files, 2);
    engine.backup(&backup).unwrap();
    engine.close(true).unwrap();

    for path in [&path, &backup] {
        let engine = open(path);
        assert_eq!(
            engine.pending_import(Source).unwrap(),
            Some(Interval::new(-15, -10))
        );
        assert_eq!(engine.pending_import(Derived).unwrap(), Some(Interval::ALL));
        engine.flush().unwrap();
        assert_eq!(engine.status().sealed_files, 2);
        engine.advance_import(Source, -10).unwrap();
        assert_eq!(engine.pending_import(Source).unwrap(), None);
        assert!(engine.advance_import(Source, -10).is_err());
        engine.flush().unwrap();
        assert_eq!(engine.status().sealed_files, 3);
        engine.advance_import(Derived, i64::MAX).unwrap();
        assert_eq!(engine.pending_import(Derived).unwrap(), None);
        assert_eq!(
            numbers_of(&engine.snapshot(), "s"),
            [(-21, 1.), (-11, 2.), (-1, 3.)]
        );
        engine.close(false).unwrap();
    }
}

/// A final completion with no new log entries must wake the worker.
#[test]
fn import_release_wakes_an_idle_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = DuckStore::open(&dir.path().join("store"), &options()).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(false)).unwrap();
    engine.begin_import(Source, Interval::ALL).unwrap();
    let receipt = write(&engine, "bulk", vec![put("s", -1, 1.)]);
    engine.snapshot_after(receipt, WAIT).unwrap();
    engine.flush().unwrap();
    assert_eq!(engine.status().sealed_files, 0);
    engine.advance_import(Source, i64::MAX).unwrap();
    assert!(eventually(10, || engine.status().sealed_files == 1));
    engine.close(true).unwrap();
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
    let work = engine.status().upkeep;
    assert_eq!(
        (work.settled_rows, work.parquet_rows, work.parquet_bytes),
        (1, 0, 0)
    );
    assert_eq!(numbers_of(&engine.snapshot(), "s"), [(-1, 1.)]);
    engine.flush().unwrap();
    let status = engine.status();
    assert_eq!(
        (status.published, status.settled, status.sealed_files),
        (p, p, 1)
    );
    assert!(status.upkeep_fault.is_none());
    assert_eq!(
        (status.upkeep.settled_rows, status.upkeep.parquet_rows),
        (1, 1)
    );
    engine.close(false).unwrap();
}

/// Interrupt collection after the first of two corrections. A failure
/// here must expose the committed cut and its pending retirement, while
/// the second correction is still readable from the change log.
#[test]
fn collection_between_cuts_reports_progress_and_retries_without_republication() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = options();
    options.hooks = Hooks::new(
        Arc::new(|| 1),
        fail_once("gc.unlinked", std::io::ErrorKind::Interrupted),
    );
    let store = DuckStore::open(&dir.path().join("store"), &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(true)).unwrap();
    write(&engine, "initial", vec![put("s", -1, 1.)]);
    engine.step().unwrap();
    engine.flush().unwrap();
    assert_eq!(engine.status().sealed_files, 1);
    write(&engine, "first", vec![put("s", -1, 2.)]);
    let first = engine.step().unwrap().unwrap();
    let old = engine.snapshot();
    write(&engine, "second", vec![put("s", -1, 3.)]);
    let second = engine.step().unwrap().unwrap();

    let fault = engine.flush().unwrap_err().to_string();
    assert!(fault.contains("gc.unlinked"), "{fault}");
    let status = engine.status();
    assert!(status.upkeep_fault.is_some());
    assert_eq!((status.settled, status.published), (first, second));
    assert_eq!((status.retired_files, status.change_log), (1, 1));
    assert_eq!(numbers_of(&old, "s"), [(-1, 2.)]);
    assert_eq!(numbers_of(&engine.snapshot(), "s"), [(-1, 3.)]);

    engine.flush().unwrap();
    let status = engine.status();
    assert!(status.upkeep_fault.is_none());
    assert_eq!((status.settled, status.published), (second, second));
    assert_eq!((status.retired_files, status.change_log), (0, 0));
    assert_eq!(numbers_of(&old, "s"), [(-1, 2.)]);
    assert_eq!(numbers_of(&engine.snapshot(), "s"), [(-1, 3.)]);
    drop(old);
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
