//! Race a live directory with a backup, another owner and a blocked scan.
//! The source and each backup have separate temporary roots. A fresh engine
//! must recover only the data visible at that copy's pinned epoch.

#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]
mod io;

use super::{Datum, Oracle, Write, check, hand_trace, publish};
use crate::common::fixture::{numbers_of, put, write};
use crate::common::{reference, settings};
use crate::engine::layout10_crash::{crash_child, pause, run_child};
use escapement::series::{Store, StreamId, StreamKind};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy, Upkeep};
use escapement::{Engine, Interval};
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::time::Duration;

/// Event time zero separates a sealed historical span from the native one.
fn options() -> Options {
    Options {
        storage: StoragePolicy {
            partition_interval: 100_000,
            seal_after: Some(1),
            ..Default::default()
        },
        hooks: Hooks::new(Arc::new(|| 1), Arc::new(|_| Ok(()))),
        retention: None,
        ..Default::default()
    }
}

/// Refuse a nonempty rewrite without losing its correction. Changing the
/// reserve on reopen must allow exactly one swap. An empty replacement can
/// still retire its old file even with no room for another Parquet output.
#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
#[test]
fn staging_reserve_preserves_pending_corrections() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options();
    opts.storage.settlement_rows = 1;
    let store = DuckStore::open(dir.path(), &opts).unwrap();
    let mut oracle = Oracle::default();
    let batch = |x| {
        [
            Write::Put(-2, Datum::Number(x)),
            Write::Put(-1, Datum::Number(x)),
        ]
    };
    publish(&store, &mut oracle, 1, &batch(1.));
    store.settle(1).unwrap();
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-100_000, 0), false)
            .unwrap()
    );
    let original = segment(&store);
    let generation = store.physical().unwrap().generation;
    publish(&store, &mut oracle, 2, &batch(2.));
    drop(store);

    opts.staging_reserve = Some(u64::MAX);
    let store = DuckStore::open(dir.path(), &opts).unwrap();
    let error = store.maintain_once(2, true).unwrap_err();
    assert!(error.to_string().contains("staging_reserve"), "{error}");
    let status = store.physical().unwrap();
    assert_eq!((status.settled, status.generation), (1, generation));
    assert_eq!(status.upkeep.max_swap_bytes, 0);
    assert_eq!(store.backlog().0, 2);
    assert_eq!(segment(&store), original);
    assert_eq!(dir.path().join("staging").read_dir().unwrap().count(), 0);
    check(&store, &oracle, 1);
    check(&store, &oracle, 2);
    drop(store);

    opts.staging_reserve = Some(1);
    let store = DuckStore::open(dir.path(), &opts).unwrap();
    assert!(store.maintain_once(2, true).unwrap());
    let status = store.physical().unwrap();
    assert_eq!((status.settled, status.generation), (2, generation + 1));
    assert_eq!(status.upkeep.max_cut_rows, 2);
    assert_eq!(
        status.upkeep.max_swap_bytes,
        segment(&store).metadata().unwrap().len()
    );
    assert_eq!(store.backlog().0, 0);
    publish(&store, &mut oracle, 3, &[Write::Delete(-2, 0)]);
    drop(store);

    opts.staging_reserve = Some(u64::MAX);
    let store = DuckStore::open(dir.path(), &opts).unwrap();
    assert!(store.maintain_once(3, true).unwrap());
    assert_eq!(store.physical().unwrap().sealed_files, 0);
    for q in 1..=3 {
        check(&store, &oracle, q);
    }
}

/// Capture the immutable path before the concurrent operation starts.
fn segment(store: &DuckStore) -> PathBuf {
    let path: String = store
        .connection()
        .unwrap()
        .query_row("SELECT path FROM segments", [], |row| row.get(0))
        .unwrap();
    store.path().join(path)
}

/// Submit one checkpoint from the hand trace. The public API executes
/// range deletes first, so only disjoint puts may precede a delete in
/// the trace. The driver can insert evaluator epochs between
/// writes, so record the applying epoch from each durable receipt.
fn checkpoint(engine: &Engine, model: &mut Oracle, writes: &[Write], index: usize) -> u64 {
    use escapement::{RequestId, Row};
    let mut deletes = Vec::new();
    let mut rows = Vec::<Row>::new();
    for &op in writes {
        match op {
            Write::Delete(start, end) => {
                assert!(rows.iter().all(|row| !(start..end).contains(&row.time)));
                deletes.push(("s".into(), Interval::new(start, end)));
            }
            Write::Put(time, datum) => rows.push(Row {
                stream: "s".into(),
                time,
                value: Some(super::value(datum)),
            }),
        }
    }
    let receipt = engine
        .write(
            RequestId::new("automatic", index.to_string()),
            deletes,
            rows,
        )
        .unwrap();
    let wait = Duration::from_secs(15);
    let q = engine.snapshot_applied(receipt, wait).unwrap().epoch();
    engine.snapshot_after(receipt, wait).unwrap();
    let net = model.apply(q, writes);
    assert_eq!(net, [2, 2, 2, 1, 0][index]);
    let records = engine.epochs(q - 1, 1).unwrap();
    assert_eq!(records[0].note.as_ref().unwrap().report["keys"], net);
    q
}

/// Stop the automatic worker just after the first seal commits. The
/// initial file is now readable and the worker cannot cut between Q2
/// and Q3. Suspend its next settlement after cut selection to race Q4.
#[test]
fn automatic_upkeep_preserves_the_reader_and_suffix() {
    use crate::common::eventually;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut opts = options();
    opts.storage.change_log_rows = 1;
    let (seal, sealed) = pause("swap.committed");
    let (read, reader) = pause("read.paths");
    let (cut, settler) = pause("settle.cut");
    let staging = AtomicBool::new(false);
    let armed = Arc::new(AtomicBool::new(false));
    let on_read = armed.clone();
    opts.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |event| {
            if event == "stage.registered" {
                staging.store(true, Ordering::SeqCst);
            }
            if staging.load(Ordering::SeqCst) {
                seal(event)?;
                cut(event)?;
            }
            if on_read.load(Ordering::SeqCst) {
                read(event)?;
            }
            Ok(())
        }),
    );
    let store = Arc::new(DuckStore::open(dir.path(), &opts).unwrap());
    let engine = Engine::open(store.clone(), reference(), settings(false)).unwrap();
    let mut model = Oracle::default();
    let trace = hand_trace(0);
    let first = checkpoint(&engine, &mut model, &trace[0], 0);
    sealed.wait();
    let old = segment(&store);
    let mut epochs = vec![first];
    std::thread::scope(|scope| {
        armed.store(true, Ordering::SeqCst);
        let scan = scope.spawn(|| {
            store
                .stream_range(first, &[StreamId(0)], Interval::ALL, false, None, 1)
                .unwrap()
                .unwrap()
                .flat_map(|page| page.unwrap())
                .map(|row| (row.time, row.value))
                .collect::<Vec<_>>()
        });
        reader.wait();
        for index in [1, 2] {
            let epoch = checkpoint(&engine, &mut model, &trace[index], index);
            check(&store, &model, epoch);
            epochs.push(epoch);
        }
        assert_eq!(engine.status().change_log, 4);
        sealed.resume();
        settler.wait();
        let fourth = checkpoint(&engine, &mut model, &trace[3], 3);
        epochs.push(fourth);
        assert_eq!(engine.status().change_log, 5);
        settler.resume();
        assert!(
            eventually(15, || {
                let status = engine.status();
                status.settled >= fourth && status.change_log == 0 && status.retired_files == 2
            }),
            "{:?}",
            engine.status()
        );
        assert!(old.is_file());
        for &q in &epochs {
            check(&store, &model, q);
        }
        reader.resume();
        assert_eq!(
            scan.join().unwrap(),
            [
                (-1, escapement::Value::Number(90.)),
                (0, escapement::Value::Number(100.))
            ]
        );
    });
    epochs.push(checkpoint(&engine, &mut model, &trace[4], 4));
    assert!(eventually(15, || !old.exists() && engine.status().retired_files == 0));
    engine.close(true).unwrap();
    drop(store);
    opts.hooks = Hooks::default();
    let reopened = DuckStore::open(dir.path(), &opts).unwrap();
    for q in epochs {
        check(&reopened, &model, q);
    }
}

/// A second process sees the owner's advisory lock, even through an alias.
/// Use the crash watchdog to require the child to reach the final assertion.
#[test]
fn ownership_excludes_open_and_repack_in_another_process() {
    if let Some((path, done)) = crash_child() {
        let dest = path.with_file_name("occupied-copy");
        let err = DuckStore::open(&path, &options())
            .err()
            .expect("second owner");
        assert!(err.to_string().contains("cannot lock"), "{err}");
        let err = DuckStore::repack(&path, &dest, &options()).unwrap_err();
        assert!(err.to_string().contains("cannot lock"), "{err}");
        assert!(!dest.exists());
        done("refused").unwrap();
        unreachable!();
    }
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("source");
    let store = DuckStore::open(&root, &options()).unwrap();
    let mut model = Oracle::default();
    publish(&store, &mut model, 1, &hand_trace(0)[0]);
    let contend = |path: &std::path::Path| {
        run_child(
            "store::layout10::durability::ownership_excludes_open_and_repack_in_another_process",
            path,
            "refused",
        )
    };
    contend(&root);
    #[cfg(unix)]
    {
        let alias = tmp.path().join("alias");
        std::os::unix::fs::symlink(&root, &alias).unwrap();
        contend(&alias);
    }
    check(&store, &model, 1);
    publish(&store, &mut model, 2, &hand_trace(0)[1]);
    drop(store);
    let reopened = DuckStore::open(&root, &options()).unwrap();
    check(&reopened, &model, 2);
}

/// Keep the backup between selecting its transaction and opening files.
/// Publish a pending correction and a new admission together. Advancing
/// retention must not let collection unlink the file the copy still needs.
#[test]
fn backup_pins_files_and_pending_receipt_across_prune() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("source");
    let backup = tmp.path().join("backup");
    let (hook, gate) = pause("backup.pinned");
    let mut opts = options();
    opts.hooks = Hooks::new(Arc::new(|| 1), hook);
    let store = Arc::new(DuckStore::open(&root, &opts).unwrap());
    let engine = Engine::open(store.clone(), reference(), settings(true)).unwrap();
    let first = write(&engine, "seed", vec![put("s", -1, 1.), put("s", 0, 2.)]);
    let epoch = engine.step().unwrap().unwrap();
    engine.flush().unwrap();
    let old = segment(&store);
    let first_epoch = engine.epochs_of(&[first]).unwrap();
    let correction = |e: &Engine| write(e, "pending", vec![put("s", -1, 3.)]);
    let pending = correction(&engine);
    std::thread::scope(|scope| {
        let copying = scope.spawn(|| engine.backup(&backup));
        gate.wait();
        assert!(!backup.exists());
        let during = write(&engine, "during", vec![put("s", -100_001, 4.)]);
        engine.step().unwrap();
        engine.flush().unwrap();
        assert!(engine.prune(engine.status().evaluated).unwrap() > epoch);
        assert!(engine.snapshot_at(epoch).is_err());
        assert!(engine.epochs_of(&[during]).unwrap()[0].is_some());
        let status = store.physical().unwrap();
        assert_eq!((status.sealed_files, status.retired_files), (2, 1));
        assert_eq!(store.collect_retired().unwrap(), 0);
        assert!(old.exists());
        gate.resume();
        assert_eq!(copying.join().unwrap().unwrap(), epoch);
    });
    assert_eq!(store.collect_retired().unwrap(), 1);
    assert!(!old.exists());
    engine.close(false).unwrap();
    drop(store);
    std::fs::rename(&root, tmp.path().join("unavailable")).unwrap();
    let moved = tmp.path().join("relocated");
    std::fs::rename(backup, &moved).unwrap();
    let copy = Arc::new(DuckStore::open(&moved, &options()).unwrap());
    let restored = Engine::open(copy.clone(), reference(), settings(true)).unwrap();
    assert_eq!(restored.status().published, epoch);
    assert_eq!(restored.status().accepted, pending.sequence);
    assert_eq!(restored.status().pending(), 1);
    assert_eq!(restored.epochs_of(&[first]).unwrap(), first_epoch);
    assert_eq!(restored.epochs_of(&[pending]).unwrap(), [None]);
    assert_eq!(copy.retention().unwrap(), 0);
    assert_eq!(numbers_of(&restored.snapshot(), "s"), [(-1, 1.), (0, 2.)]);
    assert_eq!(correction(&restored), pending);
    restored.step().unwrap();
    assert_eq!(restored.status().pending(), 0);
    assert_eq!(numbers_of(&restored.snapshot(), "s"), [(-1, 3.), (0, 2.)]);
    restored.close(true).unwrap();
}

/// Fill the bounded channel without consuming a page. The worker owns a
/// V pin while V+1 changes only native data and V+2 replaces the old file.
/// Dropping the receiver must join that worker without another read.
#[test]
fn cancelling_a_full_channel_releases_the_old_generation() {
    let tmp = tempfile::tempdir().unwrap();
    let (full, blocked) = mpsc::channel();
    let mut opts = options();
    opts.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            if phase == "stream.full" {
                full.send(()).unwrap();
            }
            Ok(())
        }),
    );
    let root = tmp.path().join("source");
    let store = DuckStore::open(&root, &opts).unwrap();
    let mut model = Oracle::default();
    let seed = (-16_384..0)
        .map(|t| Write::Put(t, Datum::Number(t as f64)))
        .collect::<Vec<_>>();
    publish(&store, &mut model, 1, &seed);
    store.settle(1).unwrap();
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-100_000, 0), false)
            .unwrap()
    );
    let old = segment(&store);
    let v = store.physical().unwrap().generation;
    let pages = store
        .stream_range(1, &[StreamId(0)], Interval::ALL, false, None, 512)
        .unwrap()
        .unwrap();
    blocked
        .recv_timeout(Duration::from_secs(20))
        .expect("worker never filled its queue");
    for (epoch, time) in [(2, 0), (3, -1)] {
        publish(
            &store,
            &mut model,
            epoch,
            &[Write::Put(time, Datum::Number(99.))],
        );
        assert_eq!(store.settle(epoch).unwrap(), v + epoch - 1);
        assert_eq!(store.collect_retired().unwrap(), 0);
        assert!(old.is_file());
    }
    assert_eq!(store.physical().unwrap().retired_files, 1);
    let (done, joined) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        drop(pages);
        done.send(()).unwrap();
    });
    joined
        .recv_timeout(Duration::from_secs(20))
        .expect("cancel did not join worker");
    worker.join().unwrap();
    assert_eq!(store.collect_retired().unwrap(), 1);
    assert!(!old.exists());
    drop(store);
    let store = DuckStore::open(&root, &options()).unwrap();
    check(&store, &model, 1);
    check(&store, &model, 3);
}
