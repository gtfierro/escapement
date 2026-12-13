//! `Engine::backup` on DuckDB: the copy is one published epoch, whole,
//! taken while the driver keeps publishing, and an engine opened on it
//! resumes at that epoch.
//!
//! - **The epoch is fixed when the copy starts.** An epoch published after
//!   the copy's transaction has read `store_state` is not in the copy, nor
//!   is a request appended then (`DuckStore::backup_with` publishes one at
//!   exactly that point).
//! - **A backup under load is one epoch.** With a writer and the driver
//!   running, the copy's tables equal the store's as of the epoch the
//!   backup returns.
//! - **The copy resumes.** An engine opened on it publishes the next epoch
//!   from the requests that were pending.
//! - **Refusals.** An existing file, or a WAL beside the path, is refused,
//!   as is any store but DuckDB; a failed copy leaves no file.

use crate::common::fixture::{Raising, activate, executors, put, sums, write};
use crate::common::{Backend, eventually, everything, settings};
use crate::support::MemoryStore;
use escapement::geometry::Interval;
use escapement::series::{Epoch, Store};
use escapement::store::{DuckStore, Options};
use escapement::{Engine, Error, StoreError, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// The DuckDB WAL beside `path`.
fn wal(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".wal");
    PathBuf::from(name)
}

/// `copy` is `original` as of epoch `epoch`: the same published epoch,
/// versions, plan, records, epoch records and last request applied.
fn same_at(original: &dyn Store, copy: &dyn Store, epoch: Epoch) {
    assert_eq!(copy.published().unwrap(), epoch, "the copy's epoch");
    assert_eq!(copy.retention().unwrap(), original.retention().unwrap());
    assert_eq!(copy.applied().unwrap(), original.applied_at(epoch).unwrap());
    // Versions as of `epoch`: a version the original ended later is still
    // current in the copy, and reads with no `until` in both.
    assert_eq!(
        copy.versions(epoch, None, Interval::ALL, None).unwrap(),
        original.versions(epoch, None, Interval::ALL, None).unwrap(),
        "the versions as of epoch {epoch}"
    );
    assert_eq!(everything(copy, epoch), everything(original, epoch));
    assert_eq!(copy.plan(epoch).unwrap(), original.plan(epoch).unwrap());
    assert_eq!(
        copy.maintenance(epoch).unwrap(),
        original.maintenance(epoch).unwrap()
    );
    let records = original.epochs(0, usize::MAX).unwrap();
    let through: Vec<_> = records.into_iter().filter(|r| r.epoch <= epoch).collect();
    assert_eq!(copy.epochs(0, usize::MAX).unwrap(), through);
}

#[test]
fn a_backup_keeps_the_epoch_it_started_at_while_another_publishes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.duckdb");
    let copy_path = dir.path().join("copy.duckdb");
    let duck = Arc::new(DuckStore::open(&path, &Options::default()).unwrap());
    let engine =
        Engine::open(duck.clone(), executors(&Raising::default()), settings(true)).unwrap();
    write(
        &engine,
        "seed",
        vec![put("src", 1, 20.0), put("src", 3, 30.0)],
    );
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    write(&engine, "correct", vec![put("src", 3, 25.0)]);
    engine.step().unwrap();
    let started = engine.status().published;
    let pending = write(&engine, "pending", vec![put("src", 12, 7.0)]);

    // Once the copy's epoch is fixed, publish another epoch, with a request
    // appended after the copy started.
    let epoch = duck
        .backup_with(&copy_path, &mut || {
            write(&engine, "during", vec![put("src", 2, 99.0)]);
            // A source epoch and the pass over it.
            assert_eq!(engine.step().unwrap(), Some(started + 2));
            Ok(())
        })
        .unwrap();
    assert_eq!(epoch, started);
    assert_eq!(engine.status().published, started + 2);
    assert!(!wal(&copy_path).exists(), "the copy needs no WAL");

    let copy = Arc::new(DuckStore::open(&copy_path, &Options::default()).unwrap());
    same_at(&*duck, &*copy, epoch);
    // The request pending when the copy started is pending in it; the one
    // appended after is not there at all.
    let held: Vec<_> = copy.pending(0, 10).unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].0, pending.sequence);
    assert_eq!(copy.accepted().unwrap(), pending.sequence);

    // An engine on the copy resumes at its epoch and applies what was
    // pending.
    let resumed =
        Engine::open(copy.clone(), executors(&Raising::default()), settings(true)).unwrap();
    assert_eq!(resumed.status().published, epoch);
    // The pending request's source epoch, and the pass over it.
    assert_eq!(resumed.step().unwrap(), Some(epoch + 2));
    let src = everything(&*copy, epoch + 1)["src"].clone();
    assert_eq!(
        src.into_iter().collect::<Vec<_>>(),
        vec![
            (1, Value::Number(20.0)),
            (3, Value::Number(25.0)),
            (12, Value::Number(7.0))
        ]
    );
    resumed.close(true).unwrap();
    engine.close(true).unwrap();
}

#[test]
fn a_backup_taken_while_the_driver_publishes_is_one_epoch() {
    let backend = Backend::duckdb();
    let store = backend.store();
    let engine = Arc::new(backend.engine(settings(false)));
    activate(&engine, "plan", sums());
    // Enough rows that the copy takes a while next to a small epoch.
    for k in 0..40 {
        let rows = (0..2_000)
            .map(|t| put(&format!("s{}", t % 8), k * 2_000 + t, t as f64))
            .chain([put("src", k, k as f64)])
            .collect();
        write(&engine, &format!("bulk-{k}"), rows);
    }
    let last = write(&engine, "bulk-end", vec![put("src", 100, 1.0)]);
    engine
        .snapshot_after(last, std::time::Duration::from_secs(60))
        .unwrap();

    // A writer that keeps the driver publishing small epochs, rewriting
    // keys so that `history` grows while the copy runs.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (engine, stop) = (engine.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut n = 0i64;
            while !stop.load(Ordering::Relaxed) {
                write(
                    &engine,
                    &format!("live-{n}"),
                    vec![put("src", n % 50, n as f64), put("s0", n % 7, -(n as f64))],
                );
                n += 1;
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        })
    };
    assert!(eventually(30, || engine.status().published > 50));

    let dir = tempfile::tempdir().unwrap();
    // Each attempt is checked; the test asks for at least one that epochs
    // were published during, which on any machine is nearly every one.
    let mut overlapped = 0;
    let mut taken = Vec::new();
    for attempt in 0..5 {
        let path = dir.path().join(format!("copy-{attempt}.duckdb"));
        let before = engine.status().published;
        let epoch = engine.backup(&path).unwrap();
        let after = engine.status().published;
        assert!(
            before <= epoch && epoch <= after,
            "{before} <= {epoch} <= {after}"
        );
        if after > before {
            overlapped += 1;
        }
        taken.push((path, epoch));
        if overlapped >= 2 {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    assert!(overlapped > 0, "no backup overlapped a publication");

    for (path, epoch) in &taken {
        let copy = DuckStore::open(path, &Options::default()).unwrap();
        same_at(&*store, &copy, *epoch);
    }
    match Arc::try_unwrap(engine) {
        Ok(engine) => engine.close(true).unwrap(),
        Err(_) => panic!("the writer still holds the engine"),
    }

    // The last copy opens with an engine, at its epoch, and publishes on.
    let (path, epoch) = taken.pop().unwrap();
    let copy: Arc<dyn Store> = Arc::new(DuckStore::open(&path, &Options::default()).unwrap());
    let resumed = Engine::open(copy, executors(&Raising::default()), settings(true)).unwrap();
    assert_eq!(resumed.status().published, epoch);
    write(&resumed, "after-restore", vec![put("src", 1_000, 1.0)]);
    assert!(resumed.step().unwrap().is_some_and(|e| e > epoch));
    resumed.close(true).unwrap();
}

#[test]
fn a_backup_refuses_a_path_that_exists_and_leaves_nothing_when_it_fails() {
    let backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    write(&engine, "seed", vec![put("src", 1, 1.0)]);
    engine.step().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let refused = |e: Error| matches!(e, Error::Store(StoreError::Invalid(_)));

    let taken = dir.path().join("taken.duckdb");
    std::fs::write(&taken, b"keep me").unwrap();
    assert!(refused(engine.backup(&taken).unwrap_err()));
    assert_eq!(std::fs::read(&taken).unwrap(), b"keep me");

    // A WAL left beside the path would be replayed into the copy.
    let orphan = dir.path().join("orphan.duckdb");
    std::fs::write(wal(&orphan), b"").unwrap();
    assert!(refused(engine.backup(&orphan).unwrap_err()));
    assert!(!orphan.exists());

    // A copy that fails part way removes what it wrote.
    let duck = DuckStore::open(&dir.path().join("other.duckdb"), &Options::default()).unwrap();
    let failed = dir.path().join("failed.duckdb");
    let err = duck
        .backup_with(&failed, &mut || {
            Err(StoreError::backend("stopped on purpose"))
        })
        .unwrap_err();
    assert!(err.to_string().contains("stopped on purpose"));
    assert!(!failed.exists() && !wal(&failed).exists());
    // And the store can still back up afterwards.
    assert_eq!(duck.backup(&failed).unwrap(), 0);
    engine.close(true).unwrap();
}

#[test]
fn a_store_without_a_file_refuses_a_backup() {
    let engine = Engine::open(
        Arc::new(MemoryStore::new()),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("copy.duckdb");
    assert!(matches!(
        engine.backup(&path).unwrap_err(),
        Error::Store(StoreError::Invalid(_))
    ));
    assert!(!path.exists());
}

/// Offline compaction must preserve native spans, immutable files,
/// history, unmerged changes and yet-to-be-applied requests together.
#[test]
fn repack_preserves_the_queue_and_reopens_without_the_source() {
    let parent = tempfile::tempdir().unwrap();
    let source = parent.path().join("source");
    let target = parent.path().join("it's compact");
    let mut options = Options::default();
    options.storage.partition_interval = 10;
    options.storage.seal_after = None;
    let mut online = options.clone();
    online.storage.seal_after = Some(0);
    let store = Arc::new(DuckStore::open(&source, &online).unwrap());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    write(&engine, "start", vec![put("src", 1, 12.)]);
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    engine.flush().unwrap();
    let old = engine.snapshot().epoch();
    engine.close(false).unwrap();
    assert!(DuckStore::repack(&source, &target, &Options::default()).is_err());
    assert!(!target.exists());
    drop(store);
    let store = Arc::new(DuckStore::open(&source, &options).unwrap());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    write(
        &engine,
        "correction",
        vec![put("src", 1, 13.), put("src", 11, 55.)],
    );
    engine.step().unwrap();
    engine.flush().unwrap();
    write(&engine, "suffix", vec![put("src", 12, 3.)]);
    engine.step().unwrap();
    let queued = write(&engine, "pending", vec![put("src", 21, 7.)]);
    let epoch = engine.status().published;
    engine.close(false).unwrap();
    drop(store);
    let report = DuckStore::repack(&source, &target, &Options::default()).unwrap();
    assert_eq!(report.epoch, epoch);
    assert!(report.before.segment_bytes > 0);
    assert_eq!(report.before.segment_bytes, report.after.segment_bytes);
    assert_eq!(
        report.after.catalog_bytes,
        target.join("catalog.duckdb").metadata().unwrap().len()
    );
    assert!(report.after.on_disk_bytes > 0 && report.after.used_bytes > 0);
    assert!(DuckStore::repack(&source, &target, &options).is_err());
    let original = DuckStore::open(&source, &options).unwrap();
    let copy = Arc::new(DuckStore::open(&target, &options).unwrap());
    same_at(&original, &*copy, epoch);
    assert_eq!(everything(&original, old), everything(&*copy, old));
    assert_eq!(
        original.streams().unwrap().list(),
        copy.streams().unwrap().list()
    );
    assert_eq!(original.evaluated().unwrap(), copy.evaluated().unwrap());
    assert_eq!(copy.pending(0, 10).unwrap()[0].0, queued.sequence);
    drop(original);
    drop(copy);
    std::fs::rename(&source, parent.path().join("unavailable")).unwrap();
    let copy = Arc::new(DuckStore::open(&target, &options).unwrap());
    let resumed =
        Engine::open(copy.clone(), executors(&Raising::default()), settings(true)).unwrap();
    resumed.step().unwrap();
    assert_eq!(copy.applied().unwrap(), queued.sequence);
    assert_eq!(
        everything(&*copy, copy.published().unwrap())["out"][&20],
        Value::Number(7.)
    );
    resumed.close(false).unwrap();
}

#[test]
fn repack_refuses_missing_nested_and_unverified_destinations() {
    use super::layout10_crash::fail_once;
    use escapement::store::Hooks;
    let parent = tempfile::tempdir().unwrap();
    let source = parent.path().join("missing");
    let target = parent.path().join("target");
    let mut options = Options::default();
    assert!(DuckStore::repack(&source, &target, &options).is_err());
    assert!(!source.exists());
    std::fs::create_dir(&source).unwrap();
    assert!(DuckStore::repack(&source, &target, &options).is_err());
    assert_eq!(source.read_dir().unwrap().count(), 0);
    drop(DuckStore::open(&source, &options).unwrap());
    assert!(DuckStore::repack(&source, &source.join("nested"), &options).is_err());
    for phase in ["backup.copied", "repack.verified", "backup.before_publish"] {
        options.hooks = Hooks::new(
            Arc::new(|| 1),
            fail_once(phase, std::io::ErrorKind::StorageFull),
        );
        let result = DuckStore::repack(&source, &target, &options);
        assert!(result.unwrap_err().to_string().contains(phase));
        assert!(!target.exists());
        assert_eq!(
            DuckStore::open(&source, &options)
                .unwrap()
                .published()
                .unwrap(),
            0
        );
    }
}

/// A valid epoch and intact Parquet files cannot prove that every durable
/// row made it across. Change a non-key payload after the writer detached.
#[test]
fn repack_rejects_a_copy_with_a_changed_request() {
    use escapement::store::Hooks;
    let parent = tempfile::tempdir().unwrap();
    let source = parent.path().join("original");
    let destination = parent.path().join("copy");
    let store = Arc::new(DuckStore::open(&source, &Options::default()).unwrap());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    let receipt = write(&engine, "pending", vec![put("src", 1, 2.)]);
    engine.close(false).unwrap();
    drop(store);
    let root = parent.path().to_owned();
    let hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            if phase == "backup.copied" {
                let stage = root
                    .read_dir()?
                    .map(|e| e.unwrap().path())
                    .find(|p| {
                        p.file_name()
                            .unwrap()
                            .to_string_lossy()
                            .starts_with(".escapement-copy-")
                    })
                    .expect("private backup directory");
                let db = duckdb::Connection::open(stage.join("catalog.duckdb")).unwrap();
                assert_eq!(
                    db.execute("UPDATE log SET request_id='different'", [])
                        .unwrap(),
                    1
                );
            }
            Ok(())
        }),
    );
    let options = Options {
        hooks,
        ..Options::default()
    };
    let err = DuckStore::repack(&source, &destination, &options).unwrap_err();
    assert!(
        err.to_string().contains("verification failed for log"),
        "{err}"
    );
    assert!(!destination.exists());
    let original = DuckStore::open(&source, &Options::default()).unwrap();
    assert_eq!(original.pending(0, 10).unwrap()[0].0, receipt.sequence);
}
