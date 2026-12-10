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
