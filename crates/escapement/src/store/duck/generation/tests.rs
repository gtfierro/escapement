//! The generation gate must span both the manifest read and registration.
//! Observe the lock directly so a descheduled writer cannot pass the test.

use super::super::directory::Directory;
use crate::geometry::Interval;
use crate::series::StreamKind;
use crate::store::{Hooks, Options, StoragePolicy};
use std::sync::{Arc, Mutex, TryLockError, mpsc};
use std::time::{Duration, Instant};

/// Stop a reader immediately after it sees V. Let maintenance prepare V+1
/// and queue at the write gate. As soon as the reader registers, the swap
/// must finish without waiting for it to finish using its old transaction.
#[test]
fn swap_waits_for_registration_then_collection_waits_for_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let options = Options {
        hooks: Hooks::new(Arc::new(|| 1), Arc::new(|_| Ok(()))),
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(1),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut store = Directory::open(&tmp.path().join("store"), &options).unwrap();
    store
        .db
        .execute_batch(
            "INSERT INTO streams VALUES(0,'s','source',1,NULL);
         UPDATE stream_state SET next_id=1;
         INSERT INTO change_log VALUES(0,-1,10,NULL,1);
         UPDATE store_state SET published=1;",
        )
        .unwrap();
    store.settle(1).unwrap();
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-10, 0), false)
            .unwrap()
    );
    store
        .db
        .execute_batch(
            "INSERT INTO change_log VALUES(0,-1,20,NULL,2);
         UPDATE store_state SET published=2;",
        )
        .unwrap();
    let reader = store.db.try_clone().unwrap();
    let generations = store.generations.clone();
    let state = generations.clone();
    let (begin, start) = mpsc::channel();
    let (staged, prepared) = mpsc::channel();
    let prepared = Mutex::new(prepared);
    store.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            if phase == "stage.dir_synced" {
                staged.send(()).unwrap();
            }
            Ok(())
        }),
    );
    let (complete, finish) = mpsc::channel();
    let wait = Duration::from_secs(20);
    let hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            assert_eq!(phase, "read.snapshot");
            assert!(state.0.readers.lock().unwrap().is_empty());
            assert!(matches!(
                state.0.gate.lock.try_write(),
                Err(TryLockError::WouldBlock)
            ));
            begin.send(()).unwrap();
            prepared
                .lock()
                .unwrap()
                .recv_timeout(wait)
                .expect("swap never staged");
            let deadline = Instant::now() + wait;
            // Only the swap takes the turnstile while waiting for access.
            // A shared acquisition during preparation holds it momentarily,
            // so wait until the writer has finished staging first.
            while state.0.gate.turnstile.try_lock().is_ok() {
                assert!(Instant::now() < deadline, "swap never reached the gate");
                std::thread::yield_now();
            }
            Ok(())
        }),
    );
    let writer = std::thread::spawn(move || {
        start.recv_timeout(wait).unwrap();
        let (version, changed) = store.settle(2).unwrap();
        assert_eq!(changed, 1);
        complete.send(version).unwrap();
        store
    });
    let held = generations.snapshot(&reader, &hooks).unwrap();
    let next = finish
        .recv_timeout(wait)
        .expect("swap blocked after registration");
    assert_eq!(next, held.generation() + 1);
    let store = writer.join().unwrap();
    let path: String = held
        .query_row("SELECT path FROM segments", [], |r| r.get(0))
        .unwrap();
    let old = store.root.join(path);
    let collect = || {
        generations
            .collect(&store.db, &store.root, &store.hooks)
            .unwrap()
    };
    assert_eq!(collect(), 0);
    assert!(old.is_file());
    drop(held);
    assert_eq!(collect(), 1);
    assert!(!old.exists());
}
