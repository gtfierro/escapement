//! A version scan at the head needs a second lease on its earlier
//! starting epoch. Race that admission against a real DuckDB floor move
//! while the current snapshot alone would allow the prune to proceed.

use super::layout10_crash::pause;
use crate::common::faulty::Faulty;
use crate::common::fixture::{put, write};
use crate::common::{decode, reference, settings, versions};
use escapement::series::Store;
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy};
use escapement::{Engine, Error, Range, StoreError, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(15);

/// Wait for the worker to reach its call site before resuming a paused
/// competitor. Returning the result through the channel keeps any lease
/// in that result alive even when the worker has already exited.
fn start<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
    let (ready, started) = mpsc::channel();
    let (send, result) = mpsc::channel();
    std::thread::spawn(move || {
        ready.send(()).unwrap();
        send.send(call()).unwrap();
    });
    started.recv_timeout(WAIT).expect("worker did not start");
    result
}

/// Pause the first operation inside the lease registry. The other
/// operation must observe either the new reader or the committed floor.
#[test]
fn version_lease_and_prune_serialize_in_both_orders() {
    for first in ["lease.admit", "prune.commit"] {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            storage: StoragePolicy {
                seal_after: Some(0),
                ..Default::default()
            },
            retention: None,
            ..Default::default()
        };
        let store = Arc::new(DuckStore::open(dir.path(), &opts).unwrap());
        let (pause, gate) = pause(first);
        // Opening also reads retention. Only arm the gate after seeding
        // and taking the snapshot that will request the historical scan.
        let armed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&armed);
        let hooks = Hooks::new(
            Arc::new(|| 0),
            Arc::new(move |phase| {
                if flag.load(Ordering::Acquire) {
                    pause(phase)?;
                }
                Ok(())
            }),
        );
        let wrapped = Faulty::with_upkeep(store.clone(), hooks);
        let engine = Arc::new(Engine::open(wrapped, reference(), settings(true)).unwrap());
        let publish = |id, number| {
            write(&engine, id, vec![put("s", 10, number)]);
            engine.step().unwrap().unwrap();
            engine.flush().unwrap();
            engine.status().evaluated
        };
        let old = publish("old", 1.);
        let target = publish("new", 2.);
        assert!(old < target);
        assert_eq!(engine.status().sealed_files, 1);

        let head = engine.snapshot();
        let read = move || head.versions(Some(&["s"]), Range::ALL, Some(old));
        let pruning = engine.clone();
        let prune = move || pruning.prune(target).unwrap();
        armed.store(true, Ordering::Release);
        let (reader, writer) = if first == "lease.admit" {
            let reader = start(read);
            gate.wait();
            (reader, start(prune))
        } else {
            let writer = start(prune);
            gate.wait();
            (start(read), writer)
        };
        gate.resume();
        let floor = writer.recv_timeout(WAIT).expect("prune stalled");
        let result = reader.recv_timeout(WAIT).expect("lease admission stalled");
        assert_eq!(store.retention().unwrap(), floor);
        if first == "lease.admit" {
            assert_eq!(floor, old);
            // The lazy iterator still needs the superseded version even
            // though the snapshot that created it has been dropped.
            let rows: Vec<_> = result.unwrap().flat_map(|b| decode(&b.unwrap())).collect();
            assert_eq!(
                rows,
                [
                    ("s".to_owned(), 10, Value::Number(1.)),
                    ("s".to_owned(), 10, Value::Number(2.)),
                ]
            );
            assert_eq!(engine.prune(target).unwrap(), target);
        } else {
            assert_eq!(floor, target);
            assert!(
                matches!(result, Err(Error::Store(StoreError::BeforeRetention {
                epoch, retention
            })) if epoch == old && retention == target)
            );
        }
        assert_eq!(
            versions(&engine.snapshot_at(target).unwrap(), Some(&["s"]), None),
            [("s".to_owned(), 10, Value::Number(2.), target, None)]
        );
        assert!(engine.shutdown(false, Some(WAIT)).unwrap());
    }
}
