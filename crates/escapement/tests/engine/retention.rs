//! Retention that follows publication: an engine opened with
//! `history_epochs` keeps that many epochs readable, prunes as each epoch
//! publishes, and never prunes past what a reader or a record holds, or
//! past the cursor `G`, whose changes the next pass reads.

use crate::common::fixture::{numbers_of, put, write};
use crate::common::{Backend, eventually, reference, settings};
use crate::support::MemoryStore;
use escapement::series::Store;
use escapement::store::Hooks;
use escapement::{Engine, Error, Range, Read, Settings};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

fn keeping(history_epochs: u64, manual: bool) -> Settings {
    Settings {
        history_epochs: Some(history_epochs),
        ..settings(manual)
    }
}

/// Writes a new value of `a` at time 10 and publishes it: each epoch ends
/// the version before, so pruning has history to delete. Returns the epoch
/// of the pass after the write's source epoch: write `n` is source epoch
/// `2n - 1`.
fn publish(engine: &Engine, n: u64) -> u64 {
    write(engine, &format!("w{n}"), vec![put("a", 10, n as f64)]);
    engine.step().unwrap().unwrap()
}

fn keeps_the_last_epochs(backend: Backend) {
    let engine = backend.engine(keeping(2, true));
    for n in 1..=5 {
        let epoch = publish(&engine, n);
        // The two kept epochs are the write's source epoch and its pass;
        // the source epoch is the cursor too.
        let retention = epoch - 1;
        assert_eq!(engine.status().retention, retention, "{}", backend.name);
        assert_eq!(engine.status().evaluated, retention);
        assert_eq!(backend.store().retention().unwrap(), retention);
        // The kept epochs read as they did; the one before is refused.
        assert_eq!(
            numbers_of(&engine.snapshot_at(retention).unwrap(), "a"),
            vec![(10, n as f64)]
        );
        assert!(matches!(
            engine.snapshot_at(retention - 1),
            Err(Error::Store(_))
        ));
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
    let read_at = publish(&engine, 2);
    let reading = engine
        .snapshot_at(read_at)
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
        assert_eq!(engine.status().retention, pinned.epoch());
    }
    assert_eq!(numbers_of(&pinned, "a"), [(10, 1.0)]);
    let held = pinned.epoch();
    drop(pinned);
    // Released between epochs: retention moves with the next publication,
    // and only as far as the open read allows.
    assert_eq!(engine.status().retention, held);
    publish(&engine, 5);
    assert_eq!(engine.status().retention, read_at);
    assert_eq!(
        reading
            .flat_map(|b| crate::common::decode(&b.unwrap()))
            .map(|(_, t, _)| t)
            .collect::<Vec<_>>(),
        [10]
    );
    // Then as far as the cursor.
    publish(&engine, 6);
    assert_eq!(engine.status().retention, engine.status().evaluated);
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
    // Four writes, each with its pass: the cursor is the last write's
    // source epoch, 7.
    let engine = backend.engine(keeping(2, true));
    assert_eq!(engine.status().retention, 7);
    assert_eq!(
        numbers_of(&engine.snapshot_at(7).unwrap(), "a"),
        [(10, 4.0)]
    );
}

#[test]
fn a_failed_prune_is_reported_and_the_next_epoch_tries_again() {
    let store = crate::common::faulty::Faulty::new(Arc::new(MemoryStore::new()));
    let engine = Engine::open(store.clone(), reference(), keeping(1, true)).unwrap();
    publish(&engine, 1);
    assert_eq!(engine.status().retention, 1);
    // The source epoch's prune and the pass's.
    store.fail("prune", 2);
    // The epochs publish; only their prunes fail, and history stays.
    assert_eq!(publish(&engine, 2), 4);
    let status = engine.status();
    assert!(status.prune_fault.unwrap().contains("prune failed"));
    assert_eq!(status.retention, 1);
    assert_eq!(store.retention().unwrap(), 1);
    assert!(status.fault.is_none() && status.evaluator_fault.is_none());
    publish(&engine, 3);
    let status = engine.status();
    assert_eq!((status.retention, status.prune_fault), (5, None));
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
        // Retention follows the epochs up to the cursor.
        let evaluated = engine
            .snapshot_after(receipt, Duration::from_secs(10))
            .unwrap()
            .evaluated()
            .unwrap();
        assert!(eventually(10, || engine.status().retention >= evaluated));
    }
    engine.close(true).unwrap();
}

const WAIT: Duration = Duration::from_secs(15);

/// An engine that keeps one epoch, and a gate that stops the next reader to
/// reach `phase`, holding its lease, until the test resumes it.
struct Gated {
    store: Arc<crate::common::faulty::Faulty>,
    engine: Arc<Engine>,
    armed: Arc<AtomicBool>,
    reached: mpsc::Receiver<()>,
    resume: mpsc::Sender<()>,
}

fn gated(phase: &'static str) -> Gated {
    let (reach, reached) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    let resumed = Mutex::new(resumed);
    let armed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&armed);
    let hooks = Hooks::new(
        Arc::new(|| 0),
        Arc::new(move |at| {
            if at == phase && flag.swap(false, Ordering::AcqRel) {
                reach.send(()).unwrap();
                resumed.lock().unwrap().recv_timeout(WAIT).unwrap();
            }
            Ok(())
        }),
    );
    let store = crate::common::faulty::Faulty::with_upkeep(Arc::new(MemoryStore::new()), hooks);
    let engine = Arc::new(Engine::open(store.clone(), reference(), keeping(1, true)).unwrap());
    Gated {
        store,
        engine,
        armed,
        reached,
        resume,
    }
}

/// A reader wakes when the cursor moves, which is before the evaluator
/// prunes. What it holds to look up its epoch must not stop that prune: with
/// no later epoch to prune again, the history would stay.
#[test]
fn a_reader_finding_its_epoch_does_not_hold_back_the_prune() {
    let gate = gated("epochs.lookup");
    let engine = &gate.engine;
    publish(engine, 1);
    // Move the cursor without its prune, as a reader that wakes early sees.
    gate.store.fail("prune", 2);
    let receipt = write(engine, "w2", vec![put("a", 10, 2.0)]);
    engine.step().unwrap().unwrap();
    let status = engine.status();
    assert_eq!((status.evaluated, status.retention), (3, 1));

    gate.armed.store(true, Ordering::Release);
    let reading = Arc::clone(engine);
    let reader = std::thread::spawn(move || reading.snapshot_after(receipt, WAIT).unwrap());
    gate.reached.recv_timeout(WAIT).unwrap();
    let retention = engine.prune(4);
    gate.resume.send(()).unwrap();
    let snapshot = reader.join().unwrap();
    assert_eq!(retention.unwrap(), 3);
    // The prune passed the old history and nothing the reader needs.
    assert_eq!(snapshot.epoch(), 4);
    assert_eq!(numbers_of(&snapshot, "a"), vec![(10, 2.0)]);
}

/// What a reader holds while it waits for its request to be applied, and
/// then looks up the epoch, must not stop the prunes of that epoch and its
/// pass.
#[test]
fn a_reader_waiting_for_its_request_does_not_hold_back_the_prune() {
    let gate = gated("epochs_of.lookup");
    let engine = &gate.engine;
    publish(engine, 1);
    let receipt = write(engine, "w2", vec![put("a", 10, 2.0)]);
    gate.armed.store(true, Ordering::Release);
    let reading = Arc::clone(engine);
    let reader = std::thread::spawn(move || reading.snapshot_applied(receipt, WAIT).unwrap());
    // Nothing shows that the reader has begun to wait. One that begins late
    // makes this test less, and never fail.
    std::thread::sleep(Duration::from_millis(200));
    engine.step().unwrap().unwrap();
    gate.reached.recv_timeout(WAIT).unwrap();
    let retention = engine.status().retention;
    gate.resume.send(()).unwrap();
    let snapshot = reader.join().unwrap();
    assert_eq!(retention, 3);
    assert_eq!(snapshot.epoch(), 3);
    assert_eq!(numbers_of(&snapshot, "a"), vec![(10, 2.0)]);
}
