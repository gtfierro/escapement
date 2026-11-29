//! Closing: admission closes first, so every request is admitted before
//! the close or refused; a close waits for the threads up to its timeout,
//! and a later close waits on the same stop.

mod common;

use common::fixture::{Raising, activate, executors, numbers_of, put, sums, write};
use common::{Backend, settings};
use escapement_engine::{Engine, Error, Executors, RequestId, Settings};
use escapement_exec::{Attempt, Executor, Run};
use std::collections::BTreeSet;
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

/// An executor whose runs wait until the gate opens, and say when one
/// has started.
struct Gated {
    inner: Arc<dyn Executor>,
    open: Arc<(Mutex<bool>, Condvar)>,
    entered: Mutex<mpsc::Sender<()>>,
}

impl Executor for Gated {
    fn evaluate(&self, run: &Run<'_>) -> escapement_exec::Result<Attempt> {
        let _ = self.entered.lock().unwrap().send(());
        let (open, opened) = &*self.open;
        let mut open = open.lock().unwrap();
        while !*open {
            open = opened.wait(open).unwrap();
        }
        drop(open);
        self.inner.evaluate(run)
    }
}

/// The gate, its executors, and the channel that says a run has started.
struct Gate {
    open: Arc<(Mutex<bool>, Condvar)>,
    entered: mpsc::Receiver<()>,
}

impl Gate {
    fn new() -> (Self, Executors) {
        let open = Arc::new((Mutex::new(false), Condvar::new()));
        let (send, entered) = mpsc::channel();
        let gated = Gated {
            inner: executors(&Raising::default()).epochs,
            open: open.clone(),
            entered: Mutex::new(send),
        };
        (Self { open, entered }, Executors::shared(Arc::new(gated)))
    }

    fn open(&self) {
        let (open, opened) = &*self.open;
        *open.lock().unwrap() = true;
        opened.notify_all();
    }

    /// Waits until an epoch is evaluating behind the gate.
    fn entered(&self) {
        self.entered.recv_timeout(Duration::from_secs(10)).unwrap();
    }
}

/// A threaded engine whose first epoch is held behind the gate, with one
/// more write pending after it.
fn held(backend: &Backend) -> (Gate, Engine) {
    let (gate, executors) = Gate::new();
    let engine = Engine::open(backend.store(), executors, settings(false)).unwrap();
    let plan = activate(&engine, "plan", sums());
    // Nothing to evaluate yet: the plan's epoch passes the gate.
    engine
        .snapshot_after(plan, Duration::from_secs(10))
        .unwrap();
    write(&engine, "first", vec![put("src", 1, 20.0)]);
    gate.entered();
    write(&engine, "second", vec![put("src", 2, 22.0)]);
    (gate, engine)
}

const SHORT: Option<Duration> = Some(Duration::from_millis(50));

#[test]
fn a_close_that_runs_out_of_time_can_be_waited_on_again() {
    let backend = Backend::memory();
    let (gate, engine) = held(&backend);
    assert!(!engine.shutdown(true, SHORT).unwrap());
    // Closing: admission refuses, but the engine still reports.
    assert!(matches!(
        engine.write(
            RequestId::new("probe", "late"),
            vec![],
            vec![put("src", 3, 1.0)]
        ),
        Err(Error::Closed)
    ));
    assert_eq!(engine.status().pending(), 2);
    assert!(!engine.shutdown(true, Some(Duration::ZERO)).unwrap());
    gate.open();
    assert!(engine.shutdown(true, None).unwrap());
    let status = engine.status();
    assert_eq!((status.pending(), status.applied), (0, 3));
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 42.0)]);
    assert!(engine.shutdown(true, Some(Duration::ZERO)).unwrap());
}

#[test]
fn a_close_without_drain_gives_up_a_drain_after_the_epoch_being_built() {
    let backend = Backend::memory();
    let (gate, engine) = held(&backend);
    assert!(!engine.shutdown(true, SHORT).unwrap());
    assert!(!engine.shutdown(false, SHORT).unwrap());
    gate.open();
    assert!(engine.shutdown(false, None).unwrap());
    // The epoch being built published; the write after it stays pending.
    let status = engine.status();
    assert_eq!((status.published, status.pending()), (2, 1));
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.0)]);
}

#[test]
fn dropping_an_engine_after_a_close_ran_out_of_time_does_not_wait() {
    let backend = Backend::memory();
    let (gate, engine) = held(&backend);
    assert!(!engine.shutdown(false, SHORT).unwrap());
    let (dropped, done) = mpsc::channel();
    thread::spawn(move || {
        drop(engine);
        dropped.send(()).unwrap();
    });
    done.recv_timeout(Duration::from_secs(5))
        .expect("the drop returned while the epoch was held");
    gate.open();
}

#[test]
fn concurrent_requests_are_admitted_before_close_or_refused() {
    let engine = Backend::memory().engine(settings(false));
    let receipts = Mutex::new(Vec::new());
    thread::scope(|scope| {
        for sender in 0..8 {
            let (engine, receipts) = (&engine, &receipts);
            scope.spawn(move || {
                for n in 0.. {
                    let id = RequestId::new(format!("sender-{sender}"), n.to_string());
                    match engine.write(id, vec![], vec![put("src", n, 1.0)]) {
                        Ok(receipt) => receipts.lock().unwrap().push(receipt.sequence),
                        Err(Error::Closed) => return,
                        // The driver is behind: this request was not admitted.
                        Err(Error::Capacity { .. }) => thread::yield_now(),
                        Err(other) => panic!("{other}"),
                    }
                }
            });
        }
        thread::sleep(Duration::from_millis(100));
        assert!(engine.shutdown(true, None).unwrap());
    });
    // Every receipt is a request the drain applied, and nothing else was
    // accepted.
    let receipts: BTreeSet<u64> = receipts.into_inner().unwrap().into_iter().collect();
    let status = engine.status();
    assert!(!receipts.is_empty());
    assert_eq!(receipts, (1..=status.accepted).collect());
    assert_eq!(status.applied, status.accepted);
}

#[test]
fn a_manual_engine_drains_on_the_closing_thread_between_epochs() {
    let engine = Backend::memory().engine(Settings {
        epoch_requests: 1,
        ..settings(true)
    });
    for n in 0..3 {
        write(&engine, &format!("w{n}"), vec![put("src", n, 1.0)]);
    }
    assert!(!engine.shutdown(true, Some(Duration::ZERO)).unwrap());
    assert!(matches!(engine.step(), Err(Error::Closed)));
    assert!(matches!(engine.refresh_once(), Err(Error::Closed)));
    assert!(engine.shutdown(true, None).unwrap());
    let status = engine.status();
    assert_eq!((status.published, status.pending()), (3, 0));
}
