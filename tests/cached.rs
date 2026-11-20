#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{
    path::Path,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use support::*;

const WAIT: Duration = Duration::from_secs(10);

fn plan(version: &str, every_ms: u64) -> Plan {
    let model = Operator {
        id: "model".into(),
        version: version.into(),
        inputs: vec![Input::new(A, "value")],
        outputs: [("out".into(), R.into())].into(),
        window: Window::Pointwise,
        function: if version == "1" {
            Function::Sum { port: "out".into() }
        } else {
            Function::Count { port: "out".into() }
        },
        parameters: Default::default(),
        as_of: Default::default(),
        cached: Some(Cached { every_ms }),
    };
    let consumer = Operator {
        id: "consumer".into(),
        version: "1".into(),
        inputs: vec![Input::new(R, "value"), Input::new(B, "value")],
        outputs: [("out".into(), TOTAL.into())].into(),
        function: Function::Sum { port: "out".into() },
        cached: None,
        ..model.clone()
    };
    Plan {
        id: version.into(),
        operators: vec![model, consumer],
    }
}

fn activate(engine: &Engine, version: &str, every_ms: u64) -> Receipt {
    engine
        .submit(
            "admin",
            version,
            Request::Activate {
                plan: plan(version, every_ms),
            },
        )
        .unwrap()
}

fn open(path: &Path) -> Engine {
    Engine::open(path, Limits::default(), Arc::new(NativeExecutor)).unwrap()
}

struct Gate {
    entered: mpsc::Sender<u64>,
    resume: Mutex<mpsc::Receiver<()>>,
    first: AtomicBool,
}

impl Executor for Gate {
    fn evaluate(&self, operator: &Operator, input: &GroupInput) -> Result<Output> {
        if operator.cached.is_some() && !self.first.swap(true, Ordering::SeqCst) {
            self.entered.send(input.epoch).unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(WAIT)
                .map_err(|error| Error::Execution(error.to_string()))?;
        }
        NativeExecutor.evaluate(operator, input)
    }
}

#[test]
fn live_writes_advance_during_refresh_and_downstream_publishes_with_it() {
    let directory = tempfile::tempdir().unwrap();
    let (entered, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let engine = Arc::new(
        Engine::open(
            directory.path().join("cache.duckdb"),
            Limits::default(),
            Arc::new(Gate {
                entered,
                resume: Mutex::new(resume),
                first: AtomicBool::new(false),
            }),
        )
        .unwrap(),
    );
    ingest(&engine, "seed", vec![put(A, 0, 10.0), put(B, 0, 5.0)]);
    let activation = activate(&engine, "1", 60_000);
    let processor = Processor::start(engine.clone(), Duration::from_millis(5)).unwrap();
    let activation_snapshot = processor.read_after(activation, WAIT).unwrap();
    let pinned_epoch = waiting.recv_timeout(WAIT).unwrap();
    assert_eq!(pinned_epoch, activation_snapshot.epoch);
    assert_eq!(
        processor.status().unwrap().refresh.unwrap().input_epoch,
        pinned_epoch
    );
    let live = ingest(&engine, "live", vec![put(A, 0, 50.0), put(B, 0, 7.0)]);
    let before = processor.read_after(live, WAIT).unwrap();
    assert!(before.cached["model"].published.is_none());
    assert_eq!(value(&before, R), None);
    assert_eq!(value(&before, TOTAL), Some(7.0));
    release.send(()).unwrap();
    let started = Instant::now();
    let after = loop {
        let snapshot = engine.snapshot().unwrap();
        if snapshot.cached["model"].published.is_some() {
            break snapshot;
        }
        assert!(
            started.elapsed() < WAIT,
            "refresh failed: {:?}",
            processor.status().unwrap().refresh_error
        );
        thread::sleep(Duration::from_millis(5));
    };
    assert!(before.cached["model"].published.is_none());
    let published = after.cached["model"].published.as_ref().unwrap();
    assert_eq!(published.input_epoch, pinned_epoch);
    assert_eq!(published.epoch, after.epoch);
    assert_eq!(value(&after, A), Some(50.0));
    assert_eq!(value(&after, R), Some(10.0));
    assert_eq!(value(&after, TOTAL), Some(17.0));
    assert_eq!(
        after.get(&Key::new(R, BASE)).unwrap().unwrap().revision,
        after.epoch
    );
    assert_eq!(
        after.get(&Key::new(TOTAL, BASE)).unwrap().unwrap().revision,
        after.epoch
    );
    let explanation = engine.explain(&Key::new(R, BASE), None).unwrap().unwrap();
    assert_eq!(
        explanation.derivation.unwrap().rows[0].reading.data,
        Value::new(10.0)
    );
    processor.stop(true).unwrap();
    let timing = processor.status().unwrap().refresh_timing.unwrap();
    assert_eq!(timing.run.input_epoch, pinned_epoch);
    assert!(timing.started_ns <= timing.ready_ns.unwrap());
    assert!(timing.ready_ns.unwrap() <= timing.admitted_ns.unwrap());
    assert_eq!(
        engine.epochs_of(&[timing.sequence.unwrap()]).unwrap(),
        [Some(after.epoch)]
    );
}

#[test]
fn redefinition_supersedes_a_queued_run_and_retains_the_previous_publication() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cache.duckdb");
    let engine = open(&path);
    ingest(&engine, "seed", vec![put(A, 0, 10.0)]);
    activate(&engine, "1", 1);
    engine.step().unwrap();
    assert!(engine.refresh_once().unwrap().is_some());
    assert!(engine.refresh_once().unwrap().is_none());
    engine.step().unwrap();
    let original = engine.snapshot().unwrap();
    ingest(&engine, "change", vec![put(A, 0, 20.0)]);
    engine.step().unwrap();
    let superseded = engine.refresh_once().unwrap().unwrap();
    let newer = activate(&engine, "2", 1);
    assert!(newer.sequence > superseded.sequence);
    engine.step().unwrap();
    let during = engine.snapshot().unwrap();
    let cached = &during.cached["model"];
    assert_eq!(cached.generation, during.epoch);
    assert_eq!(cached.published, original.cached["model"].published);
    assert_eq!(value(&during, R), Some(10.0));
    assert_eq!(value(&during, TOTAL), Some(10.0));
    assert!(engine.refresh_once().unwrap().is_some());
    engine.step().unwrap();
    let final_snapshot = engine.snapshot().unwrap();
    let published = final_snapshot.cached["model"].published.as_ref().unwrap();
    assert_eq!(published.generation, cached.generation);
    assert_eq!(published.input_epoch, during.epoch);
    assert_eq!(value(&final_snapshot, R), Some(1.0));
    assert_eq!(value(&final_snapshot, TOTAL), Some(1.0));
    ingest(&engine, "unrelated", vec![put(B, 0, 5.0)]);
    engine.step().unwrap();
    assert!(engine.refresh_once().unwrap().is_none());
    engine.seal().unwrap();
    drop(engine);
    let reopened = open(&path);
    assert_eq!(reopened.snapshot().unwrap().cached, final_snapshot.cached);
    assert_eq!(value(&reopened.snapshot().unwrap(), TOTAL), Some(6.0));
}

#[test]
fn refresh_crash_worker() {
    let Ok(path) = std::env::var("ESCAPEMENT_TEST_REFRESH_DB") else {
        return;
    };
    let engine = open(Path::new(&path));
    if std::env::var("ESCAPEMENT_TEST_REFRESH_PHASE").unwrap() == "before" {
        engine.step_at_commit(|| std::process::exit(73)).unwrap();
    } else {
        engine.step().unwrap();
        std::process::exit(74);
    }
}

#[test]
fn refresh_publication_is_recovered_once_on_either_side_of_commit() {
    for (phase, code, committed) in [("before", 73, false), ("after", 74, true)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cache.duckdb");
        let refreshes = directory.path().join("cache.duckdb.blocks/refresh");
        let engine = open(&path);
        ingest(&engine, "seed", vec![put(A, 0, 10.0)]);
        activate(&engine, "1", 1);
        engine.step().unwrap();
        let receipt = engine.refresh_once().unwrap().unwrap();
        assert_eq!(std::fs::read_dir(&refreshes).unwrap().count(), 1);
        drop(engine);
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "refresh_crash_worker"])
            .env("ESCAPEMENT_TEST_REFRESH_DB", &path)
            .env("ESCAPEMENT_TEST_REFRESH_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(code), "{child:?}");
        let engine = open(&path);
        let recovered = engine.snapshot().unwrap();
        assert_eq!(recovered.cached["model"].published.is_some(), committed);
        assert_eq!(
            std::fs::read_dir(&refreshes).unwrap().count(),
            usize::from(!committed)
        );
        if !committed {
            assert_eq!(engine.status().unwrap().pending_requests, 1);
            assert!(engine.refresh_once().unwrap().is_none());
            assert_eq!(engine.step().unwrap().unwrap().applied, receipt.sequence);
        }
        assert!(engine.step().unwrap().is_none());
        assert!(engine.refresh_once().unwrap().is_none());
        assert_eq!(engine.epochs_of(&[receipt.sequence]).unwrap(), [Some(2)]);
        assert_eq!(engine.changes(0, 0, usize::MAX).unwrap().len(), 3);
        assert_eq!(value(&engine.snapshot().unwrap(), TOTAL), Some(10.0));
    }
}

#[test]
fn a_completed_manifest_survives_an_interrupted_admission() {
    struct RecoveryOnly;
    impl Executor for RecoveryOnly {
        fn evaluate(&self, operator: &Operator, input: &GroupInput) -> Result<Output> {
            assert!(
                operator.cached.is_none(),
                "the complete refresh should be reused"
            );
            NativeExecutor.evaluate(operator, input)
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cache.duckdb");
    let engine = open(&path);
    ingest(&engine, "seed", vec![put(A, 0, 10.0)]);
    activate(&engine, "1", 1);
    engine.step().unwrap();
    engine.fail_next_admission().unwrap();
    assert!(engine.refresh_once().is_err());
    assert_eq!(engine.status().unwrap().pending_requests, 0);
    drop(engine);
    let engine = Engine::open(&path, Limits::default(), Arc::new(RecoveryOnly)).unwrap();
    let receipt = engine.refresh_once().unwrap().unwrap();
    assert_eq!(engine.step().unwrap().unwrap().applied, receipt.sequence);
    assert_eq!(value(&engine.snapshot().unwrap(), TOTAL), Some(10.0));
}

#[test]
fn a_failing_consumer_keeps_the_refresh_epoch_pending() {
    struct FailingConsumer(AtomicBool);
    impl Executor for FailingConsumer {
        fn evaluate(&self, operator: &Operator, input: &GroupInput) -> Result<Output> {
            if operator.id == "consumer" && self.0.load(Ordering::SeqCst) {
                return Err(Error::Execution("consumer unavailable".into()));
            }
            NativeExecutor.evaluate(operator, input)
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let executor = Arc::new(FailingConsumer(AtomicBool::new(true)));
    let engine = Engine::open(
        directory.path().join("cache.duckdb"),
        Limits::default(),
        executor.clone(),
    )
    .unwrap();
    ingest(&engine, "seed", vec![put(A, 0, 10.0)]);
    activate(&engine, "1", 1);
    engine.step().unwrap();
    let receipt = engine.refresh_once().unwrap().unwrap();
    assert!(engine.step().is_err());
    let snapshot = engine.snapshot().unwrap();
    assert!(snapshot.cached["model"].published.is_none());
    assert_eq!(value(&snapshot, R), None);
    assert_eq!(value(&snapshot, TOTAL), None);
    assert_eq!(engine.status().unwrap().pending_requests, 1);
    executor.0.store(false, Ordering::SeqCst);
    assert_eq!(engine.step().unwrap().unwrap().applied, receipt.sequence);
    let snapshot = engine.snapshot().unwrap();
    assert_eq!(value(&snapshot, R), Some(10.0));
    assert_eq!(value(&snapshot, TOTAL), Some(10.0));
}
