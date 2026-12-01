//! Asynchronous refresh through the public engine.

use crate::common::faulty::Faulty;
use crate::common::fixture::{
    Builder, Raising, activate, crash_duck, executors, numbers_of, put, write,
};
use crate::common::{Backend, eventually, settings};
use escapement::exec::{Attempt, Executor, Run};
use escapement::geometry::Window;
use escapement::plan::{InstanceId, Plan, RoleSpec};
use escapement::series::RecordError;
use escapement::store::{DuckStore, Options};
use escapement::{Engine, Reason, Snapshot};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);

fn graph(function: &str) -> Plan {
    let role = [("x", RoleSpec::span(0, 0))];
    Builder::new()
        .template("async", function, Window::instant(), &role, &["p"])
        .asynchronous("async")
        .instance("async", "model", &[("p", "model")], &[("x", "a")])
        .template("sync", "sum", Window::instant(), &role, &["p"])
        .instance(
            "sync",
            "consumer",
            &[("p", "out")],
            &[("x", "model"), ("x", "b")],
        )
        .build()
}

fn install(engine: &Engine) {
    write(engine, "seed", vec![put("a", 0, 10.0)]);
    activate(engine, "plan", graph("sum"));
    engine.step().unwrap();
}

fn open(backend: &Backend, raising: &Raising) -> Engine {
    Engine::open(backend.store(), executors(raising), settings(true)).unwrap()
}

fn why(snapshot: &Snapshot) -> Option<Reason> {
    snapshot.describe(Some(&["model"])).unwrap()[0]
        .behind
        .as_ref()
        .map(|b| b.reason.clone())
}

struct Gate {
    inner: Arc<dyn Executor>,
    first: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
}

impl Executor for Gate {
    fn evaluate(&self, run: &Run<'_>) -> escapement::exec::Result<Attempt> {
        if let Some((entered, resume)) = self.first.lock().unwrap().take() {
            entered.send(()).unwrap();
            resume.recv_timeout(WAIT).expect("release the refresh");
        }
        self.inner.evaluate(run)
    }
}

#[test]
fn live_writes_advance_during_refresh_and_downstream_publishes_with_it() {
    let backend = Backend::duckdb();
    let (entered, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut executors = executors(&Raising::default());
    executors.refresh = Arc::new(Gate {
        inner: executors.refresh,
        first: Mutex::new(Some((entered, resume))),
    });
    let mut settings = settings(false);
    settings.refresh_interval = Duration::from_secs(60);
    let engine = Engine::open(backend.store(), executors, settings).unwrap();
    write(&engine, "seed", vec![put("a", 0, 10.0), put("b", 0, 5.0)]);
    let activation = activate(&engine, "plan", graph("sum"));
    let pinned = engine.snapshot_after(activation, WAIT).unwrap();
    waiting.recv_timeout(WAIT).unwrap();
    assert_eq!(
        engine.status().refreshing,
        Some((InstanceId::new("async", "model"), pinned.epoch()))
    );
    let live = write(&engine, "live", vec![put("a", 0, 50.0), put("b", 0, 7.0)]);
    let before = engine.snapshot_after(live, WAIT).unwrap();
    assert_eq!(why(&before), Some(Reason::Refreshing));
    assert!(numbers_of(&before, "model").is_empty());
    assert_eq!(numbers_of(&before, "out"), vec![(0, 7.0)]);
    release.send(()).unwrap();
    assert!(eventually(10, || engine.status().published > before.epoch()));
    let after = engine.snapshot();
    assert_eq!(numbers_of(&after, "a"), vec![(0, 50.0)]);
    assert_eq!(numbers_of(&after, "model"), vec![(0, 10.0)]);
    assert_eq!(numbers_of(&after, "out"), vec![(0, 17.0)]);
    assert_eq!(
        after.describe(Some(&["model"])).unwrap()[0]
            .behind
            .as_ref()
            .unwrap()
            .reflects,
        pinned.epoch()
    );
    assert!(numbers_of(&before, "model").is_empty());
    engine.close(true).unwrap();
}

#[test]
fn an_output_rename_during_a_refresh_keeps_the_refresher_running() {
    let backend = Backend::duckdb();
    let (entered, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let mut executors = executors(&Raising::default());
    executors.refresh = Arc::new(Gate {
        inner: executors.refresh,
        first: Mutex::new(Some((entered, resume))),
    });
    let engine = Engine::open(backend.store(), executors, settings(true)).unwrap();
    install(&engine);

    let mut renamed = graph("sum");
    let instance = InstanceId::new("async", "model");
    renamed
        .instances
        .get_mut(&instance)
        .unwrap()
        .outputs
        .insert("p".into(), "renamed".into());
    renamed.bindings = renamed
        .bindings
        .into_iter()
        .map(|mut binding| {
            if binding.stream == "model" {
                binding.stream = "renamed".into();
            }
            binding
        })
        .collect();
    std::thread::scope(|scope| {
        let refreshing = scope.spawn(|| engine.refresh_once());
        waiting.recv_timeout(WAIT).unwrap();
        activate(&engine, "rename", renamed);
        engine.step().unwrap();
        release.send(()).unwrap();
        assert!(refreshing.join().unwrap().unwrap().is_some());
    });
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "renamed"), vec![(0, 10.0)]);
    assert!(engine.status().refresh_fault.is_none());
    assert!(numbers_of(&engine.snapshot(), "model").is_empty());
    engine.close(true).unwrap();
}

#[test]
fn redefinition_supersedes_a_queued_run_and_retains_the_previous_publication() {
    let mut backend = Backend::duckdb();
    let engine = open(&backend, &Raising::default());
    install(&engine);
    assert!(engine.refresh_once().unwrap().is_some());
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 10.0)]);
    assert!(engine.refresh_once().unwrap().is_none());

    write(&engine, "change", vec![put("a", 0, 20.0)]);
    engine.step().unwrap();
    let newer = activate(&engine, "redefine", graph("count"));
    let superseded = engine.refresh_once().unwrap().unwrap();
    assert!(superseded.sequence > newer.sequence);
    engine.step().unwrap();
    engine.step().unwrap();
    let during = engine.snapshot();
    assert_eq!(why(&during), Some(Reason::Refreshing));
    assert_eq!(numbers_of(&during, "model"), vec![(0, 10.0)]);
    assert_eq!(numbers_of(&during, "out"), vec![(0, 10.0)]);
    drop(during);

    assert!(engine.refresh_once().unwrap().is_some());
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "model"), vec![(0, 1.0)]);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 1.0)]);
    write(&engine, "unrelated", vec![put("b", 0, 5.0)]);
    engine.step().unwrap();
    assert!(engine.refresh_once().unwrap().is_none());
    engine.close(true).unwrap();
    backend.reopen();
    let engine = open(&backend, &Raising::default());
    assert_eq!(why(&engine.snapshot()), None);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 6.0)]);
}

const PATH: &str = "ESCAPEMENT_ENGINE_REFRESH_DB";
const PHASE: &str = "ESCAPEMENT_ENGINE_REFRESH_PHASE";

#[test]
fn refresh_crash_worker() {
    if let Some(path) = std::env::var_os(PATH) {
        crash_duck(Path::new(&path), std::env::var(PHASE).unwrap() == "before");
    }
}

#[test]
fn refresh_publication_is_recovered_once_on_either_side_of_commit() {
    for (phase, code, committed) in [("before", 73, false), ("after", 74, true)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cache.duckdb");
        let store = || Arc::new(DuckStore::open(&path, &Options::default()).unwrap());
        let open =
            || Engine::open(store(), executors(&Raising::default()), settings(true)).unwrap();
        let engine = open();
        install(&engine);
        let receipt = engine.refresh_once().unwrap().unwrap();
        engine.close(false).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::refresh::refresh_crash_worker"])
            .env(PATH, &path)
            .env(PHASE, phase)
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(code), "{child:?}");
        let held = store();
        use escapement::series::Store;
        assert_eq!(held.staging().unwrap().len(), usize::from(!committed));
        let engine =
            Engine::open(held.clone(), executors(&Raising::default()), settings(true)).unwrap();
        assert_eq!(
            !numbers_of(&engine.snapshot(), "model").is_empty(),
            committed
        );
        if !committed {
            assert_eq!(engine.status().pending(), 1);
            assert_eq!(engine.step().unwrap(), Some(2));
        }
        assert!(engine.step().unwrap().is_none());
        assert!(engine.refresh_once().unwrap().is_none());
        assert!(held.staging().unwrap().is_empty());
        assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(2)]);
        assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 10.0)]);
    }
}

struct ReuseOnly;

impl Executor for ReuseOnly {
    fn evaluate(&self, _: &Run<'_>) -> escapement::exec::Result<Attempt> {
        panic!("a completed refresh should resume from its staged rows");
    }
}

#[test]
fn a_completed_manifest_survives_an_interrupted_admission() {
    let mut backend = Backend::duckdb();
    let faulty = Faulty::new(backend.store());
    let mut executor = executors(&Raising::default());
    let engine = Engine::open(faulty.clone(), executor.clone(), settings(true)).unwrap();
    install(&engine);
    faulty.fail("append", 1);
    assert!(engine.refresh_once().is_err());
    assert_eq!(engine.status().pending(), 0);
    assert_eq!(faulty.inner.staging().unwrap().len(), 1);
    engine.close(false).unwrap();
    drop(faulty);
    backend.reopen();
    executor.refresh = Arc::new(ReuseOnly);
    let engine = Engine::open(backend.store(), executor, settings(true)).unwrap();
    let receipt = engine.refresh_once().unwrap().unwrap();
    assert_eq!(engine.step().unwrap(), Some(2));
    assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(2)]);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 10.0)]);
}

#[test]
fn a_failing_consumer_keeps_the_refresh_epoch_pending() {
    let backend = Backend::duckdb();
    let raising = Raising::default();
    let engine = open(&backend, &raising);
    install(&engine);
    raising.set("consumer", true);
    let rejected = engine.refresh_once().unwrap().unwrap();
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert!(numbers_of(&snapshot, "model").is_empty());
    assert!(numbers_of(&snapshot, "out").is_empty());
    assert!(
        matches!(why(&snapshot), Some(Reason::Error(RecordError::Rejected { reader, .. })) if reader == InstanceId::new("sync", "consumer"))
    );
    assert_eq!(engine.status().pending(), 0);
    assert_eq!(engine.epochs_of(&[rejected]).unwrap(), [Some(2)]);
    assert!(engine.refresh_once().unwrap().is_none());
    raising.set("consumer", false);
    write(&engine, "change-model-input", vec![put("a", 0, 20.0)]);
    engine.step().unwrap();
    let retry = engine.refresh_once().unwrap().unwrap();
    engine.step().unwrap();
    assert_eq!(engine.epochs_of(&[retry]).unwrap(), [Some(4)]);
    assert_eq!(numbers_of(&engine.snapshot(), "model"), vec![(0, 20.0)]);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 20.0)]);
}
