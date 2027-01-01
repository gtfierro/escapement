//! Deterministic file-lifetime interleavings and recovery boundaries.
//!
//! Install one callback per store. A paused reader must not stop another
//! thread from reporting a phase through the same callback. Only the test
//! process owns the decision to fail or exit. No environment variable in
//! the engine selects a fault.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Test callback accepted by the store's clock and phase hooks.
pub(crate) type Hook = Arc<dyn Fn(&'static str) -> io::Result<()> + Send + Sync>;

/// Test-side handle. Dropping it disconnects the worker instead of leaving
/// a permanently blocked thread when a test panics.
pub(crate) struct Pause {
    phase: &'static str,
    reached: mpsc::Receiver<()>,
    resume: mpsc::Sender<()>,
}

impl Pause {
    /// Wait for the matching worker to enter the critical section.
    pub(crate) fn wait(&self) {
        self.reached
            .recv_timeout(TIMEOUT)
            .unwrap_or_else(|err| panic!("waiting for {} failed: {err}", self.phase));
    }

    /// Release the matching worker after the competing operation finishes.
    pub(crate) fn resume(self) {
        self.resume
            .send(())
            .unwrap_or_else(|err| panic!("resuming {} failed: {err}", self.phase));
    }
}

/// Block the first matching callback. A second reader reaching the same
/// point must make progress while the test is holding the first one.
pub(crate) fn pause(phase: &'static str) -> (Hook, Pause) {
    let (signal, reached) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    let release = Mutex::new(release);
    let fired = AtomicBool::new(false);
    let hook = move |event| {
        if event == phase && !fired.swap(true, Ordering::SeqCst) {
            signal.send(()).map_err(io::Error::other)?;
            release
                .lock()
                .unwrap()
                .recv_timeout(TIMEOUT)
                .map_err(|err| io::Error::other(format!("{phase} was not resumed: {err}")))?;
        }
        Ok(())
    };
    (
        Arc::new(hook),
        Pause {
            phase,
            reached,
            resume,
        },
    )
}

/// Return one recoverable I/O failure. Leave the same callback installed
/// so a retry succeeds without a fresh store or an extra request.
pub(crate) fn fail_once(phase: &'static str, kind: io::ErrorKind) -> Hook {
    let fired = AtomicBool::new(false);
    Arc::new(move |event| {
        if event == phase && !fired.swap(true, Ordering::SeqCst) {
            return Err(io::Error::new(kind, format!("injected at {phase}")));
        }
        Ok(())
    })
}

#[test]
fn paused_file_user_does_not_block_other_callbacks() {
    for phase in [
        "read.snapshot",
        "read.paths",
        "stream.full",
        "settle.cut",
        "build.pinned",
        "lease.admit",
        "backup.pinned",
    ] {
        let (hook, gate) = pause(phase);
        let worker = std::thread::spawn({
            let hook = hook.clone();
            move || hook(phase)
        });
        gate.wait();
        hook("unrelated").unwrap();
        hook(phase).unwrap();
        assert!(!worker.is_finished(), "left {phase} prematurely");
        gate.resume();
        worker.join().unwrap().unwrap();
    }
}

#[test]
fn injected_failures_allow_retry_at_the_same_phase() {
    for (phase, kind) in [
        ("stage.written", io::ErrorKind::StorageFull),
        ("gc.before_unlink", io::ErrorKind::PermissionDenied),
        ("backup.copied", io::ErrorKind::InvalidData),
    ] {
        let hook = fail_once(phase, kind);
        hook("unrelated").unwrap();
        assert_eq!(hook(phase).unwrap_err().kind(), kind);
        hook(phase).unwrap();
    }
}

use crate::common::fixture::{put, series, write};
use crate::common::{reference, settings, versions};
use escapement::store::{DuckStore, Hooks, Options};
use escapement::{Engine, Value};
use std::path::Path;
use std::process::Command;
use std::time::Instant;

/// Only this integration test's own child process reads these values.
const CHILD_PHASE: &str = "ESCAPEMENT_TEST_LAYOUT10_CRASH_PHASE";
const CHILD_STORE: &str = "ESCAPEMENT_TEST_LAYOUT10_CRASH_STORE";
const EXITED_AT_PHASE: i32 = 79;

/// Share the watchdog and hard exit across publication and maintenance
/// tests. An unwinding panic would close DuckDB and hide WAL failures.
pub(crate) fn crash_child() -> Option<(std::path::PathBuf, Hook)> {
    let phase = std::env::var(CHILD_PHASE).ok()?;
    let path = std::env::var_os(CHILD_STORE).expect("disposable store");
    let hook: Hook = Arc::new(move |event| {
        if event == phase {
            crate::common::exit_now(EXITED_AT_PHASE);
        }
        Ok(())
    });
    Some((path.into(), hook))
}

/// Run the child with one pending publication. Neither the engine nor
/// the test may close the store cleanly once the selected phase is hit.
fn crash_during_publication(path: &Path, hook: Hook) -> ! {
    let options = Options {
        hooks: Hooks::new(Arc::new(|| Hooks::default().now()), hook),
        ..Options::default()
    };
    let store = DuckStore::open(path, &options).unwrap();
    let engine = Engine::open(Arc::new(store), reference(), settings(true)).unwrap();
    engine.step().unwrap();
    panic!("did not encounter the requested publication phase");
}

/// Relaunch exactly one test, killing only the child we started on a
/// watchdog expiry. A panic, empty filter or successful exit cannot pass.
pub(crate) fn run_child(test: &str, path: &Path, phase: &str) {
    run_child_with(test, path, phase, |_| {});
}

/// Configure the disposable child before spawning. In particular, a
/// file fault must never affect the process verifying the recovered store.
pub(crate) fn run_child_with(
    test: &str,
    path: &Path,
    phase: &str,
    configure: impl FnOnce(&mut Command),
) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(CHILD_STORE, path)
        .env(CHILD_PHASE, phase);
    configure(&mut command);
    let mut child = command.spawn().unwrap();
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert_eq!(
                status.code(),
                Some(EXITED_AT_PHASE),
                "child failed at {phase}: {status}"
            );
            return;
        }
        if started.elapsed() >= TIMEOUT {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("watchdog expired at {phase}");
        }
        // Ordering comes only from the hook. This bounds CPU use while
        // waiting on process exit on platforms without timed waits.
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn publication_crash_recovers_once() {
    if let Some((path, hook)) = crash_child() {
        crash_during_publication(&path, hook);
    }

    for (phase, committed) in [
        ("publish.before_commit", false),
        ("publish.committed", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let open = || {
            let store = DuckStore::open(&path, &Options::default()).unwrap();
            Engine::open(Arc::new(store), reference(), settings(true)).unwrap()
        };
        let engine = open();
        write(
            &engine,
            "seed",
            vec![put("s", -1, 90.0), put("s", 0, 100.0)],
        );
        engine.step().unwrap();
        let before = engine.status().published;
        let submit = |e: &Engine| write(e, "correction", vec![put("s", -1, 91.0)]);
        let receipt = submit(&engine);
        assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [None]);
        engine.close(false).unwrap();

        run_child(
            "engine::layout10_crash::publication_crash_recovers_once",
            &path,
            phase,
        );

        // The source epoch must either contain the entire correction or
        // leave its payload pending. Opening twice cannot change the answer.
        for _ in 0..2 {
            let engine = open();
            let status = engine.status();
            assert_eq!(status.published, before + u64::from(committed));
            assert_eq!(status.accepted, receipt.sequence);
            assert_eq!(status.pending(), u64::from(!committed));
            assert_eq!(
                engine.epochs_of(&[receipt]).unwrap(),
                [committed.then_some(before + 1)]
            );
            assert_eq!(
                series(&engine.snapshot(), "s"),
                [
                    (-1, Value::Number(if committed { 91.0 } else { 90.0 })),
                    (0, Value::Number(100.0)),
                ]
            );
            engine.close(false).unwrap();
        }

        let engine = open();
        assert_eq!(submit(&engine), receipt);
        engine.step().unwrap();
        assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(before + 1)]);
        assert_eq!(engine.status().pending(), 0);
        assert_eq!(versions(&engine.snapshot(), None, None).len(), 3);
        assert_eq!(
            series(&engine.snapshot(), "s")[0],
            (-1, Value::Number(91.0))
        );
        let next = write(&engine, "after", vec![put("s", 2, 20.0)]);
        assert_eq!(next.sequence, receipt.sequence + 1);
        engine.step().unwrap();
        assert_eq!(series(&engine.snapshot(), "s").len(), 3);
        engine.close(false).unwrap();
    }
}
