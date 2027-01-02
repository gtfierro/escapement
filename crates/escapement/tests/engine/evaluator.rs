//! The evaluator and the cursor `G`: the driver's epochs carry sources
//! only, a live pass commits an epoch of its own, a reader waits for the
//! cursor, and an activation that lands while a pass runs drops only what
//! the pass computed for the instances it removed.

use super::epochs::gated;
use crate::common::faulty::Faulty;
use crate::common::fixture::{
    Builder, Raising, activate, built, executors, numbers_of, put, sums, write,
};
use crate::common::{Backend, eventually, settings};
use escapement::exec::{Attempt, Executor, Run};
use escapement::plan::InstanceId;
use escapement::series::Epoch;
use escapement::store::{DuckStore, Options};
use escapement::{Behind, Engine, Error, Executors, Reason};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock, Weak, mpsc};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);

/// A manual engine on `backend` with the fixture's functions.
fn open(backend: &Backend) -> Engine {
    Engine::open(
        backend.store(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap()
}

/// `sums()` with a second instance, `t/b`, summing `src` into `b`.
fn two() -> escapement::plan::Plan {
    Builder(sums())
        .instance("t", "b", &[("p", "b")], &[("x", "src")])
        .build()
}

/// The instance ids a pass epoch's note lists.
fn noted(engine: &Engine, epoch: Epoch) -> Vec<String> {
    let record = engine.epochs(epoch - 1, 1).unwrap().pop().unwrap();
    let report = record.note.unwrap().report;
    assert_eq!(report["pass"].as_str(), Some("live"), "{report}");
    report["instances"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect()
}

/// The driver's epoch for a write reads no plan: it publishes the sources,
/// and the pass after it is what reads the plan.
#[test]
fn a_write_epoch_reads_no_plan() {
    let backend = Backend::memory();
    let inner = backend.store();
    // The calls each publication found, counted from the write on.
    let seen: Arc<Mutex<Vec<(Epoch, usize)>>> = Arc::default();
    let me: Arc<OnceLock<Weak<Faulty>>> = Arc::default();
    let faulty = Faulty::with_publisher(inner.clone(), {
        let (seen, me) = (seen.clone(), me.clone());
        move |epoch, publication| {
            let faulty = me.get().unwrap().upgrade().unwrap();
            let reads = faulty.calls("plan") + faulty.calls("active");
            seen.lock().unwrap().push((epoch, reads));
            inner.publish(epoch, publication)
        }
    });
    me.set(Arc::downgrade(&faulty)).unwrap();
    let engine = Engine::open(
        faulty.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    activate(&engine, "plan", sums());
    // The activation's pass gives `t/a` a record; a build pass builds it.
    assert_eq!(engine.step().unwrap(), Some(3));
    faulty.recount();
    seen.lock().unwrap().clear();
    write(&engine, "w", vec![put("src", 1, 20.0)]);
    assert_eq!(engine.step().unwrap(), Some(5));
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2);
    // None before the source epoch published; the pass read the plan.
    assert_eq!(seen[0], (4, 0));
    assert!(seen[1].0 == 5 && seen[1].1 > 0, "{seen:?}");
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.0)]);
}

/// `snapshot_after` waits for the cursor to reach the request's source
/// epoch; `snapshot_applied` gives that source epoch at once, its derived
/// streams not yet reflecting it.
#[test]
fn snapshot_after_waits_for_the_cursor() {
    let (executors, entered, release) = gated(&["a"]);
    let engine = Engine::open(Backend::memory().store(), executors, settings(false)).unwrap();
    // Built before the write: with no readings, it evaluates nothing.
    built(&engine, activate(&engine, "plan", sums()));
    let receipt = write(&engine, "w", vec![put("src", 1, 20.0)]);
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "a");
    let applied = engine.snapshot_applied(receipt, WAIT).unwrap();
    let source = engine.epochs_of(&[receipt]).unwrap()[0].unwrap();
    assert_eq!(applied.epoch(), source);
    assert_eq!(numbers_of(&applied, "src"), [(1, 20.0)]);
    assert!(numbers_of(&applied, "out").is_empty());
    assert!(applied.evaluated().unwrap() < source);
    assert!(matches!(
        engine.snapshot_after(receipt, Duration::from_millis(50)),
        Err(Error::Timeout)
    ));
    release[0].send(()).unwrap();
    let after = engine.snapshot_after(receipt, WAIT).unwrap();
    assert!(after.epoch() > source);
    assert!(after.evaluated().unwrap() >= source);
    assert_eq!(numbers_of(&after, "out"), [(0, 20.0)]);
    engine.close(true).unwrap();
}

/// A pass reads at `H`; an activation published before its commit removes
/// `t/b`. The commit drops what the pass computed for `t/b` and keeps the
/// rest, and the next pass reports `t/b` removed.
#[test]
fn an_activation_during_a_pass_drops_only_removed_instances() {
    let (executors, entered, release) = gated(&["a"]);
    let backend = Backend::memory();
    let store = backend.store();
    let engine = Engine::open(store.clone(), executors, settings(false)).unwrap();
    built(&engine, activate(&engine, "plan", two()));
    let b = store.streams().unwrap().id("b").unwrap();
    let first = write(&engine, "w", vec![put("src", 1, 20.0)]);
    // The pass over the write waits in `t/a`; `t/b` may have run, and
    // entered first.
    while entered.recv_timeout(WAIT).unwrap() != "a" {}
    let source = engine.snapshot_applied(first, WAIT).unwrap().epoch();
    let removal = activate(&engine, "remove", sums());
    let removed_at = engine.snapshot_applied(removal, WAIT).unwrap().epoch();
    release[0].send(()).unwrap();
    let after = engine.snapshot_after(removal, WAIT).unwrap();

    // The pass over the write committed first, through its source epoch.
    let records = engine.epochs(removed_at, 10).unwrap();
    let pass = records
        .iter()
        .find(|r| r.evaluated == source)
        .expect("the pass over the write");
    assert_eq!(noted(&engine, pass.epoch), ["t/a"]);
    assert_eq!(store.streams().unwrap().id("b"), None);
    let out = store.streams().unwrap().id("out").unwrap();
    let written = store.changed_since(pass.epoch - 1, pass.epoch).unwrap();
    assert!(written.contains_key(&out) && !written.contains_key(&b));
    assert!(crate::support::repair::stored(&*store, pass.epoch, "b").is_empty());
    // The activation's own pass reports `t/b` removed.
    assert!(after.epoch() > pass.epoch);
    assert_eq!(numbers_of(&after, "out"), [(0, 20.0)]);
    assert!(numbers_of(&after, "b").is_empty());
    assert!(store.maintenance(after.epoch()).unwrap().is_empty());
    engine.close(true).unwrap();
}

/// A removed instance's output is not retracted: from the activation that
/// removes it, the plan does not output it and it reads as empty, while
/// an earlier snapshot still reads it. A plan that outputs it again makes
/// it readable again.
#[test]
fn a_removed_instances_stream_reads_empty_from_its_removal() {
    let backend = Backend::memory();
    let engine = open(&backend);
    write(&engine, "w", vec![put("src", 1, 20.0)]);
    activate(&engine, "plan", two());
    engine.step().unwrap();
    let before = engine.snapshot();
    assert_eq!(numbers_of(&before, "b"), [(0, 20.0)]);
    let removal = activate(&engine, "remove", sums());
    engine.step().unwrap();
    let removed = engine.snapshot_applied(removal, WAIT).unwrap();
    for snapshot in [&removed, &engine.snapshot()] {
        assert!(numbers_of(snapshot, "b").is_empty());
        assert!(matches!(
            snapshot.describe(Some(&["b"])),
            Err(Error::NotFound(_))
        ));
        assert!(
            snapshot
                .extent(Some(&["b"]), escapement::Range::ALL)
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(numbers_of(&before, "b"), [(0, 20.0)]);
    // The old ID remains readable only at a retained epoch.
    let store = backend.store();
    assert_eq!(
        crate::support::repair::stored(&*store, before.epoch(), "b").len(),
        1
    );
    activate(&engine, "again", two());
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "b"), [(0, 20.0)]);
}

/// How `describe` at `snapshot` reports each named stream: its reason, or
/// `None` for a stream that reflects the snapshot's cursor.
fn reasons(snapshot: &escapement::Snapshot, streams: &[&str]) -> Vec<Option<Reason>> {
    (snapshot.describe(Some(streams)).unwrap())
        .into_iter()
        .map(|d| d.behind.map(|b| b.reason))
        .collect()
}

/// `snapshot_after` returns once the cursor reaches the activation, whose
/// pass only gives `t/a` a record; `snapshot_built` waits for the build
/// passes after it.
#[test]
fn snapshot_built_waits_for_the_builds_an_activation_starts() {
    let (executors, entered, release) = gated(&["a"]);
    let engine = Engine::open(Backend::memory().store(), executors, settings(false)).unwrap();
    write(
        &engine,
        "history",
        vec![put("src", 1, 20.0), put("src", 12, 5.0)],
    );
    let plan = activate(&engine, "plan", sums());
    let after = engine.snapshot_after(plan, WAIT).unwrap();
    assert!(numbers_of(&after, "out").is_empty());
    assert_eq!(reasons(&after, &["out"]), [Some(Reason::Backfilling)]);
    // The build pass's run, held.
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "a");
    assert!(matches!(
        engine.snapshot_built(plan, Duration::from_millis(50)),
        Err(Error::Timeout)
    ));
    release[0].send(()).unwrap();
    let done = engine.snapshot_built(plan, WAIT).unwrap();
    assert_eq!(numbers_of(&done, "out"), [(0, 20.0), (10, 5.0)]);
    assert_eq!(reasons(&done, &["out"]), [None]);
    assert!(engine.status().backfilling.is_none());
    engine.close(true).unwrap();
}

/// A wait for builds does not wait for a build that a later request
/// starts: a write evaluated before an activation is built at once, while
/// the activation's new instance is held in its build.
#[test]
fn snapshot_built_does_not_wait_for_a_later_requests_build() {
    let (executors, entered, release) = gated(&["b"]);
    let engine = Engine::open(Backend::memory().store(), executors, settings(false)).unwrap();
    built(&engine, activate(&engine, "plan", sums()));
    let w = write(&engine, "w", vec![put("src", 1, 20.0)]);
    engine.snapshot_after(w, WAIT).unwrap();
    let more = activate(&engine, "more", two());
    while entered.recv_timeout(WAIT).unwrap() != "b" {}
    let at = engine.snapshot_built(w, WAIT).unwrap();
    assert_eq!(numbers_of(&at, "out"), [(0, 20.0)]);
    assert!(numbers_of(&at, "b").is_empty());
    assert!(matches!(
        engine.snapshot_built(more, Duration::from_millis(50)),
        Err(Error::Timeout)
    ));
    release[0].send(()).unwrap();
    let done = engine.snapshot_built(more, WAIT).unwrap();
    assert_eq!(numbers_of(&done, "b"), [(0, 20.0)]);
    engine.close(true).unwrap();
}

/// A failure ends the wait for builds: the failed instance cannot build
/// until a retry is due, and the reader held behind it cannot build past
/// it. `describe` then says why each is behind.
#[test]
fn snapshot_built_ends_at_a_failure_and_what_it_holds() {
    let raising = Raising::default();
    raising.set("a", true);
    let engine = Engine::open(
        Backend::memory().store(),
        executors(&raising),
        settings(false),
    )
    .unwrap();
    write(&engine, "history", vec![put("src", 1, 20.0)]);
    let chain = Builder(sums())
        .instance("t", "r", &[("p", "r")], &[("x", "out")])
        .build();
    let done = engine
        .snapshot_built(activate(&engine, "plan", chain), WAIT)
        .unwrap();
    let described = reasons(&done, &["out", "r"]);
    assert!(
        matches!(described[0], Some(Reason::Error(_))),
        "{described:?}"
    );
    assert_eq!(
        described[1],
        Some(Reason::Held {
            by: vec![InstanceId::new("t", "a")]
        })
    );
    engine.close(true).unwrap();
}

/// An executor whose runs of the instance `key` panic.
struct Panicking {
    inner: Arc<dyn Executor>,
    key: &'static str,
}

impl Executor for Panicking {
    fn evaluate(&self, run: &Run<'_>) -> escapement::exec::Result<Attempt> {
        if run.windows.iter().any(|w| w.instance == self.key) {
            panic!("the run of {} panicked", self.key);
        }
        self.inner.evaluate(run)
    }
}

/// A panic in a build pass's run is the pass's fault (`docs/execution.md`,
/// "Build passes"): its flight ends, nothing of it commits, the panic's
/// message is the evaluator's fault, live passes go on, and the engine
/// closes. Before, the flight's thread ended without saying so and the
/// evaluator, and every close after it, waited for it for ever.
#[test]
fn a_panic_in_a_build_pass_is_its_fault_and_the_engine_still_closes() {
    let inner = executors(&Raising::default()).live;
    let executors = Executors::shared(Arc::new(Panicking { inner, key: "a" }));
    let engine = Engine::open(Backend::memory().store(), executors, settings(false)).unwrap();
    write(&engine, "history", vec![put("src", 1, 20.0)]);
    // The activation's live pass gives `t/a` a record; its runs are the
    // build pass's, on a flight's thread.
    activate(&engine, "plan", sums());
    // The engine is closed on a thread of its own, so that an engine that
    // never closes fails this test instead of hanging it.
    let (sent, received) = mpsc::channel();
    let (closed, close) = mpsc::channel();
    std::thread::spawn(move || {
        let faulted = eventually(10, || {
            engine
                .status()
                .evaluator_fault
                .is_some_and(|f| f.contains("a build pass panicked: the run of a panicked"))
        });
        let status = engine.status();
        let out = numbers_of(&engine.snapshot(), "out");
        // A source no instance reads: its live pass commits beside the
        // failing builds.
        let later = write(&engine, "later", vec![put("other", 1, 1.0)]);
        let live = engine.snapshot_after(later, WAIT).map(drop);
        sent.send((faulted, status, out, live)).unwrap();
        closed.send(engine.close(false)).unwrap();
    });
    let (faulted, status, out, live) = received.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(faulted, "{status:?}");
    assert!(out.is_empty(), "{out:?}");
    assert!(status.backfilling.is_some(), "{status:?}");
    live.unwrap();
    close
        .recv_timeout(WAIT)
        .expect("the engine closes after a build pass panicked")
        .unwrap();
}

/// Between an activation's source epoch and the pass over it, `describe`
/// reports what the activation adds, redefines or rebinds as
/// `activating`, and the readers of those instances as held by them. The
/// pass then gives them records or applies the rebind.
#[test]
fn describe_reports_an_activation_the_evaluator_has_not_reached() {
    let engine = Engine::open(
        Backend::memory().store(),
        executors(&Raising::default()),
        settings(false),
    )
    .unwrap();
    write(&engine, "history", vec![put("src", 1, 20.0)]);
    let chain = Builder(sums())
        .instance("t", "r", &[("p", "r")], &[("x", "out")])
        .build();
    built(&engine, activate(&engine, "plan", chain.clone()));
    // `t/a` rebound, through its binding's context; `t/b` added.
    let mut changed = chain;
    changed.bindings = (changed.bindings.into_iter())
        .map(|b| match b.instance.key == "a" {
            true => b.with_context("recalibrated"),
            false => b,
        })
        .collect();
    let changed = Builder(changed)
        .instance("t", "b", &[("p", "b")], &[("x", "src")])
        .build();
    let receipt = activate(&engine, "change", changed);
    let applied = engine.snapshot_applied(receipt, WAIT).unwrap();
    let cursor = applied.evaluated().unwrap();
    assert!(cursor < applied.epoch());
    let described = applied.describe(Some(&["b", "out", "r"])).unwrap();
    let behind: Vec<_> = described.iter().map(|d| d.behind.clone()).collect();
    let activating = Some(Behind {
        frontier: escapement::geometry::UNBOUNDED_START,
        reflects: cursor,
        reason: Reason::Activating,
    });
    assert_eq!(behind[0], activating);
    assert_eq!(behind[1], activating);
    assert_eq!(
        behind[2].as_ref().map(|b| &b.reason),
        Some(&Reason::Held {
            by: vec![InstanceId::new("t", "a")]
        })
    );
    // Past the pass, nothing is activating.
    let done = engine.snapshot_built(receipt, WAIT).unwrap();
    assert_eq!(reasons(&done, &["b", "out", "r"]), [None, None, None]);
    assert_eq!(numbers_of(&done, "b"), [(0, 20.0)]);
    engine.close(true).unwrap();
}

const PATH: &str = "ESCAPEMENT_ENGINE_EVALUATOR_PATH";

fn open_duck(path: &Path) -> Arc<DuckStore> {
    Arc::new(DuckStore::open(path, &Options::default()).unwrap())
}

/// The child of `a_crash_between_read_and_commit_computes_the_same_pass`:
/// publishes the source epoch, then exits while the pass after it commits,
/// before the commit lands.
#[test]
fn crash_pass_worker() {
    let Some(path) = std::env::var_os(PATH) else {
        return;
    };
    let store = open_duck(Path::new(&path));
    let hook = store.clone();
    let faulty = Faulty::with_publisher(store, move |epoch, publication| {
        hook.publish_with(epoch, publication, &mut || {
            // The live pass, which gives both instances records.
            if epoch == 2 {
                crate::common::exit_now(73);
            }
            Ok(())
        })
    });
    let engine = Engine::open(faulty, executors(&Raising::default()), settings(true)).unwrap();
    engine.step().unwrap();
    panic!("expected exit during the pass's commit");
}

/// A process that exits after a pass has read and evaluated, before its
/// commit, loses only the pass: the source epoch stays published, and the
/// next pass from the same cursor computes and commits what a run straight
/// through commits.
#[test]
fn a_crash_between_read_and_commit_computes_the_same_pass() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    // One source epoch: an activation ends the epoch it is in.
    let history = |engine: &Engine| {
        write(
            engine,
            "w",
            vec![
                put("src", 1, 20.0),
                put("src", 3, 30.0),
                put("src", 12, 7.0),
            ],
        );
        activate(engine, "plan", two());
    };
    let engine = Engine::open(
        open_duck(&path),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    history(&engine);
    engine.close(false).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "engine::evaluator::crash_pass_worker",
            "--nocapture",
        ])
        .env(PATH, &path)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(73),
        "{}\n{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );

    let engine = Engine::open(
        open_duck(&path),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    let status = engine.status();
    assert_eq!(
        (status.published, status.evaluated, status.pending()),
        (1, 0, 0)
    );
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    // The live pass again, and the build pass after it.
    assert_eq!(engine.step().unwrap(), Some(3));

    let straight = open(&Backend::memory());
    history(&straight);
    assert_eq!(straight.step().unwrap(), Some(3));
    for stream in ["out", "b"] {
        assert_eq!(
            numbers_of(&engine.snapshot(), stream),
            numbers_of(&straight.snapshot(), stream)
        );
    }
    let report = |engine: &Engine, after: Epoch| {
        let mut record = engine.epochs(after, 1).unwrap().pop().unwrap();
        record.note.as_mut().unwrap().committed = 0;
        record
    };
    for after in [1, 2] {
        assert_eq!(report(&engine, after), report(&straight, after));
        assert_eq!(report(&engine, after).evaluated, 1);
    }
}

/// A pass's note lists only the instances whose output or record changed,
/// however many the plan holds, and the rows the pass charged to its
/// budget (`rows`).
#[test]
fn an_epoch_record_lists_only_changed_instances() {
    let engine = open(&Backend::memory());
    let plan = Builder(sums())
        .instance("t", "b", &[("p", "b")], &[("x", "other")])
        .build();
    activate(&engine, "plan", plan);
    write(&engine, "seed", vec![put("other", 1, 1.0)]);
    while engine.step().unwrap().is_some() {}
    write(&engine, "w", vec![put("src", 1, 20.0)]);
    let at = engine.step().unwrap().unwrap();
    assert_eq!(noted(&engine, at), ["t/a"]);
    let record = engine.epochs(at - 1, 1).unwrap().pop().unwrap();
    let report = record.note.unwrap().report;
    assert!(report["rows"].as_u64().is_some_and(|n| n > 0), "{report}");
    assert_eq!(numbers_of(&engine.snapshot(), "b"), [(0, 1.0)]);
}
