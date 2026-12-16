//! Revise a plan while a build still owns its old inputs or windows.
//! Check the full history of the continuing output so a later repair
//! cannot hide a stale publication, even after a failed swap or restart.

use super::epochs::{gated, gated_with};
use crate::common::fixture::{Builder, Raising, activate, executors, numbers_of, put, sums, write};
use crate::common::{eventually, settings, versions};
use escapement::geometry::Window;
use escapement::plan::{InstanceId, RoleSpec};
use escapement::series::{Store, Value};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy};
use escapement::{Engine, Error, Reason, RequestId, Snapshot};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);

/// Seal immediately and keep history so each reopen can inspect old builds.
fn sealed() -> Options {
    Options {
        retention: None,
        storage: StoragePolicy {
            seal_after: Some(0),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// The first build would emit anchors 0 and 5. Let the live pass for a
/// newer revision commit before releasing it. Only the newer build may
/// replace the original sum, even transiently or in retained history.
#[test]
fn superseded_build_cannot_publish_into_a_continuing_output() {
    replace_plan(false);
}

/// Fail the catalog transaction after the replacement has been staged.
/// Reopening must preserve both the old files and the pending delta.
#[test]
fn superseded_build_survives_a_failed_replacement_swap() {
    replace_plan(true);
}

/// Keep the fault armed across background retries until the first close.
fn replace_plan(fail_swap: bool) {
    let dir = tempfile::tempdir().unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let fault = armed.clone();
    let options = Options {
        hooks: Hooks::new(
            Arc::new(|| 100),
            Arc::new(move |event| {
                if event == "swap.before_commit" && fault.load(Ordering::SeqCst) {
                    return Err(std::io::Error::other("replacement swap failed"));
                }
                Ok(())
            }),
        ),
        ..sealed()
    };
    let open = || Arc::new(DuckStore::open(dir.path(), &options).unwrap());
    let manual = || Engine::open(open(), executors(&Raising::default()), settings(true)).unwrap();

    // Start with a sealed result that readers must continue to see
    // while the replacement is building.
    let engine = manual();
    write(
        &engine,
        "seed",
        vec![put("src", 1, 10.), put("src", 7, 20.)],
    );
    activate(&engine, "wide", sums());
    let original = engine.step().unwrap().unwrap();
    engine.flush().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 30.)]);
    assert_eq!(engine.status().sealed_files, 2);
    engine.close(false).unwrap();

    let store = open();
    let output = store.streams().unwrap().id("out").unwrap();
    let (workers, entered, release) = gated(&["a"]);
    let engine = Engine::open(store.clone(), workers, settings(false)).unwrap();
    let mut narrow = sums();
    narrow.templates.get_mut("t").unwrap().window = Window::buckets(0, 5).unwrap();
    let first = activate(&engine, "narrow", narrow.clone());
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "a");
    let pin = engine.status().oldest_evaluator_pin.unwrap();

    let mut instant = sums();
    instant.templates.get_mut("t").unwrap().window = Window::instant();
    let second = activate(&engine, "instant", instant.clone());
    let live = engine.snapshot_after(second, WAIT).unwrap();
    assert_eq!(live.plan().unwrap(), instant);
    assert_eq!(numbers_of(&live, "out"), [(0, 30.)]);
    assert!(pin < live.epoch());
    assert!(matches!(engine.flush(), Err(Error::Refused(_))));
    assert_eq!(engine.status().settled, pin);
    let generation = engine.status().generation;
    armed.store(fail_swap, Ordering::SeqCst);
    release[0].send(()).unwrap();

    let done = engine.snapshot_built(second, WAIT).unwrap();
    let replacement = done.epoch();
    let receipts = [first, second];
    let applied = engine.epochs_of(&receipts).unwrap();
    let check = |engine: &Engine| {
        assert_eq!(engine.epochs_of(&receipts).unwrap(), applied);
        for (receipt, plan) in [(first, &narrow), (second, &instant)] {
            let at = engine.snapshot_applied(receipt, WAIT).unwrap();
            assert_eq!(&at.plan().unwrap(), plan);
            assert_eq!(numbers_of(&at, "out"), [(0, 30.)]);
        }
        let now = engine.snapshot();
        assert_eq!(now.plan().unwrap(), instant);
        assert_eq!(numbers_of(&now, "out"), [(1, 10.), (7, 20.)]);
        // A stale commit would end the original version too soon and
        // introduce a version at 5 even if the final build repaired it.
        assert_eq!(
            versions(&now, Some(&["out"]), None),
            [
                (
                    "out".into(),
                    0,
                    Value::Number(30.),
                    original,
                    Some(replacement)
                ),
                ("out".into(), 1, Value::Number(10.), replacement, None),
                ("out".into(), 7, Value::Number(20.), replacement, None),
            ]
        );
    };
    check(&engine);
    if fail_swap {
        let error = engine.flush().unwrap_err().to_string();
        assert!(error.contains("replacement swap failed"), "{error}");
        let failed = engine.status();
        assert!(failed.upkeep_fault.is_some());
        assert_eq!((failed.settled, failed.generation), (pin, generation));
        // Delete the old anchor and insert the two new ones.
        assert_eq!((failed.sealed_files, failed.change_log), (2, 3));
        check(&engine);
    } else {
        engine.flush().unwrap();
    }
    assert_eq!(store.streams().unwrap().id("out"), Some(output));
    assert_eq!(numbers_of(&live, "out"), [(0, 30.)]);
    drop((live, done, store));
    engine.close(!fail_swap).unwrap();

    armed.store(false, Ordering::SeqCst);
    let engine = manual();
    check(&engine);
    if fail_swap {
        assert_eq!(engine.status().change_log, 3);
        engine.flush().unwrap();
        check(&engine);
    }
    let status = engine.status();
    assert!(status.upkeep_fault.is_none());
    assert_eq!((status.settled, status.change_log), (replacement, 0));
    assert_eq!(activate(&engine, "instant", instant.clone()), second);
    assert!(engine.step().unwrap().is_none());
    engine.close(false).unwrap();
}

/// Change a running total from reading raw samples to reading buckets
/// while its original build is paused. A failed bucket build must hold
/// the total across restart. No raw-sample anchor may leak into history.
#[test]
fn revised_self_read_waits_for_failed_parent_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Arc::new(DuckStore::open(dir.path(), &sealed()).unwrap());
    let manual = || Engine::open(open(), executors(&Raising::default()), settings(true)).unwrap();
    let running = |builder: Builder, input: &str| {
        builder
            .template(
                "totals",
                "total",
                Window::instant(),
                &[
                    ("x", RoleSpec::span(0, 0)),
                    ("prev", RoleSpec::latest(None).own_ports(["p"])),
                ],
                &["p"],
            )
            .instance("totals", "running", &[("p", "running")], &[("x", input)])
            .build()
    };
    let raising = Raising::default();
    raising.set("a", true);
    let (workers, entered, release) = gated_with(&["running", "a"], &raising);
    let engine = Engine::open(open(), workers, settings(false)).unwrap();
    let seed = write(
        &engine,
        "seed",
        vec![put("src", 1, 10.), put("src", 7, 20.), put("src", 11, 30.)],
    );
    engine.snapshot_after(seed, WAIT).unwrap();
    engine.flush().unwrap();

    activate(&engine, "direct", running(Builder::new(), "src"));
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "running");
    let pin = engine.status().oldest_evaluator_pin.unwrap();
    let plan = running(Builder(sums()), "out");
    let revision = activate(&engine, "chain", plan.clone());
    let live = engine.snapshot_after(revision, WAIT).unwrap();
    assert_eq!(live.plan().unwrap(), plan);
    assert!(live.epoch() > pin);
    // The new parent reaches the running total. It cannot build beside
    // the old pass, which still pins the history needed for reconciliation.
    assert!(matches!(engine.flush(), Err(Error::Refused(_))));
    assert_eq!(engine.status().settled, pin);
    release[0].send(()).unwrap();

    // The old self-read can issue another call per sample. Only the
    // first one pauses. Wait for the new parent's barrier by name.
    let deadline = Instant::now() + WAIT;
    loop {
        let key = entered
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap();
        if key == "a" {
            break;
        }
        assert_eq!(key, "running");
    }
    assert!(engine.status().oldest_evaluator_pin.unwrap() > pin);
    assert!(versions(&engine.snapshot(), Some(&["running"]), None).is_empty());
    release[1].send(()).unwrap();
    let failed = engine.snapshot_built(revision, WAIT).unwrap();
    assert!(
        eventually(10, || engine.status().evaluator_pins == 0),
        "{:?}",
        engine.status()
    );
    let check_failure = |at: &Snapshot| {
        let reasons: Vec<_> = at
            .describe(Some(&["out", "running"]))
            .unwrap()
            .into_iter()
            .map(|d| d.behind.map(|b| b.reason))
            .collect();
        assert!(matches!(reasons[0], Some(Reason::Error(_))), "{reasons:?}");
        assert_eq!(
            reasons[1],
            Some(Reason::Held {
                by: vec![InstanceId::new("t", "a")]
            })
        );
        assert!(versions(at, Some(&["out", "running"]), None).is_empty());
    };
    check_failure(&failed);
    let failure_epoch = failed.epoch();
    drop((live, failed));
    engine.close(false).unwrap();

    let engine = manual();
    check_failure(&engine.snapshot());
    assert_eq!(activate(&engine, "chain", plan), revision);
    let retry = || {
        engine
            .retry(RequestId::new("admin", "retry"), Default::default())
            .unwrap()
    };
    let retried = retry();
    let built = engine.step().unwrap().unwrap();
    assert_eq!(retry(), retried);
    assert!(engine.step().unwrap().is_none());
    engine.flush().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "running"),
        [(0, 30.), (10, 60.)]
    );

    // Correct the first bucket only. The second total must follow the
    // corrected first output through the previous-value role.
    write(&engine, "correct", vec![put("src", 1, 15.)]);
    let corrected = engine.step().unwrap().unwrap();
    engine.flush().unwrap();
    engine.close(true).unwrap();

    let engine = manual();
    check_failure(&engine.snapshot_at(failure_epoch).unwrap());
    assert_eq!(
        numbers_of(&engine.snapshot_at(built).unwrap(), "running"),
        [(0, 30.), (10, 60.)]
    );
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 35.), (10, 30.)]);
    assert_eq!(
        numbers_of(&engine.snapshot(), "running"),
        [(0, 35.), (10, 65.)]
    );
    assert_eq!(
        versions(&engine.snapshot(), Some(&["running"]), None),
        [
            (
                "running".into(),
                0,
                Value::Number(30.),
                built,
                Some(corrected)
            ),
            ("running".into(), 0, Value::Number(35.), corrected, None),
            (
                "running".into(),
                10,
                Value::Number(60.),
                built,
                Some(corrected)
            ),
            ("running".into(), 10, Value::Number(65.), corrected, None),
        ]
    );
    let status = engine.status();
    assert_eq!(
        (status.settled, status.change_log, status.evaluator_pins),
        (corrected, 0, 0)
    );
    engine.close(false).unwrap();
}
