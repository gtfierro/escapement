//! Instance activity bounds (`docs/windows.md`, "Activity bounds"): how a
//! DuckDB store holds them, and what bounded instances compute.

use crate::common::fixture::{Builder, Raising, activate, executors, numbers_of, put, sums, write};
use crate::common::settings;
use escapement::geometry::{Interval, Time, UNBOUNDED_END, UNBOUNDED_START, Window};
use escapement::plan::{InstanceId, Plan, RoleSpec};
use escapement::series::Store;
use escapement::store::{DuckStore, Options};
use escapement::{Engine, RequestId};
use std::path::Path;
use std::sync::Arc;

/// The sums plan with `t/a` active over `active`.
fn bounded(active: Interval) -> Plan {
    Builder(sums()).active("t", "a", active).build()
}

fn manual(dir: &Path) -> Engine {
    opened(dir).0
}

/// A manual engine on the store at `dir`, and the store.
fn opened(dir: &Path) -> (Engine, Arc<DuckStore>) {
    let store = Arc::new(DuckStore::open(dir, &Options::default()).unwrap());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    );
    (engine.unwrap(), store)
}

fn active_of(plan: &Plan) -> Interval {
    plan.instances[&InstanceId::new("t", "a")].active
}

/// The bounds survive publication, plan history and reopening, and each
/// epoch's plan keeps its own.
#[test]
fn bounds_persist_across_epochs_and_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, store) = opened(dir.path());
    write(&engine, "w", vec![put("src", 1, 1.)]);
    activate(&engine, "p1", sums());
    let unbounded = engine.step().unwrap().unwrap();
    let first = Interval::new(10, 30);
    activate(&engine, "p2", bounded(first));
    drop(store);
    let narrow = engine.step().unwrap().unwrap();
    let later = Interval::new(UNBOUNDED_START, 20);
    activate(&engine, "p3", bounded(later));
    let last = engine.step().unwrap().unwrap();
    engine.close(true).unwrap();

    let (engine, store) = opened(dir.path());
    let at = |epoch| active_of(&engine.snapshot_at(epoch).unwrap().plan().unwrap());
    assert_eq!(at(unbounded), Interval::ALL);
    assert_eq!(at(narrow), first);
    assert_eq!(at(last), later);
    assert_eq!(active_of(&engine.snapshot().plan().unwrap()), later);
    // The rows of each version carry their own bounds.
    let history = store.plan_versions(last, None).unwrap();
    let mut bounds: Vec<Interval> = history.instances.iter().map(|d| d.row.active()).collect();
    bounds.sort();
    assert_eq!(
        bounds,
        [Interval::new(UNBOUNDED_START, 20), Interval::ALL, first]
    );
    drop(store);
    engine.close(true).unwrap();
}

/// A backup of a bounded store has the same plan.
#[test]
fn a_backup_keeps_the_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let target = copy.path().join("backup");
    let engine = manual(dir.path());
    write(&engine, "w", vec![put("src", 1, 1.)]);
    activate(&engine, "p", bounded(Interval::new(0, UNBOUNDED_END)));
    engine.step().unwrap();
    engine.backup(&target).unwrap();
    engine.close(true).unwrap();
    let engine = manual(&target);
    assert_eq!(
        active_of(&engine.snapshot().plan().unwrap()),
        Interval::new(0, UNBOUNDED_END)
    );
    engine.close(true).unwrap();
}

/// A store of layout 10, which has no activity columns, is refused on
/// open rather than read with every instance unbounded.
#[test]
fn a_layout_10_store_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    manual(dir.path()).close(true).unwrap();
    {
        let db = duckdb::Connection::open(dir.path().join("catalog.duckdb")).unwrap();
        db.execute_batch(
            "ALTER TABLE instances DROP COLUMN active_from;
             ALTER TABLE instances DROP COLUMN active_until;
             UPDATE store_state SET layout = 10",
        )
        .unwrap();
    }
    let err = DuckStore::open(dir.path(), &Options::default())
        .err()
        .expect("refused");
    let message = err.to_string();
    assert!(
        message.contains("layout 10;") && message.contains("reads layout 11 only"),
        "{message}"
    );
}

/// The running total of the readings at anchors in `active`, as the
/// `total` function computes it, starting from nothing at the first.
fn totals(readings: &[(Time, f64)], active: Interval) -> Vec<(Time, f64)> {
    let mut total = 0.;
    readings
        .iter()
        .filter(|(t, _)| active.contains(*t))
        .map(|&(t, x)| {
            total += x;
            (t, total)
        })
        .collect()
}

/// A running total of `src`, reading its own previous output, over
/// `active`.
fn running(active: Interval) -> Plan {
    Builder::new()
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
        .instance("totals", "r", &[("p", "running")], &[("x", "src")])
        .active("totals", "r", active)
        .build()
}

/// What a fresh store computes for `plan` from `rows`, for comparing a
/// store whose bounds changed with one that always had them.
fn fresh(plan: Plan, rows: Vec<escapement::series::Row>, stream: &str) -> Vec<(Time, f64)> {
    let dir = tempfile::tempdir().unwrap();
    let engine = manual(dir.path());
    write(&engine, "w", rows);
    activate(&engine, "p", plan);
    engine.step().unwrap();
    let found = numbers_of(&engine.snapshot(), stream);
    engine.close(true).unwrap();
    found
}

/// A sequential instance whose bounds move: when its start moves later,
/// the earlier windows are retracted and the first eligible one starts
/// from empty state; when it moves earlier again, or its end is extended
/// past a gap, the state carries forward through every later window.
/// Each result equals a fresh build under the same bounds.
#[test]
fn a_running_total_follows_its_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let engine = manual(dir.path());
    let readings: Vec<(Time, f64)> = (1..=10).map(|t| (t, t as f64)).collect();
    let rows = || {
        readings
            .iter()
            .map(|&(t, x)| put("src", t, x))
            .collect::<Vec<_>>()
    };
    write(&engine, "w", rows());
    let steps = [
        Interval::ALL,
        Interval::new(5, UNBOUNDED_END),
        Interval::new(3, UNBOUNDED_END),
        Interval::new(3, 6),
        Interval::new(3, 9),
        Interval::new(UNBOUNDED_START, 2),
    ];
    for (n, active) in steps.into_iter().enumerate() {
        activate(&engine, &format!("p{n}"), running(active));
        engine.step().unwrap();
        let found = numbers_of(&engine.snapshot(), "running");
        assert_eq!(found, totals(&readings, active), "bounds {active:?}");
        assert_eq!(
            found,
            fresh(running(active), rows(), "running"),
            "bounds {active:?}"
        );
    }
    engine.close(true).unwrap();
}

/// A correction outside an instance's bounds evaluates and reads nothing;
/// one inside evaluates only the windows that read it.
#[test]
fn corrections_outside_the_bounds_evaluate_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, store) = opened(dir.path());
    let rows = vec![
        put("src", 1, 1.),
        put("src", 25, 2.),
        put("src", 45, 3.),
        put("src", 61, 4.),
    ];
    write(&engine, "w", rows);
    activate(&engine, "p", bounded(Interval::new(20, 50)));
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(20, 2.), (40, 3.)]);
    for (n, (t, evaluated)) in [(1, 0), (61, 0), (25, 1)].into_iter().enumerate() {
        write(&engine, &format!("c{n}"), vec![put("src", t, 10.)]);
        let epoch = engine.step().unwrap().unwrap();
        let note = &store.epochs(epoch - 1, 1).unwrap()[0];
        let report = &note.note.as_ref().unwrap().report["instances"]["t/a"];
        assert_eq!(
            report["evaluated"].as_u64().unwrap_or(0),
            evaluated,
            "at {t}: {report}"
        );
        assert_eq!(
            report["input_rows"].as_u64().unwrap_or(0),
            evaluated,
            "at {t}: {report}"
        );
    }
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(20, 10.), (40, 3.)]);
    drop(store);
    engine.close(true).unwrap();
}

/// While an input rebuilds from the start, a reader active only from 100
/// is held at 100, its first eligible window that reads the stale side,
/// not at the start of time.
#[test]
fn a_reader_is_held_only_from_its_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, store) = opened(dir.path());
    let rows = (0..30).map(|k| put("src", k * 10, 1.)).collect();
    write(&engine, "w", rows);
    let plan = |version: &str| {
        Builder(sums())
            .version("t", version)
            .template(
                "c",
                "copy",
                Window::instant(),
                &[("x", RoleSpec::span(0, 0))],
                &["p"],
            )
            .instance("c", "b", &[("p", "copied")], &[("x", "out")])
            .active("c", "b", Interval::new(100, UNBOUNDED_END))
            .build()
    };
    activate(&engine, "p1", plan("sum-1"));
    let before = engine.step().unwrap().unwrap();
    activate(&engine, "p2", plan("sum-2"));
    let last = engine.step().unwrap().unwrap();
    // The live pass that applies the redefinition only gives `t/a` its
    // record; the build passes bring it.
    let applied = (before + 1..=last)
        .map(|n| store.maintenance(n).unwrap())
        .find(|r| r.contains_key(&InstanceId::new("t", "a")))
        .expect("a pass applied the redefinition");
    assert_eq!(
        applied[&InstanceId::new("t", "a")].frontier,
        UNBOUNDED_START
    );
    assert_eq!(applied[&InstanceId::new("c", "b")].frontier, 100);
    assert!(store.maintenance(last).unwrap().is_empty());
    let copied = numbers_of(&engine.snapshot(), "copied");
    assert_eq!(copied.first(), Some(&(100, 1.)));
    drop(store);
    engine.close(true).unwrap();
}

/// Bounds with no readings in them, or wholly in the future, build at
/// once and leave no record; readings that later arrive inside them are
/// evaluated by live passes like any other.
#[test]
fn bounds_without_readings_finish_and_wait_for_them() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, store) = opened(dir.path());
    write(&engine, "w", vec![put("src", 1, 1.), put("src", 15, 2.)]);
    for (n, active) in [Interval::new(100, 200), Interval::new(1_000, UNBOUNDED_END)]
        .into_iter()
        .enumerate()
    {
        activate(&engine, &format!("p{n}"), bounded(active));
        let epoch = engine.step().unwrap().unwrap();
        assert!(store.maintenance(epoch).unwrap().is_empty(), "{active:?}");
        assert!(
            numbers_of(&engine.snapshot(), "out").is_empty(),
            "{active:?}"
        );
    }
    write(
        &engine,
        "late",
        vec![put("src", 1_005, 3.), put("src", 995, 4.)],
    );
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(1_000, 3.)]);
    drop(store);
    engine.close(true).unwrap();
}

/// A live turn that retracts windows that left the bounds, and fails
/// without naming a window, keeps its frontier before the retraction: the
/// retry removes them, and the result equals a fresh build.
#[test]
fn a_failed_turn_keeps_its_retraction_to_do() {
    let dir = tempfile::tempdir().unwrap();
    let rows = || {
        (0..8)
            .map(|k| put("src", k * 10 + 5, 1.))
            .collect::<Vec<_>>()
    };
    let open = |windows| {
        let mut settings = settings(true);
        settings.repair.limits.windows = windows;
        let store = Arc::new(DuckStore::open(dir.path(), &Options::default()).unwrap());
        Engine::open(store, executors(&Raising::default()), settings).unwrap()
    };
    let engine = open(u64::MAX);
    write(&engine, "w", rows());
    activate(&engine, "p1", sums());
    engine.step().unwrap();
    engine.close(true).unwrap();

    // One activation narrows the start and changes the binding's context,
    // which dirties every eligible window: more than the epoch's
    // one-window limit, a failure that names no window.
    let narrow = Interval::new(30, UNBOUNDED_END);
    let mut plan = bounded(narrow);
    let binding = plan.bindings.iter().next().unwrap().clone();
    plan.bindings.remove(&binding);
    plan.bindings.insert(binding.with_context("recalibrated"));
    let engine = open(1);
    activate(&engine, "p2", plan.clone());
    engine.step().unwrap();
    let failed = engine.snapshot().epoch();
    engine.close(true).unwrap();

    let engine = open(u64::MAX);
    let status = &engine.epochs(failed - 1, 1).unwrap()[0];
    let report = &status.note.as_ref().unwrap().report["instances"]["t/a"];
    assert_eq!(report["status"], "failed", "{report}");
    engine
        .retry(
            RequestId::new("admin", "retry"),
            [InstanceId::new("t", "a")].into(),
        )
        .unwrap();
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        fresh(plan, rows(), "out")
    );
    engine.close(true).unwrap();
}

const CRASH_PATH: &str = "ESCAPEMENT_TEMPORAL_CRASH_PATH";
const CRASH_AT: &str = "ESCAPEMENT_TEMPORAL_CRASH_AT";
const CRASH_PHASE: &str = "ESCAPEMENT_TEMPORAL_CRASH_PHASE";

/// `t/a`, sums in buckets of 10, and `totals/r`, a running total, both of
/// `src` and both active over `active`.
fn both(active: Interval) -> Plan {
    Builder(running(active))
        .template(
            "t",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .active("t", "a", active)
        .build()
}

/// Passes of a few rows, so that a build takes many.
fn small() -> escapement::Settings {
    let mut settings = settings(true);
    settings.repair.pass_rows = 12;
    settings.repair.build_bucket = 10;
    settings
}

/// One reading of 1 at every fourth time in [0, 400).
fn evens() -> Vec<escapement::series::Row> {
    (0..100).map(|k| put("src", 4 * k, 1.)).collect()
}

/// The child of [`a_bounded_build_survives_process_exit`]: steps the store
/// at `CRASH_PATH` and exits inside its `CRASH_AT`th publication, before
/// the commit (73) or after it (74).
#[test]
fn temporal_crash_worker() {
    let Some(path) = std::env::var_os(CRASH_PATH) else {
        return;
    };
    let at: usize = std::env::var(CRASH_AT).unwrap().parse().unwrap();
    let before = std::env::var(CRASH_PHASE).unwrap() == "before";
    let store = Arc::new(DuckStore::open(Path::new(&path), &Options::default()).unwrap());
    let hook = store.clone();
    let count = std::sync::atomic::AtomicUsize::new(0);
    let store = crate::common::faulty::Faulty::with_publisher(store, move |epoch, publication| {
        if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 < at {
            return hook.publish(epoch, publication);
        }
        hook.publish_with(epoch, publication, &mut || {
            if before {
                crate::common::exit_now(73);
            }
            Ok(())
        })?;
        crate::common::exit_now(74);
    });
    let engine = Engine::open(store, executors(&Raising::default()), small()).unwrap();
    while engine.step().unwrap().is_some() {}
    panic!("expected an exit during publication {at}");
}

/// A process that exits in the middle of the build that moves bounded
/// instances from [150, 250) to [100, 200), before or after a build pass
/// commits, leaves a store that finishes the build once reopened: the
/// windows from 100 are evaluated, the running total starting from
/// nothing at 100, the outputs from 200 are retracted, and nothing outside
/// the bounds is left. Both equal a fresh build under the new bounds.
#[test]
fn a_bounded_build_survives_process_exit() {
    let old = Interval::new(150, 250);
    let new = Interval::new(100, 200);
    let (built, expected) = (fresh_all(both(old)), fresh_all(both(new)));
    let open = |dir: &Path| {
        let store = Arc::new(DuckStore::open(dir, &Options::default()).unwrap());
        let engine = Engine::open(store.clone(), executors(&Raising::default()), small());
        (engine.unwrap(), store)
    };
    for phase in ["before", "after"] {
        for at in [3, 5] {
            let dir = tempfile::tempdir().unwrap();
            let (engine, store) = open(dir.path());
            drop(store);
            write(&engine, "w", evens());
            activate(&engine, "p1", both(old));
            while engine.step().unwrap().is_some() {}
            assert_eq!(outputs(&engine), built);
            activate(&engine, "p2", both(new));
            engine.close(false).unwrap();

            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "engine::temporal::temporal_crash_worker"])
                .env(CRASH_PATH, dir.path())
                .env(CRASH_AT, at.to_string())
                .env(CRASH_PHASE, phase)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(if phase == "before" { 73 } else { 74 }),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );

            let (engine, store) = open(dir.path());
            let published = store.published().unwrap();
            assert!(
                !store.maintenance(published).unwrap().is_empty(),
                "{phase} {at}: the exit came after the build"
            );
            drop(store);
            while engine.step().unwrap().is_some() {}
            let (out, running) = outputs(&engine);
            assert!(out.iter().chain(&running).all(|(t, _)| new.contains(*t)));
            assert_eq!((out, running), expected, "{phase} {at}");
            engine.close(true).unwrap();
        }
    }
}

/// The readings of `out` and of `running`.
type Both = (Vec<(Time, f64)>, Vec<(Time, f64)>);

/// The two outputs of [`both`].
fn outputs(engine: &Engine) -> Both {
    let snapshot = engine.snapshot();
    (
        numbers_of(&snapshot, "out"),
        numbers_of(&snapshot, "running"),
    )
}

/// [`outputs`] of a fresh store given [`evens`] and `plan`.
fn fresh_all(plan: Plan) -> Both {
    (
        fresh(plan.clone(), evens(), "out"),
        fresh(plan, evens(), "running"),
    )
}
