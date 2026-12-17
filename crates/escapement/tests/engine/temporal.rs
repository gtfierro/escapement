//! Instance activity bounds (`docs/windows.md`, "Existence"): how a DuckDB
//! store holds them, and what bounded instances compute.
//!
//! A store keeps layout 10 until it first admits or publishes a bounded
//! plan, which adds the `instances` activity columns and sets layout 11 in
//! the same transaction, so that no build that reads only layout 10 ever
//! runs a bounded instance over all of history.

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

/// The catalog's layout and how many activity columns `instances` has,
/// read once no engine holds the directory.
fn layout(dir: &Path) -> (i32, i64) {
    let db = duckdb::Connection::open(dir.join("catalog.duckdb")).unwrap();
    let layout = db
        .query_row("SELECT layout FROM store_state", [], |r| r.get(0))
        .unwrap();
    let columns = db
        .query_row(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_name = 'instances' AND column_name LIKE 'active_%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    (layout, columns)
}

fn active_of(plan: &Plan) -> Interval {
    plan.instances[&InstanceId::new("t", "a")].active
}

/// A store whose plans have no bounds stays at layout 10, which the
/// 0.5.0a4 candidate reads.
#[test]
fn an_unbounded_store_keeps_layout_10() {
    let dir = tempfile::tempdir().unwrap();
    let engine = manual(dir.path());
    write(&engine, "w", vec![put("src", 1, 1.)]);
    activate(&engine, "p", sums());
    engine.step().unwrap();
    engine.close(true).unwrap();
    assert_eq!(layout(dir.path()), (10, 0));
}

/// Admitting a bounded plan moves the catalog to layout 11 before the
/// request is durable. The bounds survive publication, plan history and
/// reopening, and each epoch's plan keeps its own.
#[test]
fn bounds_persist_across_epochs_and_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, store) = opened(dir.path());
    write(&engine, "w", vec![put("src", 1, 1.)]);
    activate(&engine, "p1", sums());
    let unbounded = engine.step().unwrap().unwrap();
    let first = Interval::new(10, 30);
    activate(&engine, "p2", bounded(first));
    let layout_now: i32 = store
        .connection()
        .unwrap()
        .query_row("SELECT layout FROM store_state", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        layout_now, 11,
        "upgraded at admission, before the driver applies it"
    );
    drop(store);
    let narrow = engine.step().unwrap().unwrap();
    let later = Interval::new(UNBOUNDED_START, 20);
    activate(&engine, "p3", bounded(later));
    let last = engine.step().unwrap().unwrap();
    engine.close(true).unwrap();
    assert_eq!(layout(dir.path()), (11, 2));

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

/// A backup of a bounded store is a layout 11 store with the same plan.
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
    assert_eq!(layout(&target), (11, 2));
    let engine = manual(&target);
    assert_eq!(
        active_of(&engine.snapshot().plan().unwrap()),
        Interval::new(0, UNBOUNDED_END)
    );
    engine.close(true).unwrap();
}

/// A publication that bypasses admission, as a manual repair does,
/// upgrades the catalog in its own transaction.
#[test]
fn a_bounded_publication_upgrades_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let store = DuckStore::open(dir.path(), &Options::default()).unwrap();
    let plan = bounded(Interval::new(5, 50));
    let epoch = escapement::repair::Epoch::new(escapement::series::Changes::new(0))
        .adding(vec![escapement::series::NewStream {
            id: escapement::series::StreamId(0),
            name: "src".into(),
            kind: escapement::series::StreamKind::Source,
        }])
        .activating(&plan);
    escapement::repair::publish_sources(&store, &epoch).unwrap();
    assert_eq!(active_of(&store.plan(1).unwrap()), Interval::new(5, 50));
    drop(store);
    assert_eq!(layout(dir.path()), (11, 2));
}

/// A catalog whose layout and activity columns disagree is refused on
/// open rather than read with every instance unbounded.
#[test]
fn a_layout_without_its_columns_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    manual(dir.path()).close(true).unwrap();
    {
        let db = duckdb::Connection::open(dir.path().join("catalog.duckdb")).unwrap();
        db.execute_batch("UPDATE store_state SET layout = 11")
            .unwrap();
    }
    let err = DuckStore::open(dir.path(), &Options::default())
        .err()
        .expect("refused");
    assert!(err.to_string().contains("activity columns"), "{err}");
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
