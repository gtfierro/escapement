//! Instance activity bounds (`docs/windows.md`, "Existence"): how a DuckDB
//! store holds them, and what bounded instances compute.
//!
//! A store keeps layout 10 until it first admits or publishes a bounded
//! plan, which adds the `instances` activity columns and sets layout 11 in
//! the same transaction, so that no build that reads only layout 10 ever
//! runs a bounded instance over all of history.

use crate::common::fixture::{Builder, Raising, activate, executors, put, sums, write};
use crate::common::settings;
use escapement::Engine;
use escapement::geometry::{Interval, UNBOUNDED_END, UNBOUNDED_START};
use escapement::plan::{InstanceId, Plan};
use escapement::series::Store;
use escapement::store::{DuckStore, Options};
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
