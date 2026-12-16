//! A reader of Q1 owns its physical generation while the maintenance
//! connection settles Q2 and Q3. Q4 races that cut. Q5 is a no-op.
//! All changes go through the public DuckStore publication transaction.

mod durability;
mod physical;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod resources;

use super::layout10_oracle::{Datum, Oracle, Write, hand_trace};
use crate::common::store::streams;
use crate::engine::layout10_crash::{crash_child, pause, run_child};
use escapement::geometry::Interval;
use escapement::series::{
    Changes, Edge, End, Op, Publication, Store, StreamId, StreamKind, Value, Values,
    changed_from_touched, view,
};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy, Upkeep};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

fn value(datum: Datum) -> Value {
    match datum {
        Datum::Number(x) => Value::Number(x),
        Datum::Text(s) => Value::Text(s.into()),
    }
}

/// Supply the cursor explicitly to simulate a caught-up evaluator.
fn publish(store: &DuckStore, model: &mut Oracle, q: u64, writes: &[Write]) {
    let mutations = writes
        .iter()
        .map(|op| match *op {
            Write::Put(time, x) => Op::Put {
                stream: StreamId(0),
                time,
                value: value(x),
            },
            Write::Delete(start, end) => Op::Delete {
                stream: StreamId(0),
                interval: Interval::new(start, end),
            },
        })
        .collect::<Vec<_>>();
    let mut changes = Changes::new(q - 1);
    view::apply(store, &mut changes, &mutations).unwrap();
    assert_eq!(changes.len(), model.apply(q, writes));
    let names = if q == 1 { streams(1) } else { Vec::new() };
    store
        .publish(q, &Publication::new(&names, &changes).evaluating(q))
        .unwrap();
}

/// No direct catalog query participates in the logical comparison.
fn check(store: &DuckStore, model: &Oracle, q: u64) {
    check_retained(store, model, 0, q);
}

/// Pruning drops closed versions but preserves the original start of
/// every version still visible at the retention floor.
fn check_retained(store: &DuckStore, model: &Oracle, floor: u64, q: u64) {
    let requests = [(StreamId(0), Interval::ALL)];
    let expected = model
        .rows(q)
        .into_iter()
        .map(|(t, v)| (t, value(v)))
        .collect::<Vec<_>>();
    let actual = store
        .range(q, &requests, None)
        .unwrap()
        .into_iter()
        .map(|r| (r.time, r.value))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected, "Q{q}");
    let newest = Edge {
        stream: StreamId(0),
        interval: Interval::ALL,
        limit: 1,
        end: End::Newest,
    };
    let numbers = store.edges(q, &[newest], Some(Values::Number)).unwrap();
    assert_eq!(
        numbers.last().map(|r| r.reading.time),
        expected
            .iter()
            .rev()
            .find(|(_, v)| matches!(v, Value::Number(_)))
            .map(|r| r.0)
    );
    let versions = store
        .versions(q, None, Interval::ALL, None)
        .unwrap()
        .into_iter()
        .map(|v| (v.time, v.value, v.since, v.until))
        .collect::<Vec<_>>();
    assert_eq!(
        versions,
        model
            .versions(q)
            .into_iter()
            .filter(|(_, _, _, until)| until.is_none_or(|end| end > floor))
            .map(|(t, x, s, u)| (t, value(x), s, u))
            .collect::<Vec<_>>()
    );
}

/// The five epochs change 2, 2, 2, 1 and 0 keys. A one-row cut keeps
/// oversized epochs whole. A four-row cut can combine two epochs even
/// with a one-row wake threshold. The last cut includes the no-op.
#[test]
fn settlement_budget_is_independent_of_the_wake_threshold() {
    for (trigger, budget, cuts) in [
        (100, 1, vec![(1, 5), (2, 3), (3, 1), (5, 0)]),
        (1, 4, vec![(2, 3), (5, 0)]),
    ] {
        let parent = tempfile::tempdir().unwrap();
        let options = Options {
            storage: StoragePolicy {
                change_log_rows: trigger,
                settlement_rows: budget,
                seal_after: None,
                ..Default::default()
            },
            ..Default::default()
        };
        let store = DuckStore::open(&parent.path().join("store"), &options).unwrap();
        let mut model = Oracle::default();
        for (i, writes) in hand_trace(0).iter().enumerate() {
            publish(&store, &mut model, i as u64 + 1, writes);
        }
        assert_eq!(store.backlog(), (7, trigger));
        for (settled, remaining) in cuts {
            assert!(store.maintain_once(5, true).unwrap());
            assert_eq!(store.physical().unwrap().settled, settled);
            assert_eq!(store.backlog(), (remaining, trigger));
            check(&store, &model, 5);
        }
        let work = store.physical().unwrap().upkeep;
        assert_eq!(work.settled_rows, 7);
        assert_eq!(work.cuts, if budget == 1 { 4 } else { 2 });
        store.settle(5).unwrap();
        assert_eq!(store.physical().unwrap().upkeep, work);
        for q in 1..5 {
            check(&store, &model, q);
        }
    }
}

#[test]
fn crossing_stream_survives_replacement_and_relocation() {
    let parent = tempfile::tempdir().unwrap();
    let source = parent.path().join("source");
    let backup = parent.path().join("backup");
    let (read, reader) = pause("read.paths");
    let (cut, settler) = pause("settle.cut");
    let arm_read = Arc::new(AtomicBool::new(false));
    let arm_cut = Arc::new(AtomicBool::new(false));
    let on_read = arm_read.clone();
    let on_cut = arm_cut.clone();
    let mut options = Options {
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(1),
            ..Default::default()
        },
        hooks: Hooks::new(
            Arc::new(|| 1),
            Arc::new(move |phase| {
                if on_read.load(Ordering::SeqCst) {
                    read(phase)?;
                }
                if on_cut.load(Ordering::SeqCst) {
                    cut(phase)?;
                }
                Ok(())
            }),
        ),
        ..Default::default()
    };
    let store = DuckStore::open(&source, &options).unwrap();
    let trace = hand_trace(0);
    let mut model = Oracle::default();
    publish(&store, &mut model, 1, &trace[0]);
    store.settle(1).unwrap();
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-10, 0), false)
            .unwrap()
    );
    let relative: String = store
        .connection()
        .unwrap()
        .query_row("SELECT path FROM segments", [], |r| r.get(0))
        .unwrap();
    let old = source.join(relative);
    assert!(old.is_file());
    // Compare the catalog with the footer and with the unsealed side
    // before any correction has a chance to mask a routing error.
    {
        let db = store.connection().unwrap();
        let manifest: (i64, i64, i64) = db
            .query_row(
                "SELECT s.n,s.row_groups,r.n FROM segments s JOIN stream_ranges r USING(file_id)
             WHERE s.lo=-10 AND s.hi=0 AND r.stream=0 AND r.first_time=-1 AND r.last_time=-1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(manifest, (1, 1, 1));
        let footer: (i64, i64) = db
            .query_row(
                "SELECT num_rows,num_row_groups FROM parquet_file_metadata(?)",
                [old.to_str().unwrap()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(footer, (manifest.0, manifest.1));
        let native: String = db
            .query_row(
                "SELECT native_table FROM spans WHERE lo=0 AND hi=10",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let row: (i64, i64) = db
            .query_row(
                &format!("SELECT count(*),min(event_time) FROM {native}"),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (1, 0));
    }
    check(&store, &model, 1);
    std::thread::scope(|scope| {
        arm_read.store(true, Ordering::SeqCst);
        let stream = scope.spawn(|| {
            store
                .stream_range(1, &[StreamId(0)], Interval::ALL, false, None, 1)
                .unwrap()
                .unwrap()
                .flat_map(|page| page.unwrap())
                .map(|r| (r.time, r.value))
                .collect::<Vec<_>>()
        });
        reader.wait();
        publish(&store, &mut model, 2, &trace[1]);
        publish(&store, &mut model, 3, &trace[2]);
        check(&store, &model, 2);
        check(&store, &model, 3);
        arm_cut.store(true, Ordering::SeqCst);
        let worker = scope.spawn(|| store.settle(3).unwrap());
        settler.wait();
        publish(&store, &mut model, 4, &trace[3]);
        settler.resume();
        worker.join().unwrap();
        check(&store, &model, 4);
        assert_eq!(
            store.changed_since(1, 4).unwrap()[&StreamId(0)],
            (5, changed_from_touched([-5, -1, 0]))
        );
        assert_eq!(
            store
                .connection()
                .unwrap()
                .query_row("SELECT since FROM change_log", [], |r| r.get::<_, u64>(0))
                .unwrap(),
            4
        );
        store.settle(4).unwrap();
        assert_eq!(store.collect_retired().unwrap(), 0);
        assert!(old.is_file());
        reader.resume();
        assert_eq!(
            stream.join().unwrap(),
            [(-1, Value::Number(90.)), (0, Value::Number(100.))]
        );
    });
    assert_eq!(store.collect_retired().unwrap(), 2);
    assert!(!old.exists());
    publish(&store, &mut model, 5, &trace[4]);
    assert_eq!(store.published().unwrap(), 5);
    let pending: i64 = store
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM change_log", [], |r| r.get(0))
        .unwrap();
    assert_eq!(pending, 0);
    store.settle(5).unwrap();
    assert_eq!(
        store.changed_since(1, 4).unwrap()[&StreamId(0)],
        (5, changed_from_touched([-5, -1, 0]))
    );
    assert!(store.backup(&source.join("nested")).is_err());
    assert_eq!(store.backup(&backup).unwrap(), 5);
    drop(store);
    options.hooks = Hooks::default();
    let moved = parent.path().join("relocated");
    std::fs::rename(&source, &moved).unwrap();
    for path in [backup, moved] {
        let reopened = DuckStore::open(&path, &options).unwrap();
        for q in 1..=5 {
            check(&reopened, &model, q);
        }
    }
}

/// A stale reader can be the first caller to ask for the time bounds.
/// Its snapshot must never narrow the next epoch's edge search.
#[test]
fn first_edge_search_races_publication() {
    let parent = tempfile::tempdir().unwrap();
    let (hook, reader) = pause("read.snapshot");
    let armed = Arc::new(AtomicBool::new(false));
    let active = armed.clone();
    let options = Options {
        hooks: Hooks::new(
            Arc::new(|| 1),
            Arc::new(move |phase| {
                if active.load(Ordering::SeqCst) {
                    hook(phase)?;
                }
                Ok(())
            }),
        ),
        ..Default::default()
    };
    let store = DuckStore::open(&parent.path().join("source"), &options).unwrap();
    let mut model = Oracle::default();
    publish(&store, &mut model, 1, &hand_trace(0)[0]);
    let newest = |q| {
        let request = Edge {
            stream: StreamId(0),
            interval: Interval::ALL,
            limit: 1,
            end: End::Newest,
        };
        store.edges(q, &[request], None).unwrap()[0].reading.time
    };
    std::thread::scope(|scope| {
        armed.store(true, Ordering::SeqCst);
        let old = scope.spawn(|| newest(1));
        reader.wait();
        publish(&store, &mut model, 2, &[Write::Put(9, Datum::Number(20.))]);
        reader.resume();
        assert_eq!(old.join().unwrap(), 0);
    });
    assert_eq!(newest(2), 9);
}

/// Pruning can overtake settlement. Reconstructing the chain from the log
/// and materializing it later must both respect the same retention floor.
#[test]
fn expired_versions_stay_expired_across_settlement() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("store");
    let options = Options::default();
    let store = DuckStore::open(&path, &options).unwrap();
    let trace = hand_trace(0);
    let mut model = Oracle::default();
    publish(&store, &mut model, 1, &trace[0]);
    store.settle(1).unwrap();
    publish(&store, &mut model, 2, &trace[1]);
    publish(&store, &mut model, 3, &trace[2]);
    store.prune(2).unwrap();
    let verify = |store: &DuckStore| {
        assert!(store.versions(1, None, Interval::ALL, None).is_err());
        let versions = store.versions(3, None, Interval::ALL, None).unwrap();
        assert_eq!(
            versions
                .into_iter()
                .map(|v| (v.time, v.since, v.until))
                .collect::<Vec<_>>(),
            [(-5, 3, None), (-1, 2, Some(3)), (0, 2, None)]
        );
    };
    verify(&store);
    store.settle(3).unwrap();
    verify(&store);
    drop(store);
    verify(&DuckStore::open(&path, &options).unwrap());
}

/// A closed store can have both the retired generation and its identity
/// journal outstanding. Neither belongs to the verified copy. Repack
/// leaves this cleanup to the next ordinary startup of the source.
#[test]
fn backup_and_repack_exclude_pending_retirements() {
    let parent = tempfile::tempdir().unwrap();
    let source = parent.path().join("source");
    let backup = parent.path().join("backup");
    let repack = parent.path().join("repack");
    let options = Options {
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(0),
            ..Default::default()
        },
        ..Default::default()
    };
    let store = DuckStore::open(&source, &options).unwrap();
    let trace = hand_trace(0);
    let mut model = Oracle::default();
    publish(&store, &mut model, 1, &trace[0]);
    store.settle(1).unwrap();
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-10, 0), false)
            .unwrap()
    );
    publish(&store, &mut model, 2, &trace[1]);
    store.settle(2).unwrap();
    let retired: String = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT path FROM retired_segments JOIN staged_segments USING(file_id)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(store.backup(&backup).unwrap(), 2);
    drop(store);
    assert_eq!(
        DuckStore::repack(&source, &repack, &options).unwrap().epoch,
        2
    );
    for path in [&backup, &repack] {
        assert!(!path.join(&retired).exists());
        // Check the copy before normal startup could finish any cleanup.
        let catalog = duckdb::Connection::open(path.join("catalog.duckdb")).unwrap();
        let pending: u64 = catalog.query_row(
            "SELECT (SELECT count(*) FROM staged_segments) + (SELECT count(*) FROM retired_segments)",
            [], |r| r.get(0)
        ).unwrap();
        assert_eq!(pending, 0);
        drop(catalog);
        let copy = DuckStore::open(path, &options).unwrap();
        check(&copy, &model, 1);
        check(&copy, &model, 2);
    }
    assert!(source.join(&retired).is_file());
    let restored = DuckStore::open(&source, &options).unwrap();
    assert!(!source.join(&retired).exists());
    check(&restored, &model, 2);
}

/// A dead owner can leave private staging bytes. Only a completed backup
/// may have the requested name and it must reopen without its source.
#[test]
fn backup_crash_exposes_only_a_verified_destination() {
    let mut options = Options {
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(0),
            ..Default::default()
        },
        ..Default::default()
    };
    if let Some((source, hook)) = crash_child() {
        options.hooks = Hooks::new(Arc::new(|| 1), hook);
        let store = DuckStore::open(&source, &options).unwrap();
        store.backup(&source.with_file_name("backup")).unwrap();
        panic!("did not reach the requested backup phase");
    }
    for phase in [
        "backup.pinned",
        "backup.copied",
        "backup.before_publish",
        "backup.published",
    ] {
        let parent = tempfile::tempdir().unwrap();
        let source = parent.path().join("source");
        let backup = parent.path().join("backup");
        let store = DuckStore::open(&source, &options).unwrap();
        let mut model = Oracle::default();
        let trace = hand_trace(0);
        publish(&store, &mut model, 1, &trace[0]);
        store.settle(1).unwrap();
        assert!(
            store
                .seal(StreamKind::Source, Interval::new(-10, 0), false)
                .unwrap()
        );
        publish(&store, &mut model, 2, &trace[1]);
        drop(store);
        run_child(
            "store::layout10::backup_crash_exposes_only_a_verified_destination",
            &source,
            phase,
        );
        assert_eq!(backup.exists(), phase == "backup.published", "{phase}");
        for _ in 0..2 {
            let store = DuckStore::open(&source, &options).unwrap();
            check(&store, &model, 1);
            check(&store, &model, 2);
        }
        if !backup.exists() {
            let store = DuckStore::open(&source, &options).unwrap();
            assert_eq!(store.backup(&backup).unwrap(), 2);
        }
        std::fs::rename(&source, parent.path().join("unavailable")).unwrap();
        let copy = DuckStore::open(&backup, &options).unwrap();
        check(&copy, &model, 1);
        check(&copy, &model, 2);
        copy.settle(2).unwrap();
        check(&copy, &model, 2);
    }
}

/// Terminate a separate owner without dropping DuckDB. The logical view
/// must agree on both sides of the physical commit, while the manifest,
/// settled epoch and remaining log must all describe the same side.
#[test]
fn replacement_crash_recovers_one_complete_generation() {
    let mut options = Options {
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(0),
            ..Default::default()
        },
        ..Default::default()
    };
    if let Some((path, hook)) = crash_child() {
        options.hooks = Hooks::new(Arc::new(|| 1), hook);
        let store = DuckStore::open(&path, &options).unwrap();
        store.settle(2).unwrap();
        store.collect_retired().unwrap();
        panic!("did not reach the requested swap phase");
    }
    let trace = hand_trace(0);
    for phase in [
        "stage.before",
        "stage.registered",
        "stage.written",
        "stage.synced",
        "stage.renamed",
        "stage.dest_synced",
        "stage.dir_synced",
        "swap.index",
        "swap.history",
        "swap.log_deleted",
        "swap.before_commit",
        "swap.committed",
        "gc.before_unlink",
        "gc.unlinked",
        "gc.dir_synced",
    ] {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("source");
        let mut model = Oracle::default();
        let store = DuckStore::open(&path, &options).unwrap();
        publish(&store, &mut model, 1, &trace[0]);
        store.settle(1).unwrap();
        assert!(
            store
                .seal(StreamKind::Source, Interval::new(-10, 0), false)
                .unwrap()
        );
        publish(&store, &mut model, 2, &trace[1]);
        let physical = |store: &DuckStore| -> (String, u64, u64, u64) {
            store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT file_id,settled,(SELECT count(*) FROM change_log),u.generation
                 FROM segments,upkeep_state u",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .unwrap()
        };
        let (old, _, _, generation) = physical(&store);
        drop(store);
        run_child(
            "store::layout10::replacement_crash_recovers_one_complete_generation",
            &path,
            phase,
        );
        // A second startup must be idempotent before any retry repairs
        // the log or creates another generation.
        for _ in 0..2 {
            let store = DuckStore::open(&path, &options).unwrap();
            let (active, settled, rows, version) = physical(&store);
            assert_eq!(
                path.join("staging").read_dir().unwrap().count(),
                0,
                "{phase}"
            );
            assert_eq!(
                path.join("segments/sources").read_dir().unwrap().count(),
                1,
                "{phase}"
            );
            let pending: u64 = store.connection().unwrap().query_row(
                "SELECT (SELECT count(*) FROM staged_segments) + (SELECT count(*) FROM retired_segments)",
                [], |r| r.get(0)
            ).unwrap();
            assert_eq!(pending, 0, "{phase}");
            if phase == "swap.committed" || phase.starts_with("gc.") {
                assert_ne!(active, old);
                assert_eq!((settled, rows, version), (2, 0, generation + 1), "{phase}");
            } else {
                assert_eq!(active, old);
                assert_eq!((settled, rows, version), (1, 2, generation), "{phase}");
            }
            check(&store, &model, 1);
            check(&store, &model, 2);
        }
        let store = DuckStore::open(&path, &options).unwrap();
        store.settle(2).unwrap();
        publish(&store, &mut model, 3, &trace[2]);
        assert_eq!(store.settle(3).unwrap(), generation + 2);
        drop(store);
        let reopened = DuckStore::open(&path, &options).unwrap();
        for q in 1..=3 {
            check(&reopened, &model, q);
        }
    }
}
