//! Reopening the engine and its query history around committed and pending requests.

use crate::common::fixture::{
    Raising, activate, delete, executors, numbers_of, put, series, sums, text, write,
};
use crate::common::{Backend, fixture, reference, settings, versions};
use crate::support::MemoryStore;
use escapement::exec::{Attempt, Executor, Run};
use escapement::geometry::Interval;
use escapement::series::{Store, Value};
use escapement::store::{DuckStore, Options};
use escapement::{Engine, Error, Executors, RequestId, Snapshot};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn failed_prune_preserves_snapshots_and_allows_a_retry() {
    let store = crate::common::faulty::Faulty::new(Arc::new(MemoryStore::new()));
    let engine = Engine::open(store.clone(), reference(), settings(true)).unwrap();
    write(&engine, "initial", vec![put("a", 10, 1.0)]);
    engine.step().unwrap();
    let first = engine.snapshot();
    write(&engine, "corrected", vec![put("a", 10, 2.0)]);
    engine.step().unwrap();
    let head = engine.snapshot().epoch();

    store.fail("prune", 1);
    assert!(engine.prune(head).is_err());
    assert_eq!(numbers_of(&first, "a"), [(10, 1.0)]);
    assert_eq!(engine.status().retention, store.retention().unwrap());
    let first_epoch = first.epoch();
    assert_eq!(engine.prune(head).unwrap(), first_epoch);
    drop(first);

    // Pruning stops at the cursor: the next pass reads what changed
    // since it.
    let evaluated = engine.status().evaluated;
    assert!(evaluated > first_epoch && evaluated < head);
    assert_eq!(engine.prune(head).unwrap(), evaluated);
    assert!(engine.snapshot_at(first_epoch).is_err());
}

#[test]
fn changed_ranges_include_deletions_and_respect_the_pinned_epoch() {
    let mut backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    write(
        &engine,
        "initial",
        vec![put("a", 10, 1.0), put("a", 11, 1.0)],
    );
    engine.step().unwrap();
    write(
        &engine,
        "changes",
        vec![
            put("a", 10, 2.0),
            delete("a", 11),
            put("a", 100, 1.0),
            put("b", 30, 1.0),
        ],
    );
    engine.step().unwrap();
    write(&engine, "later", vec![put("a", 20, 1.0)]);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(true));
    // Each step's source epoch is followed by its pass: "changes" is
    // epoch 3, and "later" epoch 5, with its pass at 6.
    let pinned = engine.snapshot_at(3).unwrap();
    let latest = engine.snapshot();
    let bounds = |snap: &Snapshot| {
        snap.changed_since(1, Some(&["a"])).unwrap()["a"]
            .iter()
            .copied()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        bounds(&pinned),
        [Interval::new(10, 12), Interval::new(100, 101)]
    );
    assert_eq!(
        bounds(&latest),
        [
            Interval::new(10, 12),
            Interval::new(20, 21),
            Interval::new(100, 101)
        ]
    );
    assert!(pinned.changed_since(3, Some(&["a"])).unwrap().is_empty());
    assert!(pinned.changed_since(4, Some(&["a"])).is_err());
    assert!(engine.snapshot_at(7).is_err());
}

#[test]
fn replay_preserves_version_intervals_and_derives_the_original_feed() {
    let mut backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    write(&engine, "initial", vec![put("a", 1, 10.0)]);
    engine.step().unwrap();
    let pinned = engine.snapshot();
    write(&engine, "change-back-first", vec![put("a", 1, 12.0)]);
    write(&engine, "change-back-second", vec![put("a", 1, 10.0)]);
    engine.step().unwrap();
    write(&engine, "correct", vec![put("a", 1, 20.0)]);
    engine.step().unwrap();
    write(&engine, "delete", vec![delete("a", 1)]);
    engine.step().unwrap();
    write(&engine, "reinsert", vec![put("a", 1, 30.0)]);
    engine.step().unwrap();
    assert_eq!(numbers_of(&pinned, "a"), vec![(1, 10.0)]);
    drop(pinned);
    // Each step's source epoch is followed by its pass.
    let expected = [(10.0, 1, Some(5)), (20.0, 5, Some(7)), (30.0, 9, None)]
        .map(|(x, s, u)| ("a".into(), 1, Value::Number(x), s, u));
    assert_eq!(versions(&engine.snapshot(), None, None), expected);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(true));
    assert_eq!(versions(&engine.snapshot(), None, None), expected);
    let (ten, twenty, thirty) = (Some(10.0), Some(20.0), Some(30.0));
    for (epoch, value) in [
        None, ten, ten, ten, ten, twenty, twenty, None, None, thirty, thirty,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            numbers_of(&engine.snapshot_at(epoch as u64).unwrap(), "a"),
            value.map(|x| (1, x)).into_iter().collect::<Vec<_>>()
        );
    }
    assert_eq!(versions(&engine.snapshot(), None, Some(5)), expected[1..]);
}

struct RecoveryOnly;

impl Executor for RecoveryOnly {
    fn evaluate(&self, _: &Run<'_>) -> Result<Attempt, escapement::exec::Error> {
        panic!("opening a store must not evaluate functions");
    }
}

#[test]
fn unified_log_replays_source_commands_and_derived_versions_without_execution() {
    let mut backend = Backend::duckdb();
    let open = |backend: &Backend| {
        Engine::open(
            backend.store(),
            executors(&Raising::default()),
            settings(true),
        )
        .unwrap()
    };
    let engine = open(&backend);
    write(
        &engine,
        "initial",
        vec![put("src", 1, 10.0), put("src", 2, 30.0)],
    );
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    let delete_range = || vec![("src".into(), Interval::new(i64::MIN, 3))];
    engine
        .write(
            RequestId::new("probe", "range-then-put"),
            delete_range(),
            vec![put("src", 2, 30.0)],
        )
        .unwrap();
    engine.step().unwrap();
    assert_eq!(
        versions(&engine.snapshot(), Some(&["src"]), None)
            .last()
            .unwrap()
            .3,
        1
    );
    engine
        .write(
            RequestId::new("probe", "remove-number"),
            delete_range(),
            vec![text("src", 4, "offline")],
        )
        .unwrap();
    let empty = write(&engine, "empty", vec![]);
    engine.step().unwrap();
    // This reading used to land one Float64 step lower when the log replayed it.
    let precise = f64::from_bits(0x47e2_ced3_1fff_ffff);
    let pending = write(&engine, "pending", vec![put("src", 5, precise)]);
    let feed = versions(&engine.snapshot(), None, None);
    let epochs = engine.epochs(0, 10).unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![], "{feed:?}");
    assert_eq!(backend.store().pending(0, 100).unwrap().len(), 1);
    engine.close(false).unwrap();
    backend.reopen();

    let engine = Engine::open(
        backend.store(),
        Executors::shared(Arc::new(RecoveryOnly)),
        settings(true),
    )
    .unwrap();
    assert_eq!(engine.status().applied, empty.sequence);
    assert_eq!(engine.status().pending(), 1);
    assert_eq!(
        write(&engine, "pending", vec![put("src", 5, precise)]),
        pending
    );
    let lower = f64::from_bits(precise.to_bits() - 1);
    assert!(matches!(
        engine.write(
            RequestId::new("probe", "pending"),
            vec![],
            vec![put("src", 5, lower)],
        ),
        Err(Error::Refused(_))
    ));
    assert_eq!(versions(&engine.snapshot(), None, None), feed);
    assert_eq!(engine.epochs(0, 10).unwrap(), epochs);
    engine.close(false).unwrap();
    let engine = open(&backend);
    // Three source epochs, each with its pass, and the build pass after
    // the activation's, came before.
    assert_eq!(engine.step().unwrap(), Some(9));
    assert_eq!(engine.epochs_of(&[pending]).unwrap(), [Some(8)]);
    assert_eq!(
        series(&engine.snapshot(), "src"),
        [(4, Value::text("offline")), (5, Value::Number(precise))]
    );
}

const PATH: &str = "ESCAPEMENT_ENGINE_RECOVERY_PATH";
const PHASE: &str = "ESCAPEMENT_ENGINE_RECOVERY_PHASE";

fn open_duck(path: &Path) -> Arc<DuckStore> {
    Arc::new(DuckStore::open(path, &Options::default()).unwrap())
}

#[test]
fn crash_worker() {
    let Some(path) = std::env::var_os(PATH) else {
        return;
    };
    let before = std::env::var(PHASE).unwrap() == "before";
    fixture::crash_duck(Path::new(&path), before);
}

#[test]
fn process_exit_before_and_after_commit_recovers_one_complete_epoch() {
    for phase in ["before", "after"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.duckdb");
        let open = || {
            Engine::open(
                open_duck(&path),
                executors(&Raising::default()),
                settings(true),
            )
            .unwrap()
        };
        let engine = open();
        write(
            &engine,
            "initial",
            vec![put("src", 1, 20.0), put("src", 3, 30.0)],
        );
        activate(&engine, "plan", sums());
        engine.step().unwrap();
        let original = versions(&engine.snapshot(), None, None);
        let receipt = write(&engine, "correct", vec![put("src", 3, 20.0)]);
        engine.close(false).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::recovery::crash_worker", "--nocapture"])
            .env(PATH, &path)
            .env(PHASE, phase)
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(if phase == "before" { 73 } else { 74 }),
            "{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        let engine = open();
        assert_eq!(
            write(&engine, "correct", vec![put("src", 3, 20.0)]),
            receipt
        );
        // The initial source epoch, its pass and the build pass came
        // first. The exit came in the correction's source epoch; its pass
        // is the step's either way.
        if phase == "before" {
            assert_eq!(engine.snapshot().epoch(), 3);
            assert_eq!(versions(&engine.snapshot(), None, None), original);
            assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [None]);
        } else {
            assert_eq!(engine.snapshot().epoch(), 4);
            assert_eq!(engine.snapshot().evaluated().unwrap(), 1);
            assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 50.0)]);
        }
        assert_eq!(engine.step().unwrap(), Some(5));
        assert_eq!(engine.step().unwrap(), None);
        assert_eq!(engine.snapshot().epoch(), 5);
        assert_eq!(numbers_of(&engine.snapshot(), "out"), vec![(0, 40.0)]);
        assert_eq!(engine.status().applied, receipt.sequence);
        assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(4)]);
        let history = engine.epochs(3, 10).unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            history[0].requests,
            Some((receipt.sequence, receipt.sequence))
        );
        assert_eq!((history[1].requests, history[1].evaluated), (None, 4));
        assert!(history.iter().all(|h| h.note.is_some()));
    }
}

#[test]
fn reopened_readings_match_published_snapshot_after_corrections_and_deletes() {
    let mut backend = Backend::duckdb();
    let engine = Engine::open(
        backend.store(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    write(
        &engine,
        "initial",
        vec![
            put("src", 1, 20.0),
            put("src", 3, 30.0),
            put("src", 12, 10.0),
        ],
    );
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    write(
        &engine,
        "correct",
        vec![put("src", 3, 20.0), put("src", 4, 21.0)],
    );
    engine.step().unwrap();
    write(&engine, "delete", vec![delete("src", 1), delete("src", 12)]);
    engine.step().unwrap();
    let expected = |snap: Snapshot| ["src", "out"].map(|s| numbers_of(&snap, s));
    let before = expected(engine.snapshot());
    assert_eq!(before[1], [(0, 41.0)]);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(true));
    assert_eq!(expected(engine.snapshot()), before);
}

#[test]
fn seals_reclaim_applied_request_payloads() {
    let mut backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    for round in 0..2 {
        for i in 0..20 {
            write(
                &engine,
                &format!("{round}-{i}"),
                (0..100).map(|t| put("src", t, 20.0)).collect(),
            );
        }
        let store = backend.store();
        assert_eq!(store.pending(0, 100).unwrap().len(), 20);
        engine.step().unwrap();
        assert!(store.pending(0, 100).unwrap().is_empty());
    }
    engine.close(false).unwrap();
    backend.reopen();
    assert!(backend.store().pending(0, 100).unwrap().is_empty());
    assert_eq!(backend.store().accepted().unwrap(), 40);
    assert_eq!(backend.store().applied().unwrap(), 40);
}

#[test]
fn retry_identities_are_kept_for_a_bounded_window() {
    let mut backend = Backend::duckdb();
    let mut limits = settings(true);
    limits.identities = 4;
    limits.max_pending = 4;
    let mut engine = backend.engine(limits.clone());
    let rows = |i| vec![put("src", i, i as f64)];
    let mut receipts = Vec::new();
    for i in 0..30 {
        receipts.push(write(&engine, &format!("r-{i}"), rows(i)));
        engine.step().unwrap();
        if i == 13 {
            engine.close(false).unwrap();
            backend.reopen();
            engine = backend.engine(limits.clone());
        }
    }
    for i in 26..30 {
        assert_eq!(
            write(&engine, &format!("r-{i}"), rows(i)),
            receipts[i as usize]
        );
        assert!(matches!(
            engine.write(
                RequestId::new("probe", format!("r-{i}")),
                vec![],
                rows(i + 1)
            ),
            Err(Error::Refused(_))
        ));
    }
    for i in [0, 14] {
        assert!(write(&engine, &format!("r-{i}"), rows(i)).sequence > receipts[29].sequence);
    }
}

#[test]
fn history_pages_resume_from_any_epoch_after_restart() {
    let mut backend = Backend::duckdb();
    let open = |backend: &Backend| {
        Engine::open(
            backend.store(),
            executors(&Raising::default()),
            settings(true),
        )
        .unwrap()
    };
    let mut engine = open(&backend);
    for index in 0..40 {
        write(
            &engine,
            &format!("flip-{index}"),
            vec![put("src", 1, if index % 2 == 0 { 21.0 } else { 20.0 })],
        );
        if index == 0 {
            activate(&engine, "plan", sums());
        }
        if index == 20 {
            activate(
                &engine,
                "redefined",
                fixture::Builder(sums()).version("t", "sum-2").build(),
            );
        }
        engine.step().unwrap();
        if index == 25 {
            engine.close(false).unwrap();
            backend.reopen();
            engine = open(&backend);
        }
    }
    let full = engine.epochs(0, 1000).unwrap();
    // Forty source epochs, each with its pass, and a build pass after each
    // activation's.
    assert_eq!(full.len(), 82);
    assert_eq!(full.iter().filter(|r| r.activated).count(), 2);
    assert!(full.iter().all(|r| r.note.is_some()));
    for from in [0, 1, 19, 21, 25, 39, 40, 51, 79, 80] {
        let mut cursor = from;
        let mut paged = Vec::new();
        for _ in 0..=full.len() {
            let page = engine.epochs(cursor, 7).unwrap();
            let Some(last) = page.last() else { break };
            cursor = last.epoch;
            paged.extend(page);
        }
        assert_eq!(paged, full[from as usize..], "cursor {from}");
    }
}

#[test]
fn versions_of_each_epoch_rebuild_the_history_after_reopen() {
    let mut backend = Backend::duckdb();
    let engine = Engine::open(
        backend.store(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    write(
        &engine,
        "initial",
        vec![put("src", 1, 20.0), put("src", 3, 30.0)],
    );
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    write(
        &engine,
        "correct",
        vec![put("src", 3, 20.0), delete("src", 1)],
    );
    let receipt = write(&engine, "more", vec![put("src", 15, 42.0)]);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = Engine::open(backend.store(), reference(), settings(true)).unwrap();
    let snapshot = engine.snapshot_after(receipt, Duration::ZERO).unwrap();
    let end = snapshot.epoch();
    let full = versions(&snapshot, None, None);
    let mut merged = std::collections::BTreeMap::new();
    for epoch in 1..=end {
        for row in versions(&engine.snapshot_at(epoch).unwrap(), None, Some(epoch - 1)) {
            merged.insert((row.0.clone(), row.1, row.3), row);
        }
    }
    assert_eq!(merged.into_values().collect::<Vec<_>>(), full);
    assert!(full.iter().any(|r| r.4.is_some()));
}
