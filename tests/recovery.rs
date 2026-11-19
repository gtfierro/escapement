#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{process::Command, sync::Arc};
use support::*;

fn open(path: &std::path::Path) -> Engine {
    Engine::open(path, Limits::default(), Arc::new(NativeExecutor)).unwrap()
}

#[test]
fn changed_ranges_include_deletions_and_respect_the_pinned_epoch() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("ranges.duckdb");
    let engine = open(&path);
    let put_at = |stream, time, data| Mutation::Put {
        key: Key::new(stream, time),
        data: Value::new(data),
    };
    ingest(
        &engine,
        "initial",
        vec![put_at(A, 10, 1.0), put_at(A, 11, 1.0)],
    );
    engine.step().unwrap();
    ingest(
        &engine,
        "changes",
        vec![
            put_at(A, 10, 2.0),
            Mutation::Delete {
                key: Key::new(A, 11),
            },
            put_at(A, i64::MAX, 1.0),
            put_at(B, 30, 1.0),
        ],
    );
    engine.step().unwrap();
    ingest(&engine, "later", vec![put_at(A, 20, 1.0)]);
    engine.step().unwrap();
    drop(engine);
    let engine = open(&path);
    let ranges = engine.changed_ranges(A, 1, 2).unwrap();
    let bounds: Vec<_> = ranges
        .iter()
        .map(|range| (range.start, range.end))
        .collect();
    assert_eq!(bounds, [(Some(10), Some(12)), (Some(i64::MAX), None)]);
    assert!(engine.changed_ranges(A, 2, 2).unwrap().is_empty());
    assert!(engine.changed_ranges(A, 2, 1).is_err());
    assert!(engine.changed_ranges(A, 2, 4).is_err());
}

#[test]
fn crash_worker() {
    let Ok(path) = std::env::var("ESCAPEMENT_TEST_DATABASE") else {
        return;
    };
    let engine = open(std::path::Path::new(&path));
    if std::env::var("ESCAPEMENT_TEST_PHASE").unwrap() == "before" {
        engine.step_at_commit(|| std::process::exit(73)).unwrap();
    } else {
        engine.step().unwrap();
        std::process::exit(74); // No destructors/checkpoint on either path.
    }
}

#[test]
fn process_exit_before_and_after_commit_recovers_one_complete_epoch() {
    for phase in ["before", "after"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.duckdb");
        let engine = open(&path);
        engine
            .submit("admin", "plan", Request::Activate { plan: plan(false) })
            .unwrap();
        ingest(&engine, "initial", vec![put(A, 1, 20.0), put(B, 3, 30.0)]);
        engine.step().unwrap();
        let original_changes = engine.changes(0, 0, 1000).unwrap().len();
        let receipt = ingest(&engine, "correct", vec![put(B, 3, 20.0)]);
        drop(engine);
        let result = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crash_worker", "--nocapture"])
            .env("ESCAPEMENT_TEST_DATABASE", &path)
            .env("ESCAPEMENT_TEST_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(if phase == "before" { 73 } else { 74 }),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let engine = open(&path);
        assert_eq!(ingest(&engine, "correct", vec![put(B, 3, 20.0)]), receipt);
        if phase == "before" {
            assert_eq!(engine.snapshot().unwrap().epoch, 1);
            assert_eq!(value(&engine.snapshot().unwrap(), R), Some(25.0));
            assert_eq!(engine.changes(0, 0, 1000).unwrap().len(), original_changes);
            assert_eq!(engine.epochs(0, 1000).unwrap().len(), 1);
            engine.step().unwrap();
        } else {
            assert!(engine.step().unwrap().is_none());
        }
        assert_eq!(engine.snapshot().unwrap().epoch, 2);
        assert_eq!(engine.snapshot().unwrap().applied, receipt.sequence);
        assert_eq!(value(&engine.snapshot().unwrap(), R), Some(20.0));
        // The correction re-evaluates R's mean, its alarm and the building
        // total; the alarm stays clear, so only two operators changed rows.
        let history = engine.epochs(1, 10).unwrap();
        assert_eq!(history.len(), 1);
        let ran: Vec<_> = history[0]
            .executions
            .iter()
            .map(|e| e.operator.as_str())
            .collect();
        assert_eq!(ran, ["R-alarm", "R-mean", "building"]);
        let changed = history[0]
            .executions
            .iter()
            .filter(|e| e.changed_rows > 0)
            .count();
        assert_eq!(changed, 2);
        assert_eq!(history[0].applied_through, receipt.sequence);
    }
}

#[test]
fn reopened_readings_match_published_snapshot_after_corrections_and_deletes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let streams = [A, B, C, R, S, RA, SA, TOTAL];
    let engine = open(&path);
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(
        &engine,
        "initial",
        vec![put(A, 1, 20.0), put(B, 3, 30.0), put(C, 2, 10.0)],
    );
    engine.step().unwrap();
    ingest(&engine, "correct", vec![put(B, 3, 20.0), put(A, 4, 21.0)]);
    engine.step().unwrap();
    ingest(&engine, "delete", vec![delete(A, 1), delete(C, 2)]);
    engine.step().unwrap();
    let published = engine.snapshot().unwrap();
    let expected: Vec<_> = streams
        .iter()
        .map(|s| published.readings(s).unwrap())
        .collect();
    assert!(expected.iter().any(|rows| !rows.is_empty()));
    drop(engine);
    let reopened = open(&path).snapshot().unwrap();
    for (stream, rows) in streams.iter().zip(expected) {
        assert_eq!(reopened.readings(stream).unwrap(), rows, "{stream}");
    }
}

#[test]
fn applied_payloads_do_not_grow_the_database_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    // Identical values are no-ops, so only the request queue churns.
    let mutations: Vec<_> = (0..100).map(|minute| put(A, minute, 20.0)).collect();
    // The file keeps freed blocks for reuse, so measure blocks holding data.
    let used_bytes = || -> u64 {
        let db = duckdb::Connection::open(&path).unwrap();
        db.query_row(
            "SELECT used_blocks * block_size FROM pragma_database_size()",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap() as u64
    };
    let mut used = Vec::new();
    for round in 0..2 {
        let engine = open(&path);
        for index in 0..1000 {
            ingest(
                &engine,
                &format!("batch-{round}-{index}"),
                mutations.clone(),
            );
            engine.step().unwrap();
        }
        drop(engine);
        used.push(used_bytes());
    }
    // Each round passes ~11 MB of payloads; only ~100 KB of retry identities remain.
    let growth = used[1].saturating_sub(used[0]);
    assert!(growth <= 2 << 20, "used space grew {growth} bytes");
}

#[test]
fn retry_identities_are_kept_for_a_bounded_window() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let limits = Limits {
        max_pending_requests: 4,
        retry_window: 4,
        ..Limits::default()
    };
    let open = || Engine::open(&path, limits.clone(), Arc::new(NativeExecutor)).unwrap();
    let mutations = |index: i64| vec![put(A, index, index as f64)];
    let mut engine = open();
    let mut receipts = Vec::new();
    for index in 0..30 {
        receipts.push(ingest(&engine, &format!("r-{index}"), mutations(index)));
        engine.step().unwrap();
        // Restart midway: the generation and its fill level are durable.
        if index == 13 {
            drop(engine);
            engine = open();
        }
    }
    // The latest window is still deduplicated, with its original receipts.
    for index in 26..30 {
        let retry = ingest(&engine, &format!("r-{index}"), mutations(index));
        assert_eq!(retry, receipts[index as usize]);
        assert!(matches!(
            engine.submit(
                "sensors",
                &format!("r-{index}"),
                Request::Mutations {
                    mutations: mutations(index + 1)
                }
            ),
            Err(Error::RetryConflict)
        ));
    }
    // Identities older than the window are new requests, whether they were
    // rotated out before the restart or by this process since.
    for index in [0, 14] {
        let again = ingest(&engine, &format!("r-{index}"), mutations(index));
        assert!(again.sequence > receipts[29].sequence, "r-{index}");
    }
    drop(engine);
    let db = duckdb::Connection::open(&path).unwrap();
    let kept: i64 = db
        .query_row(
            "SELECT (SELECT count(*) FROM retries_0) + (SELECT count(*) FROM retries_1)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!((4..=8).contains(&kept), "{kept} identities kept");
    drop(db);
    let narrow = Limits {
        retry_window: 3,
        ..limits
    };
    assert!(Engine::open(&path, narrow, Arc::new(NativeExecutor)).is_err());
}

#[test]
fn history_pages_resume_from_any_epoch_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let mut engine = open(&path);
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    for index in 0..40 {
        let value = if index % 2 == 0 { 21.0 } else { 20.0 };
        ingest(&engine, &format!("flip-{index}"), vec![put(A, 1, value)]);
        if index == 20 {
            let moved = graph_without_b(plan(false));
            engine
                .submit("admin", "moved", Request::Activate { plan: moved })
                .unwrap();
        }
        engine.step().unwrap();
        if index == 25 {
            drop(engine);
            engine = open(&path);
        }
    }
    let full = engine.epochs(0, 1000).unwrap();
    assert_eq!(full.len(), 40);
    assert_eq!(full.iter().filter(|r| r.activated.is_some()).count(), 2);
    assert!(full.iter().all(|r| !r.executions.is_empty()));
    // A consumer resumes from the last epoch it stored, in any page size.
    let (mut cursor, mut paged) = (0, Vec::new());
    for _ in 0..=full.len() {
        let page = engine.epochs(cursor, 7).unwrap();
        let Some(last) = page.last() else { break };
        cursor = last.epoch;
        paged.extend(page);
    }
    assert_eq!(paged, full);
    assert!(engine.epochs(cursor, 7).unwrap().is_empty());
}

#[test]
fn paged_feed_matches_full_feed_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let engine = open(&path);
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&engine, "initial", vec![put(A, 1, 20.0), put(B, 3, 30.0)]);
    engine.step().unwrap();
    ingest(&engine, "correct", vec![put(B, 3, 20.0), delete(A, 1)]);
    engine.step().unwrap();
    drop(engine);
    let engine = open(&path);
    let full = engine.changes(0, 0, 10_000).unwrap();
    assert!(full.iter().any(|change| change.weight == -1));
    let (mut epoch, mut ordinal, mut paged) = (0, 0, Vec::new());
    // Bounded so a cursor that fails to advance fails instead of hanging.
    for _ in 0..=full.len() {
        let page = engine.changes(epoch, ordinal, 3).unwrap();
        let Some(last) = page.last() else { break };
        (epoch, ordinal) = (last.epoch, last.ordinal);
        paged.extend(page);
    }
    assert_eq!(paged, full);
}
