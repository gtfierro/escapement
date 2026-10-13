#[path = "../examples/support/mod.rs"]
mod support;
use softsensor_core::*;
use std::{process::Command, sync::Arc};
use support::*;

fn open(path: &std::path::Path) -> Engine {
    Engine::open(path, Limits::default(), Arc::new(NativeExecutor)).unwrap()
}

#[test]
fn crash_worker() {
    let Ok(path) = std::env::var("SOFTSENSOR_TEST_DATABASE") else {
        return;
    };
    let engine = open(std::path::Path::new(&path));
    if std::env::var("SOFTSENSOR_TEST_PHASE").unwrap() == "before" {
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
            .env("SOFTSENSOR_TEST_DATABASE", &path)
            .env("SOFTSENSOR_TEST_PHASE", phase)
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
            let outbox = engine.provenance(1000).unwrap();
            assert!(outbox.iter().all(|record| record.epoch < 2));
            engine.step().unwrap();
        } else {
            assert!(engine.step().unwrap().is_none());
        }
        assert_eq!(engine.snapshot().unwrap().epoch, 2);
        assert_eq!(engine.snapshot().unwrap().applied, receipt.sequence);
        assert_eq!(value(&engine.snapshot().unwrap(), R), Some(20.0));
        // Only the 2 operators whose outputs the correction changed are recorded.
        let executions = engine
            .provenance(1000)
            .unwrap()
            .into_iter()
            .filter(|record| record.epoch == 2)
            .count();
        assert_eq!(executions, 2);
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
    let expected: Vec<_> = streams.iter().map(|s| published.readings(s)).collect();
    assert!(expected.iter().any(|rows| !rows.is_empty()));
    drop(engine);
    let reopened = open(&path).snapshot().unwrap();
    for (stream, rows) in streams.iter().zip(expected) {
        assert_eq!(reopened.readings(stream), rows, "{stream}");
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

/// Data blocks of one table: the drop in used blocks when it is dropped from
/// a copy of the database. File size would also count reusable free blocks.
fn table_bytes(path: &std::path::Path, table: &str) -> u64 {
    let directory = tempfile::tempdir().unwrap();
    let copy = directory.path().join("copy.duckdb");
    std::fs::copy(path, &copy).unwrap();
    let db = duckdb::Connection::open(&copy).unwrap();
    let used = || -> u64 {
        db.query_row(
            "SELECT used_blocks * block_size FROM pragma_database_size()",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap() as u64
    };
    let before = used();
    db.execute_batch(&format!("DROP TABLE {table}; CHECKPOINT;"))
        .unwrap();
    before - used()
}

#[test]
fn rewritten_readings_do_not_grow_the_readings_table() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let mut sizes = Vec::new();
    for round in 0..2 {
        let engine = open(&path);
        if round == 0 {
            engine
                .submit("admin", "plan", Request::Activate { plan: plan(false) })
                .unwrap();
        }
        // Every epoch corrects 100 source readings, which also re-evaluates
        // their 20 buckets: each correction retracts a stored reading.
        for index in 0..500 {
            let value = f64::from(index % 7);
            let mutations = (0..100).map(|minute| put(A, minute, value)).collect();
            ingest(&engine, &format!("rewrite-{round}-{index}"), mutations);
            engine.step().unwrap();
        }
        drop(engine);
        sizes.push(table_bytes(&path, "readings"));
    }
    // ~160 live rows; each round retracts ~80k. DuckDB reclaims them only
    // because the table has no index; with one, dead rows would take MBs.
    assert!(sizes.iter().all(|&bytes| bytes <= 512 << 10), "{sizes:?}");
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
    // An identity older than the window is a new request.
    assert!(ingest(&engine, "r-0", mutations(0)).sequence > receipts[29].sequence);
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
fn outbox_ids_stay_monotonic_across_acknowledgment_and_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let mut engine = open(&path);
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let mut last = 0;
    for index in 0..300 {
        let value = if index % 2 == 0 { 21.0 } else { 20.0 };
        ingest(&engine, &format!("flip-{index}"), vec![put(A, 1, value)]);
        engine.step().unwrap();
        let outbox = engine.provenance(1000).unwrap();
        assert!(!outbox.is_empty());
        assert!(outbox.iter().all(|record| record.id > last));
        last = outbox.last().unwrap().id;
        engine.ack_provenance(last).unwrap();
        // Restart midway: IDs continue from state, not from remaining rows.
        if index == 150 {
            drop(engine);
            engine = open(&path);
        }
    }
    assert!(last > 300);
    assert!(engine.provenance(1000).unwrap().is_empty());
    engine.ack_provenance(last).unwrap();
    assert!(engine.ack_provenance(last + 1).is_err());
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
