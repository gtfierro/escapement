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
    engine.seal().unwrap();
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
    assert_eq!(
        engine
            .changed_ranges(A, 1, 3)
            .unwrap()
            .into_iter()
            .map(|range| range.start)
            .collect::<Vec<_>>(),
        [Some(10), Some(20), Some(i64::MAX)],
    );
    assert!(engine.changed_ranges(A, 2, 2).unwrap().is_empty());
    assert!(engine.changed_ranges(A, 2, 1).is_err());
    assert!(engine.changed_ranges(A, 2, 4).is_err());
}

#[test]
fn replay_preserves_version_intervals_and_derives_the_original_feed() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("versions.duckdb");
    let engine = open(&path);
    let reading = |number| put(A, 1, number);
    ingest(&engine, "initial", vec![reading(10.0)]);
    engine.step().unwrap();
    let pinned = engine.snapshot().unwrap();
    ingest(&engine, "change-back-first", vec![reading(12.0)]);
    ingest(&engine, "change-back-second", vec![reading(10.0)]);
    assert_eq!(engine.step().unwrap().unwrap().changes, 0);
    ingest(&engine, "corrected", vec![reading(20.0)]);
    engine.step().unwrap();
    ingest(&engine, "deleted", vec![delete(A, 1)]);
    engine.step().unwrap();
    ingest(&engine, "reinserted", vec![reading(30.0)]);
    engine.step().unwrap();
    assert_eq!(
        pinned.readings(A).unwrap()[0].data.value.number(),
        Some(10.0)
    );

    let expected = [(10.0, 1, Some(3)), (20.0, 3, Some(4)), (30.0, 5, None)];
    let versions = |engine: &Engine| {
        engine
            .versions(A, Range::default())
            .unwrap()
            .into_iter()
            .map(|v| {
                (
                    v.reading.data.value.number().unwrap(),
                    v.since_epoch,
                    v.until_epoch,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(versions(&engine), expected);
    drop(engine);
    let engine = open(&path);
    assert_eq!(versions(&engine), expected);
    for (epoch, value) in [None, Some(10.0), Some(10.0), Some(20.0), None, Some(30.0)]
        .into_iter()
        .enumerate()
    {
        let rows = engine
            .query(A, Range::default(), Some(epoch as u64))
            .unwrap();
        assert_eq!(rows.first().and_then(|r| r.data.value.number()), value);
    }

    let feed = engine.changes(0, 0, usize::MAX).unwrap();
    let logical: Vec<_> = feed
        .iter()
        .map(|c| {
            (
                c.epoch,
                c.ordinal,
                c.weight,
                c.row.data.value.number().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        logical,
        [
            (1, 0, 1, 10.0),
            (3, 0, -1, 10.0),
            (3, 1, 1, 20.0),
            (4, 0, -1, 20.0),
            (5, 0, 1, 30.0)
        ]
    );
    assert_eq!(engine.changes(3, 0, 1).unwrap(), feed[2..3]);
}

#[test]
fn unified_log_replays_source_commands_and_derived_versions_without_execution() {
    struct RecoveryOnly;
    impl Executor for RecoveryOnly {
        fn evaluate(&self, _: &Operator, _: &GroupInput) -> Result<Output> {
            panic!("opening a store must not evaluate operators");
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("log.duckdb");
    let engine = open(&path);
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let first = ingest(&engine, "initial", vec![put(A, 1, 10.0), put(A, 2, 30.0)]);
    engine.step().unwrap();
    engine.seal().unwrap();
    let erase = Mutation::DeleteRange {
        stream: A.into(),
        start: None,
        end: Some(BASE + 3 * MINUTE),
    };
    ingest(
        &engine,
        "range-then-put",
        vec![erase.clone(), put(A, 2, 30.0)],
    );
    engine.step().unwrap();
    assert_eq!(
        engine
            .snapshot()
            .unwrap()
            .get(&Key::new(A, BASE + 2 * MINUTE))
            .unwrap()
            .unwrap()
            .revision,
        first.sequence,
    );
    let text_key = Key {
        stream: A.into(),
        time: BASE + 4 * MINUTE,
        sample: -7,
    };
    ingest(
        &engine,
        "remove-last-number",
        vec![
            erase,
            Mutation::Put {
                key: text_key.clone(),
                data: Value {
                    value: Scalar::Text("offline".into()),
                    quality: 32,
                },
            },
        ],
    );
    let empty = ingest(&engine, "empty", vec![]);
    engine.step().unwrap();
    let pending = ingest(&engine, "pending", vec![put(B, 4, 15.0)]);
    let feed = engine.changes(0, 0, usize::MAX).unwrap();
    let epochs = engine.epochs(0, usize::MAX).unwrap();
    let sources = engine.versions(A, Range::default()).unwrap();
    let derived = engine.versions(R, Range::default()).unwrap();
    drop(engine);

    let db = duckdb::Connection::open(&path).unwrap();
    for (sql, expected) in [
        ("SELECT count(*) FROM request_log", 4),
        ("SELECT count(*) FROM request_mutations", 5),
        (
            "SELECT count(*) FROM derived_versions WHERE stream LIKE 'urn:example:%'",
            0,
        ),
        (
            "SELECT count(*) FROM derived_versions WHERE revision IS NULL AND stream='urn:derived:R:mean'",
            1,
        ),
    ] {
        assert_eq!(
            db.query_row(sql, [], |row| row.get::<_, u64>(0)).unwrap(),
            expected
        );
    }
    drop(db);

    let engine = Engine::open(&path, Limits::default(), Arc::new(RecoveryOnly)).unwrap();
    assert_eq!(engine.status().unwrap().pending_requests, 1);
    assert_eq!(engine.snapshot().unwrap().applied, empty.sequence);
    assert_eq!(ingest(&engine, "pending", vec![put(B, 4, 15.0)]), pending);
    assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
    assert_eq!(engine.epochs(0, usize::MAX).unwrap(), epochs);
    assert_eq!(engine.versions(A, Range::default()).unwrap(), sources);
    assert_eq!(engine.versions(R, Range::default()).unwrap(), derived);
    engine.seal().unwrap();
    drop(engine);
    let engine = open(&path);
    assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
    assert_eq!(engine.step().unwrap().unwrap().applied, pending.sequence);
}

#[test]
fn seal_rewrites_a_corrected_day_without_losing_versions_or_pending_requests() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sealed.duckdb");
    let blocks = directory.path().join("sealed.duckdb.blocks");
    let engine = open(&path);
    ingest(
        &engine,
        "initial",
        vec![put(A, 1, 10.0), put(A, 2, "sensor ready")],
    );
    engine.step().unwrap();
    let pinned = engine.snapshot().unwrap();
    assert_eq!(engine.seal().unwrap(), 1);
    let original: Vec<_> = std::fs::read_dir(&blocks)
        .unwrap()
        .map(|file| file.unwrap().file_name())
        .collect();
    assert_eq!(original.len(), 1);
    ingest(&engine, "correction", vec![put(A, 1, 20.0), delete(A, 2)]);
    engine.step().unwrap();
    let feed = engine.changes(0, 0, usize::MAX).unwrap();
    let history = engine.versions(A, Range::default()).unwrap();
    let pending = ingest(&engine, "later", vec![put(A, 3, 30.0)]);
    assert_eq!(engine.seal().unwrap(), 2);
    assert!(
        pinned
            .readings(A)
            .unwrap()
            .iter()
            .any(|r| r.data.value.text() == Some("sensor ready"))
    );
    assert!(!blocks.join(&original[0]).exists());
    assert_eq!(std::fs::read_dir(&blocks).unwrap().count(), 1);
    drop(engine);

    let db = duckdb::Connection::open(&path).unwrap();
    let count: u64 = db
        .query_row("SELECT count(*) FROM derived_versions", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
    let schema: u32 = db
        .query_row("SELECT schema_version FROM state", [], |row| row.get(0))
        .unwrap();
    assert_eq!(schema, 13);
    drop(db);
    let engine = open(&path);
    assert_eq!(engine.versions(A, Range::default()).unwrap(), history);
    assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
    assert_eq!(
        engine.query(A, Range::default(), Some(1)).unwrap(),
        pinned.readings(A).unwrap()
    );
    assert_eq!(engine.status().unwrap().pending_requests, 1);
    assert_eq!(engine.step().unwrap().unwrap().applied, pending.sequence);
    let mixed = engine.changes(0, 0, usize::MAX).unwrap();
    drop(engine);
    assert_eq!(open(&path).changes(0, 0, usize::MAX).unwrap(), mixed);
}

#[test]
fn reopen_reads_sealed_days_on_demand_and_reports_missing_blocks() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("lazy.duckdb");
    let engine = open(&path);
    ingest(&engine, "older", vec![put(A, 1, 10.0)]);
    ingest(&engine, "newer", vec![put(A, 1441, 20.0)]);
    engine.step().unwrap();
    engine.seal().unwrap();
    drop(engine);

    let db = duckdb::Connection::open(&path).unwrap();
    let first: String = db
        .query_row(
            "SELECT file FROM block_directory ORDER BY day LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    drop(db);
    std::fs::rename(
        directory.path().join("lazy.duckdb.blocks").join(first),
        directory.path().join("missing"),
    )
    .unwrap();
    let engine = open(&path);
    let read = engine
        .query(
            A,
            Range {
                descending: true,
                limit: 1,
                ..Range::default()
            },
            None,
        )
        .unwrap();
    assert_eq!(read[0].data.value.number(), Some(20.0));
    assert!(engine.query(A, Range::default(), None).is_err());
    assert!(
        engine
            .query(A, Range::default(), Some(0))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn pinned_sealed_file_survives_resealing_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("pinned.duckdb");
    let blocks = directory.path().join("pinned.duckdb.blocks");
    let engine = open(&path);
    ingest(&engine, "initial", vec![put(A, 1, 10.0)]);
    engine.step().unwrap();
    engine.seal().unwrap();
    let pinned = engine.snapshot().unwrap();
    let old_file = std::fs::read_dir(&blocks)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    ingest(&engine, "correction", vec![put(A, 1, 20.0)]);
    engine.step().unwrap();
    engine.seal().unwrap();
    drop(engine);
    let engine = open(&path);
    assert!(old_file.exists());
    assert_eq!(
        pinned.readings(A).unwrap()[0].data.value.number(),
        Some(10.0)
    );
    assert_eq!(
        engine.snapshot().unwrap().readings(A).unwrap()[0]
            .data
            .value
            .number(),
        Some(20.0)
    );
    drop(pinned);
    assert!(!old_file.exists());
}

#[test]
fn point_reads_and_writes_skip_unrelated_row_groups_in_the_same_day() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::io::{Seek, SeekFrom, Write};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("groups.duckdb");
    let engine = open(&path);
    let latest = 4096;
    let rows = (0..=latest)
        .map(|time| Mutation::Put {
            key: Key::new(A, time),
            data: if time == latest {
                Value::new("last group is text")
            } else {
                Value::new(time as f64)
            },
        })
        .collect();
    ingest(&engine, "one-day", rows);
    engine.step().unwrap();
    engine.seal().unwrap();
    drop(engine);

    let file = std::fs::read_dir(directory.path().join("groups.duckdb.blocks"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let reader = SerializedFileReader::new(std::fs::File::open(&file).unwrap()).unwrap();
    assert_eq!(reader.num_row_groups(), 2);
    let (offset, len) = reader.metadata().row_group(0).column(0).byte_range();
    drop(reader);
    let mut output = std::fs::OpenOptions::new().write(true).open(file).unwrap();
    output.seek(SeekFrom::Start(offset)).unwrap();
    output.write_all(&vec![0xff; len as usize]).unwrap();
    drop(output);

    let engine = open(&path);
    let snapshot = engine.snapshot().unwrap();
    assert!(snapshot.get(&Key::new(A, 0)).is_err());
    assert_eq!(
        snapshot
            .get(&Key::new(A, latest))
            .unwrap()
            .unwrap()
            .data
            .value
            .text(),
        Some("last group is text")
    );
    let tail = engine
        .query(
            A,
            Range {
                descending: true,
                limit: 1,
                ..Range::default()
            },
            None,
        )
        .unwrap();
    assert_eq!(tail[0].key.time, latest);
    ingest(
        &engine,
        "correct",
        vec![Mutation::Put {
            key: Key::new(A, latest),
            data: Value::new(10000.0),
        }],
    );
    engine.step().unwrap();
    assert_eq!(
        engine
            .snapshot()
            .unwrap()
            .get(&Key::new(A, latest))
            .unwrap()
            .unwrap()
            .data,
        Value::new(10000.0)
    );
    drop(engine);
    let engine = open(&path);
    assert_eq!(
        engine
            .snapshot()
            .unwrap()
            .get(&Key::new(A, latest))
            .unwrap()
            .unwrap()
            .data,
        Value::new(10000.0)
    );
    assert!(engine.snapshot().unwrap().get(&Key::new(A, 0)).is_err());
}

#[test]
fn a_failed_sealed_read_during_evaluation_keeps_the_epoch_pending() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("read-failure.duckdb");
    let engine = open(&path);
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&engine, "initial", vec![put(A, 1, 10.0), put(B, 3, 30.0)]);
    engine.step().unwrap();
    engine.seal().unwrap();
    drop(engine);

    let db = duckdb::Connection::open(&path).unwrap();
    let file: String = db
        .query_row(
            "SELECT file FROM block_directory WHERE stream=?",
            [B],
            |row| row.get(0),
        )
        .unwrap();
    drop(db);
    std::fs::rename(
        directory
            .path()
            .join("read-failure.duckdb.blocks")
            .join(file),
        directory.path().join("missing"),
    )
    .unwrap();
    let engine = open(&path);
    ingest(&engine, "correction", vec![put(A, 1, 20.0)]);
    assert!(matches!(engine.step(), Err(Error::Storage(_))));
    let status = engine.status().unwrap();
    assert_eq!(status.epoch, 1);
    assert_eq!(status.pending_requests, 1);
}

#[test]
fn seal_crash_worker() {
    let Ok(path) = std::env::var("ESCAPEMENT_TEST_SEAL_DATABASE") else {
        return;
    };
    let engine = open(std::path::Path::new(&path));
    if std::env::var("ESCAPEMENT_TEST_SEAL_PHASE").unwrap() == "before" {
        engine.seal_at_commit(|| std::process::exit(75)).unwrap();
    } else {
        engine.seal().unwrap();
        std::process::exit(76);
    }
}

#[test]
fn seal_recovers_on_both_sides_of_the_directory_commit() {
    for (phase, exit, expected_files) in [("before", 75, 0), ("after", 76, 1)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("crash-seal.duckdb");
        let engine = open(&path);
        let initial = ingest(&engine, "initial", vec![put(A, 1, 12.0)]);
        engine.step().unwrap();
        let pending = ingest(&engine, "pending", vec![put(A, 1, 14.0)]);
        let feed = engine.changes(0, 0, usize::MAX).unwrap();
        drop(engine);
        let result = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "seal_crash_worker"])
            .env("ESCAPEMENT_TEST_SEAL_DATABASE", &path)
            .env("ESCAPEMENT_TEST_SEAL_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(exit), "{phase}: {result:?}");
        let engine = open(&path);
        assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
        assert_eq!(engine.status().unwrap().pending_requests, 1);
        assert_eq!(ingest(&engine, "initial", vec![put(A, 1, 12.0)]), initial);
        assert_eq!(ingest(&engine, "pending", vec![put(A, 1, 14.0)]), pending);
        assert_eq!(engine.step().unwrap().unwrap().applied, pending.sequence);
        assert_eq!(
            std::fs::read_dir(directory.path().join("crash-seal.duckdb.blocks"))
                .unwrap()
                .count(),
            expected_files,
        );
    }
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
fn seals_reclaim_applied_request_payloads() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    // Identical values are no-ops, so only the request log grows between seals.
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
        for batch in 0..10 {
            let requests = (0..100)
                .map(|index| {
                    (
                        format!("batch-{round}-{batch}-{index}"),
                        Request::Mutations {
                            mutations: mutations.clone(),
                        },
                    )
                })
                .collect();
            assert!(
                engine
                    .submit_many("sensors", requests)
                    .iter()
                    .all(Result::is_ok)
            );
            engine.step().unwrap();
        }
        engine.seal().unwrap();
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
