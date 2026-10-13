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
            assert!(engine.lineage(2).unwrap().is_empty());
            engine.step().unwrap();
        } else {
            assert!(engine.step().unwrap().is_none());
        }
        assert_eq!(engine.snapshot().unwrap().epoch, 2);
        assert_eq!(engine.snapshot().unwrap().applied, receipt.sequence);
        assert_eq!(value(&engine.snapshot().unwrap(), R), Some(20.0));
        assert_eq!(engine.lineage(2).unwrap().len(), 5);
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
