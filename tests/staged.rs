#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{path::Path, process::Command, sync::Arc};
use support::*;

const SECOND: i64 = 1_000_000_000;
const DAY: i64 = 86_400 * SECOND;

fn limits() -> Limits {
    Limits {
        stage_rebuilds: true,
        isolate_failures: false,
        max_groups_per_operator: 7,
        max_input_rows: 12,
        max_output_rows: 4,
        ..Limits::default()
    }
}

fn open(path: &Path) -> Engine {
    Engine::open(path, limits(), Arc::new(NativeExecutor)).unwrap()
}

fn rebuild(width: i64) -> Plan {
    let mut plan = plan(false);
    plan.id = format!("plan-{width}");
    plan.operators
        .retain(|op| ["R-mean", "building"].contains(&op.id.as_str()));
    for op in &mut plan.operators {
        op.version = width.to_string();
        if op.id == "R-mean" {
            op.window = Window::Fixed {
                width_ns: width * SECOND,
                origin_ns: 0,
            };
        }
    }
    plan
}

fn activate(engine: &Engine, width: i64) -> Receipt {
    engine
        .submit(
            "admin",
            &format!("rebuild-{width}"),
            Request::Activate {
                plan: rebuild(width),
            },
        )
        .unwrap()
}

fn raw(time: i64, value: f64) -> Mutation {
    Mutation::Put {
        key: Key::new(A, time),
        data: Value::new(value),
    }
}

fn feed(engine: &Engine) -> Vec<Change> {
    engine.changes(0, 0, usize::MAX).unwrap()
}

#[test]
fn redefined_operator_stages_and_publishes_with_unchanged_consumer() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mixed.duckdb");
    let open = || Engine::open(&path, Limits::default(), Arc::new(NativeExecutor)).unwrap();
    let engine = open();
    let ordinary = Engine::open(":memory:", Limits::default(), Arc::new(NativeExecutor)).unwrap();
    let mut rebound = rebuild(1);
    rebound.id = "rebound".into();
    rebound.operators[0]
        .inputs
        .retain(|input| input.stream == A);
    let mut redefined = rebound.clone();
    redefined.id = "redefined".into();
    redefined.operators[0].version = "2".into();
    redefined.operators[0].window = Window::Fixed {
        width_ns: 2 * SECOND,
        origin_ns: 0,
    };
    for e in [&engine, &ordinary] {
        activate(e, 1);
        e.step().unwrap();
        ingest(e, "seed", vec![raw(BASE, 20.0), raw(BASE + SECOND, 10.0)]);
        e.step().unwrap();
        e.submit(
            "admin",
            "rebind",
            Request::Activate {
                plan: rebound.clone(),
            },
        )
        .unwrap();
        assert_eq!(e.step().unwrap().unwrap().staged_blocks, 0);
        e.submit(
            "admin",
            "redefine",
            Request::Activate {
                plan: redefined.clone(),
            },
        )
        .unwrap();
    }

    let pinned = engine.snapshot().unwrap();
    let rows = pinned.readings(TOTAL).unwrap();
    assert_eq!(rows.len(), 2);
    let before = feed(&engine);
    assert!(
        engine
            .step_at_commit(|| Err(Error::Execution("abort commit".into())))
            .is_err()
    );
    assert_eq!(engine.snapshot().unwrap().epoch, pinned.epoch);
    assert_eq!(feed(&engine), before);

    let report = engine.step().unwrap().unwrap();
    ordinary.step().unwrap();
    assert_eq!(report.staged_blocks, 1);
    assert!(
        report
            .executions
            .iter()
            .any(|execution| { execution.operator == "building" && execution.changed_rows > 0 })
    );
    assert_eq!(pinned.readings(TOTAL).unwrap(), rows);
    let current = engine.snapshot().unwrap().readings(TOTAL).unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].data, Value::new(15.0));
    assert_eq!(current[0].revision, report.epoch);
    assert_eq!(feed(&engine), feed(&ordinary));
    drop(engine);

    let db = duckdb::Connection::open(&path).unwrap();
    let stream: String = db
        .query_row(
            "SELECT stream FROM staged_blocks WHERE epoch=?",
            [report.epoch],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stream, R);
    drop(db);
    let reopened = open();
    assert_eq!(
        reopened.snapshot().unwrap().readings(TOTAL).unwrap(),
        current
    );
    assert_eq!(feed(&reopened), feed(&ordinary));
    assert!(reopened.step().unwrap().is_none());
}

#[test]
fn staged_rebuild_matches_memory_and_reopens_across_seals() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("staged.duckdb");
    let staged = open(&path);
    let ordinary = Engine::open(":memory:", Limits::default(), Arc::new(NativeExecutor)).unwrap();
    let rows: Vec<_> = (0..4_200)
        .map(|offset| raw(BASE + offset * SECOND, (offset % 20) as f64))
        .chain([raw(BASE + DAY, 20.0), raw(BASE + DAY + SECOND, 10.0)])
        .collect();
    for engine in [&staged, &ordinary] {
        ingest(engine, "seed", rows.clone());
        engine.step().unwrap();
        activate(engine, 1);
    }
    let old = staged.snapshot().unwrap();
    let first = staged.step().unwrap().unwrap();
    ordinary.step().unwrap();
    assert!(
        first
            .executions
            .iter()
            .all(|execution| execution.groups > limits().max_groups_per_operator)
    );
    assert_eq!(first.changes, 8_404);
    assert!(old.readings(R).unwrap().is_empty());
    let pinned = staged.snapshot().unwrap();
    assert_eq!(pinned.readings(TOTAL).unwrap().len(), 4_202);
    assert_eq!(feed(&staged), feed(&ordinary));
    assert_eq!(
        staged.changes(2, 4_195, 20).unwrap(),
        ordinary.changes(2, 4_195, 20).unwrap()
    );

    for engine in [&staged, &ordinary] {
        ingest(engine, "correction-and-rebuild", vec![raw(BASE, 40.0)]);
        activate(engine, 2);
        engine.step().unwrap();
        ingest(
            engine,
            "incremental-correction",
            vec![raw(BASE + 2 * SECOND, 40.0)],
        );
        engine.step().unwrap();
    }
    assert_eq!(pinned.readings(TOTAL).unwrap().len(), 4_202);
    let changes = feed(&ordinary);
    assert_eq!(feed(&staged), changes);
    assert_eq!(
        staged.epochs(0, 10).unwrap(),
        ordinary.epochs(0, 10).unwrap()
    );
    let versions = ordinary.versions(TOTAL, Range::default()).unwrap();
    assert_eq!(staged.versions(TOTAL, Range::default()).unwrap(), versions);
    drop(staged);

    let staged = open(&path);
    assert_eq!(feed(&staged), changes);
    assert_eq!(staged.versions(TOTAL, Range::default()).unwrap(), versions);
    assert_eq!(staged.seal().unwrap(), 4);
    assert_eq!(pinned.readings(TOTAL).unwrap().len(), 4_202);
    assert_eq!(feed(&staged), changes);
    drop(staged);
    let db = duckdb::Connection::open(&path).unwrap();
    let files: u64 = db
        .query_row("SELECT count(*) FROM staged_blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(files, 0);
    drop(db);
    assert_eq!(feed(&open(&path)), changes);
}

#[test]
fn crash_worker() {
    let Ok(path) = std::env::var("ESCAPEMENT_TEST_STAGED_DB") else {
        return;
    };
    let engine = open(Path::new(&path));
    if std::env::var("ESCAPEMENT_TEST_STAGED_CRASH").unwrap() == "before" {
        engine.step_at_commit(|| std::process::exit(73)).unwrap();
    } else {
        engine.step().unwrap();
        std::process::exit(74);
    }
}

#[test]
fn staged_rebuild_crashes_recover_on_both_sides_of_commit() {
    for (phase, exit, epoch, files_after_open) in [("before", 73, 1, 0), ("after", 74, 2, 2)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("crash.duckdb");
        let blocks = directory.path().join("crash.duckdb.blocks");
        let engine = open(&path);
        ingest(
            &engine,
            "seed",
            (0..12)
                .map(|offset| raw(BASE + offset * SECOND, offset as f64))
                .collect(),
        );
        engine.step().unwrap();
        let activation = activate(&engine, 1);
        drop(engine);
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crash_worker"])
            .env("ESCAPEMENT_TEST_STAGED_DB", &path)
            .env("ESCAPEMENT_TEST_STAGED_CRASH", phase)
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(exit), "{phase}: {child:?}");
        assert_eq!(std::fs::read_dir(&blocks).unwrap().count(), 2);
        let engine = open(&path);
        assert_eq!(engine.snapshot().unwrap().epoch, epoch);
        assert_eq!(
            std::fs::read_dir(&blocks).unwrap().count(),
            files_after_open
        );
        assert_eq!(activate(&engine, 1), activation);
        if phase == "before" {
            assert!(
                engine
                    .snapshot()
                    .unwrap()
                    .readings(TOTAL)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(engine.step().unwrap().unwrap().applied, activation.sequence);
        } else {
            assert!(engine.step().unwrap().is_none());
        }
        assert_eq!(
            engine.snapshot().unwrap().readings(TOTAL).unwrap().len(),
            12
        );
        assert_eq!(feed(&engine).len(), 36);
    }
}
