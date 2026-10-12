#[path = "../examples/support/mod.rs"]
mod support;
use softsensor_core::*;
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use support::*;

fn python() -> PathBuf {
    let path = std::env::var_os("SOFTSENSOR_PYTHON")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".venv/bin/python"));
    assert!(
        path.is_file(),
        "run `uv sync` before Python tests, or set SOFTSENSOR_PYTHON"
    );
    path
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn polars_pipeline_matches_native_on_corrections_and_graph_repair() {
    let directory = tempfile::tempdir().unwrap();
    let py = Engine::open(
        directory.path().join("python.duckdb"),
        Limits::default(),
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    let native = Engine::open(
        directory.path().join("native.duckdb"),
        Limits::default(),
        Arc::new(NativeExecutor),
    )
    .unwrap();
    for (e, use_python) in [(&py, true), (&native, false)] {
        e.submit(
            "admin",
            "plan",
            Request::Activate {
                plan: plan(use_python),
            },
        )
        .unwrap();
        ingest(
            e,
            "initial",
            vec![
                put(A, 1, 20.0),
                put(A, 2, 24.0),
                put(B, 3, 30.0),
                put(C, 1, 100.0),
            ],
        );
        e.step().unwrap();
        assert_eq!(value(&e.snapshot().unwrap(), R), Some(26.0));
    }
    for (index, mutations) in [
        vec![put(B, 3, 20.0)],
        vec![put(A, 4, 40.0)],
        vec![delete(A, 1), delete(A, 2), delete(A, 4)],
    ]
    .into_iter()
    .enumerate()
    {
        for (e, use_python) in [(&py, true), (&native, false)] {
            ingest(e, &format!("update-{index}"), mutations.clone());
            if index == 1 {
                e.submit(
                    "admin",
                    "graph",
                    Request::Activate {
                        plan: graph_without_b(plan(use_python)),
                    },
                )
                .unwrap();
            }
            e.step().unwrap();
        }
        let values = |e: &Engine| {
            e.snapshot()
                .unwrap()
                .all_readings()
                .map(|r| (r.key.clone(), r.data.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(values(&py), values(&native));
    }
    assert!(py.snapshot().unwrap().readings(R).is_empty());
    assert!(py.snapshot().unwrap().readings(RA).is_empty());
}

fn custom_plan(directory: &tempfile::TempDir, code: &str) -> Plan {
    let path = directory.path().join("function.py");
    std::fs::write(&path, code).unwrap();
    let mut p = plan(false);
    p.operators.truncate(1);
    p.operators[0].function = Function::Python {
        path: path.to_string_lossy().into_owned(),
        sha256: artifact_digest(code.as_bytes()),
        entrypoint: "run".into(),
    };
    p
}

const PRELUDE: &str = "import polars as pl\nSCHEMA = {'event_time_ns':pl.Int64,'sample_key':pl.Int64,'value':pl.Float64,'quality':pl.UInt32}\n";

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn malformed_python_results_never_publish_source_or_frontier() {
    let cases = [
        "def run(frame,ctx):\n    return {}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['group']+1],'sample_key':[0],'value':[1.0],'quality':[0]},schema=SCHEMA)}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['group']]*2,'sample_key':[0,0],'value':[1.0,2.0],'quality':[0,0]},schema=SCHEMA)}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['group']],'sample_key':[0],'value':[float('nan')],'quality':[0]},schema=SCHEMA)}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'value':[1.0]})}\n",
    ];
    for body in cases {
        let directory = tempfile::tempdir().unwrap();
        let p = custom_plan(&directory, &format!("{PRELUDE}{body}"));
        let e = Engine::open(
            directory.path().join("data.duckdb"),
            Limits::default(),
            Arc::new(PythonExecutor::new(python())),
        )
        .unwrap();
        e.submit("admin", "plan", Request::Activate { plan: p })
            .unwrap();
        ingest(&e, "reading", vec![put(A, 1, 20.0)]);
        assert!(e.step().is_err(), "accepted invalid result: {body}");
        assert_eq!(e.snapshot().unwrap().epoch, 0);
        assert_eq!(e.snapshot().unwrap().all_readings().count(), 0);
        assert!(e.changes(0, 0, 10).unwrap().is_empty());
        assert!(e.provenance(10).unwrap().is_empty());
    }
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn worker_timeout_and_changed_artifact_block_epoch_without_losing_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let p = custom_plan(
        &directory,
        "import time\ndef run(frame,ctx):\n    time.sleep(10)\n    return {}\n",
    );
    let mut executor = PythonExecutor::new(python());
    executor.timeout = Duration::from_millis(500);
    let e = Engine::open(
        directory.path().join("data.duckdb"),
        Limits::default(),
        Arc::new(executor),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    let receipt = ingest(&e, "reading", vec![put(A, 1, 20.0)]);
    let start = Instant::now();
    assert!(matches!(e.step(),Err(Error::Execution(message)) if message.contains("timeout")));
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(e.snapshot().unwrap().applied, 0);
    assert_eq!(ingest(&e, "reading", vec![put(A, 1, 20.0)]), receipt);
    std::fs::write(
        directory.path().join("function.py"),
        "def run(*args): return {}\n",
    )
    .unwrap();
    assert!(
        matches!(e.step(),Err(Error::Execution(message)) if message.contains("digest mismatch"))
    );
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn worker_output_row_and_byte_limits_are_enforced() {
    for byte_limited in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let body = "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['group']]*3,'sample_key':[0,1,2],'value':[1.0,2.0,3.0],'quality':[0,0,0]},schema=SCHEMA)}\n";
        let p = custom_plan(&directory, &format!("{PRELUDE}{body}"));
        let mut executor = PythonExecutor::new(python());
        if byte_limited {
            executor.max_output_bytes = 64;
        }
        let limits = Limits {
            max_output_rows: 2,
            ..Limits::default()
        };
        let e = Engine::open(
            directory.path().join("data.duckdb"),
            limits,
            Arc::new(executor),
        )
        .unwrap();
        e.submit("admin", "plan", Request::Activate { plan: p })
            .unwrap();
        ingest(&e, "reading", vec![put(A, 1, 20.0)]);
        assert!(e.step().is_err());
        assert_eq!(e.snapshot().unwrap().epoch, 0);
    }
}
