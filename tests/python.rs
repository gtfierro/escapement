#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use support::*;

fn python() -> PathBuf {
    let path = std::env::var_os("ESCAPEMENT_PYTHON")
        .map(PathBuf::from)
        .unwrap_or_else(venv_python);
    assert!(
        path.is_file(),
        "run `uv sync` before Python tests, or set ESCAPEMENT_PYTHON"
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
                .map(Result::unwrap)
                .map(|r| (r.key.clone(), r.data.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(values(&py), values(&native));
    }
    assert!(py.snapshot().unwrap().readings(R).unwrap().is_empty());
    assert!(py.snapshot().unwrap().readings(RA).unwrap().is_empty());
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
        batch: false,
        sequential: false,
    };
    p
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn worker_address_space_limit_applies_to_pooled_and_isolated_workers() {
    let code = r#"import errno
import mmap
import resource
from escapement import emit

def run(frame, context):
    limit, hard = resource.getrlimit(resource.RLIMIT_AS)
    assert limit == hard == 2**31
    try:
        allocation = mmap.mmap(-1, limit)
    except OSError as error:
        assert error.errno == errno.ENOMEM
    else:
        allocation.close()
        raise AssertionError("worker exceeded the configured limit")
    return {"mean": emit(context, 1)}
"#;
    for pool_size in [0, 1] {
        let directory = tempfile::tempdir().unwrap();
        let mut executor = PythonExecutor::new(python());
        executor.max_worker_address_space = Some(1 << 31);
        executor.pool_size = pool_size;
        let engine = Engine::open(
            directory.path().join("limits.duckdb"),
            Limits {
                isolate_failures: false,
                ..Limits::default()
            },
            Arc::new(executor),
        )
        .unwrap();
        engine
            .submit(
                "admin",
                "plan",
                Request::Activate {
                    plan: custom_plan(&directory, code),
                },
            )
            .unwrap();
        ingest(&engine, "reading", vec![put(A, 1, 20.0)]);
        engine.step().unwrap();
        assert_eq!(value(&engine.snapshot().unwrap(), R), Some(1.0));
    }
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn python_functions_read_and_write_text_readings() {
    let directory = tempfile::tempdir().unwrap();
    // A text reading arrives with a null value; the function reports it as
    // text, and the mean of the numbers otherwise.
    let code = r#"import polars as pl
from escapement import emit

def run(frame, context):
    texts = frame.filter(pl.col("text").is_not_null())
    if texts.height:
        return {"mean": emit(context, "fault: " + ",".join(sorted(texts["text"])))}
    return {"mean": emit(context, frame["value"].mean())}
"#;
    let e = Engine::open(
        directory.path().join("python.duckdb"),
        Limits::default(),
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    e.submit(
        "admin",
        "plan",
        Request::Activate {
            plan: custom_plan(&directory, code),
        },
    )
    .unwrap();
    ingest(&e, "numbers", vec![put(A, 1, 20.0), put(B, 3, 30.0)]);
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(25.0));

    ingest(&e, "fault", vec![put(B, 3, "Bad")]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    assert_eq!(
        snapshot
            .get(&Key::new(R, BASE))
            .unwrap()
            .unwrap()
            .data
            .value,
        Scalar::Text("fault: Bad".into())
    );
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn functions_see_how_much_of_a_window_each_span_covers() {
    let directory = tempfile::tempdir().unwrap();
    // The fraction of the window that input A's span covers.
    let code = r#"from escapement import emit

def run(frame, context):
    a = next(i for i in context["inputs"] if i["stream"] == "urn:example:A")
    width = context["window_end_ns"] - context["window_start_ns"]
    return {"mean": emit(context, (a["span_end_ns"] - a["span_start_ns"]) / width)}
"#;
    let mut p = custom_plan(&directory, code);
    // The five-minute bucket at BASE; A stops being an input two minutes in.
    for input in &mut p.operators[0].inputs {
        if input.stream == A {
            input.valid_to = Some(BASE + 2 * MINUTE);
        }
    }
    let e = Engine::open(
        directory.path().join("python.duckdb"),
        Limits::default(),
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "readings", vec![put(A, 1, 20.0), put(B, 3, 30.0)]);
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(0.4));
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn batch_windows_keep_silent_declarations_and_their_own_spans() {
    let directory = tempfile::tempdir().unwrap();
    let code = r#"from escapement import emit_windows
import polars as pl

def run(frame, ctx):
    assert "declarations" not in ctx
    assert frame["stream"].unique().to_list() == ["urn:example:B"]
    windows, coverage = [], []
    for w in ctx["windows"]:
        a = next(i for i in w["inputs"] if i["stream"] == "urn:example:A")
        assert a["context"] == {"unit": "K"}
        windows.append(w["window_ns"])
        coverage.append((a["span_end_ns"] - a["span_start_ns"]) /
                        (w["window_end_ns"] - w["window_start_ns"]))
    return {"mean": emit_windows(pl.DataFrame({"window_ns": windows, "value": coverage}))}
"#;
    let mut plan = custom_plan(&directory, code);
    let op = &mut plan.operators[0];
    let Function::Python { batch, .. } = &mut op.function else {
        unreachable!()
    };
    *batch = true;
    let silent = op
        .inputs
        .iter_mut()
        .find(|input| input.stream == A)
        .unwrap();
    silent.valid_from = BASE + MINUTE;
    silent.valid_to = Some(BASE + 6 * MINUTE);
    silent.context.insert("unit".into(), "K".into());
    let engine = Engine::open(
        directory.path().join("batch.duckdb"),
        Limits::default(),
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    engine
        .submit("admin", "plan", Request::Activate { plan })
        .unwrap();
    ingest(&engine, "readings", vec![put(B, 2, 10.0), put(B, 5, 20.0)]);
    engine.step().unwrap();
    let rows = engine.snapshot().unwrap().readings(R).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].data.value, 0.8);
    assert_eq!(rows[1].data.value, 0.2);
}

const PRELUDE: &str = "import polars as pl\nSCHEMA = {'event_time_ns':pl.Int64,'sample_key':pl.Int64,'value':pl.Float64,'quality':pl.UInt32}\n";

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn malformed_python_results_never_publish_source_or_frontier() {
    let cases = [
        "def run(frame,ctx):\n    return {}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['window_ns']+1],'sample_key':[0],'value':[1.0],'quality':[0]},schema=SCHEMA)}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['window_ns']]*2,'sample_key':[0,0],'value':[1.0,2.0],'quality':[0,0]},schema=SCHEMA)}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['window_ns']],'sample_key':[0],'value':[float('nan')],'quality':[0]},schema=SCHEMA)}\n",
        "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'value':[1.0]})}\n",
    ];
    for body in cases {
        let directory = tempfile::tempdir().unwrap();
        let p = custom_plan(&directory, &format!("{PRELUDE}{body}"));
        let e = Engine::open(
            directory.path().join("data.duckdb"),
            Limits {
                isolate_failures: false,
                ..Limits::default()
            },
            Arc::new(PythonExecutor::new(python())),
        )
        .unwrap();
        e.submit("admin", "plan", Request::Activate { plan: p })
            .unwrap();
        ingest(&e, "reading", vec![put(A, 1, 20.0)]);
        assert!(e.step().is_err(), "accepted invalid result: {body}");
        assert_eq!(e.snapshot().unwrap().epoch, 0);
        assert_eq!(
            e.snapshot()
                .unwrap()
                .all_readings()
                .map(Result::unwrap)
                .count(),
            0
        );
        assert!(e.changes(0, 0, 10).unwrap().is_empty());
        assert!(e.epochs(0, 10).unwrap().is_empty());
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
        Limits {
            isolate_failures: false,
            ..Limits::default()
        },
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
        let body = "def run(frame,ctx):\n    return {'mean':pl.DataFrame({'event_time_ns':[ctx['window_ns']]*3,'sample_key':[0,1,2],'value':[1.0,2.0,3.0],'quality':[0,0,0]},schema=SCHEMA)}\n";
        let p = custom_plan(&directory, &format!("{PRELUDE}{body}"));
        let mut executor = PythonExecutor::new(python());
        if byte_limited {
            executor.max_output_bytes = 64;
        }
        let limits = Limits {
            max_output_rows: 2,
            isolate_failures: false,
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

// PID/import recording is diagnostic test instrumentation, not a supported
// side-effect contract for production pure functions.
fn diagnostic_code(directory: &tempfile::TempDir) -> String {
    let imports = serde_json::to_string(&directory.path().join("imports.txt")).unwrap();
    let flag = serde_json::to_string(&directory.path().join("flag")).unwrap();
    format!(
        "{PRELUDE}\nimport os,time,pathlib\nIMPORTS=pathlib.Path({imports})\nFLAG=pathlib.Path({flag})\nwith IMPORTS.open('a') as f: f.write(str(os.getpid())+'\\n')\ndef run(frame,ctx):\n    mode=FLAG.read_text() if FLAG.exists() else ''\n    if mode=='exception': raise RuntimeError('diagnostic failure')\n    if mode=='crash': os._exit(23)\n    if mode=='timeout': time.sleep(10)\n    if mode=='fork_timeout':\n        if hasattr(os,'fork'): os.fork()\n        time.sleep(10)\n    if mode=='protocol':\n        import __main__\n        __main__._protocol.write(b'bad reply\\n')\n    if mode=='log': print('x'*10000)\n    if mode=='malformed': return {{}}\n    print('job', ctx['epoch'])\n    os.write(1,b'native stdout\\n')\n    rows=[] if frame.is_empty() else [(ctx['window_ns'],0,float('nan') if mode=='nan' else float(frame['value'].mean()),0)]\n    port=next(iter(ctx['operator']['outputs']))\n    return {{port:pl.DataFrame(rows,schema=SCHEMA,orient='row')}}\ndef other(frame,ctx):\n    return run(frame,ctx)\n"
    )
}

fn imports(directory: &tempfile::TempDir) -> Vec<u32> {
    std::fs::read_to_string(directory.path().join("imports.txt"))
        .unwrap()
        .lines()
        .map(|line| line.parse().unwrap())
        .collect()
}

#[cfg(unix)]
fn assert_reaped(pid: u32) {
    assert!(
        !std::process::Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success(),
        "worker {pid} survived cleanup"
    );
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn warm_workers_reuse_module_across_entrypoints_and_reap_on_close() {
    let directory = tempfile::tempdir().unwrap();
    let mut p = custom_plan(&directory, &diagnostic_code(&directory));
    let mut executor = PythonExecutor::new(python());
    executor.pool_size = 1;
    let e = Engine::open(
        directory.path().join("warm.duckdb"),
        Limits::default(),
        Arc::new(executor),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p.clone() })
        .unwrap();
    for index in 0..3 {
        ingest(
            &e,
            &format!("input-{index}"),
            vec![put(A, 1, 20.0 + index as f64)],
        );
        if index == 1 {
            p.id = "P2".into();
            p.operators[0].version = "2".into();
            if let Function::Python { entrypoint, .. } = &mut p.operators[0].function {
                *entrypoint = "other".into();
            }
            e.submit("admin", "entrypoint", Request::Activate { plan: p.clone() })
                .unwrap();
        }
        e.step().unwrap();
        assert_eq!(value(&e.snapshot().unwrap(), R), Some(20.0 + index as f64));
    }
    let stats = e.python_worker_stats().unwrap();
    assert_eq!(
        (stats.spawned, stats.reused, stats.resident, stats.idle),
        (1, 2, 1, 1)
    );
    let telemetry = &stats.telemetry;
    assert_eq!(
        (
            telemetry.lease_requests,
            telemetry.returned_jobs,
            telemetry.failed_jobs
        ),
        (3, 3, 0)
    );
    assert_eq!(
        (
            telemetry.cold_start.count,
            telemetry.cold_service.count,
            telemetry.warm_service.count
        ),
        (1, 1, 2)
    );
    assert_eq!((stats.queued, stats.oldest_queue_age_ms), (0, 0.0));
    assert_eq!(telemetry.workers.len(), 1);
    let worker = &telemetry.workers[0];
    assert_eq!((worker.state.as_str(), worker.jobs), ("idle", 3));
    let job = worker.last_job.as_ref().unwrap();
    assert!(!job.cold_worker && job.returned);
    assert_eq!(job.groups, 1);
    assert_eq!(job.service_ms, job.prepare_ms + job.execution_ms);
    assert_eq!(
        job.total_ms,
        job.service_ms + job.queue_wait_ms + job.cold_start_ms
    );
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    assert!(telemetry.rss_complete && telemetry.rss_bytes.unwrap() > 0);
    let pids = imports(&directory);
    assert_eq!(pids.len(), 1);
    assert_eq!(worker.pid, pids[0]);
    drop(e);
    #[cfg(unix)]
    assert_reaped(pids[0]);
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn pool_replication_is_bounded_under_wide_native_scheduling() {
    let directory = tempfile::tempdir().unwrap();
    let code = diagnostic_code(&directory)
        .replace("    print('job'", "    time.sleep(0.05)\n    print('job'");
    let mut p = custom_plan(&directory, &code);
    let op = p.operators.pop().unwrap();
    for index in 0..8 {
        let mut copy = op.clone();
        copy.id = format!("copy-{index}");
        copy.outputs
            .insert("mean".into(), format!("urn:copy-{index}"));
        p.operators.push(copy);
    }
    let mut executor = PythonExecutor::new(python());
    executor.pool_size = 2;
    let e = Engine::open(
        directory.path().join("wide.duckdb"),
        Limits {
            workers: 8,
            ..Limits::default()
        },
        Arc::new(executor),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "data", vec![put(A, 1, 20.0)]);
    std::thread::scope(|scope| {
        let step = scope.spawn(|| e.step().unwrap());
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let stats = e.python_worker_stats().unwrap();
            assert!(stats.resident <= 2);
            if stats.queued > 0 && stats.oldest_queue_age_ms > 0.0 {
                break;
            }
            assert!(!step.is_finished(), "did not observe pool waiting");
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        step.join().unwrap();
    });
    let stats = e.python_worker_stats().unwrap();
    assert!(stats.peak_queued > 0);
    assert_eq!((stats.queued, stats.oldest_queue_age_ms), (0, 0.0));
    assert_eq!(
        (
            stats.telemetry.lease_requests,
            stats.telemetry.returned_jobs
        ),
        (8, 8)
    );
    assert_eq!(stats.telemetry.queue_wait.count, 8);
    assert_eq!(stats.telemetry.workers.len(), 2);
    assert_eq!(stats.telemetry.warm_service.count, 6);
    assert_eq!(
        (
            stats.spawned,
            stats.reused,
            stats.resident,
            stats.peak_active
        ),
        (2, 6, 2, 2)
    );
    assert_eq!(imports(&directory).len(), 2);
    let snapshot = e.snapshot().unwrap();
    for index in 0..8 {
        assert_eq!(
            snapshot.readings(&format!("urn:copy-{index}")).unwrap()[0]
                .data
                .value,
            20.0
        );
    }
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn failed_warm_epochs_discard_processes_and_retry_without_partial_publication() {
    for mode in [
        "exception",
        "crash",
        "timeout",
        "fork_timeout",
        "log",
        "malformed",
        "nan",
        "protocol",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let p = custom_plan(&directory, &diagnostic_code(&directory));
        let mut executor = PythonExecutor::new(python());
        executor.pool_size = 1;
        executor.timeout = Duration::from_secs(2);
        executor.max_output_bytes = 4096;
        let e = Engine::open(
            directory.path().join("retry.duckdb"),
            Limits {
                isolate_failures: false,
                ..Limits::default()
            },
            Arc::new(executor),
        )
        .unwrap();
        e.submit("admin", "plan", Request::Activate { plan: p })
            .unwrap();
        ingest(&e, "initial", vec![put(A, 1, 20.0)]);
        e.step().unwrap();
        let frontier = e.snapshot().unwrap();
        let pid = imports(&directory)[0];
        std::fs::write(directory.path().join("flag"), mode).unwrap();
        let receipt = ingest(&e, "correction", vec![put(A, 1, 30.0)]);
        let started = Instant::now();
        assert!(e.step().is_err(), "accepted {mode}");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(e.snapshot().unwrap().applied, frontier.applied);
        assert_eq!(value(&e.snapshot().unwrap(), R), Some(20.0));
        let stats = e.python_worker_stats().unwrap();
        assert_eq!(stats.resident, 0);
        assert_eq!((stats.queued, stats.oldest_queue_age_ms), (0, 0.0));
        assert!(stats.telemetry.workers.is_empty());
        assert_eq!(ingest(&e, "correction", vec![put(A, 1, 30.0)]), receipt);
        #[cfg(unix)]
        assert_reaped(pid);
        std::fs::remove_file(directory.path().join("flag")).unwrap();
        e.step().unwrap();
        assert_eq!(value(&e.snapshot().unwrap(), R), Some(30.0));
        assert_eq!(imports(&directory).len(), 2);
    }
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn worker_job_and_age_limits_recycle_warm_instances() {
    for age_limited in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let p = custom_plan(&directory, &diagnostic_code(&directory));
        let mut executor = PythonExecutor::new(python());
        executor.pool_size = 1;
        if age_limited {
            executor.max_worker_age = Duration::from_nanos(1);
        } else {
            executor.max_worker_jobs = 2;
        }
        let e = Engine::open(
            directory.path().join("recycle.duckdb"),
            Limits::default(),
            Arc::new(executor),
        )
        .unwrap();
        e.submit("admin", "plan", Request::Activate { plan: p })
            .unwrap();
        for index in 0..3 {
            ingest(
                &e,
                &format!("input-{index}"),
                vec![put(A, 1, 20.0 + index as f64)],
            );
            e.step().unwrap();
        }
        let pids = imports(&directory);
        assert_eq!(pids.len(), if age_limited { 3 } else { 2 });
        #[cfg(unix)]
        assert_reaped(pids[0]);
    }
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn warm_cache_never_bypasses_artifact_validation() {
    let directory = tempfile::tempdir().unwrap();
    let code = diagnostic_code(&directory);
    let p = custom_plan(&directory, &code);
    let e = Engine::open(
        directory.path().join("digest.duckdb"),
        Limits {
            isolate_failures: false,
            ..Limits::default()
        },
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "initial", vec![put(A, 1, 20.0)]);
    e.step().unwrap();
    std::fs::write(directory.path().join("function.py"), "changed").unwrap();
    ingest(&e, "correction", vec![put(A, 1, 30.0)]);
    assert!(
        matches!(e.step(), Err(Error::Execution(message)) if message.contains("digest mismatch"))
    );
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(20.0));
    assert_eq!(e.python_worker_stats().unwrap().resident, 0);
    std::fs::write(directory.path().join("function.py"), code).unwrap();
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(30.0));
    assert_eq!(imports(&directory).len(), 2);
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn fresh_execution_remains_available_for_control_measurements() {
    let directory = tempfile::tempdir().unwrap();
    let p = custom_plan(&directory, &diagnostic_code(&directory));
    let mut executor = PythonExecutor::new(python());
    executor.pool_size = 0;
    let e = Engine::open(
        directory.path().join("fresh.duckdb"),
        Limits::default(),
        Arc::new(executor),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    for index in 0..2 {
        ingest(
            &e,
            &format!("input-{index}"),
            vec![put(A, 1, 20.0 + index as f64)],
        );
        e.step().unwrap();
    }
    assert_eq!(imports(&directory).len(), 2);
    assert_eq!(e.python_worker_stats().unwrap().resident, 0);
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn new_artifact_versions_evict_old_modules_under_the_same_resident_bound() {
    let directory = tempfile::tempdir().unwrap();
    let code = diagnostic_code(&directory);
    let mut p = custom_plan(&directory, &code);
    let mut executor = PythonExecutor::new(python());
    executor.pool_size = 1;
    let e = Engine::open(
        directory.path().join("versions.duckdb"),
        Limits::default(),
        Arc::new(executor),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p.clone() })
        .unwrap();
    ingest(&e, "data", vec![put(A, 1, 20.0)]);
    e.step().unwrap();
    let old_pid = imports(&directory)[0];
    let new_code = code.replace(
        "float(frame['value'].mean())",
        "float(frame['value'].mean())+5.0",
    );
    std::fs::write(directory.path().join("function.py"), &new_code).unwrap();
    p.id = "P2".into();
    p.operators[0].version = "2".into();
    if let Function::Python { sha256, .. } = &mut p.operators[0].function {
        *sha256 = artifact_digest(new_code.as_bytes());
    }
    e.submit("admin", "new-version", Request::Activate { plan: p })
        .unwrap();
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(25.0));
    assert_eq!(imports(&directory).len(), 2);
    assert_eq!(e.python_worker_stats().unwrap().resident, 1);
    #[cfg(unix)]
    assert_reaped(old_pid);
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn failed_model_initialization_is_counted_without_leaking_registry_or_slot() {
    let directory = tempfile::tempdir().unwrap();
    let p = custom_plan(
        &directory,
        "raise RuntimeError('model initialization failed')\ndef run(frame,ctx): return {}\n",
    );
    let e = Engine::open(
        directory.path().join("startup.duckdb"),
        Limits {
            isolate_failures: false,
            ..Limits::default()
        },
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "input", vec![put(A, 1, 20.0)]);
    assert!(e.step().is_err());
    let stats = e.python_worker_stats().unwrap();
    assert_eq!((stats.resident, stats.queued, stats.spawned), (0, 0, 0));
    assert_eq!(stats.telemetry.startup_failures, 1);
    assert_eq!(stats.telemetry.cold_start.count, 1);
    assert_eq!(stats.telemetry.total.count, 0);
    assert!(stats.telemetry.workers.is_empty());
    assert_eq!(stats.telemetry.rss_bytes, Some(0));
    assert_eq!(e.snapshot().unwrap().applied, 0);
}

const WINDOW_MEAN: &str = "def run(frame, ctx):\n    if frame.is_empty():\n        return {'mean': pl.DataFrame(schema=SCHEMA)}\n    return {'mean': pl.DataFrame({'event_time_ns': [ctx['window_ns']], 'sample_key': [0], 'value': [frame['value'].mean()], 'quality': [0]}, schema=SCHEMA)}\n";
// One call for every affected window; `window_ns` says which window each row is for.
const BATCH_MEAN: &str = "def run(frame, ctx):\n    assert frame['window_ns'].is_in([w['window_ns'] for w in ctx['windows']]).all()\n    out = frame.group_by('window_ns').agg(pl.col('value').mean()).select(\n        pl.col('window_ns').alias('event_time_ns'), pl.lit(0).alias('sample_key'), 'value', pl.lit(0).alias('quality'))\n    return {'mean': out.cast(SCHEMA)}\n";

/// The room-mean operator over overlapping two-minute windows every minute.
fn rolling_plan(directory: &std::path::Path, code: Option<(&str, bool)>) -> Plan {
    let mut p = plan(false);
    p.operators.truncate(1);
    p.operators[0].window = Window::Rolling {
        step_ns: MINUTE,
        origin_ns: 0,
        lookback_ns: 2 * MINUTE,
        lookahead_ns: 0,
    };
    // The Python functions weight observations equally, so the native
    // comparison does too.
    p.operators[0].function = Function::Mean {
        port: "mean".into(),
        per_stream: false,
    };
    if let Some((code, batch)) = code {
        let path = directory.join(if batch { "batch.py" } else { "window.py" });
        let code = format!("{PRELUDE}{code}");
        std::fs::write(&path, &code).unwrap();
        p.operators[0].function = Function::Python {
            path: path.to_string_lossy().into_owned(),
            sha256: artifact_digest(code.as_bytes()),
            entrypoint: "run".into(),
            batch,
            sequential: false,
        };
    }
    p
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn batch_python_matches_per_window_python_and_native_on_rolling_repairs() {
    let directory = tempfile::tempdir().unwrap();
    let engines: Vec<_> = [Some((WINDOW_MEAN, false)), Some((BATCH_MEAN, true)), None]
        .into_iter()
        .enumerate()
        .map(|(index, code)| {
            let executor: Arc<dyn Executor> = if code.is_some() {
                Arc::new(PythonExecutor::new(python()))
            } else {
                Arc::new(NativeExecutor)
            };
            let e = Engine::open(
                directory.path().join(format!("{index}.duckdb")),
                Limits::default(),
                executor,
            )
            .unwrap();
            e.submit(
                "admin",
                "plan",
                Request::Activate {
                    plan: rolling_plan(directory.path(), code),
                },
            )
            .unwrap();
            e
        })
        .collect();
    let steps = [
        vec![
            put(A, 0, 20.0),
            put(A, 1, 22.0),
            put(B, 1, 30.0),
            put(A, 5, 24.0),
        ],
        // A correction repairs every overlapping window that read it.
        vec![put(A, 1, 40.0)],
        // Late data on a window edge.
        vec![put(B, -2, 10.0), put(B, 3, 26.0)],
        // Deleting the only readings near minute 5 empties those windows,
        // which must retract their outputs.
        vec![delete(A, 5)],
    ];
    for (index, mutations) in steps.into_iter().enumerate() {
        let mut results = Vec::new();
        for e in &engines {
            ingest(e, &format!("step-{index}"), mutations.clone());
            e.step().unwrap();
            results.push(
                e.snapshot()
                    .unwrap()
                    .all_readings()
                    .map(Result::unwrap)
                    .map(|r| (r.key.clone(), r.data.clone()))
                    .collect::<Vec<_>>(),
            );
        }
        assert!(
            results[0].len() > 6,
            "step {index} produced too little to compare"
        );
        assert_eq!(results[0], results[1], "batch differs at step {index}");
        assert_eq!(
            results[0], results[2],
            "per-window differs from native at step {index}"
        );
    }
}

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn batch_rows_outside_affected_windows_fail_without_publishing_outputs() {
    let directory = tempfile::tempdir().unwrap();
    let off_window = "def run(frame, ctx):\n    t = max(w['window_ns'] for w in ctx['windows']) + 1\n    return {'mean': pl.DataFrame({'event_time_ns': [t], 'sample_key': [0], 'value': [1.0], 'quality': [0]}, schema=SCHEMA)}\n";
    let e = Engine::open(
        directory.path().join("data.duckdb"),
        Limits::default(),
        Arc::new(PythonExecutor::new(python())),
    )
    .unwrap();
    e.submit(
        "admin",
        "plan",
        Request::Activate {
            plan: rolling_plan(directory.path(), Some((off_window, true))),
        },
    )
    .unwrap();
    ingest(&e, "reading", vec![put(A, 1, 20.0)]);
    e.step().unwrap();
    let error = e
        .status()
        .unwrap()
        .failures
        .values()
        .find_map(|f| f.error.clone())
        .unwrap();
    assert!(error.contains("not at an affected window"), "{error}");
    assert_eq!(e.snapshot().unwrap().epoch, 1);
    assert!(
        e.snapshot()
            .unwrap()
            .get(&Key::new(R, BASE))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        e.snapshot()
            .unwrap()
            .get(&Key::new(A, BASE + MINUTE))
            .unwrap()
            .unwrap()
            .data
            .value,
        20.0
    );
}

// Scales the window mean by a typed parameter; asserts it arrives as a number.
const SCALED_MEAN: &str = "from escapement import emit\ndef run(frame, ctx):\n    scale = ctx['parameters']['scale']\n    assert isinstance(scale, float), scale\n    return {'mean': emit(ctx, frame['value'].mean() * scale if frame.height else None)}\n";
const SCALED_BATCH_MEAN: &str = "from escapement import emit_windows\ndef run(frame, ctx):\n    scale = ctx['parameters']['scale']\n    assert isinstance(scale, float), scale\n    means = frame.group_by('window_ns').agg((pl.col('value').mean() * scale).alias('value'))\n    return {'mean': emit_windows(means)}\n";

#[test]
#[ignore = "requires uv sync; cargo test --test python -- --ignored"]
fn parameters_reach_both_modes_typed_and_a_new_value_rebuilds_history() {
    let directory = tempfile::tempdir().unwrap();
    for (index, (code, batch)) in [(SCALED_MEAN, false), (SCALED_BATCH_MEAN, true)]
        .into_iter()
        .enumerate()
    {
        let e = Engine::open(
            directory.path().join(format!("{index}.duckdb")),
            Limits::default(),
            Arc::new(PythonExecutor::new(python())),
        )
        .unwrap();
        let mut p = rolling_plan(directory.path(), Some((code, batch)));
        p.operators[0].parameters = BTreeMap::from([("scale".into(), serde_json::json!(2.0))]);
        e.submit("admin", "plan", Request::Activate { plan: p.clone() })
            .unwrap();
        ingest(&e, "reading", vec![put(A, 0, 10.0), put(A, 1, 20.0)]);
        e.step().unwrap();
        // The window at minute 1 reads both readings: mean 15, scaled by 2.
        let at = |e: &Engine| {
            e.snapshot()
                .unwrap()
                .get(&Key::new(R, BASE + MINUTE))
                .unwrap()
                .and_then(|r| r.data.value.number())
        };
        assert_eq!(at(&e), Some(30.0));

        // A new version with a new value rebuilds history without new data.
        p.id = "P2".into();
        p.operators[0].version = "2".into();
        p.operators[0]
            .parameters
            .insert("scale".into(), serde_json::json!(3.0));
        e.submit("admin", "rescale", Request::Activate { plan: p })
            .unwrap();
        e.step().unwrap();
        assert_eq!(at(&e), Some(45.0), "batch={batch}");
    }
}
