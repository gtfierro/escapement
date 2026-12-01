//! The engine on two Python pools that read no module files: an
//! activation brings its module's bytes, which the store keeps, and the
//! pools run those bytes, after the file changes and after the engine
//! opens again.
//!
//! These tests need the environment `uv sync --project crates/python`
//! builds, or an interpreter named by `ESCAPEMENT_PYTHON`, with polars and
//! pyarrow.

use crate::common::{
    Backend, Model, current, module, outputs, request, runner, settings, sources_at,
};
use escapement::exec::testing::write_python_functions;
use escapement::plan::Plan;
use escapement::plan::testing::plans;
use escapement::repair::testing::{prepare, writes};
use escapement::series::Store;
use escapement::{Engine, Executors, RequestId};
use proptest::strategy::{Strategy, ValueTree};
use std::sync::Arc;
use std::time::Duration;

fn pools(store: Arc<dyn Store>, directory: &std::path::Path) -> Executors {
    let python = escapement::exec::testing::python();
    assert!(
        python.is_file(),
        "no Python at {}: run `uv sync --project crates/python`, or set ESCAPEMENT_PYTHON",
        python.display()
    );
    let pool = |workers| {
        let mut s = escapement::exec::Settings::new(&python);
        // Its parent package is imported from the path; the module itself
        // only from the bytes the engine holds.
        s.path = vec![directory.to_owned()];
        s.workers = workers;
        s
    };
    Executors::python(store, pool(2), pool(1)).unwrap()
}

#[test]
fn the_pools_run_the_bytes_the_store_keeps() {
    let directory = tempfile::tempdir().unwrap();
    let file = write_python_functions(directory.path()).unwrap();
    let module = module(&std::fs::read(&file).unwrap(), &file.display().to_string());
    let digest = module.digest.clone();
    let mut runner = runner(1);
    let plan: Plan = loop {
        let mut plan = prepare(plans().new_tree(&mut runner).unwrap().current());
        if plan.instances.len() >= 3 && plan.bindings.len() >= 5 {
            for t in plan.templates.values_mut() {
                t.function.digest = digest.clone();
            }
            break plan;
        }
    };
    let batches: Vec<_> = (0..6)
        .map(|_| writes(40).new_tree(&mut runner).unwrap().current())
        .collect();

    let mut backend = Backend::duckdb();
    let open = |backend: &Backend| {
        let executors = pools(backend.store(), directory.path());
        Engine::open(backend.store(), executors, settings(false)).unwrap()
    };
    let engine = open(&backend);
    engine
        .activate(RequestId::new("test", "plan"), plan.clone(), vec![module])
        .unwrap();
    // The file changes; the engine runs what it was given.
    std::fs::write(&file, "raise ImportError('read from the file')\n").unwrap();
    let mut model = Model::default();
    let send = |model: &mut Model, engine: &Engine, from: usize, to: usize| {
        let mut last = None;
        for (n, w) in batches.iter().enumerate().take(to).skip(from) {
            let r = request(w);
            model.apply(&r);
            last = Some(
                crate::common::write(engine, RequestId::new("test", n.to_string()), r).unwrap(),
            );
        }
        engine
            .snapshot_after(last.unwrap(), Duration::from_secs(120))
            .unwrap();
    };
    let check = |model: &Model, engine: &Engine, backend: &Backend| {
        let store = backend.store();
        let n = engine.status().published;
        let mut model = model.clone();
        model.0.retain(|_, s| !s.is_empty());
        assert_eq!(sources_at(&*store, n), model);
        current(&*store, n).unwrap();
        let computed: usize = outputs(&*store, &plan, n).values().map(|s| s.len()).sum();
        assert!(
            computed >= 10,
            "only {computed} derived readings: Python barely ran"
        );
    };
    send(&mut model, &engine, 0, 3);
    check(&model, &engine, &backend);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = open(&backend);
    send(&mut model, &engine, 3, 6);
    check(&model, &engine, &backend);
    engine.close(true).unwrap();
}

// Fixed engine acceptance cases. Worker lifecycle and protocol tests live in exec.
use crate::common::fixture::{
    Builder, Raising, delete, executors, numbers_of, put, series, text, write as write_rows,
};
use escapement::geometry::{Interval, Window};
use escapement::plan::{Json, Mode, Object, RoleSpec};
use escapement::series::{RecordError, Value};
use escapement::{Module, Reason};

fn custom(code: &str, mode: Mode, window: Window, role: RoleSpec) -> (Plan, Module) {
    let helper = r#"
import polars as pl
def times(ns):
    return pl.Series("time", ns, dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
"#;
    let mut module = module(format!("{helper}{code}").as_bytes(), "acceptance.py");
    module.module = "acceptance".into();
    let mut plan = Builder::new()
        .template("t", "run", window, &[("x", role)], &["p"])
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .build();
    let t = plan.templates.get_mut("t").unwrap();
    t.function.digest.clone_from(&module.digest);
    t.function.module.clone_from(&module.module);
    t.function.mode = mode;
    (plan, module)
}

fn open_python(backend: &Backend, adjust: impl FnOnce(&mut escapement::exec::Settings)) -> Engine {
    let python = escapement::exec::testing::python();
    let mut epoch = escapement::exec::Settings::new(&python);
    epoch.workers = 2;
    adjust(&mut epoch);
    let mut refresh = escapement::exec::Settings::new(&python);
    refresh.workers = 1;
    let store = backend.store();
    let executors = Executors::python(store.clone(), epoch, refresh).unwrap();
    Engine::open(store, executors, settings(true)).unwrap()
}

fn deploy(engine: &Engine, plan: Plan, module: Module) {
    engine
        .activate(RequestId::new("admin", "plan"), plan, vec![module])
        .unwrap();
}

fn failure(engine: &Engine) -> (String, String) {
    let snapshot = engine.snapshot();
    let description = snapshot.describe(Some(&["out"])).unwrap();
    let Some(Reason::Error(RecordError::Failed { kind, message, .. })) =
        description[0].behind.as_ref().map(|b| &b.reason)
    else {
        panic!("expected instance failure: {description:?}")
    };
    (kind.clone(), message.clone())
}

const SUM: &str = r#"
import polars as pl
def run(frame, ctx):
    return {"p": pl.DataFrame({"time": times([ctx["anchor_ns"]]), "value": [float(frame["value"].sum())]})}
"#;

const VECTOR_SUM: &str = r#"
import polars as pl
def run(rows, ctx):
    data = rows.group_by("instance", "anchor").agg(pl.col("value").sum()).rename({"anchor": "time"})
    return {"p": data}
"#;

#[test]
fn polars_pipeline_matches_native_on_corrections_and_graph_repair() {
    let (mut python_plan, module) = custom(
        SUM,
        Mode::PerWindow,
        Window::buckets(0, 10).unwrap(),
        RoleSpec::span(0, 0),
    );
    let child = Builder(python_plan.clone())
        .instance(
            "t",
            "child",
            &[("p", "joined")],
            &[("x", "out"), ("x", "b")],
        )
        .build();
    python_plan = child;
    let mut reference_plan = python_plan.clone();
    let function = &mut reference_plan.templates.get_mut("t").unwrap().function;
    function.name = "sum".into();
    function.module = escapement::exec::testing::MODULE.into();
    let reference = Engine::open(
        Backend::memory().store(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    let python = open_python(&Backend::duckdb(), |_| {});
    deploy(&python, python_plan, module);
    reference
        .activate(RequestId::new("admin", "plan"), reference_plan, vec![])
        .unwrap();
    for (key, rows) in [
        (
            "seed",
            vec![put("src", 1, 20.0), put("b", 1, 10.0), put("src", 11, 30.0)],
        ),
        ("correct", vec![put("src", 1, 40.0), put("src", 2, 5.0)]),
        ("drop", vec![delete("src", 1), delete("src", 11)]),
    ] {
        for e in [&python, &reference] {
            write_rows(e, key, rows.clone());
            while e.step().unwrap().is_some() {}
        }
        for output in ["out", "joined"] {
            assert_eq!(
                numbers_of(&python.snapshot(), output),
                numbers_of(&reference.snapshot(), output),
                "{key} {output}"
            );
        }
    }
    assert_eq!(numbers_of(&python.snapshot(), "joined"), [(0, 15.0)]);
}

#[test]
fn python_functions_read_and_write_text_readings() {
    let code = r#"
import polars as pl
def run(frame, ctx):
    texts = frame["text"].drop_nulls()
    value = {"value": [None], "text": ["fault: " + ",".join(sorted(texts))]} if len(texts) else {"value": [frame["value"].mean()]}
    return {"p": pl.DataFrame({"time": times([ctx["anchor_ns"]]), **value})}
"#;
    let (plan, module) = custom(
        code,
        Mode::PerWindow,
        Window::buckets(0, 10).unwrap(),
        RoleSpec::span(0, 0),
    );
    let engine = open_python(&Backend::memory(), |_| {});
    write_rows(
        &engine,
        "numbers",
        vec![put("src", 1, 20.), put("src", 3, 30.)],
    );
    deploy(&engine, plan, module);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 25.0)]);
    write_rows(&engine, "fault", vec![text("src", 3, "Bad")]);
    engine.step().unwrap();
    assert_eq!(
        series(&engine.snapshot(), "out"),
        [(0, Value::text("fault: Bad"))]
    );
}

fn coverage_plan(code: &str, mode: Mode, span: Interval) -> (Plan, Module) {
    let (mut plan, module) = custom(
        code,
        mode,
        Window::buckets(0, 5).unwrap(),
        RoleSpec::span(0, 0),
    );
    plan = Builder(plan)
        .instance_over(
            "t",
            "a",
            &[("p", "out")],
            &[("x", "silent", span)],
            Object::new(),
        )
        .build();
    plan.bindings = plan
        .bindings
        .into_iter()
        .map(|b| {
            if b.stream == "silent" {
                b.with_context("kelvin")
            } else {
                b
            }
        })
        .collect();
    (plan, module)
}

#[test]
fn functions_see_how_much_of_a_window_each_span_covers() {
    let code = r#"
import polars as pl
def run(frame, ctx):
    binding = next(i for i in ctx["inputs"] if i["stream"] == "silent")
    assert binding["context"] == "kelvin"
    lo, hi = binding["covers_ns"]
    start, end = ctx["body_ns"]
    return {"p": pl.DataFrame({"time": times([start]), "value": [(hi - lo) / (end - start)]})}
"#;
    let (plan, module) = coverage_plan(code, Mode::PerWindow, Interval::new(i64::MIN, 2));
    let engine = open_python(&Backend::memory(), |_| {});
    write_rows(&engine, "data", vec![put("src", 3, 30.)]);
    deploy(&engine, plan, module);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 0.4)]);
}

#[test]
fn batch_windows_keep_silent_declarations_and_their_own_spans() {
    let code = r#"
import polars as pl
def run(frame, ctx):
    assert frame["stream"].unique().to_list() == ["src"]
    bindings = ctx["inputs"].filter(pl.col("stream") == "silent")
    assert bindings["context"].to_list() == ["kelvin"] * bindings.height
    values = (pl.col("covers_end").cast(pl.Int64) - pl.col("covers_start").cast(pl.Int64)) / 5
    return {"p": bindings.select("instance", pl.col("anchor").alias("time"), values.alias("value"))}
"#;
    let (plan, module) = coverage_plan(code, Mode::Vectorized, Interval::new(1, 6));
    let engine = open_python(&Backend::memory(), |_| {});
    write_rows(
        &engine,
        "data",
        vec![put("src", 2, 10.), put("src", 5, 20.)],
    );
    deploy(&engine, plan, module);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 0.8), (5, 0.2)]);
}

#[test]
fn malformed_python_results_never_publish_source_or_frontier() {
    for (i, returned) in [
        "{}",
        "{'p': pl.DataFrame({'time': times([2]), 'value': [1.]})}",
        "{'p': pl.DataFrame({'time': times([1, 1]), 'value': [1., 2.]})}",
        "{'p': pl.DataFrame({'time': times([1]), 'value': [float('nan')]})}",
        "{'p': pl.DataFrame({'value': [1.]})}",
    ]
    .into_iter()
    .enumerate()
    {
        let code = format!("import polars as pl\ndef run(frame,ctx): return {returned}\n");
        let (plan, module) = custom(
            &code,
            Mode::PerWindow,
            Window::instant(),
            RoleSpec::span(0, 0),
        );
        let engine = open_python(&Backend::memory(), |_| {});
        let receipt = write_rows(&engine, "receipt", vec![put("src", 1, 20.)]);
        deploy(&engine, plan, module);
        assert_eq!(engine.step().unwrap(), Some(1));
        assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(1)]);
        assert_eq!(failure(&engine).0, "invalid", "{i}: {returned}");
        assert_eq!(numbers_of(&engine.snapshot(), "src"), [(1, 20.)]);
        assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    }
}

#[test]
fn worker_timeout_and_changed_artifact_block_epoch_without_losing_receipt() {
    let code = "import time\ndef run(frame, ctx): time.sleep(10)\n";
    let (plan, mut module) = custom(
        code,
        Mode::PerWindow,
        Window::instant(),
        RoleSpec::span(0, 0),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("custom.py");
    module.file = path.to_str().unwrap().into();
    std::fs::write(&path, code).unwrap();
    let backend = Backend::duckdb();
    let engine = open_python(&backend, |s| {
        s.run_allowance = Duration::from_millis(500);
        s.window_allowance = Duration::from_millis(1);
    });
    write_rows(&engine, "input", vec![put("src", 1, 20.)]);
    deploy(&engine, plan.clone(), module);
    std::fs::write(path, SUM).unwrap();
    let receipt = write_rows(&engine, "after-deploy", vec![put("src", 2, 30.)]);
    assert_eq!(engine.step().unwrap(), Some(1));
    assert_eq!(failure(&engine).0, "timed_out");
    assert_eq!(engine.step().unwrap(), Some(2));
    assert_eq!(
        write_rows(&engine, "after-deploy", vec![put("src", 2, 30.)]),
        receipt
    );
    assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(2)]);
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    assert_eq!(engine.snapshot().plan().unwrap(), plan);
}

#[test]
fn worker_output_row_and_byte_limits_are_enforced() {
    let code = r#"
import polars as pl
def run(frame, ctx):
    return {"p": pl.DataFrame({"time": times(range(400)), "value": [None] * 400, "text": ["x" * 1024] * 400})}
"#;
    let (plan, module) = custom(
        code,
        Mode::PerWindow,
        Window::buckets(0, 500).unwrap(),
        RoleSpec::span(0, 0),
    );
    for bytes in [true, false] {
        let backend = Backend::memory();
        let mut pool = escapement::exec::Settings::new(escapement::exec::testing::python());
        pool.workers = 1;
        if bytes {
            pool.max_output_bytes = 8 << 10;
        }
        let executors = Executors::python(backend.store(), pool.clone(), pool).unwrap();
        let mut s = settings(true);
        if !bytes {
            s.repair.limits.output_rows = 20;
        }
        let engine = Engine::open(backend.store(), executors, s).unwrap();
        deploy(&engine, plan.clone(), module.clone());
        write_rows(&engine, "data", vec![put("src", 1, 20.)]);
        while engine.step().unwrap().is_some() {}
        assert_eq!(
            failure(&engine).0,
            if bytes { "output_limit" } else { "limit" }
        );
        assert!(numbers_of(&engine.snapshot(), "out").is_empty());
        assert_eq!(numbers_of(&engine.snapshot(), "src"), [(1, 20.)]);
    }
}

#[test]
fn failed_warm_epochs_discard_processes_and_retry_without_partial_publication() {
    let code = r#"
import os
import polars as pl
def run(frame, ctx):
    value = float(frame["value"].sum())
    if value == 99:
        os._exit(3)
    return {"p": pl.DataFrame({"time": times([ctx["anchor_ns"]]), "value": [value]})}
"#;
    let (plan, module) = custom(
        code,
        Mode::PerWindow,
        Window::instant(),
        RoleSpec::span(0, 0),
    );
    let engine = open_python(&Backend::memory(), |_| {});
    write_rows(
        &engine,
        "seed",
        vec![put("src", 1, 10.), put("src", 2, 20.)],
    );
    deploy(&engine, plan, module);
    engine.step().unwrap();
    write_rows(
        &engine,
        "break",
        vec![put("src", 1, 11.), put("src", 2, 99.)],
    );
    engine.step().unwrap();
    assert_eq!(failure(&engine).0, "crashed");
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(1, 10.), (2, 20.)]);
    write_rows(&engine, "repair", vec![put("src", 2, 21.)]);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(1, 11.), (2, 21.)]);
}

#[test]
fn batch_python_matches_per_window_python_and_native_on_rolling_repairs() {
    let role = RoleSpec::span(5, 1);
    let shape = Window::grid_points(0, 2).unwrap();
    let (per_plan, per_module) = custom(SUM, Mode::PerWindow, shape, role.clone());
    let (vec_plan, vec_module) = custom(VECTOR_SUM, Mode::Vectorized, shape, role);
    let mut reference_plan = per_plan.clone();
    let function = &mut reference_plan.templates.get_mut("t").unwrap().function;
    function.name = "sum".into();
    function.module = escapement::exec::testing::MODULE.into();
    let a = open_python(&Backend::memory(), |_| {});
    let b = open_python(&Backend::memory(), |_| {});
    let c = Engine::open(
        Backend::memory().store(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    deploy(&a, per_plan, per_module);
    deploy(&b, vec_plan, vec_module);
    c.activate(RequestId::new("admin", "plan"), reference_plan, vec![])
        .unwrap();
    for (key, rows) in [
        ("seed", vec![put("src", 1, 20.), put("src", 7, 40.)]),
        ("late", vec![put("src", 4, 5.)]),
        ("correct", vec![put("src", 1, 30.)]),
        ("delete", vec![delete("src", 7)]),
    ] {
        for e in [&a, &b, &c] {
            write_rows(e, key, rows.clone());
            while e.step().unwrap().is_some() {}
        }
        let expected = numbers_of(&c.snapshot(), "out");
        assert!(!expected.is_empty());
        assert_eq!(numbers_of(&a.snapshot(), "out"), expected, "{key}");
        assert_eq!(numbers_of(&b.snapshot(), "out"), expected, "{key}");
    }
}

#[test]
fn batch_rows_outside_affected_windows_fail_without_publishing_outputs() {
    let code = r#"
def run(frame, ctx):
    w = ctx["windows"]
    return {"p": w.select("instance").with_columns((w["anchor"].cast(pl.Int64) + 5).cast(pl.Datetime("ns", "UTC")).alias("time"), value=1.0)}
"#;
    let (plan, module) = custom(
        code,
        Mode::Vectorized,
        Window::instant(),
        RoleSpec::span(0, 0),
    );
    let engine = open_python(&Backend::memory(), |_| {});
    write_rows(&engine, "data", vec![put("src", 1, 20.)]);
    deploy(&engine, plan, module);
    engine.step().unwrap();
    let (kind, message) = failure(&engine);
    assert_eq!(kind, "invalid");
    assert!(
        message.contains("outside") || message.contains("window"),
        "{message}"
    );
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    assert_eq!(numbers_of(&engine.snapshot(), "src"), [(1, 20.)]);
}

#[test]
fn parameters_reach_both_modes_typed_and_a_new_value_rebuilds_history() {
    let per = r#"
import polars as pl
def run(frame, ctx):
    scale = ctx["parameters"]["scale"]
    assert isinstance(scale, float)
    return {"p": pl.DataFrame({"time": times([ctx["anchor_ns"]]), "value": [frame["value"].mean() * scale]})}
"#;
    let batch = r#"
import polars as pl
def run(frame, ctx):
    scale = ctx["instances"]["a"]["parameters"]["scale"]
    assert isinstance(scale, float)
    return {"p": frame.group_by("instance", "anchor").agg(pl.col("value").mean() * scale).rename({"anchor": "time"})}
"#;
    for (code, mode) in [(per, Mode::PerWindow), (batch, Mode::Vectorized)] {
        let (plan, module) = custom(
            code,
            mode,
            Window::grid_points(0, 1).unwrap(),
            RoleSpec::span(1, 0),
        );
        let with = |scale| {
            Builder(plan.clone())
                .parameter("t", "a", "scale", Json::from(scale))
                .build()
        };
        let engine = open_python(&Backend::memory(), |_| {});
        write_rows(
            &engine,
            "data",
            vec![put("src", 0, 10.), put("src", 1, 20.)],
        );
        deploy(&engine, with(2.5), module);
        engine.step().unwrap();
        assert_eq!(
            numbers_of(&engine.snapshot(), "out"),
            [(0, 25.), (1, 37.5), (2, 50.)]
        );
        engine
            .activate(RequestId::new("admin", "rescale"), with(3.5), vec![])
            .unwrap();
        engine.step().unwrap();
        assert_eq!(
            numbers_of(&engine.snapshot(), "out"),
            [(0, 35.), (1, 52.5), (2, 70.)]
        );
    }
}
