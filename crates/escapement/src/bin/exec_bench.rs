//! Measures the Python pool.
//!
//! ```text
//! escapement-exec-bench [--python PATH] [--repeats N]
//! ```
//!
//! Python is `--python`, `ESCAPEMENT_PYTHON`, or the Python package's `.venv`.
//! Each figure is the median and the slowest of `--repeats` runs (default
//! 20) after one warm-up. The functions are written to a temporary
//! directory on the workers' path.

#![forbid(unsafe_code)]

use escapement::exec::{
    Context, Executor, InputRow, Mode, Outcome, Plan, Pool, Run, Settings, Time, Value, WindowRef,
    run,
};
use escapement::geometry::Window;
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, RoleSpec, Template,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const MINUTE: Time = 60_000_000_000;
/// 2024-01-01, midnight, in nanoseconds.
const T0: Time = 1_704_067_200 * 1_000_000_000;

const FUNCTIONS: &str = r#"import os
import polars as pl


def mean(rows, context):
    if context["parameters"].get("crash"):
        os._exit(3)
    m = rows["value"].mean()
    return {"p0": pl.DataFrame({"time": [context["body"][0]], "value": [0.0 if m is None else m]})}


def mean_vectorized(rows, context):
    out = rows.group_by("instance", "anchor").agg(pl.col("value").mean().fill_null(0.0))
    return {"p0": out.select("instance", pl.col("anchor").alias("time"), "value")}
"#;

fn python(args: &[String]) -> PathBuf {
    let flag = args
        .iter()
        .position(|a| a == "--python")
        .map(|i| PathBuf::from(&args[i + 1]));
    let venv = Path::new(env!("CARGO_MANIFEST_DIR")).join(if cfg!(windows) {
        "../python/.venv/Scripts/python.exe"
    } else {
        "../python/.venv/bin/python"
    });
    flag.or_else(|| std::env::var_os("ESCAPEMENT_PYTHON").map(PathBuf::from))
        .unwrap_or(venv)
}

/// Minute buckets, one role `x` reading `lookback` minutes back, port `p0`.
fn template(module: &str, name: &str, digest: &str, mode: Mode, lookback: i64) -> Template {
    Template {
        function: Function {
            module: module.into(),
            name: name.into(),
            digest: digest.into(),
            mode,
        },
        window: Window::buckets(T0, MINUTE).unwrap(),
        roles: [("x".to_string(), RoleSpec::span(lookback * MINUTE, 0))].into(),
        ports: ["p0".to_string()].into(),
        freshness: Freshness::Synchronous,
        annotations: Json::Null,
    }
}

/// `templates`, each with `instances` instances reading their own stream.
fn plan(templates: &[(&str, Template)], instances: usize) -> Plan {
    let mut plan = Plan::default();
    for (id, t) in templates {
        plan.templates.insert((*id).into(), t.clone());
        for k in 0..instances {
            let key = format!("i{k}");
            let instance = InstanceId::new(*id, &key);
            plan.instances.insert(
                instance.clone(),
                Instance {
                    outputs: [("p0".to_string(), format!("{id}/{key}"))].into(),
                    ..Instance::default()
                },
            );
            plan.bindings
                .insert(Binding::new(instance, "x", format!("src/{id}/{key}")));
        }
    }
    plan
}

/// A run of `windows` minute windows per instance of `template`, with a
/// reading a minute, and as many readings before them as the lookback
/// reads.
fn rows(context: &Context, windows: i64, lookback: i64) -> (Vec<WindowRef>, Vec<InputRow>) {
    let mut ws = Vec::new();
    let mut rs = Vec::new();
    for (key, instance) in context.instances() {
        for m in 0..windows {
            ws.push(WindowRef::new(key, T0 + (lookback + m) * MINUTE));
        }
        let stream = &instance.bindings[0].stream;
        for m in 0..windows + lookback {
            rs.push(InputRow {
                instance: key.clone(),
                role: "x".into(),
                stream: stream.clone(),
                time: T0 + m * MINUTE + 1,
                value: Value::Number(m as f64),
            });
        }
    }
    (ws, rs)
}

fn measure(repeats: usize, mut f: impl FnMut()) -> (Duration, Duration) {
    f();
    let mut times: Vec<Duration> = (0..repeats)
        .map(|_| {
            let started = Instant::now();
            f();
            started.elapsed()
        })
        .collect();
    times.sort();
    (times[times.len() / 2], times[times.len() - 1])
}

fn report(what: &str, (median, slowest): (Duration, Duration), extra: &str) {
    println!(
        "| {what} | {:.2} ms | {:.2} ms | {extra} |",
        median.as_secs_f64() * 1e3,
        slowest.as_secs_f64() * 1e3
    );
}

fn done(executor: &dyn Executor, context: &Context, windows: &[WindowRef], rows: &[InputRow]) {
    let result = run(executor, &Run::new(context, windows.to_vec(), rows, &[])).unwrap();
    assert!(
        result
            .instances
            .values()
            .all(|o| matches!(o, Outcome::Done { .. })),
        "{result:?}"
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let repeats = args
        .iter()
        .position(|a| a == "--repeats")
        .map_or(20, |i| args[i + 1].parse().unwrap());
    let directory = tempfile::tempdir().unwrap();
    let package = directory.path().join("bench");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(package.join("__init__.py"), "").unwrap();
    for k in 0..60 {
        std::fs::write(package.join(format!("m{k}.py")), FUNCTIONS).unwrap();
    }
    let mut settings = Settings::new(python(&args));
    settings.path = vec![directory.path().to_owned()];
    settings.workers = 4;
    println!("| Operation | Median | Slowest | Notes |\n| --- | --- | --- | --- |");

    let start = measure(repeats.min(10), || {
        let pool = Pool::new(settings.clone()).unwrap();
        pool.resolve("bench.m0", "mean").unwrap();
    });
    report(
        "A new pool's first resolve: start a worker, read, load and check a module",
        start,
        "",
    );

    let pool = Pool::new(settings.clone()).unwrap();
    let digests: Vec<String> = (0..60)
        .map(|k| pool.resolve(&format!("bench.m{k}"), "mean").unwrap().digest)
        .collect();
    let reload = measure(repeats, || assert!(pool.reload().unwrap().is_empty()));
    report("`reload` of 60 modules, none changed", reload, "");

    let per_window = |k: usize, lookback: i64| {
        let t = template(
            &format!("bench.m{k}"),
            "mean",
            &digests[k],
            Mode::PerWindow,
            lookback,
        );
        plan(&[("t", t)], 1)
    };
    let one = per_window(0, 0);
    let context = Context::new(&one, "t").unwrap();
    let (w, r) = rows(&context, 1, 0);
    report(
        "A one-window run on a warm worker",
        measure(repeats, || done(&pool, &context, &w, &r)),
        "the protocol's fixed cost",
    );

    for (instances, windows) in [(10, 10), (100, 100)] {
        for (name, mode) in [
            ("mean", Mode::PerWindow),
            ("mean_vectorized", Mode::Vectorized),
        ] {
            let t = template("bench.m1", name, &digests[1], mode, 0);
            let p = plan(&[("t", t)], instances);
            let context = Context::new(&p, "t").unwrap();
            let (w, r) = rows(&context, windows as i64, 0);
            let n = w.len();
            let m = measure(repeats.min(10), || done(&pool, &context, &w, &r));
            report(
                &format!("{n} windows, one row each, {mode:?}"),
                m,
                &format!("{:.1} µs a window", m.0.as_secs_f64() * 1e6 / n as f64),
            );
        }
    }

    for (name, mode) in [
        ("mean", Mode::PerWindow),
        ("mean_vectorized", Mode::Vectorized),
    ] {
        let t = template("bench.m2", name, &digests[2], mode, 60);
        let p = plan(&[("t", t)], 10);
        let context = Context::new(&p, "t").unwrap();
        let (w, r) = rows(&context, 100, 60);
        let m = measure(repeats.min(10), || done(&pool, &context, &w, &r));
        report(
            &format!("1,000 windows with a 60-minute lookback, {mode:?}"),
            m,
            &format!(
                "{} distinct rows, sent as {} (each once per window that reads it)",
                r.len(),
                w.len() * 61
            ),
        );
    }

    // Benicia: 300 instances of 10 templates, one window each, the 10 runs
    // spread over 4 workers from 4 threads.
    let templates: Vec<(String, Template)> = (0..10)
        .map(|k| {
            let t = template(
                &format!("bench.m{}", 10 + k),
                "mean",
                &digests[10 + k],
                Mode::PerWindow,
                2,
            );
            (format!("t{k}"), t)
        })
        .collect();
    let named: Vec<(&str, Template)> = templates
        .iter()
        .map(|(n, t)| (n.as_str(), t.clone()))
        .collect();
    let benicia = plan(&named, 30);
    let contexts: Vec<Context> = templates
        .iter()
        .map(|(n, _)| Context::new(&benicia, n).unwrap())
        .collect();
    let runs: Vec<(Vec<WindowRef>, Vec<InputRow>)> =
        contexts.iter().map(|c| rows(c, 1, 2)).collect();
    let epoch = || {
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some((w, r)) = runs.get(i) else { break };
                        done(&pool, &contexts[i], w, r);
                    }
                });
            }
        });
    };
    report(
        "A Benicia-shaped epoch: 300 instances of 10 templates, one window each, 4 workers",
        measure(repeats, epoch),
        "10 runs from 4 threads",
    );

    // A six-stage chain, one template per module: each stage's run waits for
    // the one before it.
    let stages: Vec<Plan> = (0..6).map(|k| per_window(20 + k, 1)).collect();
    let stage_contexts: Vec<Context> = stages
        .iter()
        .map(|p| Context::new(p, "t").unwrap())
        .collect();
    let stage_rows: Vec<_> = stage_contexts.iter().map(|c| rows(c, 1, 1)).collect();
    report(
        "A six-stage chain, one template per module, one window a stage, 4 workers",
        measure(repeats, || {
            for (c, (w, r)) in stage_contexts.iter().zip(&stage_rows) {
                done(&pool, c, w, r);
            }
        }),
        "per epoch; the design measured 752 ms (one module per worker) and 7.4 ms (one file)",
    );

    // Isolation: one instance of 300 crashes its worker.
    let t = template("bench.m30", "mean", &digests[30], Mode::PerWindow, 0);
    let mut crashing = plan(&[("t", t)], 300);
    crashing
        .instances
        .get_mut(&InstanceId::new("t", "i137"))
        .unwrap()
        .parameters
        .insert("crash".into(), Json::from(true));
    let context = Context::new(&crashing, "t").unwrap();
    let (w, r) = rows(&context, 1, 0);
    let before = pool.stats().runs;
    let started = Instant::now();
    let result = run(&pool, &Run::new(&context, w, &r, &[])).unwrap();
    let elapsed = started.elapsed();
    let failed: Vec<&String> = result
        .instances
        .iter()
        .filter(|(_, o)| matches!(o, Outcome::Failed { .. }))
        .map(|(k, _)| k)
        .collect();
    assert_eq!(failed, ["i137"]);
    report(
        "Isolating one crashing instance of 300",
        (elapsed, elapsed),
        &format!("{} runs, once", pool.stats().runs - before),
    );
    println!("\n{:?}", pool.stats());
}
