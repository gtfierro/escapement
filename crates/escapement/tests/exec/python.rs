//! The Python pool, held to the reference executor, and its limits.
//!
//! These tests need the environment `uv sync --project crates/python`
//! builds, or an interpreter named by `ESCAPEMENT_PYTHON`, with polars and
//! pyarrow.

use crate::support::exec::{
    Kind, MODULE, Scenario, exact, own_scenarios, reference, scenarios, write_python_functions,
};
use escapement::exec::{
    Context, Error, FailureKind, Held, InputRow, Outcome, OutputRow, Pool, RunResult, Settings,
    Source, Sourced, Value, WindowRef, run,
};
use escapement::geometry::{Time, Window};
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config, TestRunner};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const SECOND: Time = 1_000_000_000;

fn python() -> PathBuf {
    let path = crate::support::exec::python();
    assert!(
        path.is_file(),
        "no Python at {}: run `uv sync --project crates/python`, or set ESCAPEMENT_PYTHON",
        path.display()
    );
    path
}

/// A directory of modules on a pool's path.
struct Lab {
    directory: tempfile::TempDir,
}

struct DirSource(PathBuf);

impl Source for DirSource {
    fn version(&self, module: &str, digest: &str) -> Result<Option<Held>, String> {
        let mut path = self.0.clone();
        for part in module.split('.') {
            path.push(part);
        }
        let (file, package) = if path.with_extension("py").is_file() {
            (path.with_extension("py"), false)
        } else if path.join("__init__.py").is_file() {
            (path.join("__init__.py"), true)
        } else {
            return Ok(None);
        };
        let bytes = std::fs::read(&file).map_err(|e| e.to_string())?;
        if escapement::plan::sha256_hex(&bytes) != digest {
            return Ok(None);
        }
        Ok(Some(Held {
            file,
            package,
            bytes,
        }))
    }
}

impl Lab {
    fn new() -> Self {
        let lab = Self {
            directory: tempfile::tempdir().unwrap(),
        };
        write_python_functions(lab.directory.path()).unwrap();
        lab
    }

    fn digest(&self, module: &str) -> String {
        let mut path = self.directory.path().to_owned();
        for part in module.split('.') {
            path.push(part);
        }
        let file = path.with_extension("py");
        escapement::plan::sha256_hex(&std::fs::read(file).unwrap())
    }

    /// Writes `module`'s source, as a file under the directory.
    fn write(&self, module: &str, source: &str) -> PathBuf {
        let mut path = self.directory.path().to_owned();
        let parts: Vec<&str> = module.split('.').collect();
        for part in &parts[..parts.len() - 1] {
            path.push(part);
            std::fs::create_dir_all(&path).unwrap();
            let init = path.join("__init__.py");
            if !init.exists() {
                std::fs::write(init, "").unwrap();
            }
        }
        path.push(format!("{}.py", parts[parts.len() - 1]));
        std::fs::write(&path, source).unwrap();
        path
    }

    fn settings(&self) -> Settings {
        let mut settings = Settings::new(python());
        settings.path = vec![self.directory.path().to_owned()];
        settings.source = Some(Sourced(std::sync::Arc::new(DirSource(
            self.directory.path().to_owned(),
        ))));
        settings.workers = 2;
        settings
    }

    fn pool(&self, edit: impl FnOnce(&mut Settings)) -> Pool {
        let mut settings = self.settings();
        edit(&mut settings);
        Pool::new(settings).unwrap()
    }
}

/// One pool for the property tests, with the test functions' digest.
fn shared() -> &'static (Pool, String, Lab) {
    static SHARED: OnceLock<(Pool, String, Lab)> = OnceLock::new();
    SHARED.get_or_init(|| {
        let lab = Lab::new();
        let pool = lab.pool(|s| s.workers = 4);
        let digest = lab.digest(MODULE);
        (pool, digest, lab)
    })
}

type Outcomes = BTreeMap<String, Result<Vec<Time>, (FailureKind, Vec<Time>)>>;

/// The outcomes, with failures compared by kind and windows: the twins'
/// messages differ.
fn outcomes(result: &RunResult) -> Outcomes {
    result
        .instances
        .iter()
        .map(|(k, o)| {
            let o = match o {
                Outcome::Done { evaluated } => Ok(evaluated.clone()),
                Outcome::Failed { failure, windows } => Err((failure.kind, windows.clone())),
            };
            (k.clone(), o)
        })
        .collect()
}

fn both(s: &Scenario, windows: Vec<WindowRef>, stored: &[OutputRow]) -> (RunResult, RunResult) {
    let (pool, digest, _) = shared();
    let s = s.clone().at_digest(digest);
    let context = s.context();
    let r = s.run(&context, windows, stored);
    let expected = run(&reference(&s.template().ports), &r).unwrap();
    let got = run(pool, &r).unwrap();
    (got, expected)
}

fn agree(s: &Scenario, windows: Vec<WindowRef>, stored: &[OutputRow]) -> Result<(), TestCaseError> {
    let (got, expected) = both(s, windows, stored);
    prop_assert_eq!(outcomes(&got), outcomes(&expected));
    prop_assert_eq!(got.rows(), expected.rows());
    Ok(())
}

fn config(cases: u32) -> Config {
    Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    }
}

fn picked(windows: &[WindowRef], picks: &[usize]) -> BTreeSet<(String, Time)> {
    picks
        .iter()
        .map(|i| {
            let w = &windows[i % windows.len()];
            (w.instance.clone(), w.anchor)
        })
        .collect()
}

proptest! {
    #![proptest_config(config(200))]

    /// Per window, with windows that raise.
    #[test]
    fn per_window_agrees_with_the_reference(
        s in scenarios(Kind::Summary, 4),
        picks in prop::collection::vec(0usize..200, 0..3),
    ) {
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        let s = s.clone().raising_at(&picked(&windows, &picks));
        agree(&s, windows, &[])?;
    }

    /// Own ports and early cutoff, with random `direct` flags.
    #[test]
    fn own_ports_agree_with_the_reference(
        s in own_scenarios(3),
        direct in prop::collection::vec(any::<bool>(), 200),
    ) {
        let windows: Vec<WindowRef> = s
            .windows()
            .into_iter()
            .enumerate()
            .map(|(i, w)| WindowRef { direct: direct[i % direct.len()], ..w })
            .collect();
        prop_assume!(!windows.is_empty());
        let (got, expected) = both(&s, windows, &s.stored);
        prop_assert_eq!(outcomes(&got), outcomes(&expected));
        prop_assert_eq!(exact(got.rows()), exact(expected.rows()));
    }
}

proptest! {
    #![proptest_config(config(50))]

    /// Dividing a run's windows among runs changes nothing.
    #[test]
    fn run_invariance_through_python(
        s in scenarios(Kind::Summary, 4),
        groups in prop::collection::vec(0usize..3, 200),
    ) {
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        let (whole, _) = both(&s, windows.clone(), &[]);
        let mut parts = Vec::new();
        for g in 0..3 {
            let part: Vec<WindowRef> = windows
                .iter()
                .enumerate()
                .filter(|(i, _)| groups[i % groups.len()] == g)
                .map(|(_, w)| w.clone())
                .collect();
            if !part.is_empty() {
                parts.extend(both(&s, part, &[]).0.outputs);
            }
        }
        parts.sort_by(|a, b| (&a.instance, &a.port, a.time).cmp(&(&b.instance, &b.port, b.time)));
        prop_assert_eq!(parts.as_slice(), whole.rows());
    }
}

/// Ten-second buckets from 0, one driving role `r0` on `s0`, port `p0`,
/// calling `module:name` at `digest`, for `instances`.
fn plan(module: &str, name: &str, digest: &str, instances: &[&str]) -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: module.into(),
                name: name.into(),
                digest: digest.into(),
            },
            window: Window::buckets(0, 10 * SECOND).unwrap(),
            roles: [("r0".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["p0".to_string()].into(),
            freshness: Freshness::Synchronous,
            annotations: Json::Null,
        },
    );
    for key in instances {
        let id = InstanceId::new("t", *key);
        let mut instance = Instance {
            outputs: [("p0".to_string(), format!("out:{key}"))].into(),
            ..Instance::default()
        };
        instance
            .parameters
            .insert("ports".into(), Json::from(vec!["p0"]));
        plan.instances.insert(id.clone(), instance);
        plan.bindings.insert(Binding::new(id, "r0", "s0"));
    }
    plan
}

fn set(plan: &mut Plan, instance: &str, name: &str, value: Json) {
    plan.instances
        .get_mut(&InstanceId::new("t", instance))
        .unwrap()
        .parameters
        .insert(name.into(), value);
}

/// Two windows of each instance, at 0 and 10 s, each with one reading.
fn go(executor: &dyn escapement::exec::Executor, plan: &Plan) -> RunResult {
    let context = Context::new(plan, "t").unwrap();
    let instances: Vec<String> = context.instances().keys().cloned().collect();
    let windows: Vec<WindowRef> = instances
        .iter()
        .flat_map(|i| [WindowRef::new(i, 0), WindowRef::new(i, 10 * SECOND)])
        .collect();
    let rows: Vec<InputRow> = instances
        .iter()
        .flat_map(|i| {
            [1, 11].map(|s| InputRow {
                instance: i.clone(),
                role: "r0".into(),
                stream: "s0".into(),
                time: s * SECOND,
                value: Value::Number(s as f64),
            })
        })
        .collect();
    run(
        executor,
        &escapement::exec::Run::new(&context, windows, &rows, &[]),
    )
    .unwrap()
}

/// The values `instance` returned, in time order.
fn values(result: &RunResult, instance: &str) -> Vec<f64> {
    result
        .rows()
        .iter()
        .filter(|r| r.instance == instance)
        .map(|r| r.value.as_number().unwrap())
        .collect()
}

fn failed(result: &RunResult, instance: &str) -> (FailureKind, String) {
    match &result.instances[instance] {
        Outcome::Failed { failure, .. } => (failure.kind, failure.message.clone()),
        Outcome::Done { .. } => panic!("{instance} did not fail"),
    }
}

/// A function returning `value` at the start of each window's body.
fn constant(value: f64) -> String {
    format!(
        "import polars as pl\n\n\ndef f(rows, context):\n    return {{\"p0\": pl.DataFrame({{\"time\": [context[\"body\"][0]], \"value\": [{value:?}]}})}}\n"
    )
}

#[cfg(unix)]
fn assert_gone(pid: u32) {
    let alive = || {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while alive() {
        assert!(
            Instant::now() < deadline,
            "process {pid} survived its worker"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn crashes_timeouts_and_floods_discard_the_worker_and_kill_subprocesses() {
    let lab = Lab::new();
    let pids = lab.directory.path().join("pids.txt");
    let pool = lab.pool(|s| {
        s.workers = 2;
        s.run_allowance = Duration::from_millis(1500);
        s.max_output_bytes = 1 << 20;
    });
    let digest = lab.digest(MODULE);
    std::fs::write(&pids, "").unwrap();
    let pids_json = Json::from(pids.to_string_lossy().into_owned());
    for (param, value, kind) in [
        ("exit", Json::from(true), FailureKind::Crashed),
        ("sleep", Json::from(30), FailureKind::TimedOut),
        ("big", Json::from(2_000_000), FailureKind::OutputLimit),
    ] {
        let mut p = plan(MODULE, "summary", &digest, &["a"]);
        set(&mut p, "a", "pids", pids_json.clone());
        if param == "sleep" {
            set(&mut p, "a", "spawn", Json::from(true));
        }
        set(&mut p, "a", param, value);
        let result = go(&pool, &p);
        assert_eq!(
            failed(&result, "a").0,
            kind,
            "{param}: {}",
            failed(&result, "a").1
        );
        let Outcome::Failed { windows, .. } = &result.instances["a"] else {
            unreachable!()
        };
        assert_eq!(windows, &vec![0, 10 * SECOND]);
    }
    let clean = plan(MODULE, "summary", &digest, &["a"]);
    let expected = go(&reference(&["p0".to_string()].into()), &clean);
    let result = go(&pool, &clean);
    assert_eq!(values(&result, "a"), values(&expected, "a"));
    #[cfg(unix)]
    for pid in std::fs::read_to_string(&pids).unwrap().lines() {
        assert_gone(pid.parse().unwrap());
    }
}

#[test]
fn any_worker_runs_any_function() {
    let lab = Lab::new();
    let pool = lab.pool(|s| s.workers = 1);
    let mut digests = Vec::new();
    for k in 0..6 {
        let module = format!("generic.m{k}");
        lab.write(&module, &constant(k as f64));
        digests.push(lab.digest(&module));
    }
    for k in (0..6).chain([0]) {
        let p = plan(&format!("generic.m{k}"), "f", &digests[k], &["a"]);
        assert_eq!(values(&go(&pool, &p), "a"), vec![k as f64; 2]);
    }
    lab.write(
        "shapes",
        "from dataclasses import dataclass\nimport polars as pl\n\n\n@dataclass\nclass Point:\n    x: float\n\n\ndef f(rows, context):\n    return {\"p0\": pl.DataFrame({\"time\": [context[\"body\"][0]], \"value\": [Point(7.0).x]})}\n",
    );
    lab.write("pkg.helper", "VALUE = 8.0\n");
    lab.write(
        "pkg.inner",
        "import polars as pl\nfrom .helper import VALUE\n\n\ndef f(rows, context):\n    return {\"p0\": pl.DataFrame({\"time\": [context[\"body\"][0]], \"value\": [VALUE]})}\n",
    );
    for (module, value) in [("shapes", 7.0), ("pkg.inner", 8.0)] {
        let digest = lab.digest(module);
        let p = plan(module, "f", &digest, &["a"]);
        assert_eq!(values(&go(&pool, &p), "a"), vec![value; 2], "{module}");
    }
}

/// The one version a [`Source`] gives, and how often it was asked.
struct One {
    digest: String,
    bytes: Vec<u8>,
    asked: std::sync::atomic::AtomicUsize,
}

impl escapement::exec::Source for One {
    fn version(&self, _: &str, digest: &str) -> Result<Option<escapement::exec::Held>, String> {
        self.asked
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok((digest == self.digest).then(|| escapement::exec::Held {
            file: "/nowhere/heldm.py".into(),
            package: false,
            bytes: self.bytes.clone(),
        }))
    }
}

/// A pool with a source runs the bytes it gives, wherever the file was,
/// asking once per version, and fails to load a version it lacks. (A
/// module in a package still imports its parent packages from the path.)
#[test]
fn a_source_gives_the_bytes_and_no_file_is_read() {
    let lab = Lab::new();
    let source = constant(5.0);
    let digest = escapement::plan::sha256_hex(source.as_bytes());
    let one = std::sync::Arc::new(One {
        digest: digest.clone(),
        bytes: source.into_bytes(),
        asked: Default::default(),
    });
    let pool = lab.pool(|s| {
        s.workers = 1;
        // Nothing on the path: only the source's bytes can be loaded.
        s.path = vec![];
        s.source = Some(escapement::exec::Sourced(one.clone()));
    });
    for _ in 0..2 {
        let r = go(&pool, &plan("heldm", "f", &digest, &["a"]));
        assert_eq!(values(&r, "a"), vec![5.0; 2]);
    }
    assert_eq!(one.asked.load(std::sync::atomic::Ordering::Relaxed), 1);
    let other = go(&pool, &plan("heldm", "f", "0", &["a"]));
    assert_eq!(failed(&other, "a").0, FailureKind::Load);
}

#[test]
fn prints_do_not_corrupt_the_protocol() {
    let lab = Lab::new();
    lab.write(
        "noisy",
        r#"import os
import subprocess
import sys
import polars as pl

print("IMPORT-NOISE")


def f(rows, context):
    print("FUNCTION-NOISE")
    os.write(1, b"NATIVE-NOISE\n")
    subprocess.run([sys.executable, "-c", "print('CHILD-NOISE')"], check=True)
    print("x" * context["parameters"].get("flood", 0))
    if context["instance"] == "b":
        raise ValueError("b fails")
    return {"p0": pl.DataFrame({"time": [context["body"][0]], "value": [5.0]})}
"#,
    );
    // One run a worker, so that each run imports the module afresh.
    let pool = lab.pool(|s| {
        s.workers = 1;
        s.max_runs = 1;
        s.max_log_bytes = 2000;
    });
    let digest = lab.digest("noisy");
    let ok = plan("noisy", "f", &digest, &["a"]);
    assert_eq!(values(&go(&pool, &ok), "a"), vec![5.0; 2]);
    let mut p = plan("noisy", "f", &digest, &["a", "b"]);
    let r = go(&pool, &p);
    assert_eq!(values(&r, "a"), vec![5.0; 2]);
    let (kind, message) = failed(&r, "b");
    assert_eq!(kind, FailureKind::Raised);
    for noise in [
        "b fails",
        "IMPORT-NOISE",
        "FUNCTION-NOISE",
        "NATIVE-NOISE",
        "CHILD-NOISE",
    ] {
        assert!(message.contains(noise), "{noise} missing from {message}");
    }
    set(&mut p, "a", "flood", Json::from(100_000));
    let (_, message) = failed(&go(&pool, &p), "b");
    let printed = &message[message.find("The run printed:").unwrap()..];
    assert!(printed.len() < 2100, "{} bytes kept", printed.len());
    assert!(printed.contains("more bytes dropped"), "{printed}");
}

#[cfg(target_os = "linux")]
#[test]
fn the_memory_ceiling_holds() {
    let lab = Lab::new();
    lab.write(
        "hungry",
        "import polars as pl\n\n\ndef f(rows, context):\n    if context[\"instance\"] == \"b\":\n        block = bytearray(8 << 30)\n    return {\"p0\": pl.DataFrame({\"time\": [context[\"body\"][0]], \"value\": [1.0]})}\n",
    );
    let pool = lab.pool(|s| {
        s.workers = 1;
        s.memory = Some(2 << 30);
    });
    let digest = lab.digest("hungry");
    let r = go(&pool, &plan("hungry", "f", &digest, &["b"]));
    let (kind, message) = failed(&r, "b");
    assert!(
        matches!(kind, FailureKind::Raised | FailureKind::Crashed),
        "{message}"
    );
    let r = go(&pool, &plan("hungry", "f", &digest, &["a"]));
    assert_eq!(values(&r, "a"), vec![1.0; 2]);
}

#[test]
fn workers_retire_by_runs_and_age() {
    let lab = Lab::new();
    lab.write("old", &constant(1.0));
    let digest = lab.digest("old");
    for edit in [
        Box::new(|s: &mut Settings| s.max_runs = 2) as Box<dyn Fn(&mut Settings)>,
        Box::new(|s: &mut Settings| s.max_age = Duration::from_nanos(1)),
    ] {
        let pool = lab.pool(|s| {
            s.workers = 1;
            edit(s);
        });
        for _ in 0..4 {
            assert_eq!(
                values(&go(&pool, &plan("old", "f", &digest, &["a"])), "a"),
                vec![1.0; 2]
            );
        }
    }
}

#[test]
fn a_run_waits_for_a_worker_and_then_gives_up() {
    let lab = Lab::new();
    lab.write(
        "slow",
        "import time\nimport polars as pl\n\n\ndef f(rows, context):\n    time.sleep(1.0)\n    return {\"p0\": pl.DataFrame({\"time\": [context[\"body\"][0]], \"value\": [1.0]})}\n",
    );
    let pool = lab.pool(|s| {
        s.workers = 1;
        s.queue_wait = Duration::from_millis(200);
    });
    let digest = lab.digest("slow");
    let p = plan("slow", "f", &digest, &["a"]);
    std::thread::scope(|scope| {
        let busy = scope.spawn(|| go(&pool, &p));
        std::thread::sleep(Duration::from_millis(300));
        let context = Context::new(&p, "t").unwrap();
        let r = escapement::exec::Run::new(
            &context,
            vec![WindowRef::new("a", 0)],
            &[InputRow {
                instance: "a".into(),
                role: "r0".into(),
                stream: "s0".into(),
                time: SECOND,
                value: Value::Number(1.0),
            }],
            &[],
        );
        assert!(matches!(run(&pool, &r), Err(Error::Busy(_))));
        assert_eq!(values(&busy.join().unwrap(), "a"), vec![1.0; 2]);
    });
}

#[test]
fn malformed_output_fails_only_its_instance() {
    let lab = Lab::new();
    lab.write(
        "bad",
        r#"from datetime import datetime
import polars as pl

T = pl.Datetime("ns", "UTC")


def f(rows, context):
    start, end = context["body_ns"]
    t = lambda *ns: pl.Series(list(ns), dtype=pl.Int64).cast(T)
    good = {"p0": pl.DataFrame({"time": t(start), "value": [1.0]})}
    case = context["parameters"].get("case")
    if context["instance"] != "a" or case is None:
        return good
    return {
        "extra": {**good, "zz": good["p0"]},
        "missing": {},
        "nan": {"p0": pl.DataFrame({"time": t(start), "value": [float("nan")]})},
        "infinite": {"p0": pl.DataFrame({"time": t(start), "value": [float("inf")]})},
        "outside": {"p0": pl.DataFrame({"time": t(end), "value": [1.0]})},
        "twice": {"p0": pl.DataFrame({"time": t(start, start), "value": [1.0, 2.0]})},
        "both": {"p0": pl.DataFrame({"time": t(start), "value": [1.0], "text": ["x"]})},
        "neither": {"p0": pl.DataFrame({"time": t(start), "value": pl.Series([None], dtype=pl.Float64)})},
        "integers": {"p0": pl.DataFrame({"time": t(start), "value": [1]})},
        "naive": {"p0": pl.DataFrame({"time": [datetime(2020, 1, 1)], "value": [1.0]})},
        "column": {"p0": good["p0"].with_columns(pl.lit(1).alias("quality"))},
        "list": [good],
        "frame": {"p0": [1.0]},
    }[case]
"#,
    );
    let pool = lab.pool(|s| s.workers = 2);
    let digest = lab.digest("bad");
    for (case, says) in [
        ("extra", "\"zz\", which is not declared"),
        ("missing", "did not return port \"p0\""),
        ("nan", "is not finite"),
        ("infinite", "is not finite"),
        ("outside", "outside the body"),
        ("twice", "two rows at one time"),
        ("both", "exactly one of value and text"),
        ("neither", "exactly one of value and text"),
        ("integers", "must be Float64"),
        ("naive", "with a time zone"),
        ("column", "\"quality\" is not one of"),
        ("list", "not a dict"),
        ("frame", "not a Polars DataFrame"),
    ] {
        let mut p = plan("bad", "f", &digest, &["a", "b"]);
        set(&mut p, "a", "case", Json::from(case));
        let r = go(&pool, &p);
        let (kind, message) = failed(&r, "a");
        assert_eq!(kind, FailureKind::Invalid, "{case}: {message}");
        assert!(message.contains(says), "{case}: {message}");
        assert_eq!(values(&r, "b"), vec![1.0; 2], "{case}");
    }
}

#[test]
fn concurrent_runs_get_the_references_results() {
    let lab = Lab::new();
    let pool = lab.pool(|s| s.workers = 3);
    let digest = lab.digest(MODULE);
    std::thread::scope(|scope| {
        for thread in 0..8u32 {
            let (pool, digest) = (&pool, &digest);
            scope.spawn(move || {
                let mut runner = TestRunner::new_with_rng(
                    config(10),
                    proptest::test_runner::TestRng::from_seed(
                        proptest::test_runner::RngAlgorithm::ChaCha,
                        &[thread as u8; 32],
                    ),
                );
                let strategy =
                    prop_oneof![Just(Kind::Summary), Just(Kind::Running), Just(Kind::Signed)]
                        .prop_flat_map(|k| scenarios(k, 4));
                for _ in 0..10 {
                    let s = strategy.new_tree(&mut runner).unwrap().current();
                    let windows = s.windows();
                    if windows.is_empty() {
                        continue;
                    }
                    let s = s.at_digest(digest);
                    let context = s.context();
                    let r = s.run(&context, windows, &s.stored);
                    let expected = run(&reference(&s.template().ports), &r).unwrap();
                    let got = run(pool, &r).unwrap();
                    assert_eq!(outcomes(&got), outcomes(&expected));
                    assert_eq!(got.rows(), expected.rows());
                }
            });
        }
    });
}

#[test]
fn bad_settings_are_refused() {
    let lab = Lab::new();
    let refused = |edit: &dyn Fn(&mut Settings)| {
        let mut settings = lab.settings();
        edit(&mut settings);
        matches!(Pool::new(settings), Err(Error::Invalid(_)))
    };
    assert!(refused(&|s| s.workers = 0));
    assert!(refused(&|s| s.run_allowance = Duration::ZERO));
    assert!(refused(&|s| s.window_allowance = Duration::ZERO));
    assert!(refused(&|s| s.start_allowance = Duration::ZERO));
    assert!(refused(
        &|s| s.python = lab.directory.path().join("no-python")
    ));
    assert_eq!(
        refused(&|s| s.memory = Some(1 << 31)),
        !cfg!(target_os = "linux")
    );
}

#[test]
fn batch_execution_matches_per_window_and_falls_back_on_error() {
    let lab = Lab::new();
    let source = r#"
import polars as pl

def calc(rows, context):
    case = context["parameters"].get("case")
    start = context["body_ns"][0]
    if case == "raise" and start == 10_000_000_000:
        raise ValueError("bad window")
    if case == "invalid" and start == 10_000_000_000:
        # Outside [10s, 20s)
        return {"p0": pl.DataFrame({
            "time": pl.Series([25_000_000_000], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
            "value": [1.0],
        })}
    if rows.is_empty():
        return {"p0": pl.DataFrame(schema={"time": pl.Datetime("ns", "UTC"), "value": pl.Float64, "text": pl.String})}
    # Keep text rows and double numeric values, preserving original timestamps.
    return {"p0": rows.select(
        "time",
        (pl.col("value") * 2.0).alias("value"),
        "text",
    )}

def calc_batch(rows, windows, inputs, context):
    params = context["parameters"]
    for inst, p in params.items():
        if p.get("case") == "decline":
            return NotImplemented
        if p.get("case") == "raise":
            raise RuntimeError("batch fail triggers per-window isolation")
        if p.get("case") == "invalid":
            # Out-of-bounds timestamp triggers fallback to per-window isolation.
            return {"p0": pl.DataFrame({
                "window": pl.Series([0], dtype=pl.UInt32),
                "time": pl.Series([999_000_000_000], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
                "value": [1.0],
            })}
    # Sentinel marker when batch ran: add 0.5 only when param batch_tag is set,
    # proving the batch path executed rather than per-window.
    bonus = 0.5 if any(p.get("batch_tag") for p in params.values()) else 0.0
    out = rows.select(
        "window",
        "time",
        (pl.col("value") * 2.0 + bonus).alias("value"),
        "text",
    )
    return {"p0": out}

calc.__escapement_batch__ = calc_batch
"#;
    lab.write("batched", source);
    let digest = lab.digest("batched");
    let pool = lab.pool(|s| s.workers = 1);

    // 1. Happy path across multiple instances with mixed numeric + text rows:
    //    batch_tag proves calc_batch actually executed.
    let mut p = plan("batched", "calc", &digest, &["a", "b"]);
    set(&mut p, "a", "batch_tag", Json::from(true));
    let context = Context::new(&p, "t").unwrap();
    let windows = vec![
        WindowRef::new("a", 0),
        WindowRef::new("a", 10 * SECOND),
        WindowRef::new("b", 0),
    ];
    let rows = vec![
        InputRow {
            instance: "a".into(),
            role: "r0".into(),
            stream: "s0".into(),
            time: 2 * SECOND,
            value: Value::Number(3.0),
        },
        InputRow {
            instance: "a".into(),
            role: "r0".into(),
            stream: "s0".into(),
            time: 5 * SECOND,
            value: Value::Text("FAULT".into()),
        },
        InputRow {
            instance: "a".into(),
            role: "r0".into(),
            stream: "s0".into(),
            time: 12 * SECOND,
            value: Value::Number(4.0),
        },
        InputRow {
            instance: "b".into(),
            role: "r0".into(),
            stream: "s0".into(),
            time: SECOND,
            value: Value::Number(10.0),
        },
    ];
    let res = run(
        &pool,
        &escapement::exec::Run::new(&context, windows.clone(), &rows, &[]),
    )
    .unwrap();
    assert_eq!(
        res.instances["a"],
        Outcome::Done {
            evaluated: vec![0, 10 * SECOND]
        }
    );
    assert_eq!(res.instances["b"], Outcome::Done { evaluated: vec![0] });
    assert_eq!(
        res.rows(),
        &[
            OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 2 * SECOND,
                value: Value::Number(6.5)
            },
            OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 5 * SECOND,
                value: Value::Text("FAULT".into())
            },
            OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 12 * SECOND,
                value: Value::Number(8.5)
            },
            OutputRow {
                instance: "b".into(),
                port: "p0".into(),
                time: SECOND,
                value: Value::Number(20.5)
            },
        ]
    );

    // 2. Returning NotImplemented falls back cleanly to per-window (no 0.5 bonus).
    let mut p_decline = plan("batched", "calc", &digest, &["a", "b"]);
    set(&mut p_decline, "a", "case", Json::from("decline"));
    let ctx_decline = Context::new(&p_decline, "t").unwrap();
    let res = run(
        &pool,
        &escapement::exec::Run::new(&ctx_decline, windows.clone(), &rows, &[]),
    )
    .unwrap();
    assert_eq!(
        res.rows(),
        &[
            OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 2 * SECOND,
                value: Value::Number(6.0)
            },
            OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 5 * SECOND,
                value: Value::Text("FAULT".into())
            },
            OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 12 * SECOND,
                value: Value::Number(8.0)
            },
            OutputRow {
                instance: "b".into(),
                port: "p0".into(),
                time: SECOND,
                value: Value::Number(20.0)
            },
        ]
    );

    // 3. Raised exception in batch falls back to per-window, isolating exact
    //    failing window (anchor 10 on "a") while sibling "b" succeeds.
    let mut p_raise = plan("batched", "calc", &digest, &["a", "b"]);
    set(&mut p_raise, "a", "case", Json::from("raise"));
    let ctx_raise = Context::new(&p_raise, "t").unwrap();
    let res = run(
        &pool,
        &escapement::exec::Run::new(&ctx_raise, windows.clone(), &rows, &[]),
    )
    .unwrap();
    assert_eq!(res.instances["b"], Outcome::Done { evaluated: vec![0] });
    assert_eq!(values(&res, "b"), vec![20.0]);
    match &res.instances["a"] {
        Outcome::Failed {
            failure,
            windows: failed_wins,
        } => {
            assert_eq!(failure.kind, FailureKind::Raised);
            assert!(
                failure.message.contains("bad window"),
                "{}",
                failure.message
            );
            assert_eq!(failed_wins, &[10 * SECOND]);
        }
        other => panic!("{other:?}"),
    }

    // 4. Invalid output in batch falls back to per-window, isolating exact
    //    failing window (anchor 10s on "a") while sibling "b" succeeds.
    let mut p_invalid = plan("batched", "calc", &digest, &["a", "b"]);
    set(&mut p_invalid, "a", "case", Json::from("invalid"));
    let ctx_invalid = Context::new(&p_invalid, "t").unwrap();
    let res = run(
        &pool,
        &escapement::exec::Run::new(&ctx_invalid, windows, &rows, &[]),
    )
    .unwrap();
    assert_eq!(res.instances["b"], Outcome::Done { evaluated: vec![0] });
    assert_eq!(values(&res, "b"), vec![20.0]);
    match &res.instances["a"] {
        Outcome::Failed {
            failure,
            windows: failed_wins,
        } => {
            assert_eq!(failure.kind, FailureKind::Invalid);
            assert_eq!(failed_wins, &[10 * SECOND]);
        }
        other => panic!("{other:?}"),
    }
}
