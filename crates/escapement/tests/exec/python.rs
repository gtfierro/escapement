//! The Python pool, held to the reference executor, and its limits.
//!
//! These tests need the environment `uv sync --project crates/python`
//! builds, or an interpreter named by `ESCAPEMENT_PYTHON`, with polars and
//! pyarrow.

use escapement::exec::testing::{
    Kind, MODULE, Scenario, exact, own_scenarios, reference, scenarios, write_python_functions,
};
use escapement::exec::{
    Context, Error, FailureKind, InputRow, Mode, Outcome, OutputRow, Plan, Pool, Reloaded, Retired,
    RunResult, Settings, Time, Value, WindowRef, run,
};
use escapement::geometry::{Interval, Window};
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, RoleSpec, Template,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config, TestRunner};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const SECOND: Time = 1_000_000_000;

fn python() -> PathBuf {
    let path = escapement::exec::testing::python();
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

impl Lab {
    fn new() -> Self {
        let lab = Self {
            directory: tempfile::tempdir().unwrap(),
        };
        write_python_functions(lab.directory.path()).unwrap();
        lab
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
        let digest = pool.resolve(MODULE, "summary").unwrap().digest;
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

    #[test]
    fn vectorized_agrees_with_the_reference(s in scenarios(Kind::Vectorized, 4)) {
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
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
        prop_assert_eq!(exact(&got.rows()), exact(&expected.rows()));
    }
}

proptest! {
    #![proptest_config(config(50))]

    /// Dividing a run's windows among runs changes nothing, in both modes.
    #[test]
    fn run_invariance_through_python(
        s in prop_oneof![Just(Kind::Summary), Just(Kind::Vectorized)]
            .prop_flat_map(|k| scenarios(k, 4)),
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
                parts.extend(both(&s, part, &[]).0.rows());
            }
        }
        parts.sort_by(|a, b| (&a.instance, &a.port, a.time).cmp(&(&b.instance, &b.port, b.time)));
        prop_assert_eq!(parts, whole.rows());
    }
}

/// Ten-second buckets from 0, one driving role `r0` on `s0`, port `p0`,
/// calling `module:name` at `digest`, for `instances`.
fn plan(module: &str, name: &str, digest: &str, mode: Mode, instances: &[&str]) -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: module.into(),
                name: name.into(),
                digest: digest.into(),
                mode,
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
        .map(|r| r.value.number().unwrap())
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

fn sha(path: &Path) -> String {
    escapement::plan::sha256_hex(&std::fs::read(path).unwrap())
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
fn isolation_finds_crashes_timeouts_and_floods() {
    let lab = Lab::new();
    let pids = lab.directory.path().join("pids.txt");
    let pool = lab.pool(|s| {
        s.workers = 2;
        s.run_allowance = Duration::from_millis(1500);
        s.max_output_bytes = 1 << 20;
    });
    let digest = pool.resolve(MODULE, "summary").unwrap().digest;
    let keys = ["a", "b", "c", "d", "e", "f", "g", "h"];
    for (name, mode) in [
        ("summary", Mode::PerWindow),
        ("summary_vectorized", Mode::Vectorized),
    ] {
        std::fs::write(&pids, "").unwrap();
        let clean = plan(MODULE, name, &digest, mode, &keys);
        let mut p = clean.clone();
        let pids_json = Json::from(pids.to_string_lossy().into_owned());
        for k in ["c", "f", "g"] {
            set(&mut p, k, "pids", pids_json.clone());
        }
        set(&mut p, "c", "exit", Json::from(true));
        set(&mut p, "f", "spawn", Json::from(true));
        set(&mut p, "f", "sleep", Json::from(30));
        set(&mut p, "g", "big", Json::from(2_000_000));
        let started = Instant::now();
        let result = go(&pool, &p);
        let elapsed = started.elapsed();
        let expected = go(&reference(&["p0".to_string()].into()), &clean);
        for (k, kind) in [
            ("c", FailureKind::Crashed),
            ("f", FailureKind::TimedOut),
            ("g", FailureKind::OutputLimit),
        ] {
            assert_eq!(
                failed(&result, k).0,
                kind,
                "{name}: {k}: {}",
                failed(&result, k).1
            );
            let Outcome::Failed { windows, .. } = &result.instances[k] else {
                unreachable!()
            };
            assert_eq!(windows, &vec![0, 10 * SECOND]);
        }
        for k in ["a", "b", "d", "e", "h"] {
            assert!(
                matches!(result.instances[k], Outcome::Done { .. }),
                "{name}: {k}"
            );
            assert_eq!(values(&result, k), values(&expected, k), "{name}: {k}");
        }
        assert!(
            elapsed < Duration::from_secs(30),
            "{name}: took {elapsed:?}"
        );
        #[cfg(unix)]
        for pid in std::fs::read_to_string(&pids).unwrap().lines() {
            assert_gone(pid.parse().unwrap());
        }
    }
    let stats = pool.stats();
    assert!(stats.discarded >= 6, "{stats:?}");
    assert!(stats.failures[&FailureKind::TimedOut] >= 2, "{stats:?}");
}

#[test]
fn any_worker_runs_any_function() {
    let lab = Lab::new();
    let pool = lab.pool(|s| s.workers = 1);
    let mut digests = Vec::new();
    for k in 0..6 {
        let module = format!("generic.m{k}");
        lab.write(&module, &constant(k as f64));
        digests.push(pool.resolve(&module, "f").unwrap().digest);
    }
    for k in (0..6).chain([0]) {
        let p = plan(
            &format!("generic.m{k}"),
            "f",
            &digests[k],
            Mode::PerWindow,
            &["a"],
        );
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
        let digest = pool.resolve(module, "f").unwrap().digest;
        let p = plan(module, "f", &digest, Mode::PerWindow, &["a"]);
        assert_eq!(values(&go(&pool, &p), "a"), vec![value; 2], "{module}");
    }
    let stats = pool.stats();
    assert_eq!(stats.started, 1, "{stats:?}");
    assert_eq!(stats.modules_sent, 8, "{stats:?}");
}

#[test]
fn editing_a_file_changes_nothing_until_reload_and_a_new_plan() {
    let lab = Lab::new();
    let files: Vec<PathBuf> = [("pin.a", 1.0), ("pin.b", 2.0), ("pin.c", 3.0)]
        .iter()
        .map(|(m, v)| lab.write(m, &constant(*v)))
        .collect();
    let warm = lab.pool(|s| s.workers = 1);
    let fresh = lab.pool(|s| {
        s.workers = 1;
        s.max_runs = 1;
    });
    let mut old = BTreeMap::new();
    for (module, file) in ["pin.a", "pin.b", "pin.c"].iter().zip(&files) {
        let resolved = warm.resolve(module, "f").unwrap();
        assert_eq!(resolved.digest, sha(file));
        assert_eq!(
            resolved.file.canonicalize().unwrap(),
            file.canonicalize().unwrap()
        );
        assert_eq!(fresh.resolve(module, "f").unwrap(), resolved);
        old.insert(*module, resolved.digest);
    }
    let value = |pool: &Pool, module: &str, digest: &str| {
        values(
            &go(pool, &plan(module, "f", digest, Mode::PerWindow, &["a"])),
            "a",
        )
    };
    assert_eq!(value(&warm, "pin.a", &old["pin.a"]), vec![1.0; 2]);
    lab.write("pin.a", &constant(10.0));
    lab.write("pin.b", &constant(20.0));
    for pool in [&warm, &fresh] {
        assert_eq!(value(pool, "pin.a", &old["pin.a"]), vec![1.0; 2]);
        assert_eq!(value(pool, "pin.b", &old["pin.b"]), vec![2.0; 2]);
    }
    // The second run was on a worker started after the edit.
    assert_eq!(fresh.stats().started, 2, "{:?}", fresh.stats());
    let started = Pool::new(lab.settings()).unwrap();
    let r = go(
        &started,
        &plan("pin.a", "f", &old["pin.a"], Mode::PerWindow, &["a"]),
    );
    let (kind, message) = failed(&r, "a");
    assert_eq!(kind, FailureKind::Load);
    assert!(message.contains("has changed"), "{message}");

    let reloaded = warm.reload().unwrap();
    let new: BTreeMap<String, String> = reloaded
        .iter()
        .map(|r| (r.module.clone(), r.new.clone().unwrap()))
        .collect();
    assert_eq!(
        reloaded,
        ["pin.a", "pin.b"]
            .iter()
            .zip(&files)
            .map(|(m, f)| Reloaded {
                module: m.to_string(),
                file: f.clone(),
                old: old[m].clone(),
                new: Some(sha(f)),
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(warm.resolve("pin.a", "f").unwrap().digest, new["pin.a"]);
    assert_eq!(value(&warm, "pin.a", &old["pin.a"]), vec![1.0; 2]);
    assert_eq!(value(&warm, "pin.a", &new["pin.a"]), vec![10.0; 2]);
    assert_eq!(value(&warm, "pin.b", &new["pin.b"]), vec![20.0; 2]);
    assert_eq!(value(&warm, "pin.a", &old["pin.a"]), vec![1.0; 2]);
    assert!(
        warm.stats().retired.get(&Retired::Version) >= Some(&2),
        "{:?}",
        warm.stats()
    );
    assert_eq!(warm.reload().unwrap(), vec![]);

    std::fs::remove_file(&files[2]).unwrap();
    let gone = warm.reload().unwrap();
    assert_eq!(gone.len(), 1);
    assert_eq!(
        (gone[0].module.as_str(), gone[0].new.as_ref()),
        ("pin.c", None)
    );
    assert_eq!(value(&warm, "pin.c", &old["pin.c"]), vec![3.0; 2]);

    assert!(matches!(
        warm.resolve("pin.nonesuch", "f"),
        Err(Error::Module(_))
    ));
    assert!(matches!(warm.resolve("pin.a", "g"), Err(Error::Module(_))));
    for (module, name) in [("pin.nonesuch", "f"), ("pin.a", "g")] {
        let digest = if module == "pin.a" {
            &new["pin.a"]
        } else {
            "0"
        };
        let r = go(
            &warm,
            &plan(module, name, digest, Mode::PerWindow, &["a", "b"]),
        );
        for k in ["a", "b"] {
            assert_eq!(failed(&r, k).0, FailureKind::Load, "{module}:{name}");
        }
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
        let r = go(&pool, &plan("heldm", "f", &digest, Mode::PerWindow, &["a"]));
        assert_eq!(values(&r, "a"), vec![5.0; 2]);
    }
    assert_eq!(one.asked.load(std::sync::atomic::Ordering::Relaxed), 1);
    let other = go(&pool, &plan("heldm", "f", "0", Mode::PerWindow, &["a"]));
    assert_eq!(failed(&other, "a").0, FailureKind::Load);
}

#[test]
fn contexts_and_modules_are_sent_once() {
    let lab = Lab::new();
    lab.write("cache", &constant(1.0));
    let pool = lab.pool(|s| s.workers = 1);
    let digest = pool.resolve("cache", "f").unwrap().digest;
    let mut p = plan("cache", "f", &digest, Mode::PerWindow, &["a", "b"]);
    go(&pool, &p);
    go(&pool, &p);
    assert_eq!(pool.stats().contexts_sent, 1);
    let a = InstanceId::new("t", "a");
    p.bindings.remove(&Binding::new(a.clone(), "r0", "s0"));
    p.bindings
        .insert(Binding::new(a, "r0", "s0").during(Interval::new(0, 100 * SECOND)));
    go(&pool, &p);
    let stats = pool.stats();
    assert_eq!(
        (stats.contexts_sent, stats.modules_sent),
        (2, 1),
        "{stats:?}"
    );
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
    let digest = pool.resolve("noisy", "f").unwrap().digest;
    let ok = plan("noisy", "f", &digest, Mode::PerWindow, &["a"]);
    assert_eq!(values(&go(&pool, &ok), "a"), vec![5.0; 2]);
    let mut p = plan("noisy", "f", &digest, Mode::PerWindow, &["a", "b"]);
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
    let digest = pool.resolve("hungry", "f").unwrap().digest;
    let r = go(
        &pool,
        &plan("hungry", "f", &digest, Mode::PerWindow, &["a", "b"]),
    );
    assert_eq!(values(&r, "a"), vec![1.0; 2]);
    let (kind, message) = failed(&r, "b");
    assert!(
        matches!(kind, FailureKind::Raised | FailureKind::Crashed),
        "{message}"
    );
    let r = go(
        &pool,
        &plan("hungry", "f", &digest, Mode::PerWindow, &["a"]),
    );
    assert_eq!(values(&r, "a"), vec![1.0; 2]);
}

#[test]
fn workers_retire_by_runs_and_age() {
    let lab = Lab::new();
    lab.write("old", &constant(1.0));
    for (edit, reason) in [
        (
            Box::new(|s: &mut Settings| s.max_runs = 2) as Box<dyn Fn(&mut Settings)>,
            Retired::Runs,
        ),
        (
            Box::new(|s: &mut Settings| s.max_age = Duration::from_nanos(1)),
            Retired::Age,
        ),
    ] {
        let pool = lab.pool(|s| {
            s.workers = 1;
            edit(s);
        });
        let digest = pool.resolve("old", "f").unwrap().digest;
        for _ in 0..4 {
            go(&pool, &plan("old", "f", &digest, Mode::PerWindow, &["a"]));
        }
        let stats = pool.stats();
        // By age, the workers that read and checked the module retire too.
        let expected = if reason == Retired::Runs { 2 } else { 6 };
        assert_eq!(stats.retired.get(&reason), Some(&expected), "{stats:?}");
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
    let digest = pool.resolve("slow", "f").unwrap().digest;
    let p = plan("slow", "f", &digest, Mode::PerWindow, &["a"]);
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
    let stats = pool.stats();
    assert_eq!((stats.waiting, stats.wait_timeouts), (0, 1), "{stats:?}");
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
    let digest = pool.resolve("bad", "f").unwrap().digest;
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
        let mut p = plan("bad", "f", &digest, Mode::PerWindow, &["a", "b"]);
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
    let digest = pool.resolve(MODULE, "summary").unwrap().digest;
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
                let strategy = prop_oneof![
                    Just(Kind::Summary),
                    Just(Kind::Vectorized),
                    Just(Kind::Running),
                    Just(Kind::Signed)
                ]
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
    assert!(pool.stats().started <= 3);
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
