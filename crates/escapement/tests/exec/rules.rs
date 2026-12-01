//! Each rule of a run, broken on purpose: the output checks, the
//! validation of runs, the context's digest, and early cutoff on a known
//! case.

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use escapement::exec::reference::{PerWindow, Ports, Reference, RunPorts, Vectorized};
use escapement::exec::testing::{MODULE, PREV, apply, running};
use escapement::exec::{
    Attempt, Context, Error, Executor, FailureKind, InputRow, Outcome, OutputRow, Run, RunResult,
    Value, WindowRef, input_schema, output_batch, run,
};
use escapement::geometry::{Interval, Time, Window};
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Ten-wide buckets from 0, one driving role `r0`, port `p0`; instances
/// `a` and `b` each read `s0`.
fn plan(name: &str, mode: Mode) -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: MODULE.into(),
                name: name.into(),
                digest: "0".into(),
                mode,
            },
            window: Window::buckets(0, 10).unwrap(),
            roles: [("r0".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["p0".to_string()].into(),
            freshness: Freshness::Synchronous,
            annotations: Json::Null,
        },
    );
    for key in ["a", "b"] {
        let id = InstanceId::new("t", key);
        plan.instances.insert(
            id.clone(),
            Instance {
                outputs: [("p0".to_string(), format!("out:{key}"))].into(),
                ..Instance::default()
            },
        );
        plan.bindings.insert(Binding::new(id, "r0", "s0"));
    }
    plan
}

fn row(instance: &str, time: Time, x: f64) -> InputRow {
    InputRow {
        instance: instance.into(),
        role: "r0".into(),
        stream: "s0".into(),
        time,
        value: Value::Number(x),
    }
}

/// A reading at 1 and at 11 for both instances.
fn rows() -> Vec<InputRow> {
    ["a", "b"]
        .iter()
        .flat_map(|i| [row(i, 1, 1.0), row(i, 11, 2.0)])
        .collect()
}

fn windows() -> Vec<WindowRef> {
    ["a", "b"]
        .iter()
        .flat_map(|i| [WindowRef::new(*i, 0), WindowRef::new(*i, 10)])
        .collect()
}

fn good(call: &escapement::exec::WindowCall) -> Ports {
    [(
        "p0".to_string(),
        vec![(call.body.start, Value::Number(1.0))],
    )]
    .into()
}

/// A per-window function that returns `bad` for window a/10.
fn returning(bad: Ports) -> Reference {
    let f: PerWindow = Arc::new(move |call| {
        if call.instance == "a" && call.anchor == 10 {
            Ok(bad.clone())
        } else {
            Ok(good(call))
        }
    });
    Reference::new().per_window(MODULE, "f", f)
}

fn evaluate(functions: &Reference, plan: &Plan) -> RunResult {
    let context = Context::new(plan, "t").unwrap();
    run(functions, &Run::new(&context, windows(), &rows(), &[])).unwrap()
}

fn failed(result: &RunResult, instance: &str) -> (FailureKind, String, Vec<Time>) {
    match &result.instances[instance] {
        Outcome::Failed { failure, windows } => {
            (failure.kind, failure.message.clone(), windows.clone())
        }
        Outcome::Done { .. } => panic!("{instance} did not fail"),
    }
}

#[test]
fn checks_refuse_and_name_the_rule() {
    let p0 = |rows: Vec<(Time, f64)>| -> Ports {
        [(
            "p0".to_string(),
            rows.into_iter()
                .map(|(t, x)| (t, Value::Number(x)))
                .collect(),
        )]
        .into()
    };
    let cases: Vec<(&str, Ports, &str)> = vec![
        (
            "an undeclared port",
            [("p0".to_string(), vec![]), ("zz".to_string(), vec![])].into(),
            "\"zz\", which is not declared",
        ),
        ("a missing port", Ports::new(), "did not return port \"p0\""),
        ("NaN", p0(vec![(10, f64::NAN)]), "is not finite"),
        ("infinity", p0(vec![(10, f64::INFINITY)]), "is not finite"),
        (
            "a time outside the body",
            p0(vec![(25, 1.0)]),
            "outside the body",
        ),
        (
            "a time in another window's body",
            p0(vec![(5, 1.0)]),
            "outside the body",
        ),
        (
            "two rows at one time",
            p0(vec![(12, 1.0), (12, 2.0)]),
            "two rows at one time",
        ),
    ];
    let plan = plan("f", Mode::PerWindow);
    for (what, bad, says) in cases {
        let result = evaluate(&returning(bad), &plan);
        let (kind, message, windows) = failed(&result, "a");
        assert_eq!(kind, FailureKind::Invalid, "{what}");
        assert!(message.contains(says), "{what}: {message}");
        assert_eq!(windows, vec![10], "{what}");
        assert!(
            matches!(result.instances["b"], Outcome::Done { .. }),
            "{what}"
        );
        assert!(result.rows().iter().all(|r| r.instance == "b"), "{what}");
    }
    // An empty frame for every port retracts, and is allowed.
    let result = evaluate(&returning(p0(vec![])), &plan);
    assert!(matches!(result.instances["a"], Outcome::Done { .. }));
}

fn vectorized(
    f: impl Fn(&[escapement::exec::WindowCall]) -> RunPorts + Send + Sync + 'static,
) -> Reference {
    let f: Vectorized = Arc::new(move |calls| Ok(f(calls)));
    Reference::new().vectorized(MODULE, "v", f)
}

#[test]
fn vectorized_checks_fail_only_the_instance_they_can_name() {
    let plan = plan("v", Mode::Vectorized);
    let rows_for = |calls: &[escapement::exec::WindowCall], skew: Time| -> RunPorts {
        let rows = calls
            .iter()
            .map(|c| {
                let t = if c.instance == "a" {
                    c.body.start + skew
                } else {
                    c.body.start
                };
                (c.instance.to_owned(), t, Value::Number(1.0))
            })
            .collect();
        [("p0".to_string(), rows)].into()
    };
    // a's rows land outside its windows: only a fails, on every window.
    let result = evaluate(&vectorized(move |calls| rows_for(calls, 100)), &plan);
    let (kind, message, windows) = failed(&result, "a");
    assert_eq!(kind, FailureKind::Invalid);
    assert!(message.contains("outside the body"), "{message}");
    assert_eq!(windows, vec![0, 10]);
    assert!(matches!(result.instances["b"], Outcome::Done { .. }));

    // A missing port, or a row for an instance not in the run, blames no
    // one instance: every instance fails.
    let missing = evaluate(&vectorized(|_| RunPorts::new()), &plan);
    let stranger = evaluate(
        &vectorized(|_| {
            [(
                "p0".to_string(),
                vec![("zz".to_string(), 0, Value::Number(1.0))],
            )]
            .into()
        }),
        &plan,
    );
    for (what, result, says) in [
        ("a missing port", missing, "did not return port"),
        ("a stranger's row", stranger, "not in the run"),
    ] {
        for instance in ["a", "b"] {
            let (kind, message, _) = failed(&result, instance);
            assert_eq!(kind, FailureKind::Invalid, "{what}");
            assert!(message.contains(says), "{what}: {message}");
        }
    }
}

#[test]
fn a_function_the_executor_lacks_fails_to_load() {
    /// Counts evaluations.
    struct Counting(Reference, AtomicUsize);
    impl Executor for Counting {
        fn evaluate(&self, run: &Run) -> escapement::exec::Result<Attempt> {
            self.1.fetch_add(1, Ordering::Relaxed);
            self.0.evaluate(run)
        }
    }
    let plan = plan("nonesuch", Mode::PerWindow);
    let counting = Counting(returning(Ports::new()), AtomicUsize::new(0));
    let context = Context::new(&plan, "t").unwrap();
    let result = run(&counting, &Run::new(&context, windows(), &rows(), &[])).unwrap();
    // Not bisected: every instance fails the same way.
    assert_eq!(counting.1.load(Ordering::Relaxed), 1);
    for instance in ["a", "b"] {
        let (kind, message, windows) = failed(&result, instance);
        assert_eq!(kind, FailureKind::Load);
        assert!(message.contains("nonesuch"), "{message}");
        assert_eq!(windows, vec![0, 10]);
    }
}

fn refused(
    plan: &Plan,
    windows: Vec<WindowRef>,
    rows: &[InputRow],
    stored: &[OutputRow],
) -> String {
    let context = Context::new(plan, "t").unwrap();
    let functions = returning(Ports::new());
    match run(&functions, &Run::new(&context, windows, rows, stored)) {
        Err(Error::Invalid(message)) => message,
        other => panic!("not refused as invalid: {other:?}"),
    }
}

/// What a run is refused for: windows, rows, stored rows and what the
/// message says.
type Refusal = (
    &'static str,
    Vec<WindowRef>,
    Vec<InputRow>,
    Vec<OutputRow>,
    &'static str,
);

#[test]
fn runs_that_break_the_rules_are_refused() {
    let plan = plan("f", Mode::PerWindow);
    let a = |t| WindowRef::new("a", t);
    let mut twice = rows();
    twice.push(row("a", 1, 5.0));
    let cases: Vec<Refusal> = vec![
        ("no windows", vec![], vec![], vec![], "at least one window"),
        (
            "an unknown instance",
            vec![WindowRef::new("zz", 0)],
            vec![],
            vec![],
            "no instance",
        ),
        (
            "an anchor off the grid",
            vec![a(5)],
            vec![row("a", 5, 1.0)],
            vec![],
            "not an anchor",
        ),
        (
            "a window twice",
            vec![a(0), a(0)],
            rows(),
            vec![],
            "appears twice",
        ),
        (
            "a window that is not direct",
            vec![WindowRef {
                direct: false,
                ..a(0)
            }],
            vec![row("a", 1, 1.0)],
            vec![],
            "only a template with an own-ports role",
        ),
        (
            "a reading for an instance with no window",
            vec![a(0)],
            vec![row("a", 1, 1.0), row("b", 1, 1.0)],
            vec![],
            "has no window in the run",
        ),
        (
            "a reading in an unknown role",
            vec![a(0)],
            vec![InputRow {
                role: "nope".into(),
                ..row("a", 1, 1.0)
            }],
            vec![],
            "not a bound role",
        ),
        (
            "a reading of an unbound stream",
            vec![a(0)],
            vec![
                row("a", 1, 1.0),
                InputRow {
                    stream: "s9".into(),
                    ..row("a", 2, 1.0)
                },
            ],
            vec![],
            "is not bound",
        ),
        (
            "a reading no window reads",
            vec![a(0)],
            vec![row("a", 1, 1.0), row("a", 55, 1.0)],
            vec![],
            "read by no window",
        ),
        (
            "a stream's reading twice",
            windows(),
            twice,
            vec![],
            "two readings",
        ),
        (
            "a number that is not finite",
            vec![a(0)],
            vec![row("a", 1, f64::NAN)],
            vec![],
            "not finite",
        ),
        (
            "a window no reading creates",
            vec![a(0), a(20)],
            vec![row("a", 1, 1.0)],
            vec![],
            "does not exist",
        ),
        (
            "stored output on a template with no own-ports role",
            vec![a(0)],
            vec![row("a", 1, 1.0)],
            vec![OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time: 0,
                value: Value::Number(1.0),
            }],
            "no own-ports role reads",
        ),
    ];
    for (what, windows, rows, stored, says) in cases {
        let message = refused(&plan, windows, &rows, &stored);
        assert!(message.contains(says), "{what}: {message}");
    }
}

#[test]
fn batches_with_the_wrong_shape_are_refused() {
    let plan = plan("f", Mode::PerWindow);
    let context = Context::new(&plan, "t").unwrap();
    let functions = returning(Ports::new());
    let strings = |s: &str| Arc::new(StringArray::from(vec![s])) as Arc<dyn arrow_array::Array>;
    let neither = RecordBatch::try_new(
        input_schema(),
        vec![
            strings("a"),
            strings("r0"),
            strings("s0"),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Float64Array::from(vec![None])),
            Arc::new(StringArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    let run_of = |rows: RecordBatch| Run {
        context: &context,
        windows: vec![WindowRef::new("a", 0)],
        rows,
        stored: output_batch(&[]),
    };
    let message = match run(&functions, &run_of(neither)) {
        Err(Error::Invalid(m)) => m,
        other => panic!("{other:?}"),
    };
    assert!(
        message.contains("exactly one of value and text"),
        "{message}"
    );
    let message = match run(&functions, &run_of(output_batch(&[]))) {
        Err(Error::Invalid(m)) => m,
        other => panic!("{other:?}"),
    };
    assert!(message.contains("expected the columns"), "{message}");
}

#[test]
fn the_context_digest_follows_what_workers_receive() {
    let base = plan("f", Mode::PerWindow);
    let digest = |p: &Plan| Context::new(p, "t").unwrap().digest().to_owned();
    let same = digest(&base);
    assert_eq!(digest(&base.clone()), same);
    assert_eq!(same.len(), 64);
    let context = Context::new(&base, "t").unwrap();
    assert!(
        context.json().contains("\"valid_from\":null"),
        "{}",
        context.json()
    );

    // Annotations are not sent, so they do not change it.
    let mut annotated = base.clone();
    annotated.templates.get_mut("t").unwrap().annotations = Json::from("note");
    annotated
        .instances
        .get_mut(&InstanceId::new("t", "a"))
        .unwrap()
        .annotations = Json::from("note");
    assert_eq!(digest(&annotated), same);

    // Nor does another template.
    let mut other = base.clone();
    let mut second = other.templates["t"].clone();
    second.function.name = "g".into();
    other.templates.insert("u".into(), second);
    assert_eq!(digest(&other), same);

    // A rebinding, a parameter and the function do.
    let mut rebound = base.clone();
    let a = InstanceId::new("t", "a");
    rebound
        .bindings
        .remove(&Binding::new(a.clone(), "r0", "s0"));
    rebound
        .bindings
        .insert(Binding::new(a.clone(), "r0", "s0").during(Interval::new(0, 50)));
    assert_ne!(digest(&rebound), same);
    let mut parameter = base.clone();
    parameter
        .instances
        .get_mut(&a)
        .unwrap()
        .parameters
        .insert("k".into(), Json::from(1));
    assert_ne!(digest(&parameter), same);
    let mut function = base.clone();
    function.templates.get_mut("t").unwrap().function.digest = "1".into();
    assert_ne!(digest(&function), same);

    // An instance must output every port.
    let mut short = base.clone();
    short.instances.get_mut(&a).unwrap().outputs.clear();
    assert!(Context::new(&short, "t").is_err());
    assert!(Context::new(&base, "nonesuch").is_err());
}

/// A running total of a reading of 1 every bucket, capped at 5, reading
/// the latest total before each bucket with no age limit.
fn capped_total() -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: MODULE.into(),
                name: "running".into(),
                digest: "0".into(),
                mode: Mode::PerWindow,
            },
            window: Window::buckets(0, 10).unwrap(),
            roles: [
                ("flow".to_string(), RoleSpec::span(0, 0)),
                (PREV.to_string(), RoleSpec::latest(None).own_ports(["p0"])),
            ]
            .into(),
            ports: ["p0".to_string()].into(),
            freshness: Freshness::Synchronous,
            annotations: Json::Null,
        },
    );
    let id = InstanceId::new("t", "a");
    let mut instance = Instance {
        outputs: [("p0".to_string(), "out:a".to_string())].into(),
        ..Instance::default()
    };
    instance.parameters.insert("cap".into(), Json::from(5.0));
    plan.instances.insert(id.clone(), instance);
    plan.bindings.insert(Binding::new(id, "flow", "s0"));
    plan.validate().unwrap();
    plan
}

#[test]
fn cutoff_stops_at_the_first_unchanged_window() {
    let plan = capped_total();
    let context = Context::new(&plan, "t").unwrap();
    let ports: BTreeSet<String> = ["p0".to_string()].into();
    let f: PerWindow = Arc::new(move |call| Ok(running(call, &ports)));
    let functions = Reference::new().per_window(MODULE, "running", f);
    let flow = |t: Time, x: f64| InputRow {
        instance: "a".into(),
        role: "flow".into(),
        stream: "s0".into(),
        time: t,
        value: Value::Number(x),
    };
    let anchors: Vec<Time> = (0..50).map(|k| k * 10).collect();
    let all: Vec<WindowRef> = anchors.iter().map(|t| WindowRef::new("a", *t)).collect();
    let before: Vec<InputRow> = anchors.iter().map(|t| flow(*t, 1.0)).collect();
    let first = run(&functions, &Run::new(&context, all.clone(), &before, &[])).unwrap();
    let stored = apply(&context, &[], &first);
    let totals: Vec<f64> = stored.iter().map(|r| r.value.number().unwrap()).collect();
    assert_eq!(&totals[..6], &[1.0, 2.0, 3.0, 4.0, 5.0, 5.0]);

    // The reading at 20 becomes 3: the totals at 20 and 30 change, the one
    // at 40 comes out unchanged, and nothing after it is evaluated but the
    // other dirty window, at 400.
    let mut after = before.clone();
    after[2].value = Value::Number(3.0);
    let dirty: Vec<WindowRef> = all
        .iter()
        .map(|w| WindowRef {
            direct: w.anchor == 20 || w.anchor == 400,
            ..w.clone()
        })
        .collect();
    let result = run(&functions, &Run::new(&context, dirty, &after, &stored)).unwrap();
    assert_eq!(
        result.instances["a"],
        Outcome::Done {
            evaluated: vec![20, 30, 40, 400]
        }
    );
    let changed: Vec<(Time, f64)> = apply(&context, &stored, &result)
        .iter()
        .zip(&stored)
        .filter(|(new, old)| new != old)
        .map(|(new, _)| (new.time, new.value.number().unwrap()))
        .collect();
    assert_eq!(changed, vec![(20, 5.0), (30, 5.0)]);
}
