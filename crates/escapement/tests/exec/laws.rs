//! The laws of a run, as properties of the reference executor.

use escapement::exec::reference::{PerWindow, Reference};
use escapement::exec::testing::{
    Kind, MODULE, PREV, STREAMS, Scenario, apply, exact, expected, expected_own, own_scenarios,
    raising, reference, running, scenarios, signed, summary,
};
use escapement::exec::{
    Context, Executor, FailureKind, Input, Outcome, OutputRow, Reading, Run, RunResult, Value,
    WindowRef, run,
};
use escapement::geometry::{Interval, Time};
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

const CASES: u32 = 500;

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: CASES,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

fn evaluate(
    executor: &dyn Executor,
    s: &Scenario,
    context: &Context,
    windows: Vec<WindowRef>,
    stored: &[OutputRow],
) -> RunResult {
    run(executor, &s.run(context, windows, stored)).expect("a valid run")
}

fn all_done(result: &RunResult) -> bool {
    result
        .instances
        .values()
        .all(|o| matches!(o, Outcome::Done { .. }))
}

fn rows_of(result: &RunResult, instance: &str) -> Vec<OutputRow> {
    result
        .rows()
        .iter()
        .filter(|r| r.instance == instance)
        .cloned()
        .collect()
}

/// The windows of `windows` chosen by `picks`, as (instance, anchor).
fn picked(windows: &[WindowRef], picks: &[usize]) -> BTreeSet<(String, Time)> {
    if windows.is_empty() {
        return BTreeSet::new();
    }
    picks
        .iter()
        .map(|i| {
            let w = &windows[i % windows.len()];
            (w.instance.clone(), w.anchor)
        })
        .collect()
}

/// Corrects the values of existing readings, so that the same windows
/// exist.
fn corrected(s: &Scenario, corrections: &[(usize, usize, Value)]) -> Scenario {
    let mut new = s.clone();
    for (n, k, value) in corrections {
        let readings = new
            .readings
            .get_mut(&escapement::exec::testing::stream(n % STREAMS))
            .expect("a stream");
        if readings.is_empty() {
            continue;
        }
        let time = *readings.keys().nth(k % readings.len()).expect("a reading");
        readings.insert(time, value.clone());
    }
    new
}

fn value() -> impl Strategy<Value = Value> {
    (-80i32..80).prop_map(|k| Value::Number(f64::from(k) / 8.0))
}

proptest! {
    #![proptest_config(config())]

    /// Dividing a run's windows among runs at random changes no output.
    #[test]
    fn run_invariance(
        s in scenarios(Kind::Summary, 4),
        groups in prop::collection::vec(0usize..3, 200),
    ) {
        let context = s.context();
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        let functions = reference(&s.template().ports);
        let whole = evaluate(&functions, &s, &context, windows.clone(), &[]);
        prop_assert!(all_done(&whole));
        let mut parts = Vec::new();
        for g in 0..3 {
            let part: Vec<WindowRef> = windows
                .iter()
                .enumerate()
                .filter(|(i, _)| groups[i % groups.len()] == g)
                .map(|(_, w)| w.clone())
                .collect();
            if part.is_empty() {
                continue;
            }
            let result = evaluate(&functions, &s, &context, part, &[]);
            prop_assert!(all_done(&result));
            parts.extend(result.outputs);
        }
        parts.sort_by(|a, b| (&a.instance, &a.port, a.time).cmp(&(&b.instance, &b.port, b.time)));
        prop_assert_eq!(parts.as_slice(), whole.rows());
    }

    /// Each window receives exactly the inputs and readings that geometry
    /// and the bindings say it reads, worked out by brute force.
    #[test]
    fn a_window_sees_what_it_reads(s in scenarios(Kind::Summary, 3)) {
        let context = s.context();
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        type Seen = Vec<(String, Time, Vec<Reading>, Vec<Input>)>;
        let seen: Arc<Mutex<Seen>> = Arc::default();
        let record = seen.clone();
        let ports = s.template().ports.clone();
        let f: PerWindow = Arc::new(move |call| {
            record.lock().unwrap().push((
                call.instance.to_owned(),
                call.anchor,
                call.rows.clone(),
                call.inputs.clone(),
            ));
            Ok(summary(call, &ports))
        });
        let functions = Reference::new().per_window(MODULE, "summary", f);
        evaluate(&functions, &s, &context, windows.clone(), &[]);
        let seen = seen.lock().unwrap();
        prop_assert_eq!(seen.len(), windows.len());
        for (instance, t, rows, inputs) in seen.iter() {
            let (expected_rows, expected_inputs) = expected(&s, instance, *t);
            prop_assert_eq!(rows, &expected_rows, "rows of {}/{}", instance, t);
            prop_assert_eq!(inputs, &expected_inputs, "inputs of {}/{}", instance, t);
        }
    }

    /// A run of a template that reads its own output equals its windows run
    /// one at a time, each against the stored rows the earlier ones left;
    /// and each of those windows reads, through its own-ports role, what a
    /// brute force over the stored rows says.
    #[test]
    fn own_ports_run_one_at_a_time(s in own_scenarios(3)) {
        let context = s.context();
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        let functions = reference(&s.template().ports);
        let whole = evaluate(&functions, &s, &context, windows.clone(), &s.stored);
        prop_assert!(all_done(&whole));
        let seen: Arc<Mutex<Vec<Reading>>> = Arc::default();
        let recording = {
            let (seen, ports) = (seen.clone(), s.template().ports.clone());
            let name = s.template().function.name.clone();
            let f: PerWindow = Arc::new(move |call| {
                *seen.lock().unwrap() =
                    call.rows.iter().filter(|r| r.role == PREV).cloned().collect();
                Ok(if name == "signed" { signed(call, &ports) } else { running(call, &ports) })
            });
            Reference::new()
                .per_window(MODULE, "running", f.clone())
                .per_window(MODULE, "signed", f)
        };
        let mut state = s.stored.clone();
        let mut singles = Vec::new();
        for w in &windows {
            let result = evaluate(&recording, &s, &context, vec![w.clone()], &state);
            prop_assert_eq!(
                &*seen.lock().unwrap(),
                &expected_own(&s, &state, &w.instance, w.anchor),
                "what {}/{} read of its own output", &w.instance, w.anchor
            );
            prop_assert!(all_done(&result));
            singles.extend(result.rows().iter().cloned());
            state = apply(&context, &state, &result);
        }
        prop_assert_eq!(exact(&singles), exact(whole.rows()));
        prop_assert_eq!(exact(&state), exact(&apply(&context, &s.stored, &whole)));
    }

    /// Of every candidate anchor, `Context::existing` keeps the windows that
    /// exist by brute force, and of the rows the candidates read, those the
    /// windows kept read; a run of them is accepted.
    #[test]
    fn existing_windows_are_those_that_exist(
        s in prop_oneof![Just(Kind::Summary), Just(Kind::Running)]
            .prop_flat_map(|k| scenarios(k, 3)),
        direct in prop::collection::vec(any::<bool>(), 50),
    ) {
        let context = s.context();
        let window = s.template().window;
        let anchors: BTreeSet<Time> = match window.anchors_in(Interval::new(-40, 140)) {
            Some(range) => range.iter().collect(),
            None => (-5..105).collect(),
        };
        let own = s.template().roles.contains_key(PREV);
        let candidates: Vec<WindowRef> = s
            .instances()
            .into_iter()
            .flat_map(|i| anchors.iter().map(move |t| WindowRef::new(&i, *t)))
            .enumerate()
            .map(|(n, w)| WindowRef { direct: !own || direct[n % direct.len()], ..w })
            .collect();
        let (windows, rows) = context.existing(&candidates, s.rows(&candidates)).unwrap();
        let expected: Vec<WindowRef> = candidates
            .iter()
            .filter(|w| s.exists(&w.instance, w.anchor))
            .cloned()
            .collect();
        prop_assert_eq!(&windows, &expected);
        prop_assert_eq!(&rows, &s.rows(&windows));
        if !windows.is_empty() {
            let run = Run::new(&context, windows, &rows, &[]);
            prop_assert!(escapement::exec::run(&reference(&s.template().ports), &run).is_ok());
        }
    }

    /// Early cutoff changes nothing: with random corrections and random
    /// extra windows marked dirty, the stored output after a run with
    /// cutoff equals the stored output after evaluating every window.
    #[test]
    fn cutoff_skips_only_what_cannot_change(
        s in own_scenarios(3),
        corrections in prop::collection::vec((0usize..STREAMS, 0usize..20, value()), 0..6),
        extra in prop::collection::vec(prop::bool::weighted(0.1), 200),
    ) {
        let context = s.context();
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        let functions = reference(&s.template().ports);
        // Stored output consistent with the readings before the corrections.
        let first = evaluate(&functions, &s, &context, windows.clone(), &[]);
        prop_assert!(all_done(&first));
        let stored = apply(&context, &[], &first);

        let new = corrected(&s, &corrections);
        let dirty: Vec<WindowRef> = windows
            .iter()
            .enumerate()
            .map(|(i, w)| WindowRef {
                direct: expected(&s, &w.instance, w.anchor) != expected(&new, &w.instance, w.anchor)
                    || extra[i % extra.len()],
                ..w.clone()
            })
            .collect();
        let cut = evaluate(&functions, &new, &context, dirty, &stored);
        let full = evaluate(&functions, &new, &context, windows, &stored);
        prop_assert!(all_done(&cut) && all_done(&full));
        prop_assert_eq!(
            exact(&apply(&context, &stored, &cut)),
            exact(&apply(&context, &stored, &full))
        );
    }

    /// Windows that raise fail their instance with exactly those windows;
    /// the other instances' output is what it would be without them.
    #[test]
    fn failures_stay_put(
        s in scenarios(Kind::Summary, 5),
        picks in prop::collection::vec(0usize..200, 0..4),
    ) {
        let context = s.context();
        let windows = s.windows();
        prop_assume!(!windows.is_empty());
        let at = picked(&windows, &picks);
        let ports = s.template().ports.clone();
        let base: PerWindow = Arc::new(move |call| Ok(summary(call, &ports)));
        let functions = Reference::new().per_window(MODULE, "summary", raising(base.clone(), at.clone()));
        let plain = Reference::new().per_window(MODULE, "summary", base);
        let result = evaluate(&functions, &s, &context, windows.clone(), &[]);
        let clean = evaluate(&plain, &s, &context, windows, &[]);
        for (instance, outcome) in &result.instances {
            let failing: Vec<Time> = at.iter().filter(|(i, _)| i == instance).map(|(_, t)| *t).collect();
            if failing.is_empty() {
                prop_assert!(matches!(outcome, Outcome::Done { .. }), "{} failed", instance);
                prop_assert_eq!(rows_of(&result, instance), rows_of(&clean, instance));
            } else {
                match outcome {
                    Outcome::Failed { failure, windows } => {
                        prop_assert_eq!(failure.kind, FailureKind::Raised);
                        prop_assert_eq!(windows, &failing);
                    }
                    Outcome::Done { .. } => prop_assert!(false, "{} should have failed", instance),
                }
                prop_assert!(rows_of(&result, instance).is_empty());
            }
        }
    }
}

/// A window that writes `-0.0` over a stored `0.0` hands the later windows
/// of its run the `0.0` that storage keeps, so the run gives what its
/// windows give one at a time.
#[test]
fn signed_zeros_are_compared_as_storage_compares_them() {
    use escapement::geometry::Window;
    use escapement::plan::{
        Binding, Freshness, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template,
    };
    let template = Template {
        function: Function {
            module: MODULE.into(),
            name: "signed".into(),
            digest: "0".into(),
        },
        window: Window::buckets(0, 10).unwrap(),
        roles: [
            ("r0".to_string(), RoleSpec::span(0, 0)),
            (PREV.to_string(), RoleSpec::latest(None).own_ports(["p0"])),
        ]
        .into(),
        ports: ["p0".to_string()].into(),
        freshness: Freshness::Synchronous,
        annotations: Json::Null,
    };
    let id = InstanceId::new("t", "k0");
    let mut plan = Plan::default();
    plan.templates.insert("t".into(), template);
    let mut instance = Instance {
        outputs: [("p0".to_string(), "out:k0/p0".to_string())].into(),
        ..Instance::default()
    };
    instance
        .parameters
        .insert("ports".into(), Json::from(vec!["p0"]));
    plan.instances.insert(id.clone(), instance);
    plan.bindings.insert(Binding::new(id, "r0", "s0"));
    plan.validate().unwrap();
    let s = Scenario {
        plan,
        readings: [(
            "s0".to_string(),
            [(0, Value::Number(1.0)), (10, Value::Number(1.0))].into(),
        )]
        .into(),
        stored: vec![OutputRow {
            instance: "k0".into(),
            port: "p0".into(),
            time: 0,
            value: Value::Number(0.0),
        }],
    };
    let context = s.context();
    let functions = reference(&s.template().ports);
    let windows = vec![WindowRef::new("k0", 0), WindowRef::new("k0", 10)];
    let whole = evaluate(&functions, &s, &context, windows, &s.stored);
    let row = |time, value: f64| OutputRow {
        instance: "k0".into(),
        port: "p0".into(),
        time,
        value: Value::Number(value),
    };
    // Window 10 reads the stored 0.0, not the -0.0 window 0 wrote.
    assert_eq!(exact(whole.rows()), exact(&[row(0, -0.0), row(10, -0.0)]));
    assert_eq!(
        exact(&apply(&context, &s.stored, &whole)),
        exact(&[row(0, 0.0), row(10, -0.0)])
    );
}
