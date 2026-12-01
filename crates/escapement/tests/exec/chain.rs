//! Early cutoff in a chain of templates with history windows.
//!
//! Three stages over one source stream:
//!
//! 1. `total`: ten-wide buckets, a running total of the source, capped,
//!    reading its own latest total before each bucket (no age limit);
//! 2. `mean`: points every 10, the mean of `total` over a lookback of three
//!    buckets, `[t - 30, t]`;
//! 3. `total2`: ten-wide buckets, a running total of `mean`, capped,
//!    reading the mean of its own totals over the two buckets before.
//!
//! The source is corrected at random: values change, readings appear and
//! disappear. A small driver, standing in for step 5's, finds each stage's
//! dirty windows from the rows of its input that changed, by geometry's
//! `readers`, runs them in runs of random size with early cutoff, carries a
//! run's changes to the windows after it, and retracts windows that no
//! longer exist. Every stage must end equal to a full recomputation.

use escapement::exec::reference::{PerWindow, Ports, Reference};
use escapement::exec::testing::{MODULE, PREV, running};
use escapement::exec::{
    Context, InputRow, Outcome, OutputRow, Run, RunResult, Value, WindowRef, run,
};
use escapement::geometry::{Interval, Time, Window};
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template,
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Series = BTreeMap<Time, Value>;

/// Where windows are looked for: beyond the readings on both sides.
const RANGE: Interval = Interval::new(-60, 260);

struct Stage {
    template: &'static str,
    input: &'static str,
    output: &'static str,
}

const STAGES: [Stage; 3] = [
    Stage {
        template: "total",
        input: "src",
        output: "out:total",
    },
    Stage {
        template: "mean",
        input: "out:total",
        output: "out:mean",
    },
    Stage {
        template: "total2",
        input: "out:mean",
        output: "out:total2",
    },
];

fn template(name: &str, window: Window, roles: Vec<(&str, RoleSpec)>) -> Template {
    Template {
        function: Function {
            module: MODULE.into(),
            name: name.into(),
            digest: "0".into(),
        },
        window,
        roles: roles.into_iter().map(|(n, r)| (n.to_string(), r)).collect(),
        ports: ["p".to_string()].into(),
        freshness: Freshness::Synchronous,
        annotations: Json::Null,
    }
}

fn plan() -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "total".into(),
        template(
            "running",
            Window::buckets(0, 10).unwrap(),
            vec![
                ("x", RoleSpec::span(0, 0)),
                (PREV, RoleSpec::latest(None).own_ports(["p"])),
            ],
        ),
    );
    plan.templates.insert(
        "mean".into(),
        template(
            "mean",
            Window::grid_points(0, 10).unwrap(),
            vec![("x", RoleSpec::span(30, 0))],
        ),
    );
    plan.templates.insert(
        "total2".into(),
        template(
            "running",
            Window::buckets(0, 10).unwrap(),
            vec![
                ("x", RoleSpec::span(0, 0)),
                (PREV, RoleSpec::span(20, 0).own_ports(["p"])),
            ],
        ),
    );
    for (stage, cap) in STAGES.iter().zip([6.0, 0.0, 20.0]) {
        let id = InstanceId::new(stage.template, "i");
        let mut instance = Instance {
            outputs: [("p".to_string(), stage.output.to_string())].into(),
            ..Instance::default()
        };
        if cap > 0.0 {
            instance.parameters.insert("cap".into(), Json::from(cap));
        }
        plan.instances.insert(id.clone(), instance);
        plan.bindings.insert(Binding::new(id, "x", stage.input));
    }
    plan.validate().expect("a valid chain");
    plan
}

fn functions() -> Reference {
    let ports: BTreeSet<String> = ["p".to_string()].into();
    let total: PerWindow = Arc::new(move |call| Ok(running(call, &ports)));
    let mean: PerWindow = Arc::new(|call| {
        let xs: Vec<f64> = call
            .rows
            .iter()
            .filter_map(|r| r.value.as_number())
            .collect();
        let mean = xs.iter().sum::<f64>() / xs.len().max(1) as f64;
        let ports: Ports = [("p".to_string(), vec![(call.anchor, Value::Number(mean))])].into();
        Ok(ports)
    });
    Reference::new()
        .per_window(MODULE, "running", total)
        .per_window(MODULE, "mean", mean)
}

fn spec<'a>(context: &'a Context, role: &str) -> &'a RoleSpec {
    &context.template().roles[role]
}

/// The anchors in `RANGE` whose window exists over `input`.
fn existing(context: &Context, input: &Series) -> BTreeSet<Time> {
    let window = context.template().window;
    let x = spec(context, "x").role();
    window
        .anchors_in(RANGE)
        .unwrap()
        .iter()
        .filter(|t| {
            let reads = window.reads(&x, *t);
            input.range(reads.start..reads.end).next().is_some()
        })
        .collect()
}

/// The anchors in `RANGE` whose `role` reads time `s`.
fn readers(context: &Context, role: &str, s: Time) -> Vec<Time> {
    let window = context.template().window;
    let readers = window.readers(&spec(context, role).role(), Interval::point(s));
    window
        .anchors_in(readers.intersect(&RANGE))
        .unwrap()
        .iter()
        .collect()
}

fn evaluate(
    context: &Context,
    input: &str,
    readings: &Series,
    windows: Vec<WindowRef>,
    out: &Series,
) -> RunResult {
    let reads = spec(context, "x").role();
    let window = context.template().window;
    let mut rows = BTreeMap::new();
    for w in &windows {
        let r = window.reads(&reads, w.anchor);
        for (t, v) in readings.range(r.start..r.end) {
            rows.insert(*t, v.clone());
        }
    }
    let rows: Vec<InputRow> = rows
        .into_iter()
        .map(|(time, value)| InputRow {
            instance: "i".into(),
            role: "x".into(),
            stream: input.into(),
            time,
            value,
        })
        .collect();
    let own = context.template().roles.contains_key(PREV);
    let stored: Vec<OutputRow> = if own {
        out.iter()
            .map(|(t, v)| OutputRow {
                instance: "i".into(),
                port: "p".into(),
                time: *t,
                value: v.clone(),
            })
            .collect()
    } else {
        Vec::new()
    };
    let result =
        run(&functions(), &Run::new(context, windows, &rows, &stored)).expect("a valid run");
    assert!(
        matches!(result.instances["i"], Outcome::Done { .. }),
        "{result:?}"
    );
    result
}

/// `out` with the bodies of the evaluated windows replaced.
fn applied(context: &Context, out: &Series, result: &RunResult) -> Series {
    let window = context.template().window;
    let mut out = out.clone();
    if let Outcome::Done { evaluated } = &result.instances["i"] {
        for t in evaluated {
            let body = window.body(*t);
            out.retain(|time, _| !body.contains(*time));
        }
    }
    for r in result.rows() {
        out.insert(r.time, r.value.clone());
    }
    out
}

/// The times at which two series differ.
fn changes(old: &Series, new: &Series) -> BTreeSet<Time> {
    old.keys()
        .chain(new.keys())
        .filter(|t| old.get(t) != new.get(t))
        .copied()
        .collect()
}

/// A stage computed from nothing: every window, in one run.
fn full(context: &Context, input: &str, readings: &Series) -> Series {
    let windows: Vec<WindowRef> = existing(context, readings)
        .into_iter()
        .map(|t| WindowRef::new("i", t))
        .collect();
    if windows.is_empty() {
        return Series::new();
    }
    let result = evaluate(context, input, readings, windows, &Series::new());
    applied(context, &Series::new(), &result)
}

/// A stage brought from `old` input to `new`, starting from its output
/// `out` over `old`: the dirty rule, by brute force, with runs of the sizes
/// in `sizes`.
fn incremental(
    context: &Context,
    input: &str,
    old: &Series,
    new: &Series,
    out: &Series,
    sizes: &[usize],
) -> Series {
    let window = context.template().window;
    let own = context.template().roles.contains_key(PREV);
    let exists = existing(context, new);
    let mut out = out.clone();
    let mut pending: BTreeSet<Time> = changes(old, new)
        .into_iter()
        .flat_map(|s| readers(context, "x", s))
        .collect();
    let mut size = sizes.iter().cycle();
    while let Some(&first) = pending.first() {
        if !exists.contains(&first) {
            // The window no longer exists: what it owned is retracted.
            pending.remove(&first);
            let before = out.clone();
            let body = window.body(first);
            out.retain(|t, _| !body.contains(*t));
            if own {
                for s in changes(&before, &out) {
                    pending.extend(readers(context, PREV, s).into_iter().filter(|t| *t > first));
                }
            }
            continue;
        }
        let size = *size.next().unwrap();
        // The next run: dirty windows only for a stage that does not read
        // itself; every window from the first dirty one otherwise, up to
        // the next window that must be retracted.
        let gone = pending
            .iter()
            .find(|t| **t > first && !exists.contains(t))
            .copied()
            .unwrap_or(Time::MAX);
        let chunk: Vec<Time> = if own {
            exists.range(first..gone).take(size).copied().collect()
        } else {
            pending
                .range(first..gone)
                .filter(|t| exists.contains(t))
                .take(size)
                .copied()
                .collect()
        };
        let windows: Vec<WindowRef> = chunk
            .iter()
            .map(|t| WindowRef {
                direct: !own || pending.contains(t),
                ..WindowRef::new("i", *t)
            })
            .collect();
        let result = evaluate(context, input, new, windows, &out);
        let before = out.clone();
        out = applied(context, &out, &result);
        for t in &chunk {
            pending.remove(t);
        }
        if own {
            let last = *chunk.last().unwrap();
            for s in changes(&before, &out) {
                pending.extend(readers(context, PREV, s).into_iter().filter(|t| *t > last));
            }
        }
    }
    out
}

fn series() -> impl Strategy<Value = Series> {
    prop::collection::btree_map(
        0i64..150,
        (-6i32..7).prop_map(|k| Value::Number(f64::from(k) / 2.0)),
        0..30,
    )
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 400, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn chains_see_every_change(
        source in series(),
        corrections in prop::collection::vec(
            (0i64..150, prop::option::weighted(0.7, (-6i32..7).prop_map(|k| Value::Number(f64::from(k) / 2.0)))),
            1..6,
        ),
        sizes in prop::collection::vec(1usize..6, 1..4),
    ) {
        let plan = plan();
        let contexts: Vec<Context> = STAGES.iter().map(|s| Context::new(&plan, s.template).unwrap()).collect();
        let mut corrected = source.clone();
        for (t, v) in &corrections {
            match v {
                Some(v) => corrected.insert(*t, v.clone()),
                None => corrected.remove(t),
            };
        }
        // Each stage from the old source, then brought to the new one.
        let (mut old_input, mut new_input) = (source, corrected);
        for (stage, context) in STAGES.iter().zip(&contexts) {
            let old_out = full(context, stage.input, &old_input);
            let new_out = incremental(context, stage.input, &old_input, &new_input, &old_out, &sizes);
            let expected = full(context, stage.input, &new_input);
            prop_assert_eq!(&new_out, &expected, "stage {}", stage.template);
            old_input = old_out;
            new_input = new_out;
        }
    }
}
