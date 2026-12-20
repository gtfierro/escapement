//! What preview explains about an activation (`docs/api.md`,
//! "Engine.preview"): every reason an instance changes, the immediate
//! upstream instances a downstream one is exposed through, and where the
//! windows it calculates and the output it retracts are anchored. Each
//! test checks preview against the activation it describes.

use crate::common::fixture::{Builder, Raising, activate, executors, numbers_of, put, sums, write};
use crate::common::{Backend, settings};
use escapement::geometry::{Interval, IntervalSet, UNBOUNDED_END, Window};
use escapement::plan::{Binding, Class, InstanceId, Plan, Reason, RoleSpec};
use escapement::{Engine, InstancePreview};
use serde_json::json;
use std::collections::BTreeSet;

fn manual() -> Engine {
    on(&Backend::memory())
}

/// A manual engine on `backend`'s store.
fn on(backend: &Backend) -> Engine {
    Engine::open(
        backend.store(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap()
}

fn id(template: &str, key: &str) -> InstanceId {
    InstanceId::new(template, key)
}

/// `stream` bound to `t/a`'s role `x` over `[start, end)`.
fn binding(stream: &str, start: i64, end: i64) -> Binding {
    let mut b = Binding::new(id("t", "a"), "x", stream);
    b.span = Interval::new(start, end);
    b
}

fn ranges(intervals: &[(i64, i64)]) -> IntervalSet {
    intervals
        .iter()
        .map(|&(start, end)| Interval::new(start, end))
        .collect()
}

/// One reading of `stream` every 5 from 0 to 95.
fn readings(engine: &Engine, stream: &str) {
    readings_of(engine, stream, 1.);
}

/// [`readings`], each of `x`.
fn readings_of(engine: &Engine, stream: &str, x: f64) {
    let rows = (0..20).map(|k| put(stream, 5 * k, x)).collect();
    write(engine, stream, rows);
}

/// Previews `plan`, checks it published and changed nothing, then
/// activates it and returns the preview.
fn preview_then_activate(
    engine: &Engine,
    name: &str,
    plan: Plan,
) -> Vec<(InstanceId, InstancePreview)> {
    let status = engine.status();
    let active = engine.snapshot().plan().unwrap();
    let preview = engine.preview(&plan).unwrap();
    assert_eq!(preview.base, status.published);
    assert_eq!(engine.status(), status, "preview published");
    assert_eq!(engine.snapshot().plan().unwrap(), active);
    activate(engine, name, plan);
    engine.step().unwrap();
    preview.instances.into_iter().collect()
}

fn of<'a>(preview: &'a [(InstanceId, InstancePreview)], id: &InstanceId) -> &'a InstancePreview {
    &preview.iter().find(|(i, _)| i == id).unwrap().1
}

/// Cleaning → Hourly → Score → Alarm, as `sum` buckets of 10, with an
/// independent `other`.
fn chain() -> Plan {
    let template = |b: Builder, id: &str| {
        b.template(
            id,
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
    };
    let b = ["clean", "hourly", "score", "alarm", "other"]
        .into_iter()
        .fold(Builder::new(), template);
    b.instance("clean", "hall", &[("p", "c")], &[("x", "src")])
        .instance("hourly", "hall", &[("p", "h")], &[("x", "c")])
        .instance("score", "hall", &[("p", "s")], &[("x", "h")])
        .instance("alarm", "hall", &[("p", "a")], &[("x", "s")])
        .instance("other", "hall", &[("p", "o")], &[("x", "src")])
        .build()
}

/// A change to the first instance of a chain names it as a reason there,
/// and each instance downstream names only the instance it reads. An
/// instance can be changed directly and exposed upstream at once.
#[test]
fn downstream_instances_name_the_immediate_upstream_cause() {
    let engine = manual();
    readings(&engine, "src");
    activate(&engine, "chain", chain());
    engine.step().unwrap();

    let mut proposed = Builder(chain()).version("clean", "sum-2");
    // Score is also rebound by its own bounds.
    proposed = proposed.active("score", "hall", Interval::new(20, UNBOUNDED_END));
    let preview = preview_then_activate(&engine, "edit", proposed.build());

    let clean = of(&preview, &id("clean", "hall"));
    assert_eq!(clean.change, Class::Redefined);
    assert_eq!(clean.reasons, [Reason::Function].into());
    assert!(!clean.may_change && clean.affected_by.is_empty());
    assert_eq!(clean.calculate, ranges(&[(0, 100)]));
    assert_eq!(
        (clean.windows, clean.input_rows, clean.output_rows),
        (10, 20, 10)
    );

    let hourly = of(&preview, &id("hourly", "hall"));
    assert_eq!((hourly.change, hourly.windows), (Class::Unchanged, 0));
    assert!(hourly.reasons.is_empty() && hourly.calculate.is_empty());
    assert_eq!(hourly.affected_by, [id("clean", "hall")].into());

    let score = of(&preview, &id("score", "hall"));
    assert_eq!(score.change, Class::Rebound);
    assert_eq!(score.reasons, [Reason::Activity].into());
    assert_eq!(score.affected_by, [id("hourly", "hall")].into());
    assert_eq!(score.retract, ranges(&[(0, 20)]));

    let alarm = of(&preview, &id("alarm", "hall"));
    assert_eq!(alarm.affected_by, [id("score", "hall")].into());
    let other = of(&preview, &id("other", "hall"));
    assert!(!other.may_change && other.affected_by.is_empty() && other.reasons.is_empty());

    // The activation did retract score's early buckets.
    let snapshot = engine.snapshot();
    assert!(numbers_of(&snapshot, "s").iter().all(|(t, _)| *t >= 20));
}

/// One instance whose window, parameters, bindings and bounds all change
/// reports every reason, and its class is still the one its definition
/// decides.
#[test]
fn every_applicable_reason_is_reported() {
    let engine = manual();
    readings(&engine, "src");
    readings(&engine, "other");
    activate(&engine, "sums", sums());
    engine.step().unwrap();

    let mut wider = Builder(sums())
        .parameter("t", "a", "scale", json!(2))
        .active("t", "a", Interval::new(30, UNBOUNDED_END))
        .build();
    wider.templates.get_mut("t").unwrap().window = Window::buckets(0, 20).unwrap();
    wider.bindings = [Binding::new(id("t", "a"), "x", "other")].into();
    let preview = engine.preview(&wider).unwrap();
    let a = &preview.instances[&id("t", "a")];
    assert_eq!(a.change, Class::Redefined);
    let expected: BTreeSet<Reason> = [
        Reason::Window,
        Reason::Parameters,
        Reason::Bindings,
        Reason::Activity,
    ]
    .into();
    assert_eq!(a.reasons, expected);
    // Its new buckets of 20 from 40, the first whole one in bounds, to the
    // end of its data; the output before 30 is retracted.
    assert_eq!(a.calculate, ranges(&[(40, 100)]));
    assert_eq!(a.retract, ranges(&[(0, 30)]));

    // Function and roles together.
    let mut code = Builder(sums()).version("t", "sum-2").build();
    code.templates
        .get_mut("t")
        .unwrap()
        .roles
        .insert("x".into(), RoleSpec::span(5, 0));
    let preview = engine.preview(&code).unwrap();
    assert_eq!(
        preview.instances[&id("t", "a")].reasons,
        [Reason::Function, Reason::Roles].into()
    );
}

/// Rebinding two separate spans calculates two ranges with the gap
/// between them kept; rebinding touching spans calculates one.
#[test]
fn disjoint_rebindings_keep_their_gap() {
    let engine = manual();
    readings(&engine, "src");
    // Other values, so the rebound windows' output changes and the pass
    // reports them.
    readings_of(&engine, "alt", 2.);
    readings(&engine, "src2");
    activate(&engine, "sums", sums());
    engine.step().unwrap();

    // `src` everywhere but the given spans, where another stream is bound.
    let rebound = |spans: &[(&str, i64, i64)]| {
        let mut plan = sums();
        plan.bindings.clear();
        let mut start = i64::MIN;
        for &(stream, from, to) in spans {
            if start < from {
                plan.bindings.insert(binding("src", start, from));
            }
            plan.bindings.insert(binding(stream, from, to));
            start = to;
        }
        plan.bindings.insert(binding("src", start, i64::MAX));
        plan
    };
    let apart = engine
        .preview(&rebound(&[("alt", 20, 30), ("alt", 70, 80)]))
        .unwrap();
    let a = &apart.instances[&id("t", "a")];
    assert_eq!(a.change, Class::Rebound);
    assert_eq!(a.reasons, [Reason::Bindings].into());
    assert_eq!(a.calculate, ranges(&[(20, 30), (70, 80)]));
    assert_eq!(a.windows, 2);
    assert!(a.retract.is_empty());

    // Two changes whose windows touch merge.
    let touching = engine
        .preview(&rebound(&[("alt", 20, 30), ("src2", 30, 40)]))
        .unwrap();
    assert_eq!(
        touching.instances[&id("t", "a")].calculate,
        ranges(&[(20, 40)])
    );

    // The activation evaluates exactly the windows in the ranges, and
    // their output changes there only.
    let preview = preview_then_activate(
        &engine,
        "apart",
        rebound(&[("alt", 20, 30), ("alt", 70, 80)]),
    );
    assert_eq!(
        of(&preview, &id("t", "a")).calculate,
        ranges(&[(20, 30), (70, 80)])
    );
    assert_eq!(
        crate::common::fixture::evaluated(&engine, "t", "a"),
        2,
        "windows evaluated"
    );
    let doubled: Vec<i64> = numbers_of(&engine.snapshot(), "out")
        .into_iter()
        .filter(|(_, x)| *x == 4.)
        .map(|(t, _)| t)
        .collect();
    assert_eq!(doubled, [20, 70]);
}

/// Widening bounds calculates the anchors gained, where there is data;
/// narrowing them retracts the output of the anchors lost and calculates
/// nothing.
fn bounds_widen_into_calculations_and_narrow_into_retractions(backend: Backend) {
    let engine = on(&backend);
    readings(&engine, "src");
    let bounded = |start, end| {
        Builder(sums())
            .active("t", "a", Interval::new(start, end))
            .build()
    };
    activate(&engine, "first", bounded(30, 60));
    engine.step().unwrap();

    let preview = preview_then_activate(&engine, "wider", bounded(10, 500));
    let a = of(&preview, &id("t", "a"));
    assert_eq!(
        (a.change, &a.reasons),
        (Class::Rebound, &[Reason::Activity].into())
    );
    // The data ends at 95, so nothing is calculated past its last bucket.
    assert_eq!(a.calculate, ranges(&[(10, 30), (60, 100)]));
    assert_eq!(a.windows, 6);
    assert!(a.retract.is_empty());
    assert_eq!(numbers_of(&engine.snapshot(), "out").len(), 9);

    let preview = preview_then_activate(&engine, "narrower", bounded(40, 50));
    let a = of(&preview, &id("t", "a"));
    assert!(a.calculate.is_empty() && a.windows == 0);
    assert_eq!(a.retract, ranges(&[(10, 40), (50, 100)]));
    assert_eq!(a.output_rows, 8);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(40, 2.)]);

    // Bounds outside the data calculate nothing and retract the rest.
    let preview = preview_then_activate(&engine, "later", bounded(1000, 2000));
    let a = of(&preview, &id("t", "a"));
    assert!(a.calculate.is_empty());
    assert_eq!(a.retract, ranges(&[(40, 50)]));
}

#[test]
fn bounds_widen_into_calculations_and_narrow_into_retractions_in_memory() {
    bounds_widen_into_calculations_and_narrow_into_retractions(Backend::memory());
}

#[test]
fn bounds_widen_into_calculations_and_narrow_into_retractions_in_duckdb() {
    bounds_widen_into_calculations_and_narrow_into_retractions(Backend::duckdb());
}

/// A removed instance retracts its output where it lies. A reader of its
/// output stream, which a new instance takes over, names both.
#[test]
fn a_removed_instance_retracts_where_its_output_lies() {
    let engine = manual();
    readings(&engine, "src");
    readings(&engine, "alt");
    let plan = Builder(sums())
        .instance("t", "reader", &[("p", "read")], &[("x", "out")])
        .build();
    activate(&engine, "plan", plan.clone());
    engine.step().unwrap();

    let mut proposed = Builder(plan)
        .instance("t", "b", &[("p", "out")], &[("x", "alt")])
        .build();
    proposed.instances.remove(&id("t", "a"));
    proposed.bindings.retain(|b| b.instance != id("t", "a"));
    let preview = preview_then_activate(&engine, "remove", proposed);
    let a = of(&preview, &id("t", "a"));
    assert_eq!(a.change, Class::Removed);
    assert_eq!(a.retract, ranges(&[(0, 100)]));
    assert_eq!(a.output_rows, 10);
    assert!(a.calculate.is_empty() && a.reasons.is_empty());
    let b = of(&preview, &id("t", "b"));
    assert_eq!((b.change, &b.calculate), (Class::New, &ranges(&[(0, 100)])));
    let reader = of(&preview, &id("t", "reader"));
    assert_eq!(reader.affected_by, [id("t", "a"), id("t", "b")].into());
}

/// A running total reads its own output, so moving its start calculates
/// every anchor from the new start to the end of its data.
#[test]
fn a_sequential_instance_calculates_through_the_end_of_its_data() {
    let engine = manual();
    let rows = (1..=10).map(|k| put("src", 10 * k, 1.)).collect();
    write(&engine, "w", rows);
    let running = |start| {
        Builder::new()
            .template(
                "totals",
                "total",
                Window::instant(),
                &[
                    ("x", RoleSpec::span(0, 0)),
                    ("prev", RoleSpec::latest(None).own_ports(["p"])),
                ],
                &["p"],
            )
            .instance("totals", "a", &[("p", "total")], &[("x", "src")])
            .active("totals", "a", Interval::new(start, UNBOUNDED_END))
            .build()
    };
    activate(&engine, "first", running(50));
    engine.step().unwrap();

    let preview = preview_then_activate(&engine, "earlier", running(20));
    let a = of(&preview, &id("totals", "a"));
    assert_eq!(a.calculate, ranges(&[(20, 101)]));
    assert_eq!(a.windows, 9);

    let preview = preview_then_activate(&engine, "later", running(70));
    let a = of(&preview, &id("totals", "a"));
    assert_eq!(a.retract, ranges(&[(20, 70)]));
    // The total starts again at the new start.
    assert_eq!(a.calculate, ranges(&[(70, 101)]));
    assert_eq!(numbers_of(&engine.snapshot(), "total")[0], (70, 1.));
}

/// Preview's cost and the size of what it reports on a large plan: `SCOPES`
/// chains of four instances over `READINGS` readings each, against two
/// changes. Redefining every first instance reaches every chain; rebinding
/// each first instance on `GAPS` disjoint spans makes the most ranges one
/// change can. Run with `cargo test --release --test escapement
/// preview_of_a_large_plan -- --ignored --nocapture`.
#[test]
#[ignore = "measurement; prints timings"]
fn preview_of_a_large_plan() {
    use escapement::Settings;
    use std::time::Instant;
    const SCOPES: usize = 2000;
    const READINGS: i64 = 500;
    const GAPS: i64 = 50;
    let engine = Engine::open(
        Backend::memory().store(),
        executors(&Raising::default()),
        Settings {
            manual: true,
            ..Settings::default()
        },
    )
    .unwrap();
    let plan = |redefine: bool, gaps: bool| {
        let stages = ["clean", "hourly", "score", "alarm"];
        let mut b = stages.into_iter().fold(Builder::new(), |b, id| {
            b.template(
                id,
                "sum",
                Window::buckets(0, 10).unwrap(),
                &[("x", RoleSpec::span(0, 0))],
                &["p"],
            )
        });
        if redefine {
            b = b.version("clean", "sum-2");
        }
        for scope in 0..SCOPES {
            let stream = |stage: usize| format!("{}-{scope}", stages[stage]);
            let source = format!("src-{scope}");
            let spans: Vec<(&str, &str, Interval)> = if gaps {
                // `alt-*` holds nothing: each span only stops reading `src`.
                (0..=GAPS)
                    .map(|k| {
                        let start = if k == 0 { i64::MIN } else { 100 * k };
                        let end = if k == GAPS { i64::MAX } else { 100 * k + 10 };
                        ("x", source.as_str(), Interval::new(start, end))
                    })
                    .collect()
            } else {
                vec![("x", source.as_str(), Interval::ALL)]
            };
            b = b.instance_over(
                "clean",
                &scope.to_string(),
                &[("p", &stream(0))],
                &spans,
                Default::default(),
            );
            for (stage, template) in stages.iter().enumerate().skip(1) {
                b = b.instance(
                    template,
                    &scope.to_string(),
                    &[("p", &stream(stage))],
                    &[("x", &stream(stage - 1))],
                );
            }
        }
        b.build()
    };
    for scope in 0..SCOPES {
        let stream = format!("src-{scope}");
        let rows = (0..READINGS).map(|k| put(&stream, 10 * k, 1.)).collect();
        write(&engine, &stream, rows);
    }
    let started = Instant::now();
    activate(&engine, "chains", plan(false, false));
    while engine.step().unwrap().is_some() {}
    let described = engine.snapshot().describe(None).unwrap();
    assert!(described.iter().all(|d| d.behind.is_none()));
    println!("build of {} instances: {:?}", 4 * SCOPES, started.elapsed());

    for (name, next) in [
        ("redefine every first instance", plan(true, false)),
        ("rebind each on disjoint spans", plan(false, true)),
    ] {
        let started = Instant::now();
        let preview = engine.preview(&next).unwrap();
        let took = started.elapsed();
        let ranges: usize = preview
            .instances
            .values()
            .map(|p| p.calculate.iter().count() + p.retract.iter().count())
            .sum();
        let potential: usize = preview
            .instances
            .values()
            .map(|p| p.potential.anchors.iter().count())
            .sum();
        let windows: u64 = preview.instances.values().map(|p| p.windows).sum();
        let downstream: u64 = preview
            .instances
            .values()
            .map(|p| p.potential.windows)
            .sum();
        // What the Python binding hands Acquirium, as JSON.
        let document: Vec<_> = preview
            .instances
            .iter()
            .map(|(id, p)| {
                json!({
                    "id": [id.template, id.key], "change": format!("{:?}", p.change),
                    "reasons": p.reasons.iter().map(|r| r.name()).collect::<Vec<_>>(),
                    "windows": p.windows, "input_rows": p.input_rows,
                    "output_rows": p.output_rows, "may_change": p.may_change,
                    "calculate": p.calculate.iter().map(|i| [i.start, i.end]).collect::<Vec<_>>(),
                    "retract": p.retract.iter().map(|i| [i.start, i.end]).collect::<Vec<_>>(),
                    "affected_by": p.affected_by.iter().map(|i| [&i.template, &i.key]).collect::<Vec<_>>(),
                    "potential": {
                        "anchors": p.potential.anchors.iter().map(|i| [i.start, i.end]).collect::<Vec<_>>(),
                        "windows": p.potential.windows, "input_rows": p.potential.input_rows,
                        "uncertain": p.potential.uncertain,
                    },
                    "sequential": p.sequential, "earliest": p.earliest,
                })
            })
            .collect();
        let bytes = serde_json::to_vec(&document).unwrap().len();
        println!(
            "{name}: {took:?}, {} instances, {ranges} direct ranges, \
             {potential} potential ranges, {windows} direct and {downstream} \
             potential windows, {} KiB as JSON",
            preview.instances.len(),
            bytes / 1024
        );
    }
}

#[test]
fn a_binding_that_ends_retracts_what_it_no_longer_reaches() {
    let engine = manual();
    readings(&engine, "src");
    activate(&engine, "sums", sums());
    engine.step().unwrap();
    // `src` only over [20, 30): the other windows lose their only input,
    // so the build deletes their output and calculates nothing in its place.
    let mut plan = sums();
    plan.bindings.clear();
    plan.bindings.insert(binding("src", 20, 30));
    let preview = preview_then_activate(&engine, "narrow", plan);
    let a = of(&preview, &id("t", "a"));
    assert_eq!((a.change, a.windows, a.output_rows), (Class::Rebound, 0, 9));
    assert!(a.calculate.is_empty());
    assert_eq!(a.retract, ranges(&[(0, 20), (30, 100)]));
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(20, 2.)]);
}

/// `clean` sums `src` in buckets of 10; `back` reads its output ten back,
/// `ahead` ten ahead; `join` reads both, so their paths meet there; and
/// `totals` keeps a running total of `clean`'s output, reading its own.
fn reaching() -> Plan {
    let sum = |b: Builder, id: &str, role: RoleSpec| {
        b.template(
            id,
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", role)],
            &["p"],
        )
    };
    let b = sum(Builder::new(), "clean", RoleSpec::span(0, 0));
    let b = sum(b, "back", RoleSpec::span(10, 0));
    let b = sum(b, "ahead", RoleSpec::span(0, 10));
    b.template(
        "join",
        "sum",
        Window::buckets(0, 10).unwrap(),
        &[("x", RoleSpec::span(0, 0)), ("y", RoleSpec::span(0, 0))],
        &["p"],
    )
    .template(
        "totals",
        "total",
        Window::instant(),
        &[
            ("x", RoleSpec::span(0, 0)),
            ("prev", RoleSpec::latest(None).own_ports(["p"])),
        ],
        &["p"],
    )
    .instance("clean", "a", &[("p", "c")], &[("x", "src")])
    .instance("back", "a", &[("p", "b")], &[("x", "c")])
    .instance("ahead", "a", &[("p", "f")], &[("x", "c")])
    .instance("join", "a", &[("p", "j")], &[("x", "b"), ("y", "f")])
    .instance("totals", "a", &[("p", "t")], &[("x", "c")])
    .build()
}

/// [`reaching`] with `clean` bound to `alt` over `spans`, `src` elsewhere.
fn reaching_with(alt: &str, spans: &[(i64, i64)]) -> Plan {
    let mut plan = reaching();
    let clean = id("clean", "a");
    plan.bindings.retain(|b| b.instance != clean);
    let mut start = i64::MIN;
    for &(from, to) in spans {
        let mut b = Binding::new(clean.clone(), "x", "src");
        b.span = Interval::new(start, from);
        plan.bindings.insert(b);
        let mut b = Binding::new(clean.clone(), "x", alt);
        b.span = Interval::new(from, to);
        plan.bindings.insert(b);
        start = to;
    }
    let mut b = Binding::new(clean.clone(), "x", "src");
    b.span = Interval::new(start, i64::MAX);
    plan.bindings.insert(b);
    plan
}

/// The anchors of `stream`'s windows whose output differs between two
/// readings of it.
fn moved(before: &[(i64, f64)], after: &[(i64, f64)]) -> BTreeSet<i64> {
    let old: std::collections::BTreeMap<i64, f64> = before.iter().copied().collect();
    let new: std::collections::BTreeMap<i64, f64> = after.iter().copied().collect();
    old.keys()
        .chain(new.keys())
        .filter(|t| old.get(t) != new.get(t))
        .copied()
        .collect()
}

fn outputs(engine: &Engine) -> Vec<Vec<(i64, f64)>> {
    let snapshot = engine.snapshot();
    ["c", "b", "f", "j", "t"]
        .iter()
        .map(|s| numbers_of(&snapshot, s))
        .collect()
}

/// Two disjoint rebinds of `clean` reach each reader through its own
/// geometry: ten back moves them later, ten ahead earlier, and where the
/// two paths meet at `join` they are merged and counted once. The running
/// total may change from the first one on. Every window whose output then
/// changes lies in the ranges previewed.
#[test]
fn potential_work_follows_each_readers_geometry() {
    let engine = manual();
    readings(&engine, "src");
    readings_of(&engine, "alt", 2.);
    activate(&engine, "first", reaching());
    while engine.step().unwrap().is_some() {}
    let before = outputs(&engine);

    let preview = preview_then_activate(
        &engine,
        "rebind",
        reaching_with("alt", &[(20, 30), (60, 70)]),
    );
    while engine.step().unwrap().is_some() {}
    let clean = of(&preview, &id("clean", "a"));
    assert_eq!(clean.calculate, ranges(&[(20, 30), (60, 70)]));
    assert_eq!(clean.potential, escapement::Potential::default());
    assert_eq!(clean.earliest, Some(20));

    let back = of(&preview, &id("back", "a"));
    assert_eq!(back.potential.anchors, ranges(&[(20, 40), (60, 80)]));
    assert_eq!(
        (back.potential.windows, back.potential.uncertain),
        (4, false)
    );
    assert_eq!((back.earliest, back.sequential), (Some(20), false));
    let ahead = of(&preview, &id("ahead", "a"));
    assert_eq!(ahead.potential.anchors, ranges(&[(10, 30), (50, 70)]));
    assert_eq!(ahead.potential.windows, 4);
    // Merged over both paths: six windows, not eight.
    let join = of(&preview, &id("join", "a"));
    assert_eq!(join.potential.anchors, ranges(&[(10, 40), (50, 80)]));
    assert_eq!(join.potential.windows, 6);
    assert_eq!(join.affected_by, [id("back", "a"), id("ahead", "a")].into());
    let totals = of(&preview, &id("totals", "a"));
    assert!(totals.sequential);
    assert_eq!(totals.earliest, Some(20));
    // From the first changed output to the last reading `c` holds.
    assert_eq!(totals.potential.anchors, ranges(&[(20, 91)]));
    assert_eq!(totals.potential.windows, 8);

    // Against what changed: every changed window lies in the preview.
    let after = outputs(&engine);
    let previewed = [
        clean.calculate.clone(),
        back.potential.anchors.clone(),
        ahead.potential.anchors.clone(),
        join.potential.anchors.clone(),
        totals.potential.anchors.clone(),
    ];
    for ((old, new), range) in before.iter().zip(&after).zip(&previewed) {
        let changed = moved(old, new);
        assert!(!changed.is_empty());
        assert!(
            changed.iter().all(|t| range.contains(*t)),
            "{changed:?} outside {range:?}"
        );
    }
    assert_eq!(moved(&before[1], &after[1]), [20, 30, 60, 70].into());
    assert_eq!(
        moved(&before[3], &after[3]),
        [10, 20, 30, 50, 60, 70].into()
    );
}

/// The same rebinding onto equal readings changes nothing downstream: the
/// potential work is still previewed, as an upper bound, and the readers
/// evaluate nothing because `clean`'s output came back the same.
#[test]
fn potential_work_need_not_run() {
    let engine = manual();
    readings(&engine, "src");
    readings(&engine, "same");
    activate(&engine, "first", reaching());
    while engine.step().unwrap().is_some() {}
    let before = outputs(&engine);
    let preview = preview_then_activate(&engine, "rebind", reaching_with("same", &[(20, 30)]));
    assert_eq!(engine.step().unwrap(), None);
    assert_eq!(of(&preview, &id("back", "a")).potential.windows, 2);
    assert_eq!(of(&preview, &id("join", "a")).potential.windows, 3);
    assert_eq!(outputs(&engine), before);
    for reader in ["back", "ahead", "join", "totals"] {
        assert_eq!(
            crate::common::fixture::evaluated(&engine, reader, "a"),
            0,
            "{reader}"
        );
    }
}

/// Narrowing `clean`'s bounds retracts its output, and the readers of what
/// it retracted may change there. A reader with direct work of its own
/// counts only its potential work beyond it.
#[test]
fn retractions_reach_readers_and_direct_work_is_not_counted_twice() {
    let engine = manual();
    readings(&engine, "src");
    activate(&engine, "first", reaching());
    while engine.step().unwrap().is_some() {}
    let before = outputs(&engine);
    let plan = Builder(reaching())
        .active("clean", "a", Interval::new(0, 50))
        // `back` loses its first two windows itself.
        .active("back", "a", Interval::new(20, UNBOUNDED_END))
        .build();
    let preview = preview_then_activate(&engine, "narrow", plan);
    let clean = of(&preview, &id("clean", "a"));
    assert_eq!(clean.retract, ranges(&[(50, 100)]));
    assert_eq!(clean.earliest, Some(50));
    let back = of(&preview, &id("back", "a"));
    assert_eq!(back.retract, ranges(&[(0, 20)]));
    // Its window at 100 reads `c` back to 90.
    assert_eq!(back.potential.anchors, ranges(&[(50, 110)]));
    assert_eq!(back.earliest, Some(0));
    let ahead = of(&preview, &id("ahead", "a"));
    assert_eq!(ahead.potential.anchors, ranges(&[(40, 100)]));
    // `join` reads `back` where it retracted, too.
    let join = of(&preview, &id("join", "a"));
    assert_eq!(join.potential.anchors, ranges(&[(0, 20), (40, 110)]));
    // What changed lies in what was previewed.
    while engine.step().unwrap().is_some() {}
    let after = outputs(&engine);
    for (k, name) in ["clean", "back", "ahead", "join", "totals"]
        .iter()
        .enumerate()
    {
        let p = of(&preview, &id(name, "a"));
        let range = p.calculate.union(&p.retract).union(&p.potential.anchors);
        let changed = moved(&before[k], &after[k]);
        assert!(
            changed.iter().all(|t| range.contains(*t)),
            "{name}: {changed:?} outside {range:?}"
        );
    }
}

/// A redefinition that moves `clean`'s windows writes output where none is
/// stored, which no extent shows: its readers' potential work is
/// uncertain. A rebind on the same grid is not.
#[test]
fn new_output_makes_potential_work_uncertain() {
    let engine = manual();
    readings(&engine, "src");
    readings_of(&engine, "alt", 2.);
    activate(&engine, "first", reaching());
    while engine.step().unwrap().is_some() {}
    let rebind = engine.preview(&reaching_with("alt", &[(20, 30)])).unwrap();
    assert!(!rebind.instances[&id("back", "a")].potential.uncertain);
    let mut shifted = reaching();
    shifted.templates.get_mut("clean").unwrap().window = Window::buckets(5, 10).unwrap();
    let moved = engine.preview(&shifted).unwrap();
    let back = &moved.instances[&id("back", "a")];
    assert!(back.potential.uncertain, "{back:?}");
    assert!(moved.instances[&id("join", "a")].potential.uncertain);
}

/// Over sparse readings, potential work ends where the driving readings
/// do. Windows in a gap between readings lie inside the stored extent, so
/// they are counted though none exists: the counts are upper bounds.
#[test]
fn sparse_readings_bound_potential_work() {
    let engine = manual();
    let rows = [0, 5, 60, 65].iter().map(|&t| put("src", t, 1.)).collect();
    write(&engine, "src", rows);
    let rows = [0, 5, 60, 65].iter().map(|&t| put("alt", t, 2.)).collect();
    write(&engine, "alt", rows);
    activate(&engine, "first", reaching());
    while engine.step().unwrap().is_some() {}
    let before = outputs(&engine);
    let preview = preview_then_activate(&engine, "rebind", reaching_with("alt", &[(0, 100)]));
    while engine.step().unwrap().is_some() {}
    let clean = of(&preview, &id("clean", "a"));
    assert_eq!(clean.calculate, ranges(&[(0, 70)]));
    let back = of(&preview, &id("back", "a"));
    // Its windows from 0 to 70 read `c`, which ends at 60.
    assert_eq!(back.potential.anchors, ranges(&[(0, 80)]));
    let after = outputs(&engine);
    assert_eq!(moved(&before[1], &after[1]), [0, 10, 60, 70].into());
    for (k, name) in ["clean", "back", "ahead", "join", "totals"]
        .iter()
        .enumerate()
    {
        let p = of(&preview, &id(name, "a"));
        let range = p.calculate.union(&p.potential.anchors);
        let changed = moved(&before[k], &after[k]);
        assert!(
            changed.iter().all(|t| range.contains(*t)),
            "{name}: {changed:?} outside {range:?}"
        );
    }
}

/// A first deployment against populated DuckDB sources. Increase
/// PREVIEW_SOURCES to measure the cost separately from loading the store.
#[test]
fn preview_many_sources() {
    if let Ok(n) = std::env::var("PREVIEW_SOURCES") {
        check_preview_batches(n.parse().unwrap());
    } else {
        for n in [1000, 1025] {
            check_preview_batches(n);
        }
    }
}

fn check_preview_batches(n: usize) {
    let backend = Backend::duckdb();
    let store = crate::common::faulty::Faulty::new(backend.store());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    let mut b = Builder::new().template(
        "clean",
        "sum",
        Window::buckets(0, 10).unwrap(),
        &[("x", RoleSpec::span(0, 0))],
        &["p"],
    );
    let mut rows = vec![];
    for i in 0..n {
        let source = format!("source-{i}");
        rows.push(put(&source, 1, 10.));
        rows.push(put(&source, 12, 12.));
        b = b.instance(
            "clean",
            &i.to_string(),
            &[("p", &format!("out-{i}"))],
            &[("x", &source)],
        );
    }
    for (i, batch) in rows.chunks(10_000).enumerate() {
        write(&engine, &format!("load-{i}"), batch.to_vec());
    }
    while engine.step().unwrap().is_some() {}
    let plan = b.build();
    store.recount();
    let start = std::time::Instant::now();
    let preview = engine.preview(&plan).unwrap();
    println!(
        "{}",
        json!({"sources": n, "seconds": start.elapsed().as_secs_f64(),
                          "extent_calls": store.calls("extent")})
    );
    assert_eq!(store.calls("extent"), n.div_ceil(1024));
    assert_eq!(preview.instances.len(), n);
    for counts in preview.instances.values() {
        assert_eq!((counts.windows, counts.input_rows), (2, 2));
    }
}

/// Both instances share the prefetched hull. Only the bounded instance
/// needs another query to distinguish a gap from readings inside it.
#[test]
fn preview_partial_extent() {
    let engine = manual();
    write(
        &engine,
        "rows",
        vec![put("s", 1, 1.), put("s", 8, 2.), put("s", 31, 3.)],
    );
    while engine.step().unwrap().is_some() {}
    let plan = Builder::new()
        .template(
            "t",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("t", "all", &[("p", "all")], &[("x", "s")])
        .instance("t", "part", &[("p", "part")], &[("x", "s")])
        .active("t", "part", Interval::new(0, 20))
        .build();
    let preview = engine.preview(&plan).unwrap();
    assert_eq!(preview.instances[&id("t", "all")].input_rows, 3);
    assert_eq!(preview.instances[&id("t", "part")].input_rows, 2);
}
