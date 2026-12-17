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
                })
            })
            .collect();
        let bytes = serde_json::to_vec(&document).unwrap().len();
        println!(
            "{name}: {took:?}, {} instances, {ranges} ranges, {} KiB as JSON",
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
