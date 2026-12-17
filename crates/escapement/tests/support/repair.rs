//! The full-recomputation oracle, test functions, and random plans and
//! histories, for repair and engine tests.
//!
//! The oracle shares `exec`'s window semantics and nothing of `repair`: every
//! instance is computed from nothing, every window that exists in one run,
//! with no dirty rule, no stored intermediate results and no cutoff.

use crate::support::exec::{MODULE, PREV, running, signed, summary};
use crate::support::plan::{
    Edit, SOURCES, apply, bounded_edits, bounded_plans, edits, fit, plans, source,
};
use escapement::exec::reference::{PerWindow, Ports, Raise, Reference};
use escapement::exec::{
    Context, Executor, Failure, FailureKind, InputRow, Outcome, Run, WindowCall, WindowRef,
};
use escapement::geometry::{Anchors, Interval, Time};
use escapement::plan::{InstanceId, Json, Plan, Reads};
use escapement::repair::{Evaluated, Memory, Pass, Settings, build_with, live_with};
use escapement::series::view::{self, apply_and_publish};
use escapement::series::{Changes, Epoch, Op, Store, StreamId, StreamInfo, StreamKind, Value};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// A stream's readings.
pub type Series = BTreeMap<Time, Value>;

/// Readings lie in `[-HORIZON, 2 * HORIZON)`, around the spans plans bind.
pub const HORIZON: Time = 70;

/// The ports of the instance a window belongs to, from its `ports`
/// parameter, which [`prepare`] sets.
fn ports_of(call: &WindowCall) -> BTreeSet<String> {
    call.parameters
        .get("ports")
        .and_then(Json::as_array)
        .map(|ports| {
            ports
                .iter()
                .filter_map(|p| p.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn raises(call: &WindowCall) -> Option<Raise> {
    // `exit` is how the Python twins crash.
    let flag = |name| call.parameters.get(name).and_then(Json::as_bool) == Some(true);
    if flag("crash") || flag("exit") {
        return Some(Raise::Run(Failure::new(
            FailureKind::Crashed,
            format!("crashed in {}", call.instance),
        )));
    }
    let raise = || Raise::Raised(format!("raised at {}/{}\0", call.instance, call.anchor));
    if let Some(over) = call.parameters.get("raise_over").and_then(Json::as_u64)
        && call.rows.len() as u64 > over
    {
        return Some(raise());
    }
    if let Some(m) = call.parameters.get("raise_value").and_then(Json::as_i64)
        && call.rows.iter().any(|r| fragile(r, m))
    {
        return Some(raise());
    }
    if let Some(at) = call.parameters.get("raise_at").and_then(Json::as_array)
        && at.iter().any(|t| t.as_i64() == Some(call.anchor))
    {
        return Some(raise());
    }
    let within = call.parameters.get("raise_in").and_then(Json::as_array)?;
    let (from, to) = (within.first()?.as_i64()?, within.get(1)?.as_i64()?);
    (from <= call.anchor && call.anchor < to).then(raise)
}

/// Whether a window with `raise_value` `m` raises on `row`: a number read
/// from a derived stream, about one in `m` of them.
fn fragile(row: &escapement::exec::Reading, m: i64) -> bool {
    let derived = !(0..SOURCES).any(|n| source(n) == row.stream);
    let n = row.value.as_number().map(|x| (x * 8.0).round() as i64);
    derived && n.is_some_and(|n| n.rem_euclid(m) == 1)
}

/// `f`, raising at the anchors of the window's `raise_at` parameter and
/// those in `[from, to)` of its `raise_in`, at windows that read more rows
/// than its `raise_over`, and at windows that read a derived number that
/// its `raise_value` makes fragile; and crashing the run when its `crash`
/// or `exit` parameter is true, as the Python twins do on `exit`. The
/// message ends in a NUL, which records replace.
fn failing(f: fn(&WindowCall, &BTreeSet<String>) -> Ports) -> PerWindow {
    Arc::new(move |call| match raises(call) {
        Some(raise) => Err(raise),
        None => Ok(f(call, &ports_of(call))),
    })
}

/// The test functions, each reading its ports from the instance's `ports`
/// parameter: `summary`, `running` and `signed`.
/// Each raises at the anchors of a `raise_at` parameter and crashes on a
/// `crash` parameter that is true.
pub fn functions() -> Reference {
    Reference::new()
        .per_window(MODULE, "summary", failing(summary))
        .per_window(MODULE, "running", failing(running))
        .per_window(MODULE, "signed", failing(signed))
}

/// What kinds of template [`prepare_with`] makes, besides the plain ones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flavor {
    /// Some templates that read their own output call `signed`.
    pub signed: bool,
}

impl Flavor {
    /// No `signed` templates.
    pub const PLAIN: Flavor = Flavor { signed: false };
    /// Some `signed` templates.
    pub const SIGNED: Flavor = Flavor { signed: true };
}

/// `plan` made to run on [`functions`]: each template calls the test
/// function for its shape, and its own-ports role is named [`PREV`]; each
/// instance's `ports` parameter lists its ports.
///
/// A template that reads its own output calls `running`. With
/// `flavor.signed`, some call `signed` instead, which tells `-0.0` from
/// `0.0`. Storage does not, and keeps the stored zero when a write equals
/// it, so the output of such a function depends on history and the function
/// law cannot hold for it; that runs are invisible still does.
pub fn prepare_with(mut plan: Plan, flavor: Flavor) -> Plan {
    let signed = flavor.signed;
    for template in plan.templates.values_mut() {
        if let Some(own) = template.roles.remove("own") {
            template.roles.insert(PREV.into(), own);
        }
        let own = template
            .roles
            .values()
            .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
        template.function.module = MODULE.into();
        template.function.name = if own {
            if signed && template.function.digest.ends_with('1') {
                "signed"
            } else {
                "running"
            }
        } else {
            "summary"
        }
        .into();
    }
    let ports: BTreeMap<String, Vec<String>> = plan
        .templates
        .iter()
        .map(|(id, t)| (id.clone(), t.ports.iter().cloned().collect()))
        .collect();
    for (id, instance) in &mut plan.instances {
        instance
            .parameters
            .insert("ports".into(), Json::from(ports[&id.template].clone()));
    }
    plan
}

/// [`prepare_with`], with only plain templates.
pub fn prepare(plan: Plan) -> Plan {
    prepare_with(plan, Flavor::PLAIN)
}

/// Random plans for [`functions`].
pub fn prepared_plans() -> impl Strategy<Value = Plan> {
    plans().prop_map(prepare)
}

/// [`prepared_plans`] whose instances may have activity bounds.
pub fn bounded_prepared_plans() -> impl Strategy<Value = Plan> {
    bounded_plans().prop_map(prepare)
}

/// `plan` with `edits`, prepared again: a valid plan for [`functions`].
pub fn edit(plan: &Plan, edits: &[Edit]) -> Plan {
    edit_with(plan, edits, Flavor::PLAIN)
}

/// [`edit`], with templates of `flavor`.
pub fn edit_with(plan: &Plan, edits: &[Edit], flavor: Flavor) -> Plan {
    prepare_with(fit(apply(plan, edits)), flavor)
}

/// The parameters that make the test functions fail.
pub const FAILURES: [&str; 6] = [
    "raise_in",
    "raise_at",
    "raise_over",
    "raise_value",
    "crash",
    "exit",
];

/// `plan` without any of [`FAILURES`] on `instances`.
pub fn lift(plan: Plan, instances: &BTreeSet<InstanceId>) -> Plan {
    FAILURES.iter().fold(plan, |plan, name| {
        with_parameter(plan, instances, name, None)
    })
}

/// `built` without the work it took, which how runs are divided changes:
/// runs and rows.
pub fn without_work(mut built: Evaluated) -> Evaluated {
    for r in built.report.instances.values_mut() {
        r.runs = 0;
        r.input_rows = 0;
        r.output_rows = 0;
    }
    built
}

/// Sets parameter `name` of the instances in `instances` to `value`, or
/// removes it with `None`, in every other instance.
pub fn with_parameter(
    mut plan: Plan,
    instances: &BTreeSet<InstanceId>,
    name: &str,
    value: Option<Json>,
) -> Plan {
    for (id, instance) in &mut plan.instances {
        if !instances.contains(id) {
            continue;
        }
        match &value {
            Some(v) => instance.parameters.insert(name.into(), v.clone()),
            None => instance.parameters.remove(name),
        };
    }
    plan
}

/// One write to the source streams.
#[derive(Clone, Debug)]
pub enum Write {
    /// A put at a time of source stream `n`.
    Put(usize, Time, Value),
    /// Deletes `[t, t + len)` of source stream `n`.
    Delete(usize, Time, i64),
}

fn value() -> impl Strategy<Value = Value> {
    prop_oneof![
        8 => (-40i32..40).prop_map(|k| Value::Number(f64::from(k) / 4.0)),
        1 => prop_oneof![Just(Value::Number(0.0)), Just(Value::Number(-0.0))],
        1 => "[xy]{1,2}".prop_map(Value::Text),
    ]
}

/// Random writes: mostly puts, some deletes of a key or a range, and some
/// toggles, puts of 1 or 2 at one of eight times, which often put a value
/// back as it was (A, B, A). An undone change leaves nothing changed
/// between its ends, though windows computed in between read B.
pub fn writes(max: usize) -> impl Strategy<Value = Vec<Write>> {
    let write = prop_oneof![
        6 => (0..SOURCES, -HORIZON..2 * HORIZON, value()).prop_map(|(n, t, v)| Write::Put(n, t, v)),
        2 => (0..SOURCES, 0i64..8, 1i32..=2)
            .prop_map(|(n, k, x)| Write::Put(n, k * HORIZON / 8, Value::Number(f64::from(x)))),
        1 => (0..SOURCES, -HORIZON..2 * HORIZON, prop_oneof![Just(1i64), 1i64..30])
            .prop_map(|(n, t, l)| Write::Delete(n, t, l)),
    ];
    prop::collection::vec(write, 0..max)
}

/// The ops of `writes`, on the source streams.
pub fn ops(store: &dyn Store, writes: &[Write]) -> Vec<Op> {
    let names: Vec<String> = (0..SOURCES).map(source).collect();
    let known = store.streams().expect("streams");
    let ids: Vec<Option<StreamId>> = names.iter().map(|n| known.id(n)).collect();
    writes
        .iter()
        .map(|w| match w {
            Write::Put(n, time, value) => Op::Put {
                stream: ids[*n].expect("a source stream"),
                time: *time,
                value: value.clone(),
            },
            Write::Delete(n, t, len) => Op::Delete {
                stream: ids[*n].expect("a source stream"),
                interval: Interval::new(*t, t + len),
            },
        })
        .collect()
}

/// Changes on top of the published epoch from `writes`.
pub fn changes(store: &dyn Store, writes: &[Write]) -> Changes {
    let mut changes = Changes::new(store.published().expect("published"));
    view::apply(store, &mut changes, &ops(store, writes)).expect("source changes");
    changes
}

/// Publishes the source streams of [`plans`], `s0` to `s4`, with no
/// readings, as epoch 1 of an empty store.
pub fn sources(store: &dyn Store) {
    let streams: Vec<StreamInfo> = (0..SOURCES)
        .map(|n| StreamInfo {
            id: StreamId(n as u32),
            name: source(n),
            kind: StreamKind::Source,
        })
        .collect();
    apply_and_publish(store, &streams, &[]).expect("the source streams");
}

/// Every reading of stream `name` as of `epoch`; none for a stream the
/// store lacks.
pub fn stored(store: &dyn Store, epoch: Epoch, name: &str) -> Series {
    let Some(id) = store.streams().expect("streams").at(epoch).id(name) else {
        return Series::new();
    };
    store
        .range(epoch, &[(id, Interval::ALL)], None)
        .expect("a range read")
        .into_iter()
        .map(|r| (r.time, r.value))
        .collect()
}

/// Instance `id` of `plan` computed from nothing, with `input` giving each
/// bound stream's readings. Its output by stream name, or the first
/// failure. With `until`, a failure on windows the function names is not
/// an error: the output is that of the windows before the first of them,
/// with that window. Only the windows anchored before `before` are
/// evaluated.
pub fn evaluate_until(
    executor: &dyn Executor,
    plan: &Plan,
    id: &InstanceId,
    input: &dyn Fn(&str) -> Series,
    until: bool,
    before: Time,
) -> Result<(BTreeMap<String, Series>, Option<Time>), String> {
    let instance = &plan.instances[id];
    let mut out: BTreeMap<String, Series> = instance
        .outputs
        .values()
        .map(|s| (s.clone(), Series::new()))
        .collect();
    let context = Context::new(plan, &id.template).map_err(|e| e.to_string())?;
    let template = context.template();
    let window = template.window;
    let mut rows = Vec::new();
    let mut anchors: BTreeSet<Time> = BTreeSet::new();
    for b in plan.bindings_of(id) {
        let spec = &template.roles[&b.role];
        let readings: Series = input(&b.stream)
            .into_iter()
            .filter(|(t, _)| b.span.contains(*t))
            .collect();
        if spec.driving && !readings.is_empty() {
            match window.anchors() {
                Anchors::Instant => anchors.extend(readings.keys().copied()),
                Anchors::Grid { .. } => {
                    let first = *readings.keys().next().expect("a reading");
                    let last = *readings.keys().next_back().expect("a reading");
                    let readers = window.readers(&spec.role(), Interval::new(first, last + 1));
                    anchors.extend(window.anchors_in(readers).expect("a grid").iter());
                }
            }
        }
        for (time, value) in readings {
            rows.push(InputRow {
                instance: id.key.clone(),
                role: b.role.clone(),
                stream: b.stream.clone(),
                time,
                value: match value {
                    Value::Number(x) => escapement::exec::Value::Number(x),
                    Value::Text(t) => escapement::exec::Value::Text(t),
                },
            });
        }
    }
    // Windows exist only at anchors in the active interval: before it, an
    // instance that reads its own output has no earlier state.
    let windows: Vec<WindowRef> = anchors
        .into_iter()
        .filter(|t| *t < before && instance.active.contains(*t))
        .map(|t| WindowRef::new(&id.key, t))
        .collect();
    let (windows, rows) = context
        .existing(&windows, rows)
        .map_err(|e| e.to_string())?;
    if windows.is_empty() {
        return Ok((out, None));
    }
    let result = escapement::exec::run(executor, &Run::new(&context, windows.clone(), &rows, &[]))
        .map_err(|e| e.to_string())?;
    let mut failed_at = None;
    let result = match &result.instances[&id.key] {
        Outcome::Done { .. } => result,
        Outcome::Failed {
            failure,
            windows: named,
        } if until
            && matches!(failure.kind, FailureKind::Raised | FailureKind::Invalid)
            && !named.is_empty() =>
        {
            let first = *named.iter().min().expect("a failed window");
            failed_at = Some(first);
            let before: Vec<WindowRef> = windows.into_iter().filter(|w| w.anchor < first).collect();
            let (before, rows) = context.existing(&before, rows).map_err(|e| e.to_string())?;
            if before.is_empty() {
                return Ok((out, failed_at));
            }
            let again = escapement::exec::run(executor, &Run::new(&context, before, &rows, &[]))
                .map_err(|e| e.to_string())?;
            if let Outcome::Failed { failure, .. } = &again.instances[&id.key] {
                return Err(format!("{id}: {failure:?}"));
            }
            again
        }
        Outcome::Failed { failure, .. } => return Err(format!("{id}: {failure:?}")),
    };
    for row in result.rows() {
        let stream = &instance.outputs[&row.port];
        out.get_mut(stream)
            .expect("an output")
            .insert(row.time, row.value.clone());
    }
    Ok((out, failed_at))
}

/// Instance `id` of `plan` computed from `input`; a function's failure is
/// an error.
pub fn evaluate(
    executor: &dyn Executor,
    plan: &Plan,
    id: &InstanceId,
    input: &dyn Fn(&str) -> Series,
) -> Result<BTreeMap<String, Series>, String> {
    evaluate_until(executor, plan, id, input, false, Time::MAX).map(|(out, _)| out)
}

/// Every derived stream of `plan` computed from nothing, from the source
/// readings as of `epoch`, in DAG order.
pub fn recompute(
    store: &dyn Store,
    executor: &dyn Executor,
    plan: &Plan,
    epoch: Epoch,
) -> Result<BTreeMap<String, Series>, String> {
    let dag = plan.validate().map_err(|e| e.to_string())?;
    let mut derived: BTreeMap<String, Series> = BTreeMap::new();
    for id in dag.order() {
        let input = |stream: &str| match dag.owner(stream) {
            Some(_) => derived.get(stream).cloned().unwrap_or_default(),
            None => stored(store, epoch, stream),
        };
        let out = evaluate(executor, plan, id, &input)?;
        derived.extend(out);
    }
    Ok(derived)
}

/// Instance `id` of `plan` computed from the cursor's view of its inputs:
/// source streams as stored at the cursor `sources`, and derived streams
/// as stored at `derived`, an epoch from the one that committed the cursor
/// up to the next pass. That is what an instance with no record holds at
/// `derived`.
pub fn recompute_at(
    store: &dyn Store,
    executor: &dyn Executor,
    plan: &Plan,
    id: &InstanceId,
    sources: Epoch,
    derived: Epoch,
) -> Result<BTreeMap<String, Series>, String> {
    recompute_until(store, executor, plan, id, sources, derived, Time::MAX).and_then(
        |(out, failed)| match failed {
            None => Ok(out),
            Some(t) => Err(format!("{id} fails at {t}")),
        },
    )
}

/// [`recompute_at`] over the windows anchored before `before`, up to the
/// first that fails on its own: the output of the windows before it, and
/// that window.
pub fn recompute_until(
    store: &dyn Store,
    executor: &dyn Executor,
    plan: &Plan,
    id: &InstanceId,
    sources: Epoch,
    derived: Epoch,
    before: Time,
) -> Result<(BTreeMap<String, Series>, Option<Time>), String> {
    if !plan.instances.contains_key(id) {
        return Ok((BTreeMap::new(), None));
    }
    let outputs: BTreeSet<&str> = plan.outputs().map(|(s, _, _)| s).collect();
    let input = |stream: &str| match outputs.contains(stream) {
        true => stored(store, derived, stream),
        false => stored(store, sources, stream),
    };
    evaluate_until(executor, plan, id, &input, true, before)
}

/// Instance `id` of `plan` computed from its inputs as stored at `epoch`.
pub fn recompute_instance(
    store: &dyn Store,
    executor: &dyn Executor,
    plan: &Plan,
    id: &InstanceId,
    epoch: Epoch,
) -> Result<BTreeMap<String, Series>, String> {
    if !plan.instances.contains_key(id) {
        return Ok(BTreeMap::new());
    }
    evaluate(executor, plan, id, &|stream| stored(store, epoch, stream))
}

/// One epoch of a history. Each but `Write` activates a plan; every one
/// has writes in the same epoch.
#[derive(Clone, Debug)]
pub enum Step {
    /// Source writes.
    Write(Vec<Write>),
    /// Edits of the plan.
    Activate(Vec<Edit>, Vec<Write>),
    /// Instance `n` raises at its anchors in `[from, to)`.
    Raise(usize, Time, Time, Vec<Write>),
    /// Instance `n` raises at windows that read more than `k` rows, for `k`
    /// below 4, and otherwise on about one derived number in `k - 1`.
    Overload(usize, u64, Vec<Write>),
    /// Instance `n` crashes every run it is in.
    Crash(usize, Vec<Write>),
    /// Instance `n` neither raises nor crashes.
    Lift(usize, Vec<Write>),
    /// Instances `n` are retried on request; no plan is activated.
    Retry(Vec<usize>, Vec<Write>),
}

/// Random histories of up to `epochs` epochs with no failures, about one
/// in four an activation.
pub fn steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    steps_of(epochs, edits().boxed())
}

/// [`steps`] whose activations may change instances' activity bounds.
pub fn bounded_steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    steps_of(epochs, bounded_edits().boxed())
}

fn steps_of(epochs: usize, edits: BoxedStrategy<Vec<Edit>>) -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        3 => writes(8).prop_map(Step::Write),
        1 => (edits, writes(4)).prop_map(|(e, w)| Step::Activate(e, w)),
    ];
    prop::collection::vec(step, 1..=epochs)
}

/// Random histories of up to `epochs` epochs with failures that start and
/// are lifted, and retries on request.
pub fn failing_steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    failing_steps_of(epochs, edits().boxed())
}

/// [`failing_steps`] whose activations may change activity bounds.
pub fn bounded_failing_steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    failing_steps_of(epochs, bounded_edits().boxed())
}

fn failing_steps_of(
    epochs: usize,
    edits: BoxedStrategy<Vec<Edit>>,
) -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        4 => writes(8).prop_map(Step::Write),
        1 => (edits, writes(4)).prop_map(|(e, w)| Step::Activate(e, w)),
        2 => (any::<usize>(), -HORIZON..2 * HORIZON, 1i64..60, writes(4))
            .prop_map(|(n, from, len, w)| Step::Raise(n, from, from + len, w)),
        1 => (any::<usize>(), 1u64..8, writes(4)).prop_map(|(n, k, w)| Step::Overload(n, k, w)),
        1 => (any::<usize>(), writes(4)).prop_map(|(n, w)| Step::Crash(n, w)),
        2 => (any::<usize>(), writes(4)).prop_map(|(n, w)| Step::Lift(n, w)),
        1 => (prop::collection::vec(any::<usize>(), 1..3), writes(4))
            .prop_map(|(n, w)| Step::Retry(n, w)),
    ];
    prop::collection::vec(step, 1..=epochs)
}

fn nth(plan: &Plan, n: usize) -> BTreeSet<InstanceId> {
    plan.instances
        .keys()
        .nth(n % plan.instances.len().max(1))
        .cloned()
        .into_iter()
        .collect()
}

/// The plan after `step`, if it activates one, and the instances it asks
/// to retry.
pub fn after(plan: &Plan, step: &Step, flavor: Flavor) -> (Option<Plan>, BTreeSet<InstanceId>) {
    let one = |n| nth(plan, n);
    match step {
        Step::Write(_) => (None, BTreeSet::new()),
        Step::Activate(edits, _) => (Some(edit_with(plan, edits, flavor)), BTreeSet::new()),
        Step::Raise(n, from, to, _) => {
            let range = Json::from(vec![*from, *to]);
            let plan = with_parameter(plan.clone(), &one(*n), "raise_in", Some(range));
            (Some(plan), BTreeSet::new())
        }
        Step::Overload(n, k, _) => {
            let ids = one(*n);
            let (name, k) = match k {
                0..4 => ("raise_over", *k),
                _ => ("raise_value", k - 1),
            };
            let plan = with_parameter(plan.clone(), &ids, name, Some(Json::from(k)));
            (Some(plan), BTreeSet::new())
        }
        Step::Crash(n, _) => {
            let plan = with_parameter(plan.clone(), &one(*n), "crash", Some(Json::from(true)));
            (Some(plan), BTreeSet::new())
        }
        Step::Lift(n, _) => (Some(lift(plan.clone(), &one(*n))), BTreeSet::new()),
        Step::Retry(ns, _) => (None, ns.iter().flat_map(|n| one(*n)).collect()),
    }
}

/// The writes of `step`.
pub fn step_writes(step: &Step) -> &[Write] {
    match step {
        Step::Write(w)
        | Step::Activate(_, w)
        | Step::Raise(.., w)
        | Step::Overload(.., w)
        | Step::Crash(_, w)
        | Step::Lift(_, w)
        | Step::Retry(_, w) => w,
    }
}

/// A put on every source stream at `time`: an epoch that dirties most
/// instances at once.
pub fn every_source(time: Time) -> Vec<Write> {
    (0..SOURCES)
        .map(|n| Write::Put(n, time, Value::Number(n as f64)))
        .collect()
}

/// Publishes `e` as a source epoch, then runs and commits the live pass
/// over it and build passes until nothing builds, as the engine's driver
/// and evaluator do with nothing else arriving. The last pass's epoch, and
/// what the passes did: each instance's report from the last pass that
/// visited it, the record changes of them all, the live pass's changes.
pub fn epoch(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    e: escapement::repair::Epoch,
) -> Result<(Evaluated, Epoch), escapement::repair::Error> {
    escapement::repair::publish_sources(store, &e)?;
    let mut memory = Memory::default();
    let pass = Pass::next(store)?.expect("a source epoch after the cursor");
    let mut evaluated = live_with(store, executor, settings, &pass, &mut memory)?;
    let mut n = escapement::repair::commit(store, &mut evaluated)?;
    memory.committed(&evaluated.records, &evaluated.forced, n);
    for (_, built) in builds(store, executor, settings, &mut memory)? {
        evaluated.report.instances.extend(built.report.instances);
        evaluated.records.extend(built.records);
        evaluated.changed.extend(built.changed);
        n = store.published()?;
    }
    Ok((evaluated, n))
}

/// Runs and commits build passes on `store` until none finds a root, each
/// with what it did and its epoch.
pub fn builds(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    memory: &mut Memory,
) -> Result<Vec<(Epoch, Evaluated)>, escapement::repair::Error> {
    let mut done = Vec::new();
    while memory.may_build() {
        let pass = Pass::build(store)?;
        let Some(mut built) = build_with(store, executor, settings, &pass, memory)? else {
            break;
        };
        let n = escapement::repair::commit(store, &mut built)?;
        memory.committed(&built.records, &built.forced, n);
        if built.records.is_empty() && built.forced.is_empty() {
            memory.stuck();
        }
        done.push((n, built));
        assert!(done.len() < 10_000, "build passes that never end");
    }
    Ok(done)
}

/// The cursor `G` as of `epoch`.
pub fn cursor(store: &dyn Store, epoch: Epoch) -> Epoch {
    match epoch {
        0 => 0,
        _ => store.epochs(epoch - 1, 1).expect("epochs")[0].evaluated,
    }
}

/// The epoch that committed cursor `g`: the first whose cursor it is, or
/// `g` itself for a cursor no pass committed.
pub fn committed(store: &dyn Store, g: Epoch) -> Epoch {
    store
        .epochs(g, usize::MAX)
        .expect("epochs")
        .iter()
        .find(|r| r.evaluated == g)
        .map_or(g, |r| r.epoch)
}

/// A history being run, one step at a time, so that a test can reopen the
/// store between any two epochs.
pub struct History<'a> {
    executor: &'a dyn Executor,
    settings: &'a Settings,
    flavor: Flavor,
    plan: Plan,
}

impl<'a> History<'a> {
    /// Starts a history on an empty `store`: the source streams in epoch
    /// 1, and `plan` activated in epoch 2, which is returned.
    pub fn start(
        store: &dyn Store,
        executor: &'a dyn Executor,
        settings: &'a Settings,
        plan: Plan,
        flavor: Flavor,
    ) -> Result<(Self, Evaluated, Epoch), escapement::repair::Error> {
        sources(store);
        let first = escapement::repair::Epoch::new(changes(store, &[])).activating(&plan);
        let (built, n) = epoch(store, executor, settings, first)?;
        let history = Self {
            executor,
            settings,
            flavor,
            plan,
        };
        Ok((history, built, n))
    }

    /// The plan active after the last step.
    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Builds and publishes the epoch of `step` on `store`.
    pub fn step(
        &mut self,
        store: &dyn Store,
        step: &Step,
    ) -> Result<(Evaluated, Epoch), escapement::repair::Error> {
        let (executor, settings) = (self.executor, self.settings);
        let (next, retry) = after(&self.plan, step, self.flavor);
        let mut e =
            escapement::repair::Epoch::new(changes(store, step_writes(step))).retrying(retry);
        if let Some(next) = &next {
            e = e.activating(next);
        }
        let done = epoch(store, executor, settings, e)?;
        if let Some(next) = next {
            self.plan = next;
        }
        Ok(done)
    }
}

/// Runs `steps` on an empty `store`, as [`History`] does. After each epoch
/// from 2, `check` gets the plan, the epoch and what was built.
pub fn run_history<E: From<escapement::repair::Error>>(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    plan: Plan,
    steps: &[Step],
    flavor: Flavor,
    mut check: impl FnMut(&Plan, Epoch, &Evaluated) -> Result<(), E>,
) -> Result<(), E> {
    let (mut history, built, n) =
        History::start(store, executor, settings, plan, flavor).map_err(E::from)?;
    check(history.plan(), n, &built)?;
    for step in steps {
        let (built, n) = history.step(store, step).map_err(E::from)?;
        check(history.plan(), n, &built)?;
    }
    Ok(())
}

/// The output streams of `id` in `plan`, as stored at `epoch`.
pub fn output_of(
    store: &dyn Store,
    plan: &Plan,
    id: &InstanceId,
    epoch: Epoch,
) -> BTreeMap<String, Series> {
    plan.instances
        .get(id)
        .into_iter()
        .flat_map(|i| i.outputs.values())
        .map(|s| (s.clone(), stored(store, epoch, s)))
        .collect()
}

/// The cap of `id` under `plan` from `records` (section 1 of the design,
/// holds), worked out here from the definition rather than the engine's:
/// the first anchor in `id`'s active interval whose window reads, through
/// a binding's span, an output of an input with a record from that input's
/// frontier on.
pub fn cap(
    plan: &Plan,
    dag: &escapement::plan::Dag,
    records: &escapement::series::Records,
    id: &InstanceId,
) -> Time {
    let template = &plan.templates[&id.template];
    let mut cap = Time::MAX;
    for b in plan.bindings_of(id) {
        let Some((input, _)) = dag.owner(&b.stream) else {
            continue;
        };
        let Some(r) = records.get(input) else {
            continue;
        };
        let stale = Interval::new(r.frontier, Time::MAX).intersect(&b.span);
        let readers = template
            .window
            .readers(&template.roles[&b.role].role(), stale)
            .intersect(&plan.instances[id].active);
        if !stale.is_empty() && !readers.is_empty() {
            cap = cap.min(readers.start);
        }
    }
    cap
}

/// The maintenance law at `epoch`, which has the cursor `G`, and the
/// frontier law, under the plan at `G`:
///
/// - an instance with no record holds [`recompute_at`] the cursor: sources
///   at `G`, derived streams as stored at `epoch`;
/// - an instance with a record holds that at every time before the body of
///   its frontier (the built side); from there on (the stale side), when
///   its definition is the current one, each reading or its absence is the
///   recomputation's at some cursor from its `reflects` to `G`, with
///   derived streams as some epoch of that cursor stored them;
/// - a record names the definition of the plan at its `reflects`, or none;
/// - every frontier is at most its cap ([`cap`]); one with no record is at
///   the end of time.
pub fn check_maintenance(
    store: &dyn Store,
    executor: &dyn Executor,
    epoch: Epoch,
) -> Result<(), String> {
    let g = cursor(store, epoch);
    let plan = store.plan(g).map_err(|e| e.to_string())?;
    let dag = plan.validate().map_err(|e| e.to_string())?;
    let records = store.maintenance(epoch).map_err(|e| e.to_string())?;
    // Every epoch up to `epoch`, with its cursor: a stale window was
    // computed at one of them, by a live pass or a build pass, reading
    // derived streams as that epoch's passes left them.
    let cursors: Vec<(Epoch, Epoch)> = {
        let mut seen: BTreeSet<(Epoch, Epoch)> = BTreeSet::new();
        for r in store.epochs(0, usize::MAX).map_err(|e| e.to_string())? {
            if r.epoch <= epoch && r.epoch > 0 {
                seen.insert((r.evaluated, r.epoch));
            }
        }
        seen.into_iter().collect()
    };
    for id in plan.instances.keys() {
        let record = records.get(id);
        let cut = match record {
            None => Time::MAX,
            Some(r) => {
                let then = store.plan(r.reflects).map_err(|e| e.to_string())?;
                let definition = then.digest(id).unwrap_or_default();
                // `""` names no definition: the stale side mixes two.
                if definition != r.definition && !r.definition.is_empty() {
                    return Err(format!(
                        "{id}: the record names definition {:?}, and the plan at {} has {definition:?}",
                        r.definition, r.reflects
                    ));
                }
                match r.frontier {
                    Time::MIN => Time::MIN,
                    f => plan.templates[&id.template].window.body(f).start,
                }
            }
        };
        let built =
            |s: &Series| -> Series { s.range(..cut).map(|(t, v)| (*t, v.clone())).collect() };
        let outputs: Vec<String> = plan.instances[id].outputs.values().cloned().collect();
        if cut > Time::MIN {
            let frontier = record.map_or(Time::MAX, |r| r.frontier);
            let (expected, failed) =
                recompute_until(store, executor, &plan, id, g, epoch, frontier)
                    .map_err(|e| format!("at epoch {epoch}, cursor {g}, record {record:?}: {e}"))?;
            if let Some(t) = failed.filter(|t| *t < cut) {
                return Err(format!(
                    "{id} at epoch {epoch}: its function fails at {t}, before {cut}, where it is built"
                ));
            }
            for (stream, series) in &expected {
                let got = stored(store, epoch, stream);
                if built(&got) != built(series) {
                    return Err(format!(
                        "{id} at epoch {epoch}, cursor {g}, built before {cut}: {stream} is {got:?}, and should be {series:?}"
                    ));
                }
            }
        }
        let Some(r) = record else {
            // Checked whole above.
            continue;
        };
        if Some(r.definition.as_str()) == plan.digest(id).as_deref() && cut < Time::MAX {
            // Each cursor's output, and the first window it fails at, after
            // which it says nothing. Each under the plan at that cursor: a
            // rebound instance's stale side keeps what its old bindings
            // gave until a build reaches the rebound spans, which are dirty
            // since `reflects`.
            let mut candidates = Vec::new();
            for &(c, at) in cursors.iter().filter(|(c, _)| *c >= r.reflects && *c <= g) {
                let then = store.plan(c).map_err(|e| e.to_string())?;
                if then.digest(id).as_deref() != Some(r.definition.as_str()) {
                    continue;
                }
                let all = recompute_until(store, executor, &then, id, c, at, Time::MAX);
                if let Ok((out, failed)) = all {
                    candidates.push((out, failed.unwrap_or(Time::MAX)));
                }
            }
            for stream in &outputs {
                let got = stored(store, epoch, stream);
                let times: BTreeSet<Time> = got
                    .range(cut..)
                    .map(|(t, _)| *t)
                    .chain(
                        candidates
                            .iter()
                            .flat_map(|(c, _)| c[stream].range(cut..).map(|(t, _)| *t)),
                    )
                    .collect();
                for t in times {
                    let says = |(c, failed): &(BTreeMap<String, Series>, Time)| {
                        t >= *failed || c[stream].get(&t) == got.get(&t)
                    };
                    if !candidates.iter().any(says) {
                        return Err(format!(
                            "{id} at epoch {epoch}: {stream} at {t} is {:?}, which no cursor from {} to {g} gives",
                            got.get(&t),
                            r.reflects
                        ));
                    }
                }
            }
        }
    }
    for id in plan.instances.keys() {
        let cap = cap(&plan, &dag, &records, id);
        let frontier = records.get(id).map_or(Time::MAX, |r| r.frontier);
        if frontier > cap {
            return Err(format!(
                "{id} at epoch {epoch}: its frontier {frontier} is past its cap {cap}"
            ));
        }
    }
    Ok(())
}
