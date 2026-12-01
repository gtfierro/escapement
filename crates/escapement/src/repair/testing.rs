//! The full-recomputation oracle, test functions, and random plans and
//! histories, for this crate's tests and the engine's.
//!
//! The oracle shares `exec`'s window semantics, which step 4 tested, and
//! nothing of this crate: every instance is computed from nothing, every
//! window that exists in one run, with no dirty rule, no stored
//! intermediate results and no cutoff.

use crate::exec::reference::{PerWindow, Ports, Raise, Reference, RunPorts, Vectorized};
use crate::exec::testing::{MODULE, PREV, running, signed, summary};
use crate::exec::{
    Context, Executor, Failure, FailureKind, InputRow, Outcome, Run, Time, WindowCall, WindowRef,
};
use crate::geometry::{Anchors, Interval};
use crate::plan::testing::{Edit, SOURCES, apply, edits, fit, plans, source};
use crate::plan::{Freshness, InstanceId, Json, Mode, Plan, Reads};
use crate::repair::Settings;
use crate::series::batch::readings_rows;
use crate::series::view::{self, apply_and_publish};
use crate::series::{Changes, Epoch, Op, Store, StreamId, StreamInfo, StreamKind, Value};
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
fn fragile(row: &crate::exec::Reading, m: i64) -> bool {
    let derived = !(0..SOURCES).any(|n| source(n) == row.stream);
    let n = row.value.number().map(|x| (x * 8.0).round() as i64);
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
/// parameter: `summary`, `summary_vectorized`, `running` and `signed`.
/// Each raises at the anchors of a `raise_at` parameter and crashes on a
/// `crash` parameter that is true.
pub fn functions() -> Reference {
    let vectorized: Vectorized = Arc::new(|calls| {
        let mut out = RunPorts::new();
        for call in calls {
            if let Some(raise) = raises(call) {
                return Err(match raise {
                    Raise::Raised(m) => Raise::Raised(m),
                    run => run,
                });
            }
            for (port, rows) in summary(call, &ports_of(call)) {
                out.entry(port).or_default().extend(
                    rows.into_iter()
                        .map(|(t, v)| (call.instance.to_owned(), t, v)),
                );
            }
        }
        Ok(out)
    });
    Reference::new()
        .per_window(MODULE, "summary", failing(summary))
        .per_window(MODULE, "running", failing(running))
        .per_window(MODULE, "signed", failing(signed))
        .vectorized(MODULE, "summary_vectorized", vectorized)
}

/// What kinds of template [`prepare_with`] makes, besides the plain ones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flavor {
    /// Some templates that read their own output call `signed`.
    pub signed: bool,
    /// About a third of the templates are asynchronous.
    pub asynchronous: bool,
}

impl Flavor {
    /// Only synchronous templates, none `signed`.
    pub const PLAIN: Flavor = Flavor {
        signed: false,
        asynchronous: false,
    };
    /// Some asynchronous templates.
    pub const ASYNCHRONOUS: Flavor = Flavor {
        signed: false,
        asynchronous: true,
    };
    /// Some `signed` templates and some asynchronous ones.
    pub const MIXED: Flavor = Flavor {
        signed: true,
        asynchronous: true,
    };
}

/// Whether a template with function digest `digest` is asynchronous in an
/// asynchronous flavor, `read` when another template reads it: about half
/// of those, so that most have synchronous readers, and a few others. A
/// redefinition can change it.
fn asynchronous(digest: &str, read: bool) -> bool {
    let hash = digest.bytes().map(u32::from).sum::<u32>();
    if read { hash % 2 == 0 } else { hash % 5 == 0 }
}

/// The templates whose output an instance of another template reads.
fn read_templates(plan: &Plan) -> BTreeSet<String> {
    let owner: BTreeMap<&str, &str> = plan
        .instances
        .iter()
        .flat_map(|(id, i)| {
            i.outputs
                .values()
                .map(move |s| (s.as_str(), id.template.as_str()))
        })
        .collect();
    plan.bindings
        .iter()
        .filter_map(|b| {
            let t = owner.get(b.stream.as_str())?;
            (*t != b.instance.template).then(|| (*t).to_owned())
        })
        .collect()
}

/// `plan` made to run on [`functions`]: each template calls the test
/// function for its shape, and its own-ports role is named [`PREV`]; each
/// instance's `ports` parameter lists its ports. Templates are synchronous
/// unless `flavor` makes some asynchronous.
///
/// A template that reads its own output calls `running`. With
/// `flavor.signed`, some call `signed` instead, which tells `-0.0` from
/// `0.0`. Storage does not, and keeps the stored zero when a write equals
/// it, so the output of such a function depends on history and the function
/// law cannot hold for it; that runs are invisible still does.
pub fn prepare_with(mut plan: Plan, flavor: Flavor) -> Plan {
    let signed = flavor.signed;
    let read = read_templates(&plan);
    for (name, template) in &mut plan.templates {
        if let Some(own) = template.roles.remove("own") {
            template.roles.insert(PREV.into(), own);
        }
        let own = template
            .roles
            .values()
            .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
        template.function.module = MODULE.into();
        template.function.name = match (own, template.function.mode) {
            (true, _) if signed && template.function.digest.ends_with('1') => "signed",
            (true, _) => "running",
            (false, Mode::Vectorized) => "summary_vectorized",
            (false, Mode::PerWindow) => "summary",
        }
        .into();
        let asynchronous = asynchronous(&template.function.digest, read.contains(name));
        template.freshness = if flavor.asynchronous && asynchronous {
            Freshness::Asynchronous
        } else {
            Freshness::Synchronous
        };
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
pub fn without_work(mut built: crate::repair::Built) -> crate::repair::Built {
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

/// Random writes: mostly puts, some deletes of a key or a range.
pub fn writes(max: usize) -> impl Strategy<Value = Vec<Write>> {
    let write = prop_oneof![
        8 => (0..SOURCES, -HORIZON..2 * HORIZON, value()).prop_map(|(n, t, v)| Write::Put(n, t, v)),
        1 => (0..SOURCES, -HORIZON..2 * HORIZON, prop_oneof![Just(1i64), 1i64..30])
            .prop_map(|(n, t, l)| Write::Delete(n, t, l)),
    ];
    prop::collection::vec(write, 0..max)
}

/// The ops of `writes`, on the source streams.
pub fn ops(store: &dyn Store, writes: &[Write]) -> Vec<Op> {
    let names: Vec<String> = (0..SOURCES).map(source).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let ids = store.stream_ids(&refs).expect("stream ids");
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
    let Some(id) = store.stream_ids(&[name]).expect("stream ids")[0] else {
        return Series::new();
    };
    let batch = store
        .range(epoch, &[(id, Interval::ALL)])
        .expect("a range read");
    readings_rows(&batch)
        .expect("readings")
        .into_iter()
        .map(|r| (r.time, r.value))
        .collect()
}

/// Instance `id` of `plan` computed from nothing, with `input` giving each
/// bound stream's readings. Its output by stream name, or the first
/// failure.
pub fn evaluate(
    executor: &dyn Executor,
    plan: &Plan,
    id: &InstanceId,
    input: &dyn Fn(&str) -> Series,
) -> Result<BTreeMap<String, Series>, String> {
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
                    Value::Number(x) => crate::exec::Value::Number(x),
                    Value::Text(t) => crate::exec::Value::Text(t),
                },
            });
        }
    }
    let windows: Vec<WindowRef> = anchors
        .into_iter()
        .map(|t| WindowRef::new(&id.key, t))
        .collect();
    let (windows, rows) = context
        .existing(&windows, rows)
        .map_err(|e| e.to_string())?;
    if windows.is_empty() {
        return Ok(out);
    }
    let result = crate::exec::run(executor, &Run::new(&context, windows, &rows, &[]))
        .map_err(|e| e.to_string())?;
    match &result.instances[&id.key] {
        Outcome::Done { .. } => {}
        Outcome::Failed { failure, .. } => return Err(format!("{id}: {failure:?}")),
    }
    for row in result.rows() {
        let stream = &instance.outputs[&row.port];
        let value = match row.value {
            crate::exec::Value::Number(x) => Value::Number(x),
            crate::exec::Value::Text(t) => Value::Text(t),
        };
        out.get_mut(stream)
            .expect("an output")
            .insert(row.time, value);
    }
    Ok(out)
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

/// Instance `id` of `plan` computed from its inputs as stored at `epoch`:
/// what a record with that `reflects` claims its output is.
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
    /// below 4, and otherwise on about one derived number in `k - 1`: the
    /// `n`th synchronous instance that reads an asynchronous one, if there
    /// is one, so that refreshes are rejected.
    Overload(usize, u64, Vec<Write>),
    /// Instance `n` crashes every run it is in.
    Crash(usize, Vec<Write>),
    /// Instance `n` neither raises nor crashes.
    Lift(usize, Vec<Write>),
    /// Instances `n` are retried on request; no plan is activated.
    Retry(Vec<usize>, Vec<Write>),
    /// Asynchronous instance `n` is refreshed, pinned `lag` epochs back
    /// but not before the epoch it reflects, and an epoch of its own
    /// applies what the refresh asks for.
    Refresh(usize, u64),
}

/// Random histories of up to `epochs` epochs with no failures, about one
/// in four an activation.
pub fn steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        3 => writes(8).prop_map(Step::Write),
        1 => (edits(), writes(4)).prop_map(|(e, w)| Step::Activate(e, w)),
    ];
    prop::collection::vec(step, 1..=epochs)
}

/// Random histories of up to `epochs` epochs with failures that start and
/// are lifted, and retries on request.
pub fn failing_steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        4 => writes(8).prop_map(Step::Write),
        1 => (edits(), writes(4)).prop_map(|(e, w)| Step::Activate(e, w)),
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

/// [`failing_steps`], with refreshes of asynchronous instances.
pub fn refreshing_steps(epochs: usize) -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        4 => failing_steps(1).prop_map(|mut s| s.remove(0)),
        2 => (any::<usize>(), 0u64..8, writes(2)).prop_map(|(n, k, w)| Step::Overload(n, k, w)),
        4 => (any::<usize>(), prop_oneof![Just(0u64), 0u64..4]).prop_map(|(n, lag)| Step::Refresh(n, lag)),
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
        Step::Write(_) | Step::Refresh(..) => (None, BTreeSet::new()),
        Step::Activate(edits, _) => (Some(edit_with(plan, edits, flavor)), BTreeSet::new()),
        Step::Raise(n, from, to, _) => {
            let range = Json::from(vec![*from, *to]);
            let plan = with_parameter(plan.clone(), &one(*n), "raise_in", Some(range));
            (Some(plan), BTreeSet::new())
        }
        Step::Overload(n, k, _) => {
            let readers = readers_of_asynchronous(plan);
            let ids = match readers.len() {
                0 => one(*n),
                len => [readers[n % len].clone()].into(),
            };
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
        Step::Refresh(..) => &[],
    }
}

/// The synchronous instances of `plan` that read an asynchronous one.
pub fn readers_of_asynchronous(plan: &Plan) -> Vec<InstanceId> {
    let dag = plan.validate().expect("a valid plan");
    let asynchronous =
        |id: &InstanceId| plan.templates[&id.template].freshness == Freshness::Asynchronous;
    dag.order()
        .iter()
        .filter(|id| !asynchronous(id) && dag.sources(id).iter().any(asynchronous))
        .cloned()
        .collect()
}

/// The asynchronous instances of `plan`, in DAG order.
pub fn asynchronous_instances(plan: &Plan) -> Vec<InstanceId> {
    let dag = plan.validate().expect("a valid plan");
    dag.order()
        .iter()
        .filter(|id| plan.templates[&id.template].freshness == Freshness::Asynchronous)
        .cloned()
        .collect()
}

/// Refreshes `id` pinned `lag` epochs back, but not before the epoch it
/// reflects, and returns the epoch that applies what the refresh asks for:
/// an empty one if nothing.
pub fn refresh_epoch(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    id: &InstanceId,
    lag: u64,
) -> Result<(crate::repair::Refreshed, crate::repair::Epoch<'static>), crate::repair::Error> {
    let published = store.published()?;
    let records = store.maintenance(published)?;
    let pinned = match records.get(id) {
        Some(r) => published.saturating_sub(lag).max(r.reflects),
        None => published,
    };
    let refreshed = crate::repair::refresh(store, executor, settings, id, pinned)?;
    let epoch = match &refreshed.request {
        Some(request) => crate::repair::Epoch::refreshing(published, request.clone()),
        None => crate::repair::Epoch::new(Changes::new(published)),
    };
    Ok((refreshed, epoch))
}

/// Refreshes every asynchronous instance of the published plan, in DAG
/// order, each pinned at the published epoch and applied in an epoch of its
/// own. The last epoch published.
pub fn refresh_all(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
) -> Result<Epoch, crate::repair::Error> {
    let plan = store.plan(store.published()?)?;
    for id in asynchronous_instances(&plan) {
        let (_, e) = refresh_epoch(store, executor, settings, &id, 0)?;
        epoch(store, executor, settings, e)?;
    }
    Ok(store.published()?)
}

/// An executor that fails, as one that cannot attempt a run, once it has
/// evaluated a number of runs: a refresh interrupted after any run.
pub struct Interrupting<'a> {
    inner: &'a dyn Executor,
    left: std::sync::Mutex<usize>,
}

impl<'a> Interrupting<'a> {
    /// `inner`, failing after `runs` runs.
    pub fn new(inner: &'a dyn Executor, runs: usize) -> Self {
        Self {
            inner,
            left: std::sync::Mutex::new(runs),
        }
    }
}

impl Executor for Interrupting<'_> {
    fn evaluate(&self, run: &Run) -> crate::exec::Result<crate::exec::Attempt> {
        {
            let mut left = self.left.lock().expect("the count's lock");
            if *left == 0 {
                return Err(crate::exec::Error::Worker("interrupted".into()));
            }
            *left -= 1;
        }
        self.inner.evaluate(run)
    }
}

/// An executor that counts the runs it is asked to evaluate, those with
/// windows of more than one instance, and those of them in which something
/// failed.
pub struct Counting<'a> {
    inner: &'a dyn Executor,
    calls: std::sync::atomic::AtomicUsize,
    shared: std::sync::atomic::AtomicUsize,
    failed: std::sync::atomic::AtomicUsize,
}

impl<'a> Counting<'a> {
    /// `inner`, counted.
    pub fn new(inner: &'a dyn Executor) -> Self {
        Self {
            inner,
            calls: Default::default(),
            shared: Default::default(),
            failed: Default::default(),
        }
    }

    /// How many runs with windows of more than one instance failed whole,
    /// or failed an instance.
    pub fn shared_failures(&self) -> usize {
        self.failed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many runs it has been asked to evaluate.
    pub fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many of them had windows of more than one instance.
    pub fn shared(&self) -> usize {
        self.shared.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Executor for Counting<'_> {
    fn evaluate(&self, run: &Run) -> crate::exec::Result<crate::exec::Attempt> {
        use std::sync::atomic::Ordering::SeqCst;
        self.calls.fetch_add(1, SeqCst);
        let first = run.windows.first().map(|w| &w.instance);
        let shared = run.windows.iter().any(|w| Some(&w.instance) != first);
        let attempt = self.inner.evaluate(run)?;
        if shared {
            self.shared.fetch_add(1, SeqCst);
            let failed = match &attempt {
                crate::exec::Attempt::Failed(_) => true,
                crate::exec::Attempt::Finished(r) => r
                    .instances
                    .values()
                    .any(|o| matches!(o, crate::exec::Outcome::Failed { .. })),
            };
            if failed {
                self.failed.fetch_add(1, SeqCst);
            }
        }
        Ok(attempt)
    }
}

/// A put on every source stream at `time`: an epoch that dirties most
/// instances at once.
pub fn every_source(time: Time) -> Vec<Write> {
    (0..SOURCES)
        .map(|n| Write::Put(n, time, Value::Number(n as f64)))
        .collect()
}

/// Builds and publishes one epoch. The epoch published and what was built.
pub fn epoch(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    e: crate::repair::Epoch,
) -> Result<(crate::repair::Built, Epoch), crate::repair::Error> {
    let plan = e.activate.cloned();
    let built = crate::repair::build(store, executor, settings, e)?;
    let n = crate::repair::publish(store, &built, plan.as_ref())?;
    Ok((built, n))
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
    ) -> Result<(Self, crate::repair::Built, Epoch), crate::repair::Error> {
        sources(store);
        let first = crate::repair::Epoch::new(changes(store, &[])).activating(&plan);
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
    ) -> Result<(crate::repair::Built, Epoch), crate::repair::Error> {
        let (executor, settings) = (self.executor, self.settings);
        if let Step::Refresh(k, lag) = step {
            let e = match asynchronous_instances(&self.plan) {
                ids if ids.is_empty() => crate::repair::Epoch::new(changes(store, &[])),
                ids => refresh_epoch(store, executor, settings, &ids[k % ids.len()], *lag)?.1,
            };
            return epoch(store, executor, settings, e);
        }
        let (next, retry) = after(&self.plan, step, self.flavor);
        let mut e = crate::repair::Epoch::new(changes(store, step_writes(step))).retrying(retry);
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
pub fn run_history<E: From<crate::repair::Error>>(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    plan: Plan,
    steps: &[Step],
    flavor: Flavor,
    mut check: impl FnMut(&Plan, Epoch, &crate::repair::Built) -> Result<(), E>,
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

/// The maintenance law at `epoch`, and the hold rule: each instance with a
/// record has stored output equal to [`recompute_instance`] at its
/// `reflects` under the plan active then, whose definition it names; each
/// without one equals it at the epoch. A record with no error belongs to an
/// asynchronous instance or to one a synchronous instance with a record
/// holds, and no synchronous instance without a record reads a synchronous
/// one with a record.
pub fn check_maintenance(
    store: &dyn Store,
    executor: &dyn Executor,
    epoch: Epoch,
) -> Result<(), String> {
    let plan = store.plan(epoch).map_err(|e| e.to_string())?;
    let dag = plan.validate().map_err(|e| e.to_string())?;
    let records = store.maintenance(epoch).map_err(|e| e.to_string())?;
    for id in plan.instances.keys() {
        let (then, reflects) = match records.get(id) {
            Some(r) => {
                let then = store.plan(r.reflects).map_err(|e| e.to_string())?;
                let definition = then.digest(id).unwrap_or_default();
                if definition != r.definition {
                    return Err(format!(
                        "{id}: the record names definition {:?}, and the plan at {} has {definition:?}",
                        r.definition, r.reflects
                    ));
                }
                (then, r.reflects)
            }
            None => (plan.clone(), epoch),
        };
        let expected = recompute_instance(store, executor, &then, id, reflects)?;
        for (stream, series) in &expected {
            let got = stored(store, epoch, stream);
            if &got != series {
                return Err(format!(
                    "{id} at epoch {epoch}, reflecting {reflects}: {stream} is {got:?}, and should be {series:?}"
                ));
            }
        }
        let held_by = dag
            .sources(id)
            .iter()
            .filter(|s| {
                plan.templates[&s.template].freshness == Freshness::Synchronous
                    && records.contains_key(*s)
            })
            .count();
        let asynchronous = plan.templates[&id.template].freshness == Freshness::Asynchronous;
        match records.get(id) {
            Some(r) if r.error.is_none() && held_by == 0 && !asynchronous => {
                return Err(format!(
                    "{id} has a record with no error, and nothing holds it"
                ));
            }
            None if held_by > 0 && !asynchronous => {
                return Err(format!(
                    "{id} has no record, and reads an instance with one"
                ));
            }
            _ => {}
        }
    }
    Ok(())
}
