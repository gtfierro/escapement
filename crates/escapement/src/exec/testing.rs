//! Random runs, test functions, and an independent statement of what a
//! window reads, for property tests here and in the crates that build runs.
//!
//! A [`Scenario`] is a plan with one template, `t`, and the readings of its
//! source streams. Its windows, and the rows they read, are worked out here
//! by brute force over the readings, without the crate's own selection, so
//! that a test can compare the two.

use crate::exec::reference::{PerWindow, Ports, Raise, Reference, RunPorts, Vectorized};
use crate::exec::{
    Context, Failure, FailureKind, InputRow, Interval, OutputRow, Run, RunResult, Time, Value,
    WindowCall, WindowRef,
};
use crate::geometry::{Anchors, Reach, UNBOUNDED_END, UNBOUNDED_START, Window};
use crate::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Object, Plan, Reads, RoleSpec,
    Template,
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// The scenario's template.
pub const TEMPLATE: &str = "t";

/// The module of the test functions.
pub const MODULE: &str = "escapement_test.functions";

/// Readings lie in `[0, HORIZON)`.
pub const HORIZON: Time = 100;

/// The source streams.
pub const STREAMS: usize = 4;

/// The own-ports role of a [`Kind::Running`] or [`Kind::Signed`] template.
pub const PREV: &str = "prev";

/// Which test function a scenario's template calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// [`summary`], per window.
    Summary,
    /// [`summary`], vectorized.
    Vectorized,
    /// [`running`], with an own-ports role.
    Running,
    /// [`signed`], with an own-ports role.
    Signed,
}

impl Kind {
    /// Whether the template reads its own output through [`PREV`].
    pub fn own(self) -> bool {
        matches!(self, Self::Running | Self::Signed)
    }
}

/// A plan with one template, and the readings of its sources.
#[derive(Clone, Debug)]
pub struct Scenario {
    /// The plan.
    pub plan: Plan,
    /// The readings of each source stream, `s0` to `s3`.
    pub readings: BTreeMap<String, BTreeMap<Time, Value>>,
    /// Stored output on the ports the own-ports role reads, for a running
    /// template; not consistent with the readings.
    pub stored: Vec<OutputRow>,
}

/// The name of source stream `n`.
pub fn stream(n: usize) -> String {
    format!("s{n}")
}

fn window() -> impl Strategy<Value = Window> {
    prop_oneof![
        Just(Window::instant()),
        (-3i64..3, 1i64..6).prop_map(|(o, s)| Window::grid_points(o, s).unwrap()),
        (-3i64..3, 2i64..10).prop_map(|(o, s)| Window::buckets(o, s).unwrap()),
    ]
}

fn bound_role() -> impl Strategy<Value = RoleSpec> {
    prop_oneof![
        (0i64..8, 0i64..5, any::<bool>()).prop_map(|(b, a, d)| RoleSpec::span(b, a).driving(d)),
        (prop::option::of(1i64..15), any::<bool>())
            .prop_map(|(m, d)| RoleSpec::latest(m).driving(d)),
    ]
}

fn own_reach() -> impl Strategy<Value = Reach> {
    prop_oneof![
        (1i64..15).prop_map(|before| Reach::Span { before, after: 0 }),
        prop::option::of(1i64..25).prop_map(|max_age| Reach::Latest { max_age }),
    ]
}

/// A binding before repair: a stream, a span and whether it has context.
type RawBinding = (usize, (u8, i64, i64), bool);

fn raw_binding() -> impl Strategy<Value = RawBinding> {
    (
        0..STREAMS,
        (0u8..4, -10i64..110, -10i64..110),
        any::<bool>(),
    )
}

fn span((kind, a, b): (u8, i64, i64)) -> Interval {
    match kind {
        0 => Interval::ALL,
        1 => Interval::new(UNBOUNDED_START, a),
        2 => Interval::new(a, UNBOUNDED_END),
        _ => Interval::new(a.min(b), a.max(b) + 1),
    }
}

fn value() -> impl Strategy<Value = Value> {
    prop_oneof![
        7 => (-80i32..80).prop_map(|k| Value::Number(f64::from(k) / 8.0)),
        2 => prop_oneof![Just(Value::Number(0.0)), Just(Value::Number(-0.0))],
        1 => "[xy]{1,2}".prop_map(Value::Text),
    ]
}

/// Readings of every source stream.
pub fn readings() -> impl Strategy<Value = BTreeMap<String, BTreeMap<Time, Value>>> {
    prop::collection::vec(
        prop::collection::btree_map(0..HORIZON, value(), 0..12),
        STREAMS,
    )
    .prop_map(|streams| {
        streams
            .into_iter()
            .enumerate()
            .map(|(n, r)| (stream(n), r))
            .collect()
    })
}

/// The test functions' template, for `kind`.
fn template(kind: Kind, window: Window, mut roles: Vec<RoleSpec>, own: (Reach, bool)) -> Template {
    roles[0].driving = true;
    for role in &mut roles {
        let unbounded = matches!(role.reach, Reach::Latest { max_age: None });
        if role.driving && unbounded && matches!(window.anchors(), Anchors::Grid { .. }) {
            role.reach = Reach::Latest { max_age: Some(10) };
        }
    }
    let mut roles: BTreeMap<String, RoleSpec> = roles
        .into_iter()
        .enumerate()
        .map(|(i, r)| (format!("r{i}"), r))
        .collect();
    let (reach, two_ports) = own;
    let ports: BTreeSet<String> = if two_ports {
        ["p0".into(), "p1".into()].into()
    } else {
        ["p0".into()].into()
    };
    if kind.own() {
        let spec = RoleSpec {
            reach,
            driving: false,
            reads: Reads::Bound,
        };
        roles.insert(PREV.into(), spec.own_ports(["p0"]));
    }
    let (name, mode) = match kind {
        Kind::Summary => ("summary", Mode::PerWindow),
        Kind::Vectorized => ("summary_vectorized", Mode::Vectorized),
        Kind::Running => ("running", Mode::PerWindow),
        Kind::Signed => ("signed", Mode::PerWindow),
    };
    Template {
        function: Function {
            module: MODULE.into(),
            name: name.into(),
            digest: "0".into(),
            mode,
        },
        window,
        roles,
        ports,
        freshness: Freshness::Synchronous,
        annotations: Json::Null,
    }
}

/// Random scenarios of `kind`, with 1 to `instances` instances.
pub fn scenarios(kind: Kind, instances: usize) -> impl Strategy<Value = Scenario> {
    let roles = prop::collection::vec(bound_role(), 1..4);
    (
        window(),
        roles,
        (own_reach(), any::<bool>()),
        1..=instances,
        readings(),
    )
        .prop_flat_map(move |(window, roles, own, n, readings)| {
            let template = template(kind, window, roles, own);
            let bound: Vec<String> = template
                .roles
                .iter()
                .filter(|(_, r)| r.reads == Reads::Bound)
                .map(|(n, _)| n.clone())
                .collect();
            let per_instance = (
                prop::collection::vec(prop::collection::vec(raw_binding(), 1..4), bound.len()),
                prop::option::of(1i32..40),
                prop::collection::vec((-20i64..120, value()), 0..8),
            );
            (
                Just((template, bound, readings)),
                prop::collection::vec(per_instance, n),
            )
        })
        .prop_map(move |((template, bound, readings), raw)| {
            build(kind, template, &bound, readings, raw)
        })
}

type RawInstance = (Vec<Vec<RawBinding>>, Option<i32>, Vec<(i64, Value)>);

fn build(
    kind: Kind,
    template: Template,
    bound: &[String],
    readings: BTreeMap<String, BTreeMap<Time, Value>>,
    raw: Vec<RawInstance>,
) -> Scenario {
    let window = template.window;
    let mut plan = Plan::default();
    let mut stored = Vec::new();
    for (i, (bindings, cap, outputs)) in raw.into_iter().enumerate() {
        let key = format!("k{i}");
        let id = InstanceId::new(TEMPLATE, &key);
        let mut parameters = Object::new();
        parameters.insert("n".into(), Json::from(i));
        parameters.insert(
            "ports".into(),
            Json::from(Vec::from_iter(template.ports.clone())),
        );
        if let Some(cap) = cap {
            parameters.insert("cap".into(), Json::from(f64::from(cap) / 4.0));
        }
        plan.instances.insert(
            id.clone(),
            Instance {
                parameters,
                outputs: template
                    .ports
                    .iter()
                    .map(|p| (p.clone(), format!("out:{key}/{p}")))
                    .collect(),
                annotations: Json::Null,
            },
        );
        for (role, raws) in bound.iter().zip(bindings) {
            for (n, raw_span, context) in raws {
                let b = Binding::new(id.clone(), role, stream(n)).during(span(raw_span));
                let b = if context { b.with_context("c") } else { b };
                let overlaps = plan.bindings.iter().any(|o| {
                    o.instance == b.instance
                        && o.role == b.role
                        && o.stream == b.stream
                        && o.span.meets(&b.span)
                });
                if !overlaps {
                    plan.bindings.insert(b);
                }
            }
        }
        if kind.own() {
            let mut times = BTreeSet::new();
            for (time, value) in outputs {
                if window.owner(time).is_some() && times.insert(time) {
                    stored.push(OutputRow {
                        instance: key.clone(),
                        port: "p0".into(),
                        time,
                        value,
                    });
                }
            }
        }
    }
    plan.templates.insert(TEMPLATE.into(), template);
    plan.validate().expect("a valid plan");
    Scenario {
        plan,
        readings,
        stored,
    }
}

/// What window `t` of an instance reads through bound roles, worked out by
/// brute force over every reading.
pub fn expected(
    scenario: &Scenario,
    instance: &str,
    t: Time,
) -> (Vec<crate::exec::Reading>, Vec<crate::exec::Input>) {
    let template = &scenario.plan.templates[TEMPLATE];
    let id = InstanceId::new(TEMPLATE, instance);
    let mut rows = Vec::new();
    let mut inputs = Vec::new();
    for (name, spec) in &template.roles {
        if spec.reads != Reads::Bound {
            continue;
        }
        let reads = template.window.reads(&spec.role(), t);
        let mut streams: BTreeMap<&str, Vec<(Time, &Value)>> = BTreeMap::new();
        for b in scenario.plan.bindings_of(&id).filter(|b| &b.role == name) {
            let covers = reads.intersect(&b.span);
            if covers.is_empty() {
                continue;
            }
            inputs.push(crate::exec::Input {
                role: name.clone(),
                stream: b.stream.clone(),
                context: b.context.clone(),
                reads,
                covers,
                port: None,
            });
            let found = streams.entry(&b.stream).or_default();
            for (time, value) in scenario.readings.get(&b.stream).into_iter().flatten() {
                if covers.contains(*time) {
                    found.push((*time, value));
                }
            }
        }
        for (stream, mut found) in streams {
            found.sort_by_key(|(t, _)| *t);
            if matches!(spec.reach, Reach::Latest { .. }) {
                found = found.into_iter().last().into_iter().collect();
            }
            for (time, value) in found {
                rows.push(crate::exec::Reading {
                    role: name.clone(),
                    stream: stream.to_owned(),
                    time,
                    value: value.clone(),
                });
            }
        }
    }
    rows.sort_by(|a, b| (&a.role, &a.stream, a.time).cmp(&(&b.role, &b.stream, b.time)));
    inputs.sort();
    (rows, inputs)
}

/// What window `t` of an instance reads through [`PREV`] from `stored`,
/// worked out by brute force over every stored row.
pub fn expected_own(
    scenario: &Scenario,
    stored: &[OutputRow],
    instance: &str,
    t: Time,
) -> Vec<crate::exec::Reading> {
    let template = scenario.template();
    let spec = &template.roles[PREV];
    let reads = template.window.reads(&spec.role(), t);
    let stream = format!("out:{instance}/p0");
    let mut found: Vec<crate::exec::Reading> = stored
        .iter()
        .filter(|r| r.instance == instance && r.port == "p0" && reads.contains(r.time))
        .map(|r| crate::exec::Reading {
            role: PREV.into(),
            stream: stream.clone(),
            time: r.time,
            value: r.value.clone(),
        })
        .collect();
    found.sort_by_key(|r| r.time);
    if matches!(spec.reach, Reach::Latest { .. }) {
        found = found.pop().into_iter().collect();
    }
    found
}

impl Scenario {
    /// The context of the template.
    pub fn context(&self) -> Context {
        Context::new(&self.plan, TEMPLATE).expect("a context")
    }

    /// The template.
    pub fn template(&self) -> &Template {
        &self.plan.templates[TEMPLATE]
    }

    /// The instance keys.
    pub fn instances(&self) -> Vec<String> {
        self.plan
            .instances
            .keys()
            .map(|id| id.key.clone())
            .collect()
    }

    /// Whether window `t` of `instance` exists.
    pub fn exists(&self, instance: &str, t: Time) -> bool {
        let template = self.template();
        let instant = matches!(template.window.anchors(), Anchors::Instant);
        let (rows, _) = expected(self, instance, t);
        rows.iter()
            .any(|r| template.roles[&r.role].driving && (!instant || r.time == t))
    }

    /// Every window that exists, for every instance, in instance and
    /// anchor order, each direct.
    pub fn windows(&self) -> Vec<WindowRef> {
        let window = self.template().window;
        let candidates: BTreeSet<Time> = match window.anchors_in(Interval::new(-40, HORIZON + 40)) {
            Some(range) => range.iter().collect(),
            None => self
                .readings
                .values()
                .flat_map(|r| r.keys().copied())
                .collect(),
        };
        let mut windows = Vec::new();
        for instance in self.instances() {
            for &t in &candidates {
                if self.exists(&instance, t) {
                    windows.push(WindowRef::new(&instance, t));
                }
            }
        }
        windows
    }

    /// Every reading `windows` read through bound roles, once each. For a
    /// `Latest` role, every reading in what the window covers, not only the
    /// latest.
    pub fn rows(&self, windows: &[WindowRef]) -> Vec<InputRow> {
        let template = self.template();
        let mut rows: BTreeMap<(String, String, String, Time), Value> = BTreeMap::new();
        for w in windows {
            let id = InstanceId::new(TEMPLATE, &w.instance);
            for (name, spec) in &template.roles {
                if spec.reads != Reads::Bound {
                    continue;
                }
                let reads = template.window.reads(&spec.role(), w.anchor);
                for b in self.plan.bindings_of(&id).filter(|b| &b.role == name) {
                    let covers = reads.intersect(&b.span);
                    for (time, value) in self.readings.get(&b.stream).into_iter().flatten() {
                        if covers.contains(*time) {
                            let key = (w.instance.clone(), name.clone(), b.stream.clone(), *time);
                            rows.insert(key, value.clone());
                        }
                    }
                }
            }
        }
        rows.into_iter()
            .map(|((instance, role, stream, time), value)| InputRow {
                instance,
                role,
                stream,
                time,
                value,
            })
            .collect()
    }

    /// A run of `windows` over `context`, with the rows they read and
    /// `stored` limited to their instances.
    pub fn run<'a>(
        &self,
        context: &'a Context,
        windows: Vec<WindowRef>,
        stored: &[OutputRow],
    ) -> Run<'a> {
        let instances: BTreeSet<&str> = windows.iter().map(|w| w.instance.as_str()).collect();
        let read_ports = context.read_ports();
        let stored: Vec<OutputRow> = stored
            .iter()
            .filter(|r| instances.contains(r.instance.as_str()) && read_ports.contains(&r.port))
            .cloned()
            .collect();
        let rows = self.rows(&windows);
        Run::new(context, windows, &rows, &stored)
    }
}

/// `stored` with each evaluated window's body replaced by the output, on
/// every port, for the instances that succeeded, as storage replaces it: a
/// row equal to the stored one keeps the stored value. Sorted.
pub fn apply(context: &Context, stored: &[OutputRow], result: &RunResult) -> Vec<OutputRow> {
    let window = &context.template().window;
    let mut rows: BTreeMap<(String, String, Time), Value> = stored
        .iter()
        .map(|r| {
            (
                (r.instance.clone(), r.port.clone(), r.time),
                r.value.clone(),
            )
        })
        .collect();
    let before = rows.clone();
    for (instance, outcome) in &result.instances {
        if let crate::exec::Outcome::Done { evaluated } = outcome {
            for &t in evaluated {
                let body = window.body(t);
                rows.retain(|(i, _, time), _| i != instance || !body.contains(*time));
            }
        }
    }
    for r in result.rows() {
        let key = (r.instance, r.port, r.time);
        let value = match before.get(&key) {
            Some(old) if *old == r.value => old.clone(),
            _ => r.value,
        };
        rows.insert(key, value);
    }
    rows.into_iter()
        .map(|((instance, port, time), value)| OutputRow {
            instance,
            port,
            time,
            value,
        })
        .collect()
}

/// A row with its value exactly: a number by its bits, so that `-0.0` and
/// `0.0` differ.
pub type Exact = (String, String, Time, std::result::Result<u64, String>);

/// `rows` compared exactly, sorted.
pub fn exact(rows: &[OutputRow]) -> Vec<Exact> {
    let mut exact: Vec<Exact> = rows
        .iter()
        .map(|r| {
            let value = match &r.value {
                Value::Number(x) => Ok(x.to_bits()),
                Value::Text(t) => Err(t.clone()),
            };
            (r.instance.clone(), r.port.clone(), r.time, value)
        })
        .collect();
    exact.sort();
    exact
}

/// Scenarios of either kind that reads its own output.
pub fn own_scenarios(instances: usize) -> impl Strategy<Value = Scenario> {
    prop_oneof![Just(Kind::Running), Just(Kind::Signed)]
        .prop_flat_map(move |kind| scenarios(kind, instances))
}

fn bounded(t: Time) -> f64 {
    if t == UNBOUNDED_START || t == UNBOUNDED_END {
        0.0
    } else {
        t as f64
    }
}

/// A number that depends on everything a window receives, in order:
/// the anchor, each row and each input. The Python test function computes
/// the same sum in the same order.
pub fn summary_value(call: &WindowCall) -> f64 {
    let mut s = call.anchor as f64 * 0.5 + call.parameters.len() as f64;
    for (i, r) in call.rows.iter().enumerate() {
        let v = match &r.value {
            Value::Number(x) => *x,
            Value::Text(t) => t.len() as f64 * 3.0,
        };
        s += (i + 1) as f64
            * (bounded(r.time) + v + r.role.len() as f64 + r.stream.len() as f64 * 0.25);
    }
    for (j, input) in call.inputs.iter().enumerate() {
        s += (j + 1) as f64
            * 0.125
            * (bounded(input.covers.start)
                + bounded(input.covers.end)
                + bounded(input.reads.start)
                + bounded(input.reads.end)
                + input.context.len() as f64
                + if input.port.is_some() { 1.0 } else { 0.0 });
    }
    s
}

/// One row per port, at the start of the window's body: the
/// [`summary_value`], plus the port's index.
pub fn summary(call: &WindowCall, ports: &BTreeSet<String>) -> Ports {
    let s = summary_value(call);
    ports
        .iter()
        .enumerate()
        .map(|(i, p)| {
            (
                p.clone(),
                vec![(call.body.start, Value::Number(s + i as f64))],
            )
        })
        .collect()
}

/// A running total: the mean of what [`PREV`] reads, plus every number
/// the bound roles read, capped at the `cap` parameter if there is one. On
/// `p0`, and twice it on `p1`, at the start of the body.
pub fn running(call: &WindowCall, ports: &BTreeSet<String>) -> Ports {
    let mut previous = Vec::new();
    let mut inflow = 0.0;
    for r in &call.rows {
        if let Value::Number(x) = r.value {
            if r.role == PREV {
                previous.push(x);
            } else {
                inflow += x;
            }
        }
    }
    let mean = if previous.is_empty() {
        0.0
    } else {
        previous.iter().sum::<f64>() / previous.len() as f64
    };
    let mut total = mean + inflow;
    if let Some(cap) = call.parameters.get("cap").and_then(Json::as_f64) {
        total = total.min(cap);
    }
    ports
        .iter()
        .map(|p| {
            let v = if p == "p1" { total * 2.0 } else { total };
            (p.clone(), vec![(call.body.start, Value::Number(v))])
        })
        .collect()
}

/// Zero on every port, at the start of the body: `-0.0` when the window
/// reads an odd number of rows through bound roles, `0.0` otherwise; but
/// `1.0` when the latest row [`PREV`] reads is `-0.0`. It tells the two
/// zeros apart, as storage does not, so a run that handed a later window a
/// zero storage would not keep shows.
pub fn signed(call: &WindowCall, ports: &BTreeSet<String>) -> Ports {
    let count = call.rows.iter().filter(|r| r.role != PREV).count();
    let latest = call.rows.iter().rfind(|r| r.role == PREV);
    let negative_zero = latest
        .and_then(|r| r.value.number())
        .is_some_and(|x| x == 0.0 && x.is_sign_negative());
    let v = if negative_zero {
        1.0
    } else if count % 2 == 1 {
        -0.0
    } else {
        0.0
    };
    ports
        .iter()
        .map(|p| (p.clone(), vec![(call.body.start, Value::Number(v))]))
        .collect()
}

/// A [`Reference`] with the test functions for a template with `ports`:
/// `summary`, `summary_vectorized`, `running` and `signed`.
pub fn reference(ports: &BTreeSet<String>) -> Reference {
    let (a, b, c, d) = (ports.clone(), ports.clone(), ports.clone(), ports.clone());
    let summary_fn: PerWindow = Arc::new(move |call| {
        let raise_at = call.parameters.get("raise_at").and_then(Json::as_array);
        if raise_at.is_some_and(|at| at.iter().any(|t| t.as_i64() == Some(call.anchor))) {
            return Err(Raise::Raised(format!(
                "raised at {}/{}",
                call.instance, call.anchor
            )));
        }
        Ok(summary(call, &a))
    });
    let running_fn: PerWindow = Arc::new(move |call| Ok(running(call, &b)));
    let signed_fn: PerWindow = Arc::new(move |call| Ok(signed(call, &d)));
    let vectorized_fn: Vectorized = Arc::new(move |calls| {
        let ports = &c;
        let mut out: RunPorts = ports.iter().map(|p| (p.clone(), Vec::new())).collect();
        for call in calls {
            for (port, rows) in summary(call, ports) {
                let target = out.get_mut(&port).expect("a port");
                target.extend(
                    rows.into_iter()
                        .map(|(t, v)| (call.instance.to_owned(), t, v)),
                );
            }
        }
        Ok(out)
    });
    Reference::new()
        .per_window(MODULE, "summary", summary_fn)
        .per_window(MODULE, "running", running_fn)
        .per_window(MODULE, "signed", signed_fn)
        .vectorized(MODULE, "summary_vectorized", vectorized_fn)
}

/// The Python twins of the test functions, `python/testing.py`.
pub const PYTHON_FUNCTIONS: &str = include_str!("../../python/testing.py");

/// Writes the package that holds [`MODULE`], with the Python twins of the
/// test functions, under `directory`, which a pool should put on its path.
pub fn write_python_functions(directory: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let package = directory.join("escapement_test");
    std::fs::create_dir_all(&package)?;
    std::fs::write(package.join("__init__.py"), "")?;
    let file = package.join("functions.py");
    std::fs::write(&file, PYTHON_FUNCTIONS)?;
    Ok(file)
}

impl Scenario {
    /// The scenario with its function at `digest`, as a pool resolved it.
    pub fn at_digest(mut self, digest: &str) -> Self {
        let template = self.plan.templates.get_mut(TEMPLATE).expect("the template");
        template.function.digest = digest.to_owned();
        self
    }

    /// The scenario with `summary` raising at the windows in `at`, through
    /// each instance's `raise_at` parameter, which both twins read.
    pub fn raising_at(mut self, at: &BTreeSet<(String, Time)>) -> Self {
        for (id, instance) in &mut self.plan.instances {
            let anchors: Vec<Time> = at
                .iter()
                .filter(|(i, _)| *i == id.key)
                .map(|(_, t)| *t)
                .collect();
            if !anchors.is_empty() {
                instance
                    .parameters
                    .insert("raise_at".into(), Json::from(anchors));
            }
        }
        self
    }

    /// The scenario with parameter `name` set to `value` for `instances`.
    pub fn with_parameter(mut self, instances: &BTreeSet<String>, name: &str, value: Json) -> Self {
        for (id, instance) in &mut self.plan.instances {
            if instances.contains(&id.key) {
                instance.parameters.insert(name.into(), value.clone());
            }
        }
        self
    }
}

/// `f`, raising at the windows in `at`.
pub fn raising(f: PerWindow, at: BTreeSet<(String, Time)>) -> PerWindow {
    Arc::new(move |call| {
        if at.contains(&(call.instance.to_owned(), call.anchor)) {
            Err(Raise::Raised(format!(
                "raised at {}/{}",
                call.instance, call.anchor
            )))
        } else {
            f(call)
        }
    })
}

/// `f`, failing the whole run with `kind` whenever it reaches an instance
/// in `instances`.
pub fn crashing(f: PerWindow, instances: BTreeSet<String>, kind: FailureKind) -> PerWindow {
    Arc::new(move |call| {
        if instances.contains(call.instance) {
            Err(Raise::Run(Failure::new(
                kind,
                format!("{kind} in {}", call.instance),
            )))
        } else {
            f(call)
        }
    })
}

/// `f`, failing the whole run with `kind` whenever an instance in
/// `instances` is among its windows.
pub fn crashing_vectorized(
    f: Vectorized,
    instances: BTreeSet<String>,
    kind: FailureKind,
) -> Vectorized {
    Arc::new(move |calls| {
        if calls.iter().any(|c| instances.contains(c.instance)) {
            Err(Raise::Run(Failure::new(kind, format!("{kind}"))))
        } else {
            f(calls)
        }
    })
}

/// The interpreter `ESCAPEMENT_PYTHON` names, or else the Python package's
/// `.venv` one, which `uv sync --project crates/python` builds: there or not.
pub fn python() -> std::path::PathBuf {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let venv = if cfg!(windows) {
        root.join("crates/python/.venv/Scripts/python.exe")
    } else {
        root.join("crates/python/.venv/bin/python")
    };
    std::env::var_os("ESCAPEMENT_PYTHON").map_or(venv, std::path::PathBuf::from)
}
