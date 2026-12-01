//! What one window of a run receives.
//!
//! The pool sends the worker what these rules select for each window, so
//! the worker only adds what a template reads of its own output, which
//! changes as the run goes.

use crate::exec::run::Prepared;
use crate::exec::{Context, Value};
use crate::geometry::{Anchors, Interval, Reach, Time};
#[cfg(feature = "testing")]
use crate::plan::RoleSpec;
use crate::plan::{Binding, Object};
#[cfg(feature = "testing")]
use std::collections::BTreeMap;

/// One input of a window: a binding of the instance in a role that meets
/// what the window reads, or a port an own-ports role reads. A window has
/// every such input, including those with no readings in it, so that a
/// function can tell a silent sensor from a missing one.
///
/// A window sees a binding only as far as it reads: `covers`, not the
/// binding's whole span. The dirty rule re-evaluates a window when what it
/// reads is rebound, and a span's ends beyond that are not.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Input {
    /// The role.
    pub role: String,
    /// The stream: the bound stream, or for a port the stream the instance
    /// owns there.
    pub stream: String,
    /// The binding's context; empty for a port.
    pub context: String,
    /// What the window reads from the role.
    pub reads: Interval,
    /// The part of `reads` the input covers: `reads ∩ span`.
    pub covers: Interval,
    /// For an own-ports role, the port.
    pub port: Option<String>,
}

/// A reading as a window sees it.
#[derive(Clone, Debug, PartialEq)]
pub struct Reading {
    /// The role it is read in.
    pub role: String,
    /// The stream.
    pub stream: String,
    /// Event time.
    pub time: Time,
    /// The value.
    pub value: Value,
}

/// What a function receives for one window.
#[derive(Clone, Debug, PartialEq)]
pub struct WindowCall<'a> {
    /// The template's id.
    pub template: &'a str,
    /// The instance key.
    pub instance: &'a str,
    /// The instance's parameters.
    pub parameters: &'a Object,
    /// The anchor.
    pub anchor: Time,
    /// What the window owns: its output rows lie here.
    pub body: Interval,
    /// The readings, sorted by role, stream and time.
    pub rows: Vec<Reading>,
    /// The inputs, sorted.
    pub inputs: Vec<Input>,
}

/// The contiguous slice of `bindings` (sorted by `(role, stream, span)`) for `role`.
fn role_bindings<'a>(bindings: &'a [Binding], role: &str) -> &'a [Binding] {
    let lo = bindings.partition_point(|b| b.role.as_str() < role);
    let hi = lo + bindings[lo..].partition_point(|b| b.role == role);
    &bindings[lo..hi]
}

/// What window `t` of `instance` reads through bound roles, already ordered by
/// `(role, stream, time)`.
pub(crate) fn bound(prepared: &Prepared, instance: &str, t: Time) -> (Vec<Reading>, Vec<Input>) {
    let context = prepared.context;
    let window = &context.template().window;
    let bindings = &context.instance(instance).expect("an instance").bindings;
    let by_role = prepared.rows.get(instance);
    let (mut rows, mut inputs) = (Vec::new(), Vec::new());
    for (name, spec) in context.bound_roles() {
        let reads = window.reads(&spec.role(), t);
        let by_stream = by_role.and_then(|m| m.get(name));
        let is_latest = matches!(spec.reach, Reach::Latest { .. });
        let slice = role_bindings(bindings, name);
        // Within one role, `slice` is sorted by `(stream, span.start)` and a
        // stream's spans are disjoint, so processing each stream's bindings
        // sequentially yields readings in ascending time order without a map
        // or sort.
        let mut i = 0;
        while i < slice.len() {
            let stream = slice[i].stream.as_str();
            let readings = by_stream.and_then(|m| m.get(stream));
            let mut latest: Option<(Time, &Value)> = None;
            while i < slice.len() && slice[i].stream == stream {
                let b = &slice[i];
                i += 1;
                let cover = reads.intersect(&b.span);
                if cover.is_empty() {
                    continue;
                }
                inputs.push(Input {
                    role: name.to_owned(),
                    stream: b.stream.clone(),
                    context: b.context.clone(),
                    reads,
                    covers: cover,
                    port: None,
                });
                let Some(readings) = readings else {
                    continue;
                };
                if is_latest {
                    // Spans for one stream are sorted ascending, so any reading
                    // in a later span is strictly newer than earlier spans.
                    if let Some((&time, value)) = readings.range(cover.start..cover.end).next_back()
                    {
                        latest = Some((time, value));
                    }
                } else {
                    rows.extend(
                        readings
                            .range(cover.start..cover.end)
                            .map(|(&time, value)| Reading {
                                role: name.to_owned(),
                                stream: b.stream.clone(),
                                time,
                                value: value.clone(),
                            }),
                    );
                }
            }
            if let Some((time, value)) = latest {
                rows.push(Reading {
                    role: name.to_owned(),
                    stream: stream.to_owned(),
                    time,
                    value: value.clone(),
                });
            }
        }
    }
    (rows, inputs)
}

/// The rows of `state` that an own-ports role reads at `t`: those in
/// `reads` for a `Span`, the latest there for a `Latest`.
#[cfg(feature = "testing")]
fn own_rows<'s>(
    spec: &RoleSpec,
    reads: Interval,
    rows: Option<&'s BTreeMap<Time, Value>>,
) -> Vec<(Time, &'s Value)> {
    let Some(rows) = rows else {
        return Vec::new();
    };
    let mut found = rows.range(reads.start..reads.end).map(|(t, v)| (*t, v));
    match spec.reach {
        Reach::Span { .. } => found.collect(),
        Reach::Latest { .. } => found.next_back().into_iter().collect(),
    }
}

/// The inputs of window `t` of `instance` through own-ports roles: one per
/// port a role reads, on the stream the instance owns there, covering all
/// the role reads.
pub(crate) fn own_inputs(context: &Context, instance: &str, t: Time) -> Vec<Input> {
    let window = &context.template().window;
    let outputs = &context.instance(instance).expect("an instance").outputs;
    let mut inputs = Vec::new();
    for (name, spec, ports) in context.own_roles() {
        let reads = window.reads(&spec.role(), t);
        for port in ports {
            inputs.push(Input {
                role: name.to_owned(),
                stream: outputs[port].clone(),
                context: String::new(),
                reads,
                covers: reads,
                port: Some(port.clone()),
            });
        }
    }
    inputs
}

/// What window `t` of `instance` reads through own-ports roles, from
/// `state`: the instance's output by port.
#[cfg(feature = "testing")]
pub(crate) fn own(
    context: &Context,
    instance: &str,
    t: Time,
    state: &BTreeMap<String, BTreeMap<Time, Value>>,
) -> (Vec<Reading>, Vec<Input>) {
    let inputs = own_inputs(context, instance, t);
    let rows = inputs
        .iter()
        .flat_map(|input| {
            let spec: &RoleSpec = &context.template().roles[&input.role];
            let port = input.port.as_ref().expect("a port");
            own_rows(spec, input.reads, state.get(port))
                .into_iter()
                .map(|(time, value)| Reading {
                    role: input.role.clone(),
                    stream: input.stream.clone(),
                    time,
                    value: value.clone(),
                })
        })
        .collect();
    (rows, inputs)
}

/// The call for window `t` of `instance`, given what its own-ports roles
/// read.
#[cfg(feature = "testing")]
pub(crate) fn call<'a>(
    prepared: &Prepared<'a>,
    instance: &'a str,
    t: Time,
    own_view: (Vec<Reading>, Vec<Input>),
) -> WindowCall<'a> {
    let context = prepared.context;
    let (mut rows, mut inputs) = bound(prepared, instance, t);
    rows.extend(own_view.0);
    inputs.extend(own_view.1);
    rows.sort_by(|a, b| (&a.role, &a.stream, a.time).cmp(&(&b.role, &b.stream, b.time)));
    inputs.sort();
    WindowCall {
        template: context.id(),
        instance,
        parameters: &context.instance(instance).expect("an instance").parameters,
        anchor: t,
        body: context.template().window.body(t),
        rows,
        inputs,
    }
}

/// Whether window `t` of `instance` exists: a driving role has a reading
/// in what it reads, or, at instant anchors, at `t` itself.
pub(crate) fn exists(prepared: &Prepared, instance: &str, t: Time) -> bool {
    let Some(by_role) = prepared.rows.get(instance) else {
        return false;
    };
    let context = prepared.context;
    let window = &context.template().window;
    let instant = matches!(window.anchors(), Anchors::Instant);
    let bindings = &context.instance(instance).expect("an instance").bindings;
    for (name, spec) in context.bound_roles() {
        if !spec.driving {
            continue;
        }
        let Some(by_stream) = by_role.get(name) else {
            continue;
        };
        let reads = window.reads(&spec.role(), t);
        for b in role_bindings(bindings, name) {
            let cover = reads.intersect(&b.span);
            if cover.is_empty() {
                continue;
            }
            let Some(readings) = by_stream.get(&b.stream) else {
                continue;
            };
            if instant {
                if cover.contains(t) && readings.contains_key(&t) {
                    return true;
                }
            } else if readings.range(cover.start..cover.end).next().is_some() {
                return true;
            }
        }
    }
    false
}
