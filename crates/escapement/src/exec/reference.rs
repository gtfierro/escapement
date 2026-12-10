//! An executor that runs Rust closures by the rules of a run: the oracle
//! the Python worker is held to, and what the engine's own tests evaluate
//! with. It is written to be plainly right, not fast.

use crate::exec::run::Prepared;
use crate::exec::window::{self, WindowCall};
use crate::exec::{
    Attempt, Executor, Failure, FailureKind, Outcome, OutputRow, Result, Run, RunResult, Value,
    check,
};
use crate::geometry::Time;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// What a per-window function returns: rows by port.
pub type Ports = BTreeMap<String, Vec<(Time, Value)>>;

/// How a closure fails.
#[derive(Clone, Debug, PartialEq)]
pub enum Raise {
    /// The function raised, for this window.
    Raised(String),
    /// The whole run fails, as a crash or a timeout would.
    Run(Failure),
}

/// A per-window function.
pub type PerWindow = Arc<dyn Fn(&WindowCall) -> std::result::Result<Ports, Raise> + Send + Sync>;

/// Rust closures by module and name.
#[derive(Clone, Default)]
pub struct Reference {
    functions: BTreeMap<(String, String), PerWindow>,
}

impl Reference {
    /// No functions.
    pub fn new() -> Self {
        Self::default()
    }

    /// With `f` as the per-window function `module:name`.
    pub fn per_window(mut self, module: &str, name: &str, f: PerWindow) -> Self {
        self.functions.insert((module.into(), name.into()), f);
        self
    }
}

impl Executor for Reference {
    fn evaluate(&self, run: &Run) -> Result<Attempt> {
        let prepared = Prepared::new(run)?;
        let function = &prepared.context.template().function;
        let Some(f) = self
            .functions
            .get(&(function.module.clone(), function.name.clone()))
        else {
            return Ok(Attempt::Failed(Failure::new(
                FailureKind::Load,
                format!("no function {}:{}", function.module, function.name),
            )));
        };
        Ok(per_window(&prepared, f))
    }

    /// One: it evaluates on the caller's thread, so runs are packed by the
    /// row budget alone, and the tests that use it see runs of several
    /// instances.
    fn parallelism(&self) -> usize {
        1
    }
}

fn checked(prepared: &Prepared, t: Time, ports: &Ports) -> std::result::Result<(), String> {
    let context = prepared.context;
    check::ports(context, ports.keys())?;
    check::rows(
        context,
        &BTreeSet::from([t]),
        ports
            .iter()
            .flat_map(|(p, rows)| rows.iter().map(move |(t, v)| (p.as_str(), *t, v))),
    )
}

fn rows_of(instance: &str, ports: Ports) -> impl Iterator<Item = OutputRow> + '_ {
    ports.into_iter().flat_map(move |(port, rows)| {
        rows.into_iter().map(move |(time, value)| OutputRow {
            instance: instance.to_owned(),
            port: port.clone(),
            time,
            value,
        })
    })
}

/// How one instance fared, or a failure of the whole run.
type Evaluated = std::result::Result<(Outcome, Vec<OutputRow>), Failure>;

fn per_window(prepared: &Prepared, f: &PerWindow) -> Attempt {
    let own = prepared.context.own_roles().next().is_some();
    let mut outcomes = BTreeMap::new();
    let mut outputs = Vec::new();
    for (instance, anchors) in &prepared.windows {
        let evaluated = if own {
            own_instance(prepared, f, instance, anchors)
        } else {
            plain_instance(prepared, f, instance, anchors)
        };
        match evaluated {
            Ok((outcome, rows)) => {
                outputs.extend(rows);
                outcomes.insert(instance.clone(), outcome);
            }
            Err(failure) => return Attempt::Failed(failure),
        }
    }
    finish(outcomes, outputs)
}

/// Every window, independently. Every failing window is recorded.
fn plain_instance(
    prepared: &Prepared,
    f: &PerWindow,
    instance: &str,
    anchors: &BTreeMap<Time, bool>,
) -> Evaluated {
    let mut failed: Vec<(Time, Failure)> = Vec::new();
    let mut rows = Vec::new();
    for &t in anchors.keys() {
        let call = window::call(prepared, instance, t, Default::default());
        match f(&call) {
            Err(Raise::Run(failure)) => return Err(failure),
            Err(Raise::Raised(message)) => {
                failed.push((t, Failure::new(FailureKind::Raised, message)));
            }
            Ok(ports) => match checked(prepared, t, &ports) {
                Err(message) => failed.push((t, Failure::new(FailureKind::Invalid, message))),
                Ok(()) => rows.extend(rows_of(instance, ports)),
            },
        }
    }
    Ok(match failed.first() {
        None => (
            Outcome::Done {
                evaluated: anchors.keys().copied().collect(),
            },
            rows,
        ),
        Some((_, failure)) => (
            Outcome::Failed {
                failure: failure.clone(),
                windows: failed.iter().map(|(t, _)| *t).collect(),
            },
            Vec::new(),
        ),
    })
}

/// Windows in anchor order, each reading the output of those before it,
/// skipping a window that is not direct when what it reads is unchanged.
/// The first failure stops the instance: later windows read its output.
fn own_instance(
    prepared: &Prepared,
    f: &PerWindow,
    instance: &str,
    anchors: &BTreeMap<Time, bool>,
) -> Evaluated {
    let context = prepared.context;
    let window = &context.template().window;
    let read_ports = context.read_ports();
    let mut state: BTreeMap<String, BTreeMap<Time, Value>> = read_ports
        .iter()
        .map(|p| {
            let stored = prepared
                .stored
                .get(&(instance.to_owned(), p.clone()))
                .cloned()
                .unwrap_or_default();
            (p.clone(), stored)
        })
        .collect();
    let original = state.clone();
    let mut evaluated = Vec::new();
    let mut rows = Vec::new();
    for (&t, &direct) in anchors {
        let now = window::own(context, instance, t, &state);
        if !direct && now.0 == window::own(context, instance, t, &original).0 {
            continue;
        }
        let call = window::call(prepared, instance, t, now);
        let failed = |kind, message| {
            Ok((
                Outcome::Failed {
                    failure: Failure::new(kind, message),
                    windows: vec![t],
                },
                Vec::new(),
            ))
        };
        let ports = match f(&call) {
            Err(Raise::Run(failure)) => return Err(failure),
            Err(Raise::Raised(message)) => return failed(FailureKind::Raised, message),
            Ok(ports) => ports,
        };
        if let Err(message) = checked(prepared, t, &ports) {
            return failed(FailureKind::Invalid, message);
        }
        // The body is replaced as storage would replace it: a row equal to
        // the one there keeps the value there.
        let body = window.body(t);
        for port in &read_ports {
            let kept = state.get_mut(port).expect("a read port");
            let mut replaced: BTreeMap<Time, Value> = kept
                .range(body.start..body.end)
                .map(|(t, v)| (*t, v.clone()))
                .collect();
            for time in replaced.keys() {
                kept.remove(time);
            }
            for (time, value) in &ports[port] {
                let value = match replaced.remove(time) {
                    Some(old) if old == *value => old,
                    _ => value.clone(),
                };
                kept.insert(*time, value);
            }
        }
        evaluated.push(t);
        rows.extend(rows_of(instance, ports));
    }
    Ok((Outcome::Done { evaluated }, rows))
}

fn finish(instances: BTreeMap<String, Outcome>, mut outputs: Vec<OutputRow>) -> Attempt {
    outputs.sort_by(|a, b| (&a.instance, &a.port, a.time).cmp(&(&b.instance, &b.port, b.time)));
    Attempt::Finished(RunResult { outputs, instances })
}
