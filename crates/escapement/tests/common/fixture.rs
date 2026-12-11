//! Small plans for the fixed cases, run by closures: sums, counts and
//! running totals, any of which can be made to raise.

use crate::support::exec::MODULE;
use escapement::exec::WindowCall;
use escapement::exec::reference::{PerWindow, Ports, Raise, Reference};
use escapement::geometry::Time;
use escapement::geometry::{Interval, Window};
use escapement::plan::{
    Binding, Function, Instance, InstanceId, Json, Object, Plan, RoleSpec, Template,
};
use escapement::series::Value;
use escapement::{Engine, Executors, Range, Read, Receipt, RequestId, Row, Snapshot};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

pub fn crash_duck(path: &std::path::Path, before: bool) -> ! {
    use escapement::store::{DuckStore, Options};
    let store = Arc::new(DuckStore::open(path, &Options::default()).unwrap());
    let hook = store.clone();
    let store = super::faulty::Faulty::with_publisher(store, move |epoch, publication| {
        hook.publish_with(epoch, publication, &mut || {
            if before {
                std::process::exit(73);
            }
            Ok(())
        })?;
        std::process::exit(74);
    });
    let engine =
        Engine::open(store, executors(&Raising::default()), super::settings(true)).unwrap();
    engine.step().unwrap();
    panic!("expected exit during publication");
}

/// The instance keys whose windows raise, shared with the executor.
#[derive(Clone, Default)]
pub struct Raising(Arc<Mutex<BTreeSet<String>>>);

impl Raising {
    pub fn set(&self, key: &str, on: bool) {
        let mut keys = self.0.lock().unwrap();
        if on {
            keys.insert(key.into());
        } else {
            keys.remove(key);
        }
    }

    fn check(&self, call: &WindowCall) -> Result<(), Raise> {
        if self.0.lock().unwrap().contains(call.instance) {
            return Err(Raise::Raised(format!(
                "{} raised at {}",
                call.instance, call.anchor
            )));
        }
        let within = call.parameters.get("raise_in").and_then(Json::as_array);
        if let Some([from, to]) = within.map(Vec::as_slice)
            && let (Some(from), Some(to)) = (from.as_i64(), to.as_i64())
            && from <= call.anchor
            && call.anchor < to
        {
            return Err(Raise::Raised(format!(
                "{} raised at {}",
                call.instance, call.anchor
            )));
        }
        Ok(())
    }
}

fn numbers<'a>(call: &'a WindowCall<'_>) -> impl Iterator<Item = f64> + 'a {
    call.rows.iter().filter_map(|r| r.value.as_number())
}

fn one(port: &str, time: Time, x: f64) -> Ports {
    [(
        port.to_string(),
        vec![(time, escapement::exec::Value::Number(x))],
    )]
    .into()
}

/// The functions, by name:
///
/// - `sum`: the sum of the numbers a window reads, on `p` at the start of
///   its body; nothing for a window that reads none.
/// - `count`: how many readings a window reads, numbers and text, on `p`.
/// - `max`: the largest number, on `p`; nothing with none.
/// - `split`: the sum on `lo` and the count on `hi`, both at the start.
/// - `copy`: each number read, on `p`, at its own time.
/// - `total`: a running total: the sum of the window's numbers from bound
///   roles plus the newest earlier total from `prev`, on `p`.
pub fn executors(raising: &Raising) -> Executors {
    let f = |r: &Raising, body: fn(&WindowCall) -> Ports| -> PerWindow {
        let r = r.clone();
        Arc::new(move |call| {
            r.check(call)?;
            Ok(body(call))
        })
    };
    let reference = Reference::new()
        .per_window(
            MODULE,
            "sum",
            f(raising, |c| {
                let found: Vec<f64> = numbers(c).collect();
                if found.is_empty() {
                    return [("p".into(), Vec::new())].into();
                }
                one("p", c.body.start, found.iter().sum())
            }),
        )
        .per_window(
            MODULE,
            "count",
            f(raising, |c| one("p", c.body.start, c.rows.len() as f64)),
        )
        .per_window(
            MODULE,
            "max",
            f(raising, |c| match numbers(c).reduce(f64::max) {
                Some(x) => one("p", c.body.start, x),
                None => [("p".into(), Vec::new())].into(),
            }),
        )
        .per_window(
            MODULE,
            "split",
            f(raising, |c| {
                let mut ports = one("lo", c.body.start, numbers(c).sum());
                ports.extend(one("hi", c.body.start, c.rows.len() as f64));
                ports
            }),
        )
        .per_window(
            MODULE,
            "copy",
            f(raising, |c| {
                let rows = c
                    .rows
                    .iter()
                    .filter(|r| c.body.contains(r.time))
                    .filter_map(|r| {
                        Some((
                            r.time,
                            escapement::exec::Value::Number(r.value.as_number()?),
                        ))
                    })
                    .collect();
                [("p".to_string(), rows)].into()
            }),
        )
        .per_window(
            MODULE,
            "total",
            f(raising, |c| {
                let prev: f64 = c
                    .rows
                    .iter()
                    .filter(|r| r.role == "prev")
                    .filter_map(|r| r.value.as_number())
                    .next_back()
                    .unwrap_or(0.0);
                let own: f64 = c
                    .rows
                    .iter()
                    .filter(|r| r.role != "prev")
                    .filter_map(|r| r.value.as_number())
                    .sum();
                one("p", c.anchor, prev + own)
            }),
        );
    Executors::shared(Arc::new(reference))
}

/// A plan built a template and an instance at a time.
#[derive(Clone, Debug, Default)]
pub struct Builder(pub Plan);

impl Builder {
    pub fn new() -> Self {
        Self::default()
    }

    /// A template calling `function` per window.
    pub fn template(
        mut self,
        id: &str,
        function: &str,
        window: Window,
        roles: &[(&str, RoleSpec)],
        ports: &[&str],
    ) -> Self {
        self.0.templates.insert(
            id.into(),
            Template {
                function: Function {
                    module: MODULE.into(),
                    name: function.into(),
                    digest: format!("{function}-1"),
                },
                window,
                roles: roles
                    .iter()
                    .map(|(n, r)| (n.to_string(), r.clone()))
                    .collect(),
                ports: ports.iter().map(|p| p.to_string()).collect(),
                annotations: Json::Null,
            },
        );
        self
    }

    /// Changes template `id`'s function version, which redefines it.
    pub fn version(mut self, id: &str, digest: &str) -> Self {
        self.0.templates.get_mut(id).unwrap().function.digest = digest.into();
        self
    }

    /// An instance of `template` with its outputs, port to stream, and its
    /// bindings, role to stream over every time.
    pub fn instance(
        self,
        template: &str,
        key: &str,
        outputs: &[(&str, &str)],
        bindings: &[(&str, &str)],
    ) -> Self {
        let spans: Vec<(&str, &str, Interval)> = bindings
            .iter()
            .map(|(r, s)| (*r, *s, Interval::ALL))
            .collect();
        self.instance_over(template, key, outputs, &spans, Object::new())
    }

    /// [`Builder::instance`], with each binding's span and parameters.
    pub fn instance_over(
        mut self,
        template: &str,
        key: &str,
        outputs: &[(&str, &str)],
        bindings: &[(&str, &str, Interval)],
        parameters: Object,
    ) -> Self {
        let id = InstanceId::new(template, key);
        self.0.instances.insert(
            id.clone(),
            Instance {
                outputs: outputs
                    .iter()
                    .map(|(p, s)| (p.to_string(), s.to_string()))
                    .collect(),
                parameters,
                ..Instance::default()
            },
        );
        for (role, stream, span) in bindings {
            let mut b = Binding::new(id.clone(), *role, *stream);
            b.span = *span;
            self.0.bindings.insert(b);
        }
        self
    }

    /// Sets a parameter of instance `template/key`.
    pub fn parameter(mut self, template: &str, key: &str, name: &str, value: Json) -> Self {
        let id = InstanceId::new(template, key);
        self.0
            .instances
            .get_mut(&id)
            .unwrap()
            .parameters
            .insert(name.into(), value);
        self
    }

    pub fn build(self) -> Plan {
        self.0
    }
}

/// One template, `t`, summing `src` into `out` in buckets of 10.
pub fn sums() -> Plan {
    Builder::new()
        .template(
            "t",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .build()
}

pub fn put(stream: &str, time: Time, x: f64) -> Row {
    Row {
        stream: stream.into(),
        time,
        value: Some(Value::Number(x)),
    }
}

pub fn text(stream: &str, time: Time, s: &str) -> Row {
    Row {
        stream: stream.into(),
        time,
        value: Some(Value::Text(s.into())),
    }
}

pub fn delete(stream: &str, time: Time) -> Row {
    Row {
        stream: stream.into(),
        time,
        value: None,
    }
}

pub fn activate(engine: &Engine, id: &str, plan: Plan) -> Receipt {
    engine
        .activate(RequestId::new("admin", id), plan, Vec::new())
        .unwrap()
}

/// For an engine with threads: waits for the pass that reflects
/// `receipt`, then for the build passes after it, until no instance
/// without a failure has a record. The snapshot then. An activation's
/// new and redefined instances build in build passes after its own pass,
/// which only gives them records.
pub fn built(engine: &Engine, receipt: Receipt) -> Snapshot {
    engine
        .snapshot_after(receipt, std::time::Duration::from_secs(10))
        .unwrap();
    assert!(
        crate::common::eventually(10, || engine.status().backfilling.is_none()),
        "{:?}",
        engine.status()
    );
    engine.snapshot()
}

pub fn write(engine: &Engine, id: &str, rows: Vec<Row>) -> Receipt {
    engine
        .write(RequestId::new("probe", id), Vec::new(), rows)
        .unwrap()
}

pub fn evaluated(engine: &Engine, template: &str, key: &str) -> u64 {
    let epoch = engine.snapshot().epoch();
    let records = engine.epochs(epoch - 1, 1).unwrap();
    let report = records[0]
        .note
        .as_ref()
        .unwrap()
        .report
        .as_object()
        .unwrap();
    let id = InstanceId::new(template, key).to_string();
    report["instances"]
        .as_object()
        .unwrap()
        .get(&id)
        .map(|v| v.as_object().unwrap()["evaluated"].as_u64().unwrap())
        .unwrap_or(0)
}

pub fn random(seed: u64) -> impl FnMut() -> u64 {
    let mut state = seed;
    move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 20
    }
}

/// Every reading of `stream` at the snapshot.
pub fn series(snapshot: &Snapshot, stream: &str) -> Vec<(Time, Value)> {
    read(snapshot, stream, Range::ALL)
}

/// The readings of `stream` in `range`.
pub fn read(snapshot: &Snapshot, stream: &str, range: Range) -> Vec<(Time, Value)> {
    let batches = snapshot
        .read(&Read {
            streams: &[stream],
            range,
            limit: None,
            newest_first: false,
            values: None,
        })
        .unwrap();
    let mut out = Vec::new();
    for batch in batches {
        out.extend(
            super::decode(&batch.unwrap())
                .into_iter()
                .map(|(_, t, v)| (t, v)),
        );
    }
    out
}

/// The numbers of `stream`, by time.
pub fn numbers_of(snapshot: &Snapshot, stream: &str) -> Vec<(Time, f64)> {
    series(snapshot, stream)
        .into_iter()
        .map(|(t, v)| match v {
            Value::Number(x) => (t, x),
            Value::Text(_) => panic!("{stream} has text at {t}"),
        })
        .collect()
}
