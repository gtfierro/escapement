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
                crate::common::exit_now(73);
            }
            Ok(())
        })?;
        crate::common::exit_now(74);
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

    /// Makes instance `template/key` active only at anchors in `active`.
    pub fn active(mut self, template: &str, key: &str, active: Interval) -> Self {
        let id = InstanceId::new(template, key);
        self.0.instances.get_mut(&id).unwrap().active = active;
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

/// For an engine with threads: the snapshot once the builds `receipt`
/// started are over ([`Engine::snapshot_built`]). An activation's new and
/// redefined instances build in build passes after its own pass, which
/// only gives them records.
pub fn built(engine: &Engine, receipt: Receipt) -> Snapshot {
    engine
        .snapshot_built(receipt, std::time::Duration::from_secs(10))
        .unwrap()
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

/// The source oracle's public API adapter. Its manual engine has no plan.
/// Driver and pass epochs may alternate, so only receipts identify Q1–Q5.
pub(crate) mod layout10 {
    use crate::common::{decode, reference, settings, versions};
    use crate::store::layout10_oracle::{Datum, Oracle, Write, hand_trace, seeded_trace};
    use escapement::geometry::IntervalSet;
    use escapement::store::{DuckStore, Options, StoragePolicy};
    use escapement::{Engine, Interval, Range, Read, RequestId, Row, Value, Values};
    use std::sync::Arc;

    fn value(datum: Datum) -> Value {
        match datum {
            Datum::Number(n) => Value::Number(n),
            Datum::Text(s) => Value::text(s),
        }
    }

    /// Submit a nonempty checkpoint on a manual engine with no pending
    /// requests. One request per operation keeps each range deletion in
    /// position, even after a put. The driver must publish them together.
    pub(crate) fn publish(engine: &Engine, model: &mut Oracle, writes: &[Write]) -> u64 {
        let start = engine.status();
        assert_eq!(start.pending(), 0);
        assert!(!writes.is_empty());
        let mut receipts = Vec::new();
        for (i, &write) in writes.iter().enumerate() {
            let (deletes, rows) = match write {
                Write::Put(time, datum) => (
                    vec![],
                    vec![Row {
                        stream: "s".into(),
                        time,
                        value: Some(value(datum)),
                    }],
                ),
                Write::Delete(a, b) => (vec![("s".into(), Interval::new(a, b))], vec![]),
            };
            let id = RequestId::new("layout10", format!("{}-{i}", start.accepted));
            receipts.push(engine.write(id, deletes, rows).unwrap());
        }
        engine.step().unwrap().expect("source publication");
        let applied = engine.epochs_of(&receipts).unwrap();
        let q = applied[0].expect("durable receipt");
        assert_eq!(applied, vec![Some(q); writes.len()]);
        let net = model.apply(q, writes);
        let notes = engine.epochs(q - 1, 1).unwrap();
        assert_eq!(notes[0].epoch, q);
        let report = &notes[0].note.as_ref().unwrap().report;
        assert_eq!(
            report["keys"].as_u64(),
            Some(net as u64),
            "Q={q} {writes:?}"
        );
        q
    }

    /// Compare logical answers at one retained checkpoint, independent
    /// of any settlement, file movement or reopen in the meantime.
    pub(crate) fn check(engine: &Engine, model: &Oracle, after: u64, through: u64) {
        let snapshot = engine.snapshot_at(through).unwrap();
        let rows: Vec<_> = model
            .rows(through)
            .into_iter()
            .map(|(t, v)| (t, value(v)))
            .collect();
        assert_eq!(super::series(&snapshot, "s"), rows, "rows at Q={through}");
        let last_number: Vec<_> = rows
            .iter()
            .rev()
            .find(|(_, v)| matches!(v, Value::Number(_)))
            .cloned()
            .into_iter()
            .collect();
        let found: Vec<_> = snapshot
            .read(&Read {
                streams: &["s", "s", "unknown"],
                range: Range::ALL,
                limit: Some(1),
                newest_first: true,
                values: Some(Values::Number),
            })
            .unwrap()
            .flat_map(|batch| decode(&batch.unwrap()))
            .map(|(_, t, v)| (t, v))
            .collect();
        assert_eq!(found, last_number, "numeric latest at Q={through}");
        let expected: Vec<_> = model
            .versions(through)
            .into_iter()
            .map(|(t, v, since, until)| ("s".to_owned(), t, value(v), since, until))
            .collect();
        assert_eq!(
            versions(&snapshot, Some(&["s"]), None),
            expected,
            "versions at Q={through}"
        );
        let times: IntervalSet = model
            .changed(after, through)
            .1
            .into_iter()
            .map(Interval::point)
            .collect();
        let changes = snapshot.changed_since(after, Some(&["s"])).unwrap();
        assert_eq!(
            changes.get("s").cloned().unwrap_or_default(),
            times,
            "changes in ({after},{through}]"
        );
    }

    /// Compare all source epochs after reopen, including historical reads
    /// from before a later replacement. Pass epochs are checked at the head.
    fn replay(trace: &[Vec<Write>], seal_after: Option<i64>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let options = Options {
            storage: StoragePolicy {
                partition_interval: 8,
                stream_groups: 2,
                seal_after,
                change_log_rows: 3,
                settlement_rows: 3,
            },
            // At 8ns, age 8 seals the negative span only, while age
            // zero permits sealing the open span on flush.
            hooks: escapement::store::Hooks::new(Arc::new(|| 8), Arc::new(|_| Ok(()))),
            ..Options::default()
        };
        let open = || {
            let store = DuckStore::open(&path, &options).unwrap();
            let mut manual = settings(true);
            manual.batch_rows = 2;
            Engine::open(Arc::new(store), reference(), manual).unwrap()
        };
        let mut engine = open();
        let mut model = Oracle::default();
        let mut checkpoints = vec![0];
        for (i, writes) in trace.iter().enumerate() {
            let q = publish(&engine, &mut model, writes);
            check(&engine, &model, *checkpoints.last().unwrap(), q);
            // Settle several complete epochs together, including a batch
            // larger than the cut budget, and compare the same logical view.
            if i % 3 == 0 || i + 1 == trace.len() {
                engine.flush().unwrap();
                let status = engine.status();
                assert_eq!((status.settled, status.change_log), (status.published, 0));
                if seal_after.is_none() {
                    assert_eq!(status.sealed_files, 0);
                }
                check(&engine, &model, *checkpoints.last().unwrap(), q);
            }
            checkpoints.push(q);
            if i + 1 == trace.len() / 2 || i + 1 == trace.len() {
                engine.close(false).unwrap();
                engine = open();
                for &checkpoint in &checkpoints {
                    check(&engine, &model, 0, checkpoint);
                }
                check(&engine, &model, q, engine.status().published);
            }
        }
        engine.close(false).unwrap();
    }

    /// Exercise real driver receipts and evaluator epochs. Manual step
    /// returns with no pass in flight, so its durable G is a safe cut.
    /// This fixture also covers the lower-level explicit store methods.
    #[test]
    fn manual_driver_crosses_sealed_and_native_spans() {
        use escapement::series::{Store, StreamKind};
        use escapement::store::Hooks;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("driver");
        let options = Options {
            storage: StoragePolicy {
                partition_interval: 8,
                seal_after: Some(1),
                ..Default::default()
            },
            hooks: Hooks::new(Arc::new(|| 1), Arc::new(|_| Ok(()))),
            ..Default::default()
        };
        let store = Arc::new(DuckStore::open(&path, &options).unwrap());
        let engine = Engine::open(store.clone(), reference(), settings(true)).unwrap();
        let mut model = Oracle::default();
        let mut checkpoints = Vec::new();
        for writes in hand_trace(0) {
            let q = publish(&engine, &mut model, &writes);
            let previous = checkpoints.last().copied().unwrap_or(0);
            checkpoints.push(q);
            check(&engine, &model, previous, q);
            let evaluated = store.evaluated().unwrap();
            assert!(evaluated >= q);
            store.settle(evaluated).unwrap();
            if checkpoints.len() == 1 {
                assert!(
                    store
                        .seal(StreamKind::Source, Interval::new(-8, 0), false)
                        .unwrap()
                );
                assert!(
                    !store
                        .seal(StreamKind::Source, Interval::new(0, 8), false)
                        .unwrap()
                );
            }
            store.collect_retired().unwrap();
            check(&engine, &model, previous, q);
            check(&engine, &model, 0, engine.status().published);
        }
        engine.close(false).unwrap();
        drop(store);
        let reopened = DuckStore::open(&path, &options).unwrap();
        let engine = Engine::open(Arc::new(reopened), reference(), settings(true)).unwrap();
        for q in checkpoints {
            check(&engine, &model, 0, q);
        }
        engine.close(false).unwrap();
    }

    /// Share seed selection between the longer source histories and the
    /// smaller lifecycle matrix. Both accept disjoint ranges for sharding.
    pub(crate) fn profile() -> (std::ops::Range<u64>, usize) {
        let (seeds, steps) = match std::env::var("ESCAPEMENT_LAYOUT10_PROFILE").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("smoke") => (1, 8),
            Ok("short") => (32, 100),
            Ok("extended") => (256, 100),
            bad => panic!("invalid ESCAPEMENT_LAYOUT10_PROFILE {bad:?}"),
        };
        // Each seed owns fresh directories. Disjoint half-open ranges let
        // a long validation run in parallel or resume at a failed seed.
        let range = match std::env::var("ESCAPEMENT_LAYOUT10_SEEDS") {
            Err(std::env::VarError::NotPresent) => 0..seeds,
            Ok(spec) => {
                let (lo, hi) = spec.split_once("..").expect("expected start..end");
                let range = lo.parse::<u64>().unwrap()..hi.parse::<u64>().unwrap();
                assert!(
                    !range.is_empty() && range.end <= seeds,
                    "invalid seed range {spec}"
                );
                range
            }
            Err(err) => panic!("invalid ESCAPEMENT_LAYOUT10_SEEDS: {err}"),
        };
        (range, steps)
    }

    #[test]
    fn disk_history_matches_hand_and_seeded_traces() {
        // Exercise a mixed layout and all three sealing policies through
        // engine flush, in addition to the raw-store crossing tests.
        replay(&hand_trace(0), Some(8));
        let (range, steps) = profile();
        for seed in range {
            let trace = seeded_trace(seed, steps);
            for age in [None, Some(0), Some(8)] {
                eprintln!("layout10 source replay seed={seed} steps={steps} seal_after={age:?}");
                replay(&trace, age);
                eprintln!("layout10 passed seed={seed} steps={steps} seal_after={age:?}");
            }
        }
    }
}
