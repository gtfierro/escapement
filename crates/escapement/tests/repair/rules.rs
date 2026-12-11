//! Fixed cases: which windows an epoch evaluates, when a failed instance
//! is retried, limits, and removal.

use crate::support::MemoryStore;
use crate::support::exec::MODULE;
use crate::support::repair::{Series, Write, changes, epoch, recompute, sources, stored};
use escapement::exec::reference::{PerWindow, Raise, Reference};
use escapement::exec::{Failure, FailureKind};
use escapement::geometry::{Interval, Time, Window};
use escapement::plan::{Binding, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template};
use escapement::repair::{Epoch, Evaluated, Limits, Settings, Status};
use escapement::series::{RecordError, Store, Value};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The mean of the numbers a window reads, on `p` at the body's start;
/// raising at anchors in the `raise_in` parameter's `[from, to)`.
fn mean() -> PerWindow {
    Arc::new(|call| {
        if let Some(r) = call.parameters.get("raise_in").and_then(Json::as_array) {
            let (from, to) = (r[0].as_i64().unwrap(), r[1].as_i64().unwrap());
            if from <= call.anchor && call.anchor < to {
                return Err(Raise::Raised(format!("raised at {}", call.anchor)));
            }
        }
        let xs: Vec<f64> = call
            .rows
            .iter()
            .filter(|r| r.role != "prev")
            .filter_map(|r| r.value.as_number())
            .collect();
        let previous: f64 = call
            .rows
            .iter()
            .filter(|r| r.role == "prev")
            .filter_map(|r| r.value.as_number())
            .sum();
        let m = xs.iter().sum::<f64>() / xs.len().max(1) as f64 + previous;
        Ok([(
            "p".to_string(),
            vec![(call.body.start, escapement::exec::Value::Number(m))],
        )]
        .into())
    })
}

fn functions() -> Reference {
    Reference::new().per_window(MODULE, "mean", mean())
}

fn template(own: bool) -> Template {
    let mut roles = vec![("x".to_string(), RoleSpec::span(0, 0))];
    if own {
        roles.push(("prev".to_string(), RoleSpec::latest(None).own_ports(["p"])));
    }
    Template {
        function: Function {
            module: MODULE.into(),
            name: "mean".into(),
            digest: "0".into(),
        },
        window: Window::buckets(0, 10).unwrap(),
        roles: roles.into_iter().collect(),
        ports: ["p".to_string()].into(),
        annotations: Json::Null,
    }
}

fn id(template: &str, key: &str) -> InstanceId {
    InstanceId::new(template, key)
}

fn out(id: &InstanceId) -> String {
    format!("out:{}/{}", id.template, id.key)
}

/// Adds instance `key` of `template` reading `streams` in role `x`.
fn add(plan: &mut Plan, template: &str, key: &str, streams: &[&str]) -> InstanceId {
    let i = id(template, key);
    plan.instances.insert(
        i.clone(),
        Instance {
            outputs: [("p".to_string(), out(&i))].into(),
            ..Instance::default()
        },
    );
    for s in streams {
        plan.bindings.insert(Binding::new(i.clone(), "x", *s));
    }
    i
}

/// `avg` reads `src:0`; `alarm` reads `avg`'s output.
fn chain() -> (Plan, InstanceId, InstanceId) {
    let mut plan = Plan::default();
    plan.templates.insert("avg".into(), template(false));
    plan.templates.insert("alarm".into(), template(false));
    let avg = add(&mut plan, "avg", "a", &["src:0"]);
    let alarm = add(&mut plan, "alarm", "a", &[&out(&avg)]);
    plan.validate().unwrap();
    (plan, avg, alarm)
}

/// A reading of 1.0 every 5 on each of `streams`, from 0 to 95.
fn every_five(streams: &[usize]) -> Vec<Write> {
    streams
        .iter()
        .flat_map(|n| (0..20).map(move |k| Write::Put(*n, k * 5, Value::Number(1.0))))
        .collect()
}

struct Case {
    store: MemoryStore,
    functions: Reference,
    settings: Settings,
    plan: Plan,
}

impl Case {
    /// `plan` activated with `writes`, on a store with the source streams.
    fn new(plan: Plan, writes: &[Write]) -> Self {
        Self::with(plan, writes, functions(), Settings::default())
    }

    fn with(plan: Plan, writes: &[Write], functions: Reference, settings: Settings) -> Self {
        let store = MemoryStore::new();
        sources(&store);
        let case = Self {
            store,
            functions,
            settings,
            plan,
        };
        let e = Epoch::new(changes(&case.store, writes)).activating(&case.plan);
        epoch(&case.store, &case.functions, &case.settings, e).unwrap();
        case
    }

    fn write(&self, writes: &[Write]) -> Evaluated {
        let e = Epoch::new(changes(&self.store, writes));
        epoch(&self.store, &self.functions, &self.settings, e)
            .unwrap()
            .0
    }

    fn activate(&mut self, plan: Plan, writes: &[Write]) -> Evaluated {
        self.plan = plan;
        let e = Epoch::new(changes(&self.store, writes)).activating(&self.plan);
        epoch(&self.store, &self.functions, &self.settings, e)
            .unwrap()
            .0
    }

    fn retry(&self, ids: &[&InstanceId]) -> Evaluated {
        let e = Epoch::new(changes(&self.store, &[])).retrying(ids.iter().map(|i| (*i).clone()));
        epoch(&self.store, &self.functions, &self.settings, e)
            .unwrap()
            .0
    }

    fn output(&self, id: &InstanceId) -> Series {
        stored(&self.store, self.store.published().unwrap(), &out(id))
    }

    /// Every output equals the oracle's.
    fn agrees(&self) {
        let n = self.store.published().unwrap();
        let expected = recompute(&self.store, &self.functions, &self.plan, n).unwrap();
        for (stream, series) in expected {
            assert_eq!(stored(&self.store, n, &stream), series, "{stream}");
        }
    }
}

/// The anchors `id` evaluated in the pass: none for an instance the pass
/// did not visit.
fn evaluated(built: &Evaluated, id: &InstanceId) -> Vec<Time> {
    built
        .report
        .instances
        .get(id)
        .map(|r| r.evaluated.clone())
        .unwrap_or_default()
}

/// What `id` did in the pass: `Current` for an instance it did not visit.
fn status(built: &Evaluated, id: &InstanceId) -> Status {
    built
        .report
        .instances
        .get(id)
        .map_or(Status::Current, |r| r.status)
}

fn with(plan: &Plan, id: &InstanceId, name: &str, value: Option<Json>) -> Plan {
    let mut plan = plan.clone();
    let parameters = &mut plan.instances.get_mut(id).unwrap().parameters;
    match value {
        Some(v) => parameters.insert(name.into(), v),
        None => parameters.remove(name),
    };
    plan
}

/// The design's end-to-end example: a correction re-evaluates one window,
/// and one downstream; a correction that leaves the mean as it was
/// re-evaluates one window and cuts off.
#[test]
fn a_correction_evaluates_one_window_and_cuts_off() {
    let (plan, avg, alarm) = chain();
    let case = Case::new(plan, &every_five(&[0]));
    let built = case.write(&[Write::Put(0, 15, Value::Number(3.0))]);
    assert_eq!(evaluated(&built, &avg), [10]);
    assert_eq!(evaluated(&built, &alarm), [10]);
    let built = case.write(&[
        Write::Put(0, 20, Value::Number(0.0)),
        Write::Put(0, 25, Value::Number(2.0)),
    ]);
    assert_eq!(evaluated(&built, &avg), [20]);
    assert_eq!(status(&built, &alarm), Status::Current);
    case.agrees();
}

/// A probe that moves to another instance on a date re-evaluates both,
/// from that date only.
#[test]
fn a_probe_moving_on_a_date_evaluates_both_over_the_moved_span() {
    let mut plan = Plan::default();
    plan.templates.insert("avg".into(), template(false));
    let a = add(&mut plan, "avg", "a", &["src:0", "src:1"]);
    let b = add(&mut plan, "avg", "b", &["src:2"]);
    let mut case = Case::new(plan.clone(), &every_five(&[0, 1, 2]));
    let moved = Binding::new(a.clone(), "x", "src:1");
    plan.bindings.remove(&moved);
    plan.bindings
        .insert(moved.clone().during(Interval::new(i64::MIN, 50)));
    plan.bindings
        .insert(Binding::new(b.clone(), "x", "src:1").during(Interval::new(50, i64::MAX)));
    let built = case.activate(plan, &[]);
    assert_eq!(evaluated(&built, &a), [50, 60, 70, 80, 90]);
    assert_eq!(evaluated(&built, &b), [50, 60, 70, 80, 90]);
    case.agrees();
}

/// A deletion that leaves a window without readings retracts its output,
/// and downstream the same.
#[test]
fn a_deletion_retracts_a_window_that_stops_existing() {
    let (plan, avg, alarm) = chain();
    let case = Case::new(plan, &every_five(&[0]));
    assert!(case.output(&avg).contains_key(&30));
    let built = case.write(&[Write::Delete(0, 30, 10)]);
    assert_eq!(status(&built, &avg), Status::Evaluated);
    assert_eq!(evaluated(&built, &avg), Vec::<Time>::new());
    assert!(!case.output(&avg).contains_key(&30));
    assert!(!case.output(&alarm).contains_key(&30));
    case.agrees();
}

/// A redefinition re-evaluates every window of the instance; output that
/// comes back the same dirties nothing downstream.
#[test]
fn a_redefinition_evaluates_every_window() {
    let (plan, avg, alarm) = chain();
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let before = case.output(&alarm);
    let built = case.activate(with(&plan, &avg, "unused", Some(Json::from(1))), &[]);
    assert_eq!(
        evaluated(&built, &avg),
        (0..10).map(|k| k * 10).collect::<Vec<_>>()
    );
    // Held behind the build, then brought forward: its input's rows since
    // the record's `reflects` include those the first build wrote, so it
    // evaluates again, and writes nothing.
    assert_ne!(status(&built, &alarm), Status::Failed);
    assert_eq!(case.output(&alarm), before);
    case.agrees();
}

/// A failed instance keeps its output and holds its reader; it is retried
/// when a failed window's input changes, on request, and when an
/// activation changes it, and not on unrelated changes.
#[test]
fn retries_follow_the_rule() {
    let (plan, avg, alarm) = chain();
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let before = case.output(&avg);
    // Fails at window 30 on redefinition; the reader is held.
    let failing = with(&plan, &avg, "raise_in", Some(Json::from(vec![30, 31])));
    let built = case.activate(failing.clone(), &[]);
    assert_eq!(status(&built, &avg), Status::Failed);
    assert_eq!(status(&built, &alarm), Status::Held);
    let records = case
        .store
        .maintenance(case.store.published().unwrap())
        .unwrap();
    match &records[&avg].error {
        Some(RecordError::Failed { kind, windows, .. }) => {
            assert_eq!(kind, "raised");
            assert_eq!(windows, &Interval::new(30, 31).into());
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(records[&alarm].error, None);
    assert_eq!(case.output(&avg), before);
    // Unrelated: kept, and the reader, which nothing reached, is not
    // visited.
    let built = case.write(&[Write::Put(0, 75, Value::Number(4.0))]);
    assert_eq!(status(&built, &avg), Status::Kept);
    assert!(!built.report.instances.contains_key(&alarm));
    // A change in the failed window: retried, and fails again.
    let built = case.write(&[Write::Put(0, 35, Value::Number(4.0))]);
    assert_eq!(status(&built, &avg), Status::Failed);
    assert!(built.report.instances[&avg].runs > 0);
    // On request.
    let built = case.retry(&[&avg]);
    assert_eq!(status(&built, &avg), Status::Failed);
    // An activation that lifts the failure: recovered, and the reader
    // catches up in the same epoch.
    let built = case.activate(plan, &[]);
    assert_eq!(status(&built, &avg), Status::Evaluated);
    assert_eq!(status(&built, &alarm), Status::Evaluated);
    assert!(
        case.store
            .maintenance(case.store.published().unwrap())
            .unwrap()
            .is_empty()
    );
    case.agrees();
}

/// An instance that reads its own output is retried on a change before
/// its failed window, and not on one after it.
#[test]
fn an_own_ports_instance_is_retried_on_a_change_before_its_failure() {
    let mut plan = Plan::default();
    plan.templates.insert("total".into(), template(true));
    let total = add(&mut plan, "total", "a", &["src:0"]);
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let failing = with(&plan, &total, "raise_in", Some(Json::from(vec![50, 51])));
    let built = case.activate(failing, &[]);
    assert_eq!(status(&built, &total), Status::Failed);
    let built = case.write(&[Write::Put(0, 95, Value::Number(2.0))]);
    assert_eq!(status(&built, &total), Status::Kept);
    let built = case.write(&[Write::Put(0, 20, Value::Number(2.0))]);
    assert_eq!(status(&built, &total), Status::Failed);
    case.activate(plan, &[]);
    case.agrees();
}

/// 1.0 when a number the window reads is above 30, else 0.0, on `p` at the
/// body's start.
fn high() -> PerWindow {
    Arc::new(|call| {
        let above = call
            .rows
            .iter()
            .filter_map(|r| r.value.as_number())
            .any(|x| x > 30.0);
        let x = if above { 1.0 } else { 0.0 };
        Ok([(
            "p".to_string(),
            vec![(call.body.start, escapement::exec::Value::Number(x))],
        )]
        .into())
    })
}

/// The tank example (docs/evaluator-design.md, section 3). A late probe
/// reading is a source epoch that holds only that reading and leaves the
/// cursor where it was; one pass after it evaluates the tank mean's window
/// and the alarm's, commits the new mean, writes nothing for the alarm,
/// whose output did not change, and moves the cursor to the source epoch.
#[test]
fn the_tank_example_takes_one_pass() {
    let (mut plan, mean, alarm) = chain();
    plan.templates.get_mut("alarm").unwrap().function.name = "high".into();
    let functions = functions().per_window(MODULE, "high", high());
    let case = Case::with(
        plan,
        &[Write::Put(0, 2, Value::Number(21.0))],
        functions,
        Settings::default(),
    );
    // Epoch 1 adds the source streams and epoch 2 activates the plan,
    // both source epochs; the live pass over them is epoch 3, which gives
    // both instances records, and the build pass that builds them is
    // epoch 4. (The design's picture starts at G = 2 with the late reading
    // in epoch 3, which leaves out the epochs of the passes.)
    let store = &case.store;
    assert_eq!(
        (store.published().unwrap(), store.evaluated().unwrap()),
        (4, 2)
    );
    assert_eq!(case.output(&mean), [(0, Value::Number(21.0))].into());
    assert_eq!(case.output(&alarm), [(0, Value::Number(0.0))].into());

    let pass = case.write(&[Write::Put(0, 8, Value::Number(29.0))]);
    // Epoch 5 holds only the late reading, and the cursor it found.
    let changed = store.changed_since(4, 5).unwrap();
    let probe = store.streams().unwrap().id("src:0").unwrap();
    assert_eq!(changed.keys().collect::<Vec<_>>(), [&probe]);
    assert_eq!(changed[&probe].1, Interval::point(8).into());
    assert_eq!(store.epochs(4, 1).unwrap()[0].evaluated, 2);
    assert_eq!(
        stored(store, 5, &out(&mean)),
        [(0, Value::Number(21.0))].into()
    );
    // Epoch 6 is the pass, from G = 2 through H = 5.
    assert_eq!(
        (store.published().unwrap(), store.evaluated().unwrap()),
        (6, 5)
    );
    assert_eq!((pass.pass.after, pass.pass.through), (2, 5));
    assert_eq!(case.output(&mean), [(0, Value::Number(25.0))].into());
    let report = &pass.report.instances;
    assert_eq!(report.keys().collect::<Vec<_>>(), [&alarm, &mean]);
    assert_eq!(
        (report[&mean].status, report[&mean].evaluated.clone()),
        (Status::Evaluated, vec![0])
    );
    assert_eq!(
        (report[&alarm].status, report[&alarm].evaluated.clone()),
        (Status::Evaluated, vec![0])
    );
    // The alarm wrote nothing.
    assert_eq!(pass.changed, [mean.clone()].into());
    assert_eq!(
        store
            .changed_since(5, 6)
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        store
            .streams()
            .unwrap()
            .id(&out(&mean))
            .as_ref()
            .into_iter()
            .collect::<Vec<_>>()
    );
    case.agrees();
}

/// A crash is retried once in the same epoch, for that instance alone.
#[test]
fn a_crash_is_retried_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let crash_once = {
        let calls = calls.clone();
        let mean = mean();
        let f: PerWindow = Arc::new(move |call| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(Raise::Run(Failure::new(FailureKind::Crashed, "once")));
            }
            mean(call)
        });
        f
    };
    let (plan, avg, _) = chain();
    let functions = Reference::new().per_window(MODULE, "mean", crash_once);
    let case = Case::with(plan, &[], functions, Settings::default());
    let built = case.write(&[Write::Put(0, 5, Value::Number(1.0))]);
    assert_eq!(status(&built, &avg), Status::Evaluated);
    assert_eq!(built.report.instances[&avg].runs, 2);

    // One that always crashes is recorded after the second attempt, over
    // the range of the windows it had to evaluate.
    let always: PerWindow =
        Arc::new(|_| Err(Raise::Run(Failure::new(FailureKind::Crashed, "always"))));
    let (plan, avg, _) = chain();
    let functions = Reference::new().per_window(MODULE, "mean", always);
    let case = Case::with(plan, &[], functions, Settings::default());
    let built = case.write(&[
        Write::Put(0, 5, Value::Number(1.0)),
        Write::Put(0, 25, Value::Number(1.0)),
    ]);
    assert_eq!(status(&built, &avg), Status::Failed);
    assert_eq!(built.report.instances[&avg].runs, 2);
    match &built.records[&avg].as_ref().unwrap().error {
        Some(RecordError::Failed { kind, windows, .. }) => {
            assert_eq!(kind, "crashed");
            assert_eq!(windows, &Interval::new(0, 21).into());
        }
        other => panic!("{other:?}"),
    }
}

/// Each limit, exceeded, fails only that instance, and publishes nothing
/// of its work.
#[test]
fn limits_fail_only_their_instance() {
    for limits in [
        Limits {
            windows: 3,
            ..Limits::default()
        },
        Limits {
            input_rows: 3,
            ..Limits::default()
        },
        Limits {
            output_rows: 3,
            ..Limits::default()
        },
    ] {
        let mut plan = Plan::default();
        plan.templates.insert("avg".into(), template(false));
        let big = add(&mut plan, "avg", "big", &["src:0"]);
        let small = add(&mut plan, "avg", "small", &["src:1"]);
        let settings = Settings {
            limits,
            ..Settings::default()
        };
        let case = Case::with(plan, &[], functions(), settings);
        let mut writes = every_five(&[0]);
        writes.push(Write::Put(1, 5, Value::Number(1.0)));
        let built = case.write(&writes);
        assert_eq!(status(&built, &big), Status::Failed, "{limits:?}");
        assert_eq!(status(&built, &small), Status::Evaluated, "{limits:?}");
        match &built.records[&big].as_ref().unwrap().error {
            Some(RecordError::Failed { kind, message, .. }) => {
                assert_eq!(kind, "limit");
                assert!(message.contains("limit of 3"), "{message}");
            }
            other => panic!("{other:?}"),
        }
        assert!(case.output(&big).is_empty());
        assert_eq!(case.output(&small).len(), 1);
    }
}

/// A removed instance is reported removed by the pass after its
/// activation. The activation itself ends its record; its output is not
/// retracted, and stays stored for the read rule to hide
/// (`a_removed_instances_stream_reads_empty_from_its_removal`).
#[test]
fn a_removed_instance_keeps_its_output_and_loses_its_record() {
    let (plan, avg, alarm) = chain();
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let failing = with(&plan, &avg, "raise_in", Some(Json::from(vec![0, 100])));
    case.activate(failing.clone(), &[Write::Put(0, 15, Value::Number(3.0))]);
    let n = case.store.published().unwrap();
    assert!(case.store.maintenance(n).unwrap().contains_key(&alarm));
    let kept = stored(&case.store, n, &out(&alarm));
    assert!(!kept.is_empty());
    let mut without = failing.clone();
    without.instances.remove(&alarm);
    without.bindings.retain(|b| b.instance != alarm);
    let built = case.activate(without, &[]);
    assert_eq!(status(&built, &alarm), Status::Removed);
    assert_eq!(built.records.get(&alarm), None);
    let n = case.store.published().unwrap();
    // Ended by the activation, the epoch before the pass.
    assert!(!case.store.maintenance(n - 1).unwrap().contains_key(&alarm));
    assert_eq!(stored(&case.store, n, &out(&alarm)), kept);
}

/// `avg/a`, `avg/b` and `avg/c` read `src:0`, `src:1` and `src:2`, and
/// `alarm/a` reads `avg/a`'s output.
fn three() -> (Plan, [InstanceId; 3]) {
    let (mut plan, a, _) = chain();
    let b = add(&mut plan, "avg", "b", &["src:1"]);
    let c = add(&mut plan, "avg", "c", &["src:2"]);
    plan.validate().unwrap();
    (plan, [a, b, c])
}

/// A raise is isolated to its instance, and a crash is retried once and
/// does not disturb sibling instances of the same template.
#[test]
fn a_failure_is_isolated_to_its_instance() {
    let (plan, [a, b, c]) = three();
    let plan = with(&plan, &b, "raise_in", Some(Json::from([20, 40])));
    let crashing =
        crate::support::exec::crashing(mean(), [c.key.clone()].into(), FailureKind::Crashed);
    let store = MemoryStore::new();
    sources(&store);
    let functions = Reference::new().per_window(MODULE, "mean", crashing);
    let settings = Settings::default();
    let e = Epoch::new(changes(&store, &every_five(&[0, 1, 2]))).activating(&plan);
    let (first, _) = epoch(&store, &functions, &settings, e).unwrap();
    assert_eq!(status(&first, &a), Status::Evaluated);
    assert_eq!(status(&first, &b), Status::Failed);
    assert_eq!(
        (status(&first, &c), first.report.instances[&c].runs),
        (Status::Failed, 2)
    );
    match &first.records[&b].as_ref().unwrap().error {
        Some(RecordError::Failed { kind, windows, .. }) => {
            assert_eq!(kind, "raised");
            assert_eq!(
                windows,
                &[Interval::point(20), Interval::point(30)]
                    .into_iter()
                    .collect()
            );
        }
        other => panic!("{other:?}"),
    }
}

/// An epoch can add source streams and write them, and an activation in it
/// can bind them. It cannot add a derived stream, or one that exists.
#[test]
fn an_epoch_adds_the_source_streams_it_writes() {
    use escapement::series::{Changes, Op, StreamId, StreamInfo, StreamKind};
    let store = MemoryStore::new();
    let functions = functions();
    let settings = Settings::default();
    let mut plan = Plan::default();
    plan.templates.insert("avg".into(), template(false));
    let avg = add(&mut plan, "avg", "a", &["fresh"]);
    let fresh = StreamInfo {
        id: StreamId(0),
        name: "fresh".into(),
        kind: StreamKind::Source,
    };
    let mut changes = Changes::new(0);
    changes
        .apply_rows(
            &[Op::Put {
                stream: StreamId(0),
                time: 3,
                value: Value::Number(2.0),
            }],
            &[],
        )
        .unwrap();
    let e = Epoch::new(changes)
        .adding(vec![fresh.clone()])
        .activating(&plan);
    let (built, n) = epoch(&store, &functions, &settings, e).unwrap();
    assert_eq!(evaluated(&built, &avg), [0]);
    assert_eq!(
        stored(&store, n, &out(&avg)),
        [(0, Value::Number(2.0))].into()
    );
    assert_eq!(store.streams().unwrap().list()[0], fresh);

    let derived = StreamInfo {
        kind: StreamKind::Derived,
        id: StreamId(9),
        ..fresh.clone()
    };
    for streams in [vec![derived], vec![fresh]] {
        let e = Epoch::new(Changes::new(n)).adding(streams);
        assert!(escapement::repair::sources(&store, &e).is_err());
    }
}

/// Fifteen instances of a template, three to each source stream, each
/// dirtied in one window by an epoch: with shared reads their inputs and
/// stored outputs come from one `range` call, where reading alone takes
/// one call for each; and both build the same epoch.
#[test]
fn a_group_reads_together() {
    let mut plan = Plan::default();
    plan.templates.insert("avg".into(), template(false));
    for k in 0..15 {
        add(
            &mut plan,
            "avg",
            &format!("i{k:02}"),
            &[&format!("src:{}", k % 5)],
        );
    }
    plan.validate().unwrap();
    let late: Vec<Write> = (0..5)
        .map(|n| Write::Put(n, 42, Value::Number(n as f64)))
        .collect();
    let run = |read_span: u64| {
        let store = crate::common::faulty::Faulty::new(Arc::new(MemoryStore::new()));
        sources(&*store);
        let settings = Settings {
            read_span,
            threads: 2,
            ..Settings::default()
        };
        let e = Epoch::new(changes(&*store, &every_five(&[0, 1, 2, 3, 4]))).activating(&plan);
        epoch(&*store, &functions(), &settings, e).unwrap();
        let e = Epoch::new(changes(&*store, &late));
        store.recount();
        let (built, n) = epoch(&*store, &functions(), &settings, e).unwrap();
        let calls = store.calls("range");
        for r in built.report.instances.values() {
            assert_eq!(r.status, Status::Evaluated);
        }
        let outputs: Vec<Series> = plan
            .instances
            .keys()
            .map(|i| stored(&*store, n, &out(i)))
            .collect();
        (calls, built, outputs)
    };
    let (together, built, outputs) = run(Settings::default().read_span);
    let (alone, built_alone, outputs_alone) = run(0);
    assert_eq!(built, built_alone);
    assert_eq!(outputs, outputs_alone);
    assert!(together <= 2, "{together} range calls together");
    assert!(alone >= 15, "{alone} range calls alone");
}

/// A live pass visits only the instances a change reaches, and reads no
/// record: with forty failed instances kept by the evaluator's memory, a
/// write to another instance's input visits that instance alone, in pass
/// after pass, and the store's records are never read again.
#[test]
fn a_live_pass_visits_only_what_a_change_reaches() {
    use crate::common::faulty::Faulty;
    use escapement::repair::{Memory, Pass, commit, live_with, publish_sources};
    let mut plan = Plan::default();
    plan.templates.insert("avg".into(), template(false));
    let a = add(&mut plan, "avg", "a", &["src:0"]);
    for k in 0..40 {
        let i = add(&mut plan, "avg", &format!("f{k:02}"), &["src:1"]);
        plan = with(&plan, &i, "raise_in", Some(Json::from(vec![-1000, 1000])));
    }
    let store = Faulty::new(Arc::new(MemoryStore::new()));
    sources(&*store);
    let (functions, settings) = (functions(), Settings::default());
    let mut memory = Memory::default();
    let mut step = |e: Epoch| {
        publish_sources(&*store, &e).unwrap();
        let pass = Pass::next(&*store).unwrap().unwrap();
        let mut evaluated = live_with(&*store, &functions, &settings, &pass, &mut memory).unwrap();
        let n = commit(&*store, &mut evaluated).unwrap();
        memory.committed(&evaluated.records, n);
        evaluated
    };
    let e = Epoch::new(changes(&*store, &every_five(&[0, 1]))).activating(&plan);
    let first = step(e);
    // Every new instance builds; the forty fail in the build pass.
    assert_eq!(first.records.len(), 41);
    assert_eq!(status(&first, &a), Status::Building);
    drop(step);
    crate::support::repair::builds(&*store, &functions, &settings, &mut memory).unwrap();
    let mut step = |e: Epoch| {
        publish_sources(&*store, &e).unwrap();
        let pass = Pass::next(&*store).unwrap().unwrap();
        let mut evaluated = live_with(&*store, &functions, &settings, &pass, &mut memory).unwrap();
        let n = commit(&*store, &mut evaluated).unwrap();
        memory.committed(&evaluated.records, n);
        evaluated
    };
    for t in [15, 25, 35] {
        store.recount();
        let e = Epoch::new(changes(&*store, &[Write::Put(0, t, Value::Number(3.0))]));
        let built = step(e);
        assert_eq!(built.report.instances.keys().collect::<Vec<_>>(), [&a]);
        assert_eq!(evaluated(&built, &a), [t / 10 * 10]);
        assert_eq!(store.calls("maintenance"), 0, "records read at {t}");
    }
    let n = store.published().unwrap();
    assert_eq!(store.maintenance(n).unwrap().len(), 40);
}
