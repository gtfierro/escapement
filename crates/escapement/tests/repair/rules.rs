//! Fixed cases: which windows an epoch evaluates, when a failed instance
//! is retried, limits, removal, and asynchronous refresh.

use escapement::exec::reference::{PerWindow, Raise, Reference};
use escapement::exec::testing::MODULE;
use escapement::exec::{Failure, FailureKind, Time};
use escapement::geometry::{Interval, Window};
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
};
use escapement::repair::testing::{
    Counting, Series, Write, changes, check_maintenance, epoch, recompute, sources, stored,
};
use escapement::repair::{Built, Epoch, Limits, Refresh, Refreshed, Settings, Status, refresh};
use escapement::series::{MemoryStore, Record, RecordError, Store, Value};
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
            .filter_map(|r| r.value.number())
            .collect();
        let previous: f64 = call
            .rows
            .iter()
            .filter(|r| r.role == "prev")
            .filter_map(|r| r.value.number())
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
            mode: Mode::PerWindow,
        },
        window: Window::buckets(0, 10).unwrap(),
        roles: roles.into_iter().collect(),
        ports: ["p".to_string()].into(),
        freshness: Freshness::Synchronous,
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

    fn write(&self, writes: &[Write]) -> Built {
        let e = Epoch::new(changes(&self.store, writes));
        epoch(&self.store, &self.functions, &self.settings, e)
            .unwrap()
            .0
    }

    fn activate(&mut self, plan: Plan, writes: &[Write]) -> Built {
        self.plan = plan;
        let e = Epoch::new(changes(&self.store, writes)).activating(&self.plan);
        epoch(&self.store, &self.functions, &self.settings, e)
            .unwrap()
            .0
    }

    fn retry(&self, ids: &[&InstanceId]) -> Built {
        let e = Epoch::new(changes(&self.store, &[])).retrying(ids.iter().map(|i| (*i).clone()));
        epoch(&self.store, &self.functions, &self.settings, e)
            .unwrap()
            .0
    }

    /// Refreshes `id` pinned at the published epoch, without applying it.
    fn refresh_only(&self, id: &InstanceId) -> Refreshed {
        let n = self.store.published().unwrap();
        refresh(&self.store, &self.functions, &self.settings, id, n).unwrap()
    }

    /// Applies `request` in an epoch of its own.
    fn apply(&self, request: Refresh) -> Built {
        let n = self.store.published().unwrap();
        epoch(
            &self.store,
            &self.functions,
            &self.settings,
            Epoch::refreshing(n, request),
        )
        .unwrap()
        .0
    }

    /// Refreshes `id` and applies what the refresh asks for.
    fn refresh(&self, id: &InstanceId) -> (Refreshed, Built) {
        let refreshed = self.refresh_only(id);
        let request = refreshed.request.clone().expect("a request");
        (refreshed, self.apply(request))
    }

    fn record(&self, id: &InstanceId) -> Option<Record> {
        let n = self.store.published().unwrap();
        self.store.maintenance(n).unwrap().get(id).cloned()
    }

    /// The maintenance law at the published epoch.
    fn maintained(&self) {
        let n = self.store.published().unwrap();
        check_maintenance(&self.store, &self.functions, n).unwrap();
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

fn evaluated(built: &Built, id: &InstanceId) -> Vec<Time> {
    built.report.instances[id].evaluated.clone()
}

fn status(built: &Built, id: &InstanceId) -> Status {
    built.report.instances[id].status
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
    let built = case.activate(with(&plan, &avg, "unused", Some(Json::from(1))), &[]);
    assert_eq!(
        evaluated(&built, &avg),
        (0..10).map(|k| k * 10).collect::<Vec<_>>()
    );
    assert_eq!(status(&built, &alarm), Status::Current);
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
    // Unrelated: kept.
    let built = case.write(&[Write::Put(0, 75, Value::Number(4.0))]);
    assert_eq!(status(&built, &avg), Status::Kept);
    assert_eq!(status(&built, &alarm), Status::Held);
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

/// A removed instance's output is gone at the activation, readable as of
/// the epoch before, and its record cleared.
#[test]
fn a_removed_instance_is_retracted() {
    let (plan, avg, alarm) = chain();
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let failing = with(&plan, &avg, "raise_in", Some(Json::from(vec![0, 100])));
    case.activate(failing.clone(), &[Write::Put(0, 15, Value::Number(3.0))]);
    let mut without = failing.clone();
    without.instances.remove(&alarm);
    without.bindings.retain(|b| b.instance != alarm);
    let built = case.activate(without, &[]);
    assert_eq!(status(&built, &alarm), Status::Removed);
    assert_eq!(built.records.get(&alarm), Some(&None));
    let n = case.store.published().unwrap();
    assert!(stored(&case.store, n, &out(&alarm)).is_empty());
    assert!(!stored(&case.store, n - 1, &out(&alarm)).is_empty());
}

/// `chain()` with `avg` asynchronous.
fn asynchronous_chain() -> (Plan, InstanceId, InstanceId) {
    let (mut plan, avg, alarm) = chain();
    plan.templates.get_mut("avg").unwrap().freshness = Freshness::Asynchronous;
    (plan, avg, alarm)
}

/// An asynchronous instance is behind until a refresh is staged and an
/// epoch of its own installs it, with its readers. Staged rows are never
/// read.
#[test]
fn a_refresh_is_staged_then_installed_with_its_readers() {
    let (plan, avg, alarm) = asynchronous_chain();
    let case = Case::new(plan, &every_five(&[0]));
    let record = case
        .record(&avg)
        .expect("a new asynchronous instance is behind");
    assert_eq!((record.definition.as_str(), record.error), ("", None));
    assert!(case.output(&avg).is_empty());
    case.maintained();

    let refreshed = case.refresh_only(&avg);
    assert_eq!(refreshed.report.status, Status::Evaluated);
    assert_eq!(refreshed.request, Some(Refresh::Apply(avg.clone())));
    let staging = case.store.staging().unwrap();
    assert_eq!(staging[&avg].finished, Interval::ALL.into());
    assert!(case.output(&avg).is_empty(), "staged rows are never read");

    let built = case.apply(Refresh::Apply(avg.clone()));
    assert_eq!(status(&built, &avg), Status::Applied);
    assert_eq!(status(&built, &alarm), Status::Evaluated);
    assert_eq!(built.applied, std::slice::from_ref(&avg));
    assert!(case.store.staging().unwrap().is_empty());
    assert_eq!(case.record(&avg), None);
    case.agrees();

    // A write behind it again: a record at its cut, with no error.
    let built = case.write(&[Write::Put(0, 15, Value::Number(3.0))]);
    assert_eq!(status(&built, &avg), Status::Skipped);
    let n = case.store.published().unwrap();
    assert_eq!(case.record(&avg).unwrap().reflects, n - 1);
    case.maintained();
    case.refresh(&avg);
    assert_eq!(case.record(&avg), None);
    case.agrees();
}

/// A reader of an asynchronous instance that is behind is not held: it
/// evaluates on the output that is published.
#[test]
fn readers_of_an_asynchronous_instance_are_never_held_by_it() {
    let (mut plan, avg, alarm) = asynchronous_chain();
    plan.bindings
        .insert(Binding::new(alarm.clone(), "x", "src:1"));
    let case = Case::new(plan, &every_five(&[0, 1]));
    assert!(case.record(&avg).is_some());
    let built = case.write(&[Write::Put(1, 15, Value::Number(3.0))]);
    assert_eq!(status(&built, &alarm), Status::Evaluated);
    assert_eq!(evaluated(&built, &alarm), [10]);
    assert_eq!(case.record(&alarm), None);
    case.maintained();
}

/// A healthy reader that fails on a refresh rejects it: the epoch publishes
/// nothing but the refreshing instance's record. The refresh is tried again
/// on request, and when the reader is changed.
#[test]
fn a_reader_that_fails_rejects_the_refresh() {
    let (plan, avg, alarm) = asynchronous_chain();
    let raising = with(&plan, &alarm, "raise_in", Some(Json::from(vec![0, 100])));
    let mut case = Case::new(raising, &every_five(&[0]));
    let (_, built) = case.refresh(&avg);
    assert_eq!(status(&built, &avg), Status::Rejected);
    assert!(built.changes.is_empty());
    assert_eq!(built.applied, std::slice::from_ref(&avg));
    match case.record(&avg).unwrap().error {
        Some(RecordError::Rejected { reader, message }) => {
            assert_eq!(reader, alarm);
            assert_eq!(message, "raised at 0");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(case.record(&alarm), None);
    assert!(case.output(&avg).is_empty());
    assert!(case.store.staging().unwrap().is_empty());
    case.maintained();

    // Not tried again on an unrelated epoch, nor by a refresh.
    case.write(&[Write::Put(1, 5, Value::Number(1.0))]);
    assert!(case.record(&avg).unwrap().error.is_some());
    assert_eq!(case.refresh_only(&avg).report.status, Status::Kept);

    // On request.
    case.retry(&[&avg]);
    assert_eq!(case.record(&avg).unwrap().error, None);
    let (_, built) = case.refresh(&avg);
    assert_eq!(status(&built, &avg), Status::Rejected);

    // When the reader is changed.
    case.activate(plan, &[]);
    assert_eq!(case.record(&avg).unwrap().error, None);
    case.refresh(&avg);
    assert_eq!(case.record(&avg), None);
    case.agrees();
}

/// A refresh staged before its instance is redefined is discarded when an
/// epoch applies it.
#[test]
fn a_redefinition_between_refresh_and_application_discards_it() {
    let (plan, avg, _) = asynchronous_chain();
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let request = case.refresh_only(&avg).request.unwrap();
    let mut redefined = plan;
    redefined.templates.get_mut("avg").unwrap().function.digest = "1".into();
    case.activate(redefined, &[]);
    let built = case.apply(request);
    assert_eq!(status(&built, &avg), Status::Skipped);
    assert_eq!(built.applied, std::slice::from_ref(&avg));
    assert!(built.changes.is_empty());
    assert!(case.store.staging().unwrap().is_empty());
    assert!(case.output(&avg).is_empty());
    case.maintained();
    case.refresh(&avg);
    case.agrees();
}

#[test]
fn a_refresh_skips_a_pinned_definition_with_replaced_outputs() {
    let mut plan = Plan::default();
    let mut definition = template(false);
    definition.freshness = Freshness::Asynchronous;
    plan.templates.insert("avg".into(), definition);
    let avg = add(&mut plan, "avg", "renamed", &["src:0"]);
    let mut case = Case::new(plan.clone(), &every_five(&[0]));
    let pinned = case.store.published().unwrap();

    plan.instances
        .get_mut(&avg)
        .unwrap()
        .outputs
        .insert("p".into(), "new-output".into());
    case.activate(plan, &[]);
    let stale = refresh(&case.store, &case.functions, &case.settings, &avg, pinned).unwrap();
    assert!(stale.request.is_none());
    assert!(case.store.staging().unwrap().is_empty());

    case.refresh(&avg);
    case.agrees();
}

/// A refresh that fails records the failure in an epoch of its own, and is
/// tried again as a synchronous instance would be: when a failed window's
/// input changes, or on request.
#[test]
fn a_failed_refresh_is_recorded_and_tried_again_by_the_rule() {
    let (plan, avg, _) = asynchronous_chain();
    let raising = with(&plan, &avg, "raise_in", Some(Json::from(vec![10, 20])));
    let case = Case::new(raising, &every_five(&[0]));
    let (refreshed, built) = case.refresh(&avg);
    assert_eq!(refreshed.report.status, Status::Failed);
    assert_eq!(status(&built, &avg), Status::Failed);
    assert!(case.store.staging().unwrap().is_empty());
    match case.record(&avg).unwrap().error {
        Some(RecordError::Failed { windows, .. }) => {
            assert_eq!(windows, Interval::new(10, 11).into());
        }
        other => panic!("{other:?}"),
    }
    case.maintained();

    case.write(&[Write::Put(0, 55, Value::Number(2.0))]);
    assert!(
        case.record(&avg).unwrap().error.is_some(),
        "an unrelated change"
    );
    case.write(&[Write::Put(0, 15, Value::Number(2.0))]);
    assert_eq!(
        case.record(&avg).unwrap().error,
        None,
        "a failed window's input"
    );
    case.refresh(&avg);
    assert!(case.record(&avg).unwrap().error.is_some());
    case.retry(&[&avg]);
    assert_eq!(case.record(&avg).unwrap().error, None, "on request");
    case.maintained();
}

/// A refresh's failure that reaches an epoch after a failed window's input
/// has changed is not recorded: the refresh is tried again.
#[test]
fn a_failure_overtaken_by_a_change_is_tried_again() {
    let (plan, avg, _) = asynchronous_chain();
    let raising = with(&plan, &avg, "raise_in", Some(Json::from(vec![10, 20])));
    let case = Case::new(raising, &every_five(&[0]));
    let request = case.refresh_only(&avg).request.unwrap();
    assert!(matches!(request, Refresh::Failed { .. }));
    case.write(&[Write::Put(0, 15, Value::Number(2.0))]);
    case.apply(request);
    assert_eq!(case.record(&avg).unwrap().error, None);
    case.maintained();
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

/// The same history built with runs shared and not: what each built, and
/// how many runs each executor was asked to evaluate.
fn shared_and_not(
    function: PerWindow,
    plan: &Plan,
    history: &[Vec<Write>],
) -> [(Vec<Built>, usize); 2] {
    [true, false].map(|share| {
        let store = MemoryStore::new();
        sources(&store);
        let functions = Reference::new().per_window(MODULE, "mean", function.clone());
        let executor = Counting::new(&functions);
        let settings = Settings {
            share_runs: share,
            ..Settings::default()
        };
        let builts = history
            .iter()
            .enumerate()
            .map(|(k, writes)| {
                let mut e = Epoch::new(changes(&store, writes));
                if k == 0 {
                    e = e.activating(plan);
                }
                epoch(&store, &executor, &settings, e).unwrap().0
            })
            .collect();
        (builts, executor.calls())
    })
}

/// Instances of one template at one depth of the DAG share a run when
/// each needs one, and build what they build alone, work included.
#[test]
fn instances_of_a_template_share_runs() {
    let (plan, _) = three();
    let history = [
        every_five(&[0, 1, 2]),
        vec![
            Write::Put(0, 5, Value::Number(2.0)),
            Write::Put(1, 5, Value::Number(2.0)),
            Write::Put(2, 5, Value::Number(2.0)),
        ],
    ];
    let [(shared, shared_calls), (alone, alone_calls)] = shared_and_not(mean(), &plan, &history);
    assert_eq!(shared, alone);
    // Each epoch: one run of `avg`'s three instances and one of `alarm`'s,
    // against one run each.
    assert_eq!((shared_calls, alone_calls), (4, 8));
}

/// In a shared run, a raise is its instance's, and a crash is pinned on
/// its instance and tried again alone: each comes to what it would alone.
#[test]
fn a_failure_in_a_shared_run_is_only_its_instance_s() {
    let (plan, [a, b, c]) = three();
    let plan = with(&plan, &b, "raise_in", Some(Json::from([20, 40])));
    let crashing =
        escapement::exec::testing::crashing(mean(), [c.key.clone()].into(), FailureKind::Crashed);
    let history = [
        every_five(&[0, 1, 2]),
        vec![Write::Put(0, 5, Value::Number(2.0))],
    ];
    let [(shared, _), (alone, _)] = shared_and_not(crashing, &plan, &history);
    assert_eq!(shared, alone);
    let first = &shared[0];
    assert_eq!(status(first, &a), Status::Evaluated);
    assert_eq!(status(first, &b), Status::Failed);
    assert_eq!(
        (status(first, &c), first.report.instances[&c].runs),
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
    let (built, _) = epoch(&store, &functions, &settings, e).unwrap();
    assert_eq!(evaluated(&built, &avg), [0]);
    assert_eq!(
        stored(&store, 1, &out(&avg)),
        [(0, Value::Number(2.0))].into()
    );
    assert_eq!(store.streams().unwrap()[0], fresh);

    let derived = StreamInfo {
        kind: StreamKind::Derived,
        id: StreamId(9),
        ..fresh.clone()
    };
    for streams in [vec![derived], vec![fresh]] {
        let e = Epoch::new(Changes::new(1)).adding(streams);
        assert!(escapement::repair::build(&store, &functions, &settings, e).is_err());
    }
}
