//! Building (`docs/freshness.md`, "Builds"): records with
//! frontiers brought forward in build passes, a slice at a time, between
//! live passes; readers held at their caps; running totals that build in
//! order and rewind; failures that keep the frontier.
//!
//! Each case runs passes one at a time, as the evaluator does, with one
//! `Memory` from pass to pass, and checks the maintenance and frontier laws
//! (`check_maintenance`) after every pass.

use crate::common::Backend;
use crate::support::MemoryStore;
use crate::support::exec::MODULE;
use crate::support::repair::{
    Flavor, Series, Write, after, bounded_failing_steps, bounded_prepared_plans, changes,
    check_maintenance, functions, lift, recompute, sources, step_writes, stored,
};
use escapement::exec::reference::{PerWindow, Raise, Reference};
use escapement::geometry::{Time, Window};
use escapement::plan::{Binding, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template};
use escapement::repair::{
    self, Evaluated, Memory, Pass, Settings, Status, build_with, commit, live_with, publish_sources,
};
use escapement::series::{Record, RecordError, Store, Value};
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// What the test functions share with a case: the instance keys whose
/// `raise_in` windows raise, and a guard that records every window that
/// reads a value of 1,000 or more once armed.
#[derive(Clone, Default)]
pub(super) struct Probe {
    pub(super) raising: Arc<Mutex<BTreeSet<String>>>,
    armed: Arc<AtomicBool>,
    violations: Arc<Mutex<Vec<String>>>,
}

/// `sum`: `k` (a parameter, 1 by default) times the sum of the numbers a
/// window reads through `x`, plus the newest earlier output through
/// `prev` for a running total, on `p` at the start of its body. With
/// `raise_in: [from, to]`, a window anchored there raises while its
/// instance is in [`Probe::raising`]. With `guard`, a window that reads a
/// number of 1,000 or more while the probe is armed is a violation.
pub(super) fn sum(probe: &Probe) -> PerWindow {
    let probe = probe.clone();
    Arc::new(move |call| {
        let p = call.parameters;
        if let Some([from, to]) = p
            .get("raise_in")
            .and_then(Json::as_array)
            .map(Vec::as_slice)
            && (from.as_i64().unwrap()..to.as_i64().unwrap()).contains(&call.anchor)
            && probe.raising.lock().unwrap().contains(call.instance)
        {
            return Err(Raise::Raised(format!("raised at {}", call.anchor)));
        }
        if p.get("guard").is_some() && probe.armed.load(Ordering::SeqCst) {
            for r in &call.rows {
                if r.value.as_number().is_some_and(|x| x >= 1000.0) {
                    probe.violations.lock().unwrap().push(format!(
                        "{} at {} read {:?} from {} at {}",
                        call.instance, call.anchor, r.value, r.stream, r.time
                    ));
                }
            }
        }
        let k = p.get("k").and_then(Json::as_f64).unwrap_or(1.0);
        let own: f64 = call
            .rows
            .iter()
            .filter(|r| r.role == "x")
            .filter_map(|r| r.value.as_number())
            .sum();
        let prev = call
            .rows
            .iter()
            .filter(|r| r.role == "prev")
            .filter_map(|r| r.value.as_number())
            .next_back()
            .unwrap_or(0.0);
        Ok([(
            "p".to_string(),
            vec![(
                call.body.start,
                escapement::exec::Value::Number(k * own + prev),
            )],
        )]
        .into())
    })
}

fn template(before: i64, own: bool) -> Template {
    let mut roles = vec![("x".to_string(), RoleSpec::span(before, 0))];
    if own {
        roles.push(("prev".to_string(), RoleSpec::latest(None).own_ports(["p"])));
    }
    Template {
        function: Function {
            module: MODULE.into(),
            name: "sum".into(),
            digest: "0".into(),
        },
        window: Window::buckets(0, 10).unwrap(),
        roles: roles.into_iter().collect(),
        ports: ["p".to_string()].into(),
        annotations: Json::Null,
    }
}

/// A plan with the templates `sum` (buckets of 10), `look` (reading back
/// two buckets) and `total` (a running total).
pub(super) fn templates() -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert("sum".into(), template(0, false));
    plan.templates.insert("look".into(), template(20, false));
    plan.templates.insert("total".into(), template(0, true));
    plan
}

pub(super) fn out(id: &InstanceId) -> String {
    format!("out:{}/{}", id.template, id.key)
}

/// Adds instance `key` of `template` reading `streams` in role `x`, with
/// `parameters`.
pub(super) fn add(
    plan: &mut Plan,
    template: &str,
    key: &str,
    streams: &[&str],
    parameters: &[(&str, Json)],
) -> InstanceId {
    let i = InstanceId::new(template, key);
    plan.instances.insert(
        i.clone(),
        Instance {
            outputs: [("p".to_string(), out(&i))].into(),
            parameters: parameters
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            ..Instance::default()
        },
    );
    for s in streams {
        plan.bindings.insert(Binding::new(i.clone(), "x", *s));
    }
    i
}

fn with(plan: &Plan, id: &InstanceId, name: &str, value: Json) -> Plan {
    let mut plan = plan.clone();
    plan.instances
        .get_mut(id)
        .unwrap()
        .parameters
        .insert(name.into(), value);
    plan
}

/// Readings of 1.0 on source `n` at `times`.
fn ones(n: usize, times: impl IntoIterator<Item = Time>) -> Vec<Write> {
    times
        .into_iter()
        .map(|t| Write::Put(n, t, Value::Number(1.0)))
        .collect()
}

/// Settings for small slices: passes of `pass_rows` rows, buckets of one
/// anchor step, runs of at most four rows so that a carry can stop
/// between them.
fn small(pass_rows: usize) -> Settings {
    Settings {
        pass_rows,
        build_bucket: 10,
        row_budget: 4,
        threads: 2,
        ..Settings::default()
    }
}

/// Passes run one at a time on a store, the laws checked after each.
struct Case {
    backend: Backend,
    store: Arc<dyn Store>,
    functions: Reference,
    probe: Probe,
    settings: Settings,
    memory: Memory,
    plan: Plan,
}

impl Case {
    /// `plan` activated with `writes`, and the live pass over it.
    fn new(plan: Plan, writes: &[Write], settings: Settings) -> (Self, Evaluated) {
        Self::on(Backend::memory(), plan, writes, settings)
    }

    /// [`Case::new`] on `backend`.
    fn on(backend: Backend, plan: Plan, writes: &[Write], settings: Settings) -> (Self, Evaluated) {
        let probe = Probe::default();
        let functions = Reference::new().per_window(MODULE, "sum", sum(&probe));
        let store = backend.store();
        sources(&*store);
        let mut case = Self {
            backend,
            store,
            functions,
            probe,
            settings,
            memory: Memory::default(),
            plan: plan.clone(),
        };
        let e = repair::Epoch::new(changes(&*case.store, writes)).activating(&plan);
        let built = case.live(e);
        (case, built)
    }

    /// Publishes `e` and runs and commits live passes until one has read
    /// it: the last of them.
    fn live(&mut self, e: repair::Epoch) -> Evaluated {
        if let Some(plan) = e.activate {
            self.plan = plan.clone();
        }
        publish_sources(&*self.store, &e).unwrap();
        let mut last = self.next().unwrap();
        while let Some(built) = self.next() {
            last = built;
        }
        last
    }

    /// Runs and commits the next live pass, its read point pulled back to
    /// what the budget's keys allow, as the evaluator's is: `None` when no
    /// source epoch waits.
    fn next(&mut self) -> Option<Evaluated> {
        let pass = Pass::next_within(&*self.store, self.settings.pass_keys()).unwrap()?;
        let mut built = live_with(
            &*self.store,
            &self.functions,
            &self.settings,
            &pass,
            &mut self.memory,
        )
        .unwrap();
        let n = commit(&*self.store, &mut built).unwrap();
        self.memory.committed(&built.records, &built.forced, n);
        self.check();
        Some(built)
    }

    fn write(&mut self, writes: &[Write]) -> Evaluated {
        let e = repair::Epoch::new(changes(&*self.store, writes));
        self.live(e)
    }

    fn activate(&mut self, plan: &Plan) -> Evaluated {
        let e = repair::Epoch::new(changes(&*self.store, &[])).activating(plan);
        self.live(e)
    }

    fn retry(&mut self, ids: &[&InstanceId]) -> Evaluated {
        let e = repair::Epoch::new(changes(&*self.store, &[]))
            .retrying(ids.iter().map(|i| (*i).clone()));
        self.live(e)
    }

    /// Runs and commits one build pass: `None` when nothing builds.
    fn build(&mut self) -> Option<Evaluated> {
        if !self.memory.may_build() {
            return None;
        }
        let pass = Pass::build(&*self.store).unwrap();
        let mut built = build_with(
            &*self.store,
            &self.functions,
            &self.settings,
            &pass,
            &mut self.memory,
        )
        .unwrap()?;
        assert!(!built.records.is_empty(), "a build pass that moved nothing");
        let n = commit(&*self.store, &mut built).unwrap();
        self.memory.committed(&built.records, &built.forced, n);
        self.check();
        Some(built)
    }

    /// Closes the store and opens it again, with a new memory: what an
    /// engine that crashed sees when it starts again.
    fn reopen(&mut self) {
        self.store = Arc::new(MemoryStore::new());
        self.backend.reopen();
        self.store = self.backend.store();
        self.memory = Memory::default();
        // An engine starts with records, which it reads at the first pass.
        self.memory.refresh(&*self.store).unwrap();
    }

    /// Build passes until nothing builds.
    fn settle(&mut self) -> Vec<Evaluated> {
        let mut passes = Vec::new();
        while let Some(built) = self.build() {
            passes.push(built);
            assert!(passes.len() < 1000, "a build that never ends");
        }
        passes
    }

    fn check(&self) {
        let n = self.store.published().unwrap();
        // The oracle evaluates the stale side's old values too: unguarded.
        let armed = self.probe.armed.swap(false, Ordering::SeqCst);
        check_maintenance(&*self.store, &self.functions, n).unwrap();
        self.probe.armed.store(armed, Ordering::SeqCst);
        let violations = self.probe.violations.lock().unwrap();
        assert!(violations.is_empty(), "{violations:#?}");
    }

    fn record(&self, id: &InstanceId) -> Option<Record> {
        let n = self.store.published().unwrap();
        self.store.maintenance(n).unwrap().get(id).cloned()
    }

    fn frontier(&self, id: &InstanceId) -> Option<Time> {
        self.record(id).map(|r| r.frontier)
    }

    fn output(&self, id: &InstanceId) -> Series {
        stored(&*self.store, self.store.published().unwrap(), &out(id))
    }

    /// No record is left, and every output equals the oracle's.
    fn agrees(&self) {
        let n = self.store.published().unwrap();
        assert_eq!(self.store.maintenance(n).unwrap(), Default::default());
        let expected = recompute(&*self.store, &self.functions, &self.plan, n).unwrap();
        for (stream, series) in expected {
            assert_eq!(stored(&*self.store, n, &stream), series, "{stream}");
        }
    }
}

fn status(built: &Evaluated, id: &InstanceId) -> Option<Status> {
    built.report.instances.get(id).map(|r| r.status)
}

fn evaluated(built: &Evaluated, id: &InstanceId) -> Vec<Time> {
    built
        .report
        .instances
        .get(id)
        .map(|r| r.evaluated.clone())
        .unwrap_or_default()
}

/// A new instance gets a record with nothing built, and build passes bring
/// it a slice at a time, each starting where the last ended.
#[test]
fn a_new_instance_builds_in_slices() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let (mut case, built) = Case::new(plan, &ones(0, (0..100).map(|k| k * 5)), small(20));
    assert_eq!(status(&built, &a), Some(Status::Building));
    assert!(evaluated(&built, &a).is_empty());
    assert_eq!(case.frontier(&a), Some(Time::MIN));
    let mut last = Time::MIN;
    let passes = case.settle();
    assert!(passes.len() >= 4, "{} build passes", passes.len());
    for built in &passes {
        let anchors = evaluated(built, &a);
        assert!(
            anchors.first().is_some_and(|t| *t >= last),
            "{anchors:?} after {last}"
        );
        last = *anchors.last().unwrap();
        assert!(
            built.report.instances[&a].input_rows <= 10 + 2,
            "{:?}",
            built.report
        );
    }
    case.agrees();
}

/// A build run holds at most `build_run_windows` windows, however few
/// rows they read: a live pass waits behind at most one such run per
/// worker. Here a window reads one row, so rows alone would let a run take
/// 64 windows; it takes two.
#[test]
fn a_build_run_holds_few_windows_however_few_rows() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let settings = Settings {
        pass_rows: 4096,
        build_bucket: 10,
        threads: 2,
        ..Settings::default()
    };
    assert_eq!(
        (settings.build_run_rows(), settings.build_run_windows()),
        (64, 2)
    );
    let (mut case, _) = Case::new(plan, &ones(0, (0..200).map(|k| k * 10)), settings);
    let passes = case.settle();
    let mut windows = 0;
    for built in &passes {
        let report = &built.report.instances[&a];
        windows += report.evaluated.len();
        assert!(
            report.runs as usize >= report.evaluated.len().div_ceil(2),
            "{} windows in {} runs",
            report.evaluated.len(),
            report.runs
        );
    }
    assert_eq!(windows, 200);
    case.agrees();
}

/// Roots with nothing to read fill a pass, up to a sixty-fourth of
/// `pass_rows` of them: 300 new instances of an empty stream build in one
/// pass, not 168 or fewer a pass as three sizing rounds allowed.
#[test]
fn roots_with_nothing_to_read_build_together() {
    let mut plan = templates();
    let ids: Vec<InstanceId> = (0..300)
        .map(|n| add(&mut plan, "sum", &format!("e{n:03}"), &["src:4"], &[]))
        .collect();
    let settings = Settings {
        pass_rows: 64 * 300,
        ..Settings::default()
    };
    let (mut case, _) = Case::new(plan, &ones(0, [0]), settings);
    assert!(ids.iter().all(|id| case.record(id).is_some()));
    let passes = case.settle();
    assert_eq!(passes.len(), 1);
    assert_eq!(passes[0].report.instances.len(), 300);
    case.agrees();
}

/// The frontier law: after every live and build pass of a history with
/// writes, corrections, deletes, failures and activations, in small
/// slices, every built side equals the oracle at `G`, every stale side
/// with the current definition equals it at some cursor from `reflects`,
/// and every frontier is at most its cap. Once failures are lifted and
/// every instance is retried, build passes run until no record is left,
/// and every stream equals the oracle's.
#[test]
fn the_frontier_law() {
    let config = ProptestConfig {
        cases: 150,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    proptest!(config, |(
        plan in bounded_prepared_plans(),
        steps in bounded_failing_steps(8),
        builds in prop::collection::vec(0usize..4, 8),
        pass_rows in 2usize..40,
    )| {
        let store = MemoryStore::new();
        let functions = functions();
        let settings = Settings {
            pass_rows,
            build_bucket: 7,
            threads: 2,
            ..Settings::default()
        };
        let mut memory = Memory::default();
        let law = |n| check_maintenance(&store, &functions, n).map_err(TestCaseError::fail);
        let live = |memory: &mut Memory, e: repair::Epoch| -> Result<(), TestCaseError> {
            publish_sources(&store, &e).unwrap();
            let pass = Pass::next(&store).unwrap().unwrap();
            let mut built = live_with(&store, &functions, &settings, &pass, memory).unwrap();
            let n = commit(&store, &mut built).unwrap();
            memory.committed(&built.records, &built.forced, n);
            law(n)
        };
        let build = |memory: &mut Memory| -> Result<bool, TestCaseError> {
            if !memory.may_build() {
                return Ok(false);
            }
            let pass = Pass::build(&store).unwrap();
            let Some(mut built) = build_with(&store, &functions, &settings, &pass, memory).unwrap() else {
                return Ok(false);
            };
            prop_assert!(!built.records.is_empty(), "a build pass moved nothing");
            let n = commit(&store, &mut built).unwrap();
            memory.committed(&built.records, &built.forced, n);
            law(n)?;
            Ok(true)
        };
        sources(&store);
        let mut plan = plan;
        live(&mut memory, repair::Epoch::new(changes(&store, &[])).activating(&plan))?;
        for (step, k) in steps.iter().zip(builds.iter().cycle()) {
            let (next, retry) = after(&plan, step, Flavor::PLAIN);
            let mut e = repair::Epoch::new(changes(&store, step_writes(step))).retrying(retry);
            if let Some(next) = &next {
                e = e.activating(next);
            }
            live(&mut memory, e)?;
            if let Some(next) = next {
                plan = next;
            }
            for _ in 0..*k {
                if !build(&mut memory)? {
                    break;
                }
            }
        }
        let every: BTreeSet<InstanceId> = plan.instances.keys().cloned().collect();
        let lifted = lift(plan, &every);
        live(&mut memory, repair::Epoch::new(changes(&store, &[])).activating(&lifted).retrying(every))?;
        let mut passes = 0;
        while build(&mut memory)? {
            passes += 1;
            prop_assert!(passes < 2000, "a build that never ends");
        }
        let n = store.published().unwrap();
        prop_assert_eq!(store.maintenance(n).unwrap(), Default::default(), "records after the build");
        let expected = recompute(&store, &functions, &lifted, n).expect("the oracle");
        for (stream, series) in expected {
            prop_assert_eq!(stored(&store, n, &stream), series, "{}", stream);
        }
    });
}

/// A chain a → b → c, `a` redefined: `b` reads back two buckets, and is
/// held behind `a`'s frontier, `c` behind `b`'s. With every old value of
/// `a` 1,000 times the new, a window that read a stale value would read
/// 1,000 or more: none does, in any pass, with writes landing on both
/// sides of the frontiers between them.
#[test]
fn a_chain_never_reads_an_unbuilt_input() {
    let mut plan = templates();
    let a = add(
        &mut plan,
        "sum",
        "a",
        &["src:0"],
        &[("k", Json::from(1000))],
    );
    let b = add(
        &mut plan,
        "look",
        "b",
        &[&out(&a)],
        &[("guard", Json::from(true))],
    );
    let c = add(
        &mut plan,
        "sum",
        "c",
        &[&out(&b)],
        &[("guard", Json::from(true))],
    );
    let (mut case, _) = Case::new(plan.clone(), &ones(0, (0..200).map(|k| k * 2)), small(16));
    case.settle();
    case.agrees();
    case.probe.armed.store(true, Ordering::SeqCst);
    // Redefined: the old values stay until the build reaches them.
    let built = case.activate(&with(&plan, &a, "k", Json::from(1)));
    assert_eq!(status(&built, &a), Some(Status::Building));
    let mut held = 0;
    while let Some(built) = case.build() {
        let (fa, fb, fc) = (case.frontier(&a), case.frontier(&b), case.frontier(&c));
        if let (Some(fa), Some(fb)) = (fa, fb) {
            // `b`'s window at `t` reads `[t - 20, t + 10)`: the first that
            // reads `a`'s stale side is the one whose body ends past it.
            assert!(fb <= fa - 9, "b at {fb}, a at {fa}");
            held += 1;
        }
        if let (Some(fb), Some(fc)) = (fb, fc) {
            assert!(fc <= fb, "c at {fc}, b at {fb}");
        }
        // Writes before and after the frontiers, between build passes.
        if let Some(fa) = fa.filter(|f| *f > 30) {
            case.write(&[
                Write::Put(0, fa - 25, Value::Number(2.0)),
                Write::Put(0, fa + 15, Value::Number(3.0)),
            ]);
        }
        // Every pass builds `a` or `b` until both are built; `c` may then
        // take a pass of its own, when the budget left it behind.
        let reported = |id| built.report.instances.contains_key(id);
        assert!(reported(&a) || reported(&b) || (fa.is_none() && fb.is_none()));
    }
    assert!(held >= 3, "{held} passes with b held");
    case.agrees();
}

/// A reader builds right behind its input, not after every other root:
/// `b` reads `a`, and `x`, `y` and `z` read sources only. All four are
/// redefined, so each slice of theirs charges its stored outputs and
/// differences too, and `a`'s spends the budget before `b`'s turn: `b`
/// is left behind, as the `kwh-*` instances were at Eichler, and builds
/// as a root. `a` holds `b`, so it goes first; then `b`, the deepest,
/// before `x`, `y` and `z`. Ordered shallowest first, `b` waited until all
/// three were built.
#[test]
fn a_reader_builds_right_behind_its_input() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let b = add(&mut plan, "sum", "b", &[&out(&a)], &[]);
    let others: Vec<InstanceId> = ["x", "y", "z"]
        .iter()
        .enumerate()
        .map(|(n, key)| add(&mut plan, "sum", key, &[&format!("src:{}", n + 1)], &[]))
        .collect();
    let mut writes = Vec::new();
    for n in 0..4 {
        writes.extend(ones(n, (0..100).map(|k| k * 5)));
    }
    let (mut case, _) = Case::new(plan.clone(), &writes, small(20));
    case.settle();
    let mut redefined = plan;
    for id in std::iter::once(&a).chain(&others) {
        redefined = with(&redefined, id, "k", Json::from(2));
    }
    case.activate(&redefined);
    let mut b_built_with = None;
    while case.build().is_some() {
        if b_built_with.is_none() && case.record(&b).is_none() {
            b_built_with = Some(others.iter().filter(|x| case.record(x).is_some()).count());
        }
    }
    // When `b` is built, at least two of the others are still building.
    let behind = b_built_with.expect("b built");
    assert!(behind >= 2, "{behind} of x, y and z still building");
    case.agrees();
}

/// A diamond: `d` reads `a`, building, and `c`, current. `c`'s changes
/// before `d`'s cap reach `d` in the live pass; those after wait for the
/// build. `d` never reads a stale value of `a`.
#[test]
fn a_diamond_waits_for_its_building_input() {
    let mut plan = templates();
    let a = add(
        &mut plan,
        "sum",
        "a",
        &["src:0"],
        &[("k", Json::from(1000))],
    );
    let c = add(&mut plan, "sum", "c", &["src:1"], &[]);
    let d = add(
        &mut plan,
        "sum",
        "d",
        &[&out(&a), &out(&c)],
        &[("guard", Json::from(true))],
    );
    let mut writes = ones(0, (0..100).map(|k| k * 4));
    writes.extend(ones(1, (0..100).map(|k| k * 4)));
    let (mut case, _) = Case::new(plan.clone(), &writes, small(16));
    case.settle();
    case.probe.armed.store(true, Ordering::SeqCst);
    case.activate(&with(&plan, &a, "k", Json::from(1)));
    case.build();
    case.build();
    let cap = case.frontier(&d).unwrap();
    let fa = case.frontier(&a).unwrap();
    assert!(cap > Time::MIN && cap <= fa, "d at {cap}, a at {fa}");
    let before = case.output(&d);
    // Before the cap: live work for c and d. After it: c only.
    let built = case.write(&[
        Write::Put(1, cap - 7, Value::Number(5.0)),
        Write::Put(1, cap + 33, Value::Number(5.0)),
    ]);
    assert_eq!(evaluated(&built, &c), [floor(cap - 7), floor(cap + 33)]);
    assert_eq!(evaluated(&built, &d), [floor(cap - 7)]);
    assert_eq!(status(&built, &d), Some(Status::Held));
    let after = case.output(&d);
    assert_ne!(after.get(&floor(cap - 7)), before.get(&floor(cap - 7)));
    assert_eq!(after.get(&floor(cap + 33)), before.get(&floor(cap + 33)));
    case.settle();
    case.agrees();
}

/// `t` rounded down to its bucket of 10.
fn floor(t: Time) -> Time {
    t.div_euclid(10) * 10
}

/// A running total builds in order, a slice at a time, its carry crossing
/// slices through the published output. A correction a little behind its
/// frontier is carried forward to the frontier in the live pass; one far
/// behind reads only as far as the pass budget allows, and the frontier
/// moves back to the next window the carry would have evaluated.
#[test]
fn a_running_total_builds_in_slices_and_rewinds() {
    let mut plan = templates();
    let r = add(&mut plan, "total", "r", &["src:0"], &[]);
    let (mut case, _) = Case::new(plan, &ones(0, (0..200).map(|k| k * 5)), small(40));
    let mut frontiers = Vec::new();
    for _ in 0..4 {
        let built = case.build().unwrap();
        let anchors = evaluated(&built, &r);
        // Each slice evaluates the window at the frontier first.
        assert_eq!(Some(anchors[0]), frontiers.last().copied().or(Some(0)));
        frontiers.push(case.frontier(&r).unwrap());
    }
    assert!(frontiers.windows(2).all(|w| w[0] < w[1]), "{frontiers:?}");
    let f = *frontiers.last().unwrap();
    // A little behind: carried to the frontier and no further.
    let built = case.write(&[Write::Put(0, f - 12, Value::Number(4.0))]);
    let anchors = evaluated(&built, &r);
    assert_eq!(anchors.first(), Some(&floor(f - 12)));
    assert!(anchors.iter().all(|t| *t < f), "{anchors:?} past {f}");
    assert_eq!(case.frontier(&r), Some(f));
    // Far behind: the carry stops after its budget, and the frontier
    // moves back to where it stopped.
    let built = case.write(&[Write::Put(0, 7, Value::Number(4.0))]);
    let rewound = case.frontier(&r).unwrap();
    assert!(
        rewound > 10 && rewound < f,
        "rewound to {rewound}, from {f}"
    );
    assert_eq!(evaluated(&built, &r).last().map(|t| t + 10), Some(rewound));
    case.settle();
    case.agrees();
    // Built through, with no record: a correction far back rewinds it too.
    let built = case.write(&[Write::Put(0, 3, Value::Number(9.0))]);
    assert_eq!(status(&built, &r), Some(Status::Building));
    assert!(case.frontier(&r).is_some_and(|f| f > 10));
    case.settle();
    case.agrees();
}

/// A failure in a slice keeps the frontier at the window that failed, and
/// the windows before it; the built side keeps getting live work, the
/// reader is held behind it, and a retry continues from the frontier.
#[test]
fn a_failure_mid_build_keeps_the_frontier() {
    let mut plan = templates();
    let a = add(
        &mut plan,
        "sum",
        "a",
        &["src:0"],
        &[("raise_in", Json::from(vec![300, 310]))],
    );
    let b = add(&mut plan, "sum", "b", &[&out(&a)], &[]);
    let (mut case, _) = Case::new(plan, &ones(0, (0..100).map(|k| k * 5)), small(20));
    case.probe.raising.lock().unwrap().insert("a".into());
    let passes = case.settle();
    let failed = passes
        .iter()
        .find(|b| status(b, &a) == Some(Status::Failed))
        .expect("a failed slice");
    assert!(evaluated(failed, &a).iter().all(|t| *t < 300));
    let record = case.record(&a).unwrap();
    assert_eq!(record.frontier, 300);
    match &record.error {
        Some(RecordError::Failed { kind, windows, .. }) => {
            assert_eq!(kind, "raised");
            assert_eq!(
                windows,
                &escapement::geometry::Interval::new(300, 301).into()
            );
        }
        other => panic!("{other:?}"),
    }
    // `b`'s cap: its first anchor that reads `a` at 300 or later.
    assert_eq!(case.frontier(&b), Some(291));
    // Live work before the frontier, for both; none after.
    let built = case.write(&[
        Write::Put(0, 101, Value::Number(2.0)),
        Write::Put(0, 401, Value::Number(2.0)),
    ]);
    assert_eq!(evaluated(&built, &a), [100]);
    assert_eq!(evaluated(&built, &b), [100]);
    assert_eq!(status(&built, &a), Some(Status::Kept));
    assert_eq!(status(&built, &b), Some(Status::Held));
    assert_eq!(case.frontier(&a), Some(300));
    // Fixed, and retried: the build goes on from the frontier.
    case.probe.raising.lock().unwrap().clear();
    let built = case.retry(&[&a]);
    assert_eq!(
        case.record(&a).map(|r| (r.frontier, r.error)),
        Some((300, None))
    );
    assert!(evaluated(&built, &a).is_empty());
    let passes = case.settle();
    assert_eq!(evaluated(&passes[0], &a).first(), Some(&300));
    case.agrees();
}

/// Corrections on either side of a frontier: one behind it is live work
/// for the building instance and its held reader; one ahead of it is
/// skipped by the building instance alone, and an instance with no record
/// that reads the same stream gets both at once.
#[test]
fn corrections_on_either_side_of_a_frontier() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let b = add(&mut plan, "look", "b", &[&out(&a)], &[]);
    let c = add(&mut plan, "sum", "c", &["src:0"], &[]);
    let (mut case, _) = Case::new(plan.clone(), &ones(0, (0..100).map(|k| k * 5)), small(20));
    case.settle();
    case.agrees();
    // Redefine `a` alone, so that it builds again while `c` stays current.
    case.activate(&with(&plan, &a, "k", Json::from(2)));
    case.build();
    case.build();
    let f2 = case.frontier(&a).unwrap();
    assert!(f2 > 20 && f2 < 400, "{f2}");
    let built = case.write(&[
        Write::Put(0, f2 - 8, Value::Number(7.0)),
        Write::Put(0, f2 + 41, Value::Number(7.0)),
    ]);
    assert_eq!(evaluated(&built, &a), [floor(f2 - 8)]);
    assert_eq!(evaluated(&built, &c), [floor(f2 - 8), floor(f2 + 41)]);
    let cap = case.frontier(&b).unwrap();
    assert!(evaluated(&built, &b).iter().all(|t| *t < cap));
    assert_eq!(case.frontier(&a), Some(f2));
    case.settle();
    case.agrees();
}

/// A delete of a window's only reading: before the frontier, the live
/// pass retracts the window's output; after it, the stale output stays
/// until the build reaches the window, and is retracted then.
#[test]
fn a_delete_of_a_windows_last_reading() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let (mut case, _) = Case::new(
        plan.clone(),
        &ones(0, (0..60).map(|k| k * 10 + 3)),
        small(10),
    );
    case.settle();
    case.activate(&with(&plan, &a, "k", Json::from(3)));
    case.build();
    case.build();
    let f = case.frontier(&a).unwrap();
    assert!(f > 50 && f < 500, "{f}");
    let behind = floor(f - 20);
    let ahead = floor(f + 50);
    assert!(case.output(&a).contains_key(&behind));
    assert!(case.output(&a).contains_key(&ahead));
    case.write(&[Write::Delete(0, behind, 10), Write::Delete(0, ahead, 10)]);
    assert!(!case.output(&a).contains_key(&behind));
    assert!(case.output(&a).contains_key(&ahead), "a stale window waits");
    case.settle();
    assert!(!case.output(&a).contains_key(&ahead));
    case.agrees();
}

/// Activating the previous plan again rebuilds from the start and writes
/// only what differs: the windows the redefinition built before its
/// frontier, and nothing past it, which still holds the first
/// definition's output.
#[test]
fn reactivating_the_previous_plan_rewrites_only_differences() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let (mut case, _) = Case::new(plan.clone(), &ones(0, (0..100).map(|k| k * 5)), small(20));
    case.settle();
    let first = case.output(&a);
    case.activate(&with(&plan, &a, "k", Json::from(2)));
    case.build();
    case.build();
    let f = case.frontier(&a).unwrap();
    let changed = first.range(..f).count();
    assert!(
        changed > 2 && changed < first.len(),
        "{changed} of {}",
        first.len()
    );
    case.activate(&plan);
    assert_eq!(case.frontier(&a), Some(Time::MIN));
    let written: usize = case.settle().iter().map(|b| b.changes.len()).sum();
    assert_eq!(written, changed);
    assert_eq!(case.output(&a), first);
    case.agrees();
}

/// Slices follow real row counts: a stream ten times denser in its last
/// stretch gets slices a tenth as long there, and no slice reads more
/// than its share and one window.
#[test]
fn slices_follow_real_row_counts() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    // One reading a bucket for 150 buckets, then ten a bucket for 50.
    let mut times: Vec<Time> = (0..150).map(|k| k * 10).collect();
    times.extend((0..500).map(|k| 1500 + k));
    let settings = Settings {
        row_budget: 100_000,
        ..small(80)
    };
    let (mut case, _) = Case::new(plan, &ones(0, times), settings);
    let share = 40;
    let passes = case.settle();
    let (mut sparse, mut dense) = (Vec::new(), Vec::new());
    for built in &passes {
        let report = &built.report.instances[&a];
        assert!(
            report.input_rows <= share + 10,
            "{} rows: {report:?}",
            report.input_rows
        );
        let anchors = &report.evaluated;
        let length = anchors.last().unwrap() - anchors.first().unwrap() + 10;
        match anchors.first().unwrap() {
            t if *t < 1500 && *anchors.last().unwrap() < 1500 => sparse.push(length),
            t if *t >= 1500 => dense.push(length),
            _ => {}
        }
    }
    assert!(dense.iter().all(|l| *l <= 50), "dense slices {dense:?}");
    assert!(sparse.iter().any(|l| *l >= 300), "sparse slices {sparse:?}");
    case.agrees();
}

/// Writes keep landing while an instance builds, on both sides of the
/// frontier, and the build still ends with every stream the oracle's.
#[test]
fn writes_during_a_build_land_on_both_sides() {
    let mut plan = templates();
    let a = add(&mut plan, "total", "a", &["src:0"], &[]);
    add(&mut plan, "look", "b", &[&out(&a), "src:1"], &[]);
    let mut writes = ones(0, (0..80).map(|k| k * 6));
    writes.extend(ones(1, (0..80).map(|k| k * 6)));
    // The budget lets a live pass carry a write behind `a`'s frontier to
    // its end, once `a` is built, with `a`'s stored output and `b` read
    // too; a smaller one moves the frontier back after every build and
    // the loop never ends.
    let (mut case, _) = Case::new(plan, &writes, small(64));
    let mut k = 0;
    while case.build().is_some() {
        k += 1;
        let f = case.frontier(&a).unwrap_or(480);
        case.write(&[
            Write::Put(0, (f - 13).max(0), Value::Number(k as f64)),
            Write::Put(1, f + 17, Value::Number(k as f64)),
            Write::Put(0, 600 + k, Value::Number(1.0)),
        ]);
        assert!(k < 200);
    }
    case.agrees();
}

/// A crash mid-build loses at most the build pass in progress: on a
/// DuckDB store closed with a pass computed but not committed, and opened
/// again with a new memory, the next build pass starts at the frontier
/// the last commit left, the running total's carry read back from the
/// published output.
#[test]
fn a_crash_mid_build_resumes_at_the_frontier() {
    let mut plan = templates();
    let r = add(&mut plan, "total", "r", &["src:0"], &[]);
    let (mut case, _) = Case::on(
        Backend::duckdb(),
        plan,
        &ones(0, (0..200).map(|k| k * 5)),
        small(40),
    );
    case.build();
    case.build();
    let f = case.frontier(&r).unwrap();
    assert!(f > 0 && f < 900, "{f}");
    // The pass the crash interrupts: computed, never committed.
    let pass = Pass::build(&*case.store).unwrap();
    let lost = build_with(
        &*case.store,
        &case.functions,
        &case.settings,
        &pass,
        &mut case.memory,
    )
    .unwrap()
    .unwrap();
    assert_eq!(evaluated(&lost, &r).first(), Some(&f));
    drop(lost);
    case.reopen();
    assert_eq!(case.frontier(&r), Some(f));
    assert!(case.memory.may_build());
    let built = case.build().unwrap();
    assert_eq!(evaluated(&built, &r).first(), Some(&f));
    case.settle();
    case.agrees();
}

/// A live pass costs the same with thirty thousand building records as
/// with none: a write to one instance's input visits that instance alone,
/// reads no record and sizes no slice, and takes about as long.
#[test]
fn a_live_pass_costs_the_same_with_30000_building_records() {
    use crate::common::faulty::Faulty;
    use std::time::{Duration, Instant};
    let backend = Backend::duckdb();
    let store = Faulty::new(backend.store());
    sources(&*store);
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let functions = Reference::new().per_window(MODULE, "sum", sum(&Probe::default()));
    let settings = Settings::default();
    let mut memory = Memory::default();
    let step = |memory: &mut Memory, e: repair::Epoch| {
        publish_sources(&*store, &e).unwrap();
        let pass = Pass::next(&*store).unwrap().unwrap();
        let started = Instant::now();
        let mut built = live_with(&*store, &functions, &settings, &pass, memory).unwrap();
        let n = commit(&*store, &mut built).unwrap();
        memory.committed(&built.records, &built.forced, n);
        (built, started.elapsed())
    };
    let mut writes = ones(0, (0..100).map(|k| k * 5));
    writes.extend(ones(1, (0..100).map(|k| k * 5)));
    step(
        &mut memory,
        repair::Epoch::new(changes(&*store, &writes)).activating(&plan),
    );
    let mut builds = 0;
    while memory.may_build() {
        let pass = Pass::build(&*store).unwrap();
        let mut built = build_with(&*store, &functions, &settings, &pass, &mut memory)
            .unwrap()
            .unwrap();
        let n = commit(&*store, &mut built).unwrap();
        memory.committed(&built.records, &built.forced, n);
        builds += 1;
        assert!(builds < 10);
    }
    // Five live passes, each a write to `a`'s input: the median time.
    let measure = |memory: &mut Memory, at: Time| {
        let mut times = Vec::new();
        for k in 0..5 {
            store.recount();
            let t = at + 10 * k;
            let e = repair::Epoch::new(changes(&*store, &[Write::Put(0, t, Value::Number(2.0))]));
            let (built, took) = step(memory, e);
            assert_eq!(built.report.instances.keys().collect::<Vec<_>>(), [&a]);
            assert_eq!(evaluated(&built, &a), [floor(t)]);
            for call in ["maintenance", "counts", "extent"] {
                assert_eq!(store.calls(call), 0, "{call} at {t}");
            }
            times.push(took);
        }
        times.sort();
        times[2]
    };
    measure(&mut memory, 1000);
    let none = measure(&mut memory, 2000);
    for k in 0..30_000 {
        add(&mut plan, "sum", &format!("b{k:05}"), &["src:1"], &[]);
    }
    let built = step(
        &mut memory,
        repair::Epoch::new(changes(&*store, &[])).activating(&plan),
    )
    .0;
    assert_eq!(built.records.len(), 30_000);
    assert_eq!(memory.unfailed(), 30_000);
    measure(&mut memory, 3000);
    let building = measure(&mut memory, 4000);
    println!("a live pass: {none:?} with no record, {building:?} with 30,000 building");
    assert!(
        building <= none * 3 + Duration::from_millis(30),
        "{building:?} with 30,000 records, {none:?} with none"
    );
}

/// A bulk import too large for a live pass, one epoch of corrections (section
/// 4 of the design): the instance it reaches reads nothing of it, its frontier
/// moves back to the first window the import reaches, and build passes bring
/// it forward within the budget. A small write in the same epoch is evaluated
/// in the live pass.
#[test]
fn a_bulk_import_becomes_builds_within_the_budget() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let b = add(&mut plan, "sum", "b", &["src:1"], &[]);
    let mut writes = ones(0, 0..400);
    writes.extend(ones(1, 0..400));
    // Reads over more than one window (10 of `read_span`'s 160) are
    // counted before they are made.
    let settings = Settings {
        read_span: 160,
        ..small(64)
    };
    let (mut case, _) = Case::new(plan, &writes, settings);
    case.settle();
    case.agrees();
    let mut correction: Vec<Write> = (53..353)
        .map(|t| Write::Put(0, t, Value::Number(2.0)))
        .collect();
    correction.push(Write::Put(1, 391, Value::Number(5.0)));
    let built = case.write(&correction);
    assert_eq!(status(&built, &a), Some(Status::Building));
    assert_eq!(evaluated(&built, &a), Vec::<Time>::new());
    assert_eq!(case.frontier(&a), Some(50));
    assert_eq!(evaluated(&built, &b), [390]);
    assert!(built.rows.0 <= 64, "{} rows", built.rows.0);
    let passes = case.settle();
    assert!(passes.len() >= 5, "{} build passes", passes.len());
    for pass in &passes {
        // A slice of half the budget, at least one bucket, and the stored
        // output it compares with.
        assert!(pass.rows.0 <= 2 * 64, "{} rows", pass.rows.0);
    }
    case.agrees();
}

/// Live turns that count their reads first, made in parallel, do not each
/// take what is left of the budget: what fits is reserved. Five
/// corrections of 40 readings, each counted (`read_span` 160), into a
/// budget of 100 rows: at most two are read, the rest get frontiers, and
/// the pass reads no more than the budget.
#[test]
fn parallel_live_turns_share_the_budget() {
    let mut plan = templates();
    let ids: Vec<InstanceId> = (0..5)
        .map(|n| {
            add(
                &mut plan,
                "sum",
                &format!("i{n}"),
                &[&format!("src:{n}")],
                &[],
            )
        })
        .collect();
    let mut writes = Vec::new();
    for n in 0..5 {
        writes.extend(ones(n, 0..400));
    }
    let settings = Settings {
        read_span: 160,
        threads: 8,
        ..small(100)
    };
    let (mut case, _) = Case::new(plan, &writes, settings);
    case.settle();
    let correction: Vec<Write> = (0..5)
        .flat_map(|n| (100..140).map(move |t| Write::Put(n, t, Value::Number(2.0))))
        .collect();
    let built = case.write(&correction);
    let read = ids
        .iter()
        .filter(|id| !evaluated(&built, id).is_empty())
        .count();
    assert!(read <= 2, "{read} corrections read");
    assert!(built.rows.0 <= 100, "{} rows", built.rows.0);
    case.settle();
    case.agrees();
}

/// The budget bounds what a pass reads, not what it writes (section 4 of
/// the design). A correction of 40 readings into an instance with a
/// window per reading, counted (`read_span` 160): its turn reads the 40
/// inputs and the 40 stored outputs it compares with, 80 rows, and holds
/// 40 differences. With a budget of 100 it is evaluated in the live pass,
/// and the pass holds 120 rows in all: more than `pass_rows`, under twice
/// it. The note reports both.
#[test]
fn the_budget_bounds_reads_and_not_differences() {
    let mut plan = templates();
    let mut each = template(0, false);
    each.window = Window::buckets(0, 1).unwrap();
    plan.templates.insert("each".into(), each);
    let a = add(&mut plan, "each", "a", &["src:0"], &[]);
    let settings = Settings {
        read_span: 160,
        ..small(100)
    };
    let (mut case, _) = Case::new(plan, &ones(0, 0..200), settings);
    case.settle();
    let correction: Vec<Write> = (100..140)
        .map(|t| Write::Put(0, t, Value::Number(2.0)))
        .collect();
    let built = case.write(&correction);
    assert_eq!(evaluated(&built, &a).len(), 40);
    assert_eq!(case.frontier(&a), None);
    assert_eq!(built.rows.0, 80);
    assert_eq!(built.changes.len(), 40);
    let note = built.note();
    assert_eq!(note["rows"], 80);
    assert_eq!(note["differences"], 40);
    case.agrees();
}

/// The read point is pulled back (section 4 of the design): a live pass
/// reads source epochs while their keys come to at most an eighth of the
/// budget, the first always, and the next pass reads on from there.
#[test]
fn the_read_point_is_pulled_back() {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let (mut case, _) = Case::new(plan, &ones(0, 0..10), small(64));
    case.settle();
    assert_eq!(case.settings.pass_keys(), 8);
    let first = case.store.published().unwrap();
    // Epochs of 3, 4, 20 and 1 keys.
    for times in [10..13, 13..17, 17..37, 37..38] {
        let e = repair::Epoch::new(changes(&*case.store, &ones(0, times)));
        publish_sources(&*case.store, &e).unwrap();
    }
    let all = Pass::next(&*case.store).unwrap().unwrap();
    assert_eq!(all.through, first + 4);
    let mut through = Vec::new();
    while let Some(built) = case.next() {
        through.push(built.pass.through);
    }
    // 3 + 4 keys; 20 alone, being the first; 1.
    assert_eq!(through, [first + 2, first + 3, first + 4]);
    assert_eq!(case.frontier(&a), None);
    case.agrees();
}

/// Readings of `x` on source `n` at `times`.
fn values(n: usize, times: impl IntoIterator<Item = Time>, x: f64) -> Vec<Write> {
    times
        .into_iter()
        .map(|t| Write::Put(n, t, Value::Number(x)))
        .collect()
}

/// A correction too large for a live pass, put back as it was before the
/// builds reach it: A, then B, then A again. Each live turn postpones and
/// keeps the record's older `reflects`, so the stale side may hold windows
/// computed at any cursor since. The build passes evaluate every window
/// whose inputs had a version begin or end since `reflects`, so the
/// windows computed from B are evaluated again, though the net change
/// since `reflects` is none.
fn a_correction_undone_while_postponed(backend: Backend) {
    let mut plan = templates();
    let a = add(&mut plan, "sum", "a", &["src:0"], &[]);
    let r = add(&mut plan, "total", "r", &["src:0"], &[]);
    let b = add(&mut plan, "look", "b", &[&out(&a)], &[]);
    let settings = Settings {
        read_span: 160,
        ..small(64)
    };
    let (mut case, _) = Case::on(backend, plan, &ones(0, 0..400), settings);
    case.settle();
    case.agrees();
    // B over [53, 353): postponed, nothing evaluated.
    let built = case.write(&values(0, 53..353, 2.0));
    assert_eq!(evaluated(&built, &a), Vec::<Time>::new());
    let reflects = case.record(&a).unwrap().reflects;
    // Two build passes compute part of the stale side from B.
    case.build();
    case.build();
    let f = case.frontier(&a).unwrap();
    assert!(f > 50 && f < 350, "{f}");
    // A again, everywhere B was: postponed again, from before the frontier.
    let built = case.write(&values(0, 53..353, 1.0));
    assert_eq!(evaluated(&built, &a), Vec::<Time>::new());
    assert_eq!(case.record(&a).unwrap().reflects, reflects);
    assert_eq!(case.frontier(&a), Some(50));
    // And B again on a few readings past where the build stopped, then A.
    case.build();
    case.write(&values(0, 300..303, 2.0));
    case.write(&values(0, 300..303, 1.0));
    case.reopen();
    case.settle();
    case.agrees();
    for id in [&a, &r, &b] {
        assert_eq!(case.record(id), None, "{id}");
    }
}

#[test]
fn a_correction_undone_while_postponed_in_memory() {
    a_correction_undone_while_postponed(Backend::memory());
}

#[test]
fn a_correction_undone_while_postponed_in_duckdb() {
    a_correction_undone_while_postponed(Backend::duckdb());
}
