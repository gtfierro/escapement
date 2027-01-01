//! Explicit recomputation (`docs/freshness.md`, "Recomputation"): a
//! request names instances and anchor ranges, and the build passes
//! evaluate exactly those windows again, whatever their inputs did, then
//! repair downstream only where outputs change.
//!
//! The functions here record every window they evaluate, and add an
//! offset that a test can change, as a function's code may change outside
//! the plan: the reason to recompute.

use crate::common::fixture::{Builder, activate, delete, put, write};
use crate::common::settings;
use crate::support::exec::MODULE;
use escapement::exec::WindowCall;
use escapement::exec::reference::{PerWindow, Ports, Raise, Reference};
use escapement::geometry::{Interval, IntervalSet, Time, Window};
use escapement::plan::{InstanceId, Plan, RoleSpec};
use escapement::series::Store;
use escapement::store::{DuckStore, Options};
use escapement::{
    Engine, Error, Executors, InstanceState, Receipt, RecomputationState, RequestId, Settings,
};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// What the functions share with a test: the windows evaluated, the
/// offset added to every result, the instance keys that raise, and a gate
/// that holds one window's evaluation until released.
#[derive(Clone, Default)]
pub(super) struct Probe {
    calls: Arc<Mutex<Vec<(String, Time)>>>,
    offset: Arc<Mutex<f64>>,
    raising: Arc<Mutex<BTreeSet<String>>>,
    gate: Arc<(Mutex<Gate>, std::sync::Condvar)>,
}

/// The window a [`Probe`] holds, and whether its evaluation is waiting.
#[derive(Default)]
struct Gate {
    hold: Option<(String, Time)>,
    held: bool,
}

impl Probe {
    /// The anchors of `template/key` evaluated since the last call, in
    /// order, each as often as it was.
    pub(super) fn take(&self, id: &str) -> Vec<Time> {
        let mut calls = self.calls.lock().unwrap();
        let mut found: Vec<Time> = calls
            .iter()
            .filter(|(i, _)| i == id)
            .map(|(_, t)| *t)
            .collect();
        calls.retain(|(i, _)| i != id);
        found.sort();
        found
    }

    pub(super) fn clear(&self) {
        self.calls.lock().unwrap().clear();
    }

    pub(super) fn offset(&self, x: f64) {
        *self.offset.lock().unwrap() = x;
    }

    /// Holds the evaluation of `id`'s window at `anchor`, when it comes,
    /// until another window is held or [`Probe::release`]; a window held
    /// before goes on.
    pub(super) fn hold(&self, id: &str, anchor: Time) {
        let (gate, wake) = &*self.gate;
        let mut g = gate.lock().unwrap();
        g.hold = Some((id.into(), anchor));
        g.held = false;
        wake.notify_all();
    }

    pub(super) fn release(&self) {
        let (gate, wake) = &*self.gate;
        let mut g = gate.lock().unwrap();
        g.hold = None;
        g.held = false;
        wake.notify_all();
    }

    /// Waits until the held window's evaluation is waiting at the gate.
    pub(super) fn wait_held(&self) {
        let (gate, wake) = &*self.gate;
        let g = gate.lock().unwrap();
        let (g, timeout) = wake
            .wait_timeout_while(g, std::time::Duration::from_secs(60), |g| !g.held)
            .unwrap();
        assert!(
            !timeout.timed_out(),
            "nothing reached the gate {:?}",
            g.hold
        );
    }

    /// Called by every evaluation: waits while it is the window held, at
    /// most 30 seconds, so that a test failing while a window is held
    /// fails instead of waiting for it forever when the engine closes.
    fn pass_gate(&self, id: &str, anchor: Time) {
        let (gate, wake) = &*self.gate;
        let g = gate.lock().unwrap();
        let mine = |g: &Gate| {
            g.hold
                .as_ref()
                .is_some_and(|(i, t)| i == id && *t == anchor)
        };
        if !mine(&g) {
            return;
        }
        let mut g = g;
        g.held = true;
        wake.notify_all();
        let _ = wake
            .wait_timeout_while(g, std::time::Duration::from_secs(30), |g| mine(g))
            .unwrap();
    }

    pub(super) fn raise(&self, key: &str, on: bool) {
        let mut keys = self.raising.lock().unwrap();
        match on {
            true => keys.insert(key.into()),
            false => keys.remove(key),
        };
    }

    /// `sum` of the numbers a window reads, at the start of its body;
    /// `max` of them; `total`, a running total reading its own output on
    /// `prev`. Each adds the offset.
    pub(super) fn executors(&self) -> Executors {
        let wrap = |probe: &Probe, body: fn(&WindowCall, f64) -> Ports| -> PerWindow {
            let probe = probe.clone();
            Arc::new(move |call: &WindowCall| {
                let id = format!("{}/{}", call.template, call.instance);
                probe.pass_gate(&id, call.anchor);
                probe.calls.lock().unwrap().push((id, call.anchor));
                if probe.raising.lock().unwrap().contains(call.instance) {
                    return Err(Raise::Raised(format!("{} raised", call.instance)));
                }
                let offset = *probe.offset.lock().unwrap();
                Ok(body(call, offset))
            })
        };
        let reference = Reference::new()
            .per_window(
                MODULE,
                "sum",
                wrap(self, |c, offset| {
                    let found: Vec<f64> =
                        c.rows.iter().filter_map(|r| r.value.as_number()).collect();
                    if found.is_empty() {
                        return [("p".into(), Vec::new())].into();
                    }
                    let x = found.iter().sum::<f64>() + offset;
                    [(
                        "p".into(),
                        vec![(c.body.start, escapement::exec::Value::Number(x))],
                    )]
                    .into()
                }),
            )
            .per_window(
                MODULE,
                "max",
                wrap(self, |c, offset| {
                    match c
                        .rows
                        .iter()
                        .filter_map(|r| r.value.as_number())
                        .reduce(f64::max)
                    {
                        Some(x) => [(
                            "p".into(),
                            vec![(c.body.start, escapement::exec::Value::Number(x + offset))],
                        )]
                        .into(),
                        None => [("p".into(), Vec::new())].into(),
                    }
                }),
            )
            .per_window(
                MODULE,
                "total",
                wrap(self, |c, offset| {
                    let prev = (c.rows.iter())
                        .filter(|r| r.role == "prev")
                        .filter_map(|r| r.value.as_number())
                        .next_back()
                        .unwrap_or(0.0);
                    let own: f64 = (c.rows.iter())
                        .filter(|r| r.role != "prev")
                        .filter_map(|r| r.value.as_number())
                        .sum();
                    [(
                        "p".into(),
                        vec![(
                            c.anchor,
                            escapement::exec::Value::Number(prev + own + offset),
                        )],
                    )]
                    .into()
                }),
            );
        Executors::shared(Arc::new(reference))
    }
}

/// `t/a` sums `src` into `out` in buckets of 10, and `u/b` takes the
/// largest of `out` in the same buckets into `top`.
pub(super) fn chain() -> Plan {
    Builder::new()
        .template(
            "t",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .template(
            "u",
            "max",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("u", "b", &[("p", "top")], &[("x", "out")])
        .build()
}

/// A reading of 1 at every time in `[0, end)`.
pub(super) fn ones(end: Time) -> Vec<escapement::series::Row> {
    (0..end).map(|t| put("src", t, 1.)).collect()
}

pub(super) fn a() -> InstanceId {
    InstanceId::new("t", "a")
}

pub(super) fn b() -> InstanceId {
    InstanceId::new("u", "b")
}

pub(super) fn id(n: &str) -> RequestId {
    RequestId::new("ops", n)
}

pub(super) fn ranges(r: &[(Time, Time)]) -> Option<Vec<Interval>> {
    Some(r.iter().map(|&(s, e)| Interval::new(s, e)).collect())
}

pub(super) fn set(r: &[(Time, Time)]) -> IntervalSet {
    r.iter().map(|&(s, e)| Interval::new(s, e)).collect()
}

/// Passes of a few rows, so that a recomputation takes many.
pub(super) fn small() -> Settings {
    let mut s = settings(true);
    s.repair.pass_rows = 12;
    s.repair.build_bucket = 10;
    s
}

pub(super) fn open(dir: &Path, probe: &Probe, settings: Settings) -> Engine {
    let store = Arc::new(DuckStore::open(dir, &Options::default()).unwrap());
    Engine::open(store, probe.executors(), settings).unwrap()
}

/// A manual engine on a new store at `dir` with [`chain`] built over
/// [`ones`] to `end`, and the probe cleared.
pub(super) fn built(dir: &Path, probe: &Probe, settings: Settings, end: Time) -> Engine {
    let engine = open(dir, probe, settings);
    write(&engine, "w", ones(end));
    activate(&engine, "p", chain());
    while engine.step().unwrap().is_some() {}
    probe.clear();
    engine
}

pub(super) fn drain(engine: &Engine) {
    while engine.step().unwrap().is_some() {}
}

pub(super) fn numbers(engine: &Engine, stream: &str) -> Vec<(Time, f64)> {
    crate::common::fixture::numbers_of(&engine.snapshot(), stream)
}

pub(super) fn refused(r: escapement::Result<Receipt>) -> String {
    match r {
        Err(Error::Refused(why)) => why,
        other => panic!("not refused: {other:?}"),
    }
}

pub(super) fn recompute(
    engine: &Engine,
    name: &str,
    instances: &[InstanceId],
    r: Option<Vec<Interval>>,
) -> Receipt {
    let instances = instances.iter().cloned().collect();
    engine.recompute(id(name), instances, r).unwrap()
}

/// Two disjoint ranges force exactly their windows, once each, and none
/// between them: a frontier alone could not say so. Values that come out
/// the same change nothing downstream. The status counts the windows.
#[test]
fn disjoint_ranges_force_exactly_their_windows() {
    for settings in [settings(true), small()] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::default();
        let engine = built(dir.path(), &probe, settings, 200);
        let before = numbers(&engine, "out");
        let r = ranges(&[(100, 110), (20, 40)]);
        recompute(&engine, "r", &[a()], r);
        let status = engine.recomputation(&id("r")).unwrap();
        assert_eq!(status.state, RecomputationState::Admitted);
        drain(&engine);
        assert_eq!(probe.take("t/a"), [20, 30, 100]);
        assert_eq!(probe.take("u/b"), Vec::<Time>::new());
        assert_eq!(numbers(&engine, "out"), before);
        let status = engine.recomputation(&id("r")).unwrap();
        assert_eq!(status.state, RecomputationState::Complete);
        let one = &status.instances[&a()];
        assert_eq!(one.state, InstanceState::Complete);
        assert_eq!(one.requested, set(&[(20, 40), (100, 110)]));
        assert_eq!(one.completed, one.requested);
        assert!(one.remaining.is_empty());
        assert_eq!(one.windows.evaluated, 3);
        assert_eq!(one.windows.remaining, Some(0));
        engine.close(true).unwrap();
    }
}

/// A function whose results changed: the forced windows publish new
/// values, and the reader is evaluated where they changed, and nowhere
/// else.
#[test]
fn changed_results_repair_downstream_where_they_change() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 100);
    probe.offset(5.);
    recompute(&engine, "r", &[a()], ranges(&[(20, 40)]));
    drain(&engine);
    assert_eq!(probe.take("t/a"), [20, 30]);
    assert_eq!(probe.take("u/b"), [20, 30]);
    let out = numbers(&engine, "out");
    let expected: Vec<(Time, f64)> = (0..10)
        .map(|k| (10 * k, if k == 2 || k == 3 { 15. } else { 10. }))
        .collect();
    assert_eq!(out, expected);
    let top: Vec<(Time, f64)> = numbers(&engine, "top")
        .into_iter()
        .filter(|(t, _)| (20..40).contains(t))
        .collect();
    assert_eq!(top, [(20, 20.), (30, 20.)]);
    engine.close(true).unwrap();
}

/// Leaving the ranges out recomputes all of the instance's history.
#[test]
fn omitted_ranges_recompute_all_history() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, small(), 200);
    probe.offset(1.);
    recompute(&engine, "all", &[a()], None);
    drain(&engine);
    let every: Vec<Time> = (0..20).map(|k| 10 * k).collect();
    assert_eq!(probe.take("t/a"), every);
    assert!(numbers(&engine, "out").iter().all(|(_, x)| *x == 11.));
    let status = engine.recomputation(&id("all")).unwrap();
    assert_eq!(status.state, RecomputationState::Complete);
    assert_eq!(status.instances[&a()].windows.evaluated, 20);
    engine.close(true).unwrap();
}

/// A running total recomputed over a range goes on past it while its
/// results change, and from its start only.
#[test]
fn a_sequential_instance_propagates_past_the_range() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, settings(true));
    write(&engine, "w", (1..=10).map(|t| put("src", t, 1.)).collect());
    let plan = Builder::new()
        .template(
            "s",
            "total",
            Window::instant(),
            &[
                ("x", RoleSpec::span(0, 0)),
                ("prev", RoleSpec::latest(None).own_ports(["p"])),
            ],
            &["p"],
        )
        .instance("s", "r", &[("p", "running")], &[("x", "src")])
        .build();
    activate(&engine, "p", plan);
    drain(&engine);
    probe.clear();
    probe.offset(1.);
    let r = InstanceId::new("s", "r");
    recompute(&engine, "r", std::slice::from_ref(&r), ranges(&[(3, 5)]));
    drain(&engine);
    assert_eq!(probe.take("s/r"), [3, 4, 5, 6, 7, 8, 9, 10]);
    let running = numbers(&engine, "running");
    // Totals of 1 to 2, then each later one adds the offset as well.
    let expected: Vec<(Time, f64)> = (1..=10)
        .map(|t| {
            (
                t,
                if t < 3 {
                    t as f64
                } else {
                    2. + 2. * (t - 2) as f64
                },
            )
        })
        .collect();
    assert_eq!(running, expected);
    let status = engine.recomputation(&id("r")).unwrap();
    assert_eq!(status.instances[&r].requested, set(&[(3, 5)]));
    assert_eq!(status.state, RecomputationState::Complete);
    engine.close(true).unwrap();
}

/// Previewing a recomputation counts the reader downstream as potential
/// work over the windows that read the forced ones, changes nothing, and
/// bounds what runs: with new results the reader runs inside it; with the
/// same results it does not run at all.
#[test]
fn preview_bounds_recomputed_and_downstream_work() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 100);
    let names: BTreeSet<InstanceId> = [a()].into();
    let r = [Interval::new(20, 40), Interval::new(70, 80)];
    let status = engine.status();
    let plan = engine.snapshot().plan().unwrap();
    let preview = engine.preview_recompute(&names, Some(&r)).unwrap();
    assert_eq!(engine.status(), status, "preview published");
    assert_eq!(engine.snapshot().plan().unwrap(), plan);
    assert!(engine.recomputation(&id("r")).is_err());
    assert_eq!(engine.step().unwrap(), None, "preview left work");

    let forced = &preview.instances[&a()];
    assert_eq!(forced.reevaluated, set(&[(20, 40), (70, 80)]));
    assert_eq!(forced.earliest, Some(20));
    assert_eq!(forced.potential.windows, 0);
    let reader = &preview.downstream[&b()];
    assert_eq!(reader.potential.anchors, set(&[(20, 40), (70, 80)]));
    assert_eq!(reader.potential.windows, 3);
    assert_eq!((reader.earliest, reader.sequential), (Some(20), false));
    assert_eq!(reader.via, [a()].into());
    assert!(!reader.potential.uncertain);

    // The same results: the reader is not evaluated.
    recompute(&engine, "same", &[a()], ranges(&[(20, 40), (70, 80)]));
    drain(&engine);
    assert_eq!(probe.take("t/a"), [20, 30, 70]);
    assert_eq!(probe.take("u/b"), Vec::<Time>::new());

    // New results: it is, inside the windows previewed.
    probe.offset(5.);
    recompute(&engine, "r", &[a()], ranges(&[(20, 40), (70, 80)]));
    drain(&engine);
    let ran = probe.take("u/b");
    assert_eq!(ran, [20, 30, 70]);
    assert!(ran.iter().all(|t| reader.potential.anchors.contains(*t)));
    engine.close(true).unwrap();
}

/// A running total recomputed over a range may go on past it: preview
/// counts the windows after the range as potential work, from the end of
/// the range to the last reading, and the evaluation stays inside them.
#[test]
fn preview_counts_a_sequential_carry_as_potential() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, settings(true));
    write(&engine, "w", (1..=10).map(|t| put("src", t, 1.)).collect());
    let plan = Builder::new()
        .template(
            "s",
            "total",
            Window::instant(),
            &[
                ("x", RoleSpec::span(0, 0)),
                ("prev", RoleSpec::latest(None).own_ports(["p"])),
            ],
            &["p"],
        )
        .instance("s", "r", &[("p", "running")], &[("x", "src")])
        .build();
    activate(&engine, "p", plan);
    drain(&engine);
    probe.clear();
    probe.offset(1.);
    let r = InstanceId::new("s", "r");
    let preview = engine
        .preview_recompute(&[r.clone()].into(), Some(&[Interval::new(3, 5)]))
        .unwrap();
    let total = &preview.instances[&r];
    assert!(total.sequential);
    assert_eq!(total.reevaluated, set(&[(3, 5)]));
    assert_eq!(total.potential.anchors, set(&[(5, 11)]));
    assert_eq!(total.potential.windows, 6);
    assert_eq!(total.earliest, Some(3));
    assert!(preview.downstream.is_empty());
    recompute(&engine, "r", std::slice::from_ref(&r), ranges(&[(3, 5)]));
    drain(&engine);
    let covered = total.reevaluated.union(&total.potential.anchors);
    let ran = probe.take("s/r");
    assert_eq!(ran.len() as u64, total.windows + total.potential.windows);
    assert!(ran.iter().all(|t| covered.contains(*t)));
    engine.close(true).unwrap();
}

/// Ranges are cut to the instance's active interval; ranges outside it
/// are a successful no-op, skipped with the reason.
#[test]
fn ranges_are_cut_to_the_active_interval() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, settings(true));
    write(&engine, "w", ones(200));
    activate(
        &engine,
        "p",
        Builder(chain())
            .active("t", "a", Interval::new(50, 150))
            .build(),
    );
    drain(&engine);
    probe.clear();
    recompute(&engine, "cut", &[a()], ranges(&[(0, 60), (140, 300)]));
    drain(&engine);
    assert_eq!(probe.take("t/a"), [50, 140]);
    let status = engine.recomputation(&id("cut")).unwrap();
    assert_eq!(
        status.instances[&a()].requested,
        set(&[(50, 60), (140, 150)])
    );

    recompute(&engine, "outside", &[a()], ranges(&[(300, 400)]));
    drain(&engine);
    assert!(probe.take("t/a").is_empty());
    let status = engine.recomputation(&id("outside")).unwrap();
    assert_eq!(status.state, RecomputationState::Complete);
    let one = &status.instances[&a()];
    assert_eq!(one.state, InstanceState::Skipped);
    assert!(one.reason.as_deref().unwrap().contains("active interval"));
    engine.close(true).unwrap();
}

/// What admission refuses: no ranges, empty or reversed ranges, an
/// instance the plan does not have, no instance, and one failed instance
/// alone, whose retry resumes its work.
#[test]
fn admission_refuses_what_cannot_be_recomputed() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 100);
    let send = |n: &str, ids: &[InstanceId], r: Option<Vec<Interval>>| {
        engine.recompute(id(n), ids.iter().cloned().collect(), r)
    };
    assert!(refused(send("1", &[a()], Some(Vec::new()))).contains("leave ranges out"));
    assert!(refused(send("2", &[a()], ranges(&[(5, 5)]))).contains("range"));
    assert!(refused(send("3", &[a()], ranges(&[(9, 5)]))).contains("range"));
    let missing = InstanceId::new("t", "zz");
    assert!(refused(send("4", &[missing], None)).contains("not an instance"));
    assert!(refused(send("5", &[], None)).contains("instance"));

    probe.raise("a", true);
    write(&engine, "late", vec![put("src", 150, 1.)]);
    drain(&engine);
    let why = refused(send("6", &[a()], None));
    assert!(why.contains("retry"), "{why}");
    // Named with others, a failed instance is skipped and they go on.
    recompute(&engine, "7", &[a(), b()], ranges(&[(0, 30)]));
    drain(&engine);
    let status = engine.recomputation(&id("7")).unwrap();
    assert_eq!(status.instances[&a()].state, InstanceState::Skipped);
    assert!(
        status.instances[&a()]
            .reason
            .as_deref()
            .unwrap()
            .contains("retry")
    );
    assert_eq!(status.instances[&b()].state, InstanceState::Complete);
    assert_eq!(status.state, RecomputationState::Complete);
    engine.close(true).unwrap();
}

/// A request sent again under its identity is the same request, and its
/// status is found by identity after the engine is reopened.
#[test]
fn a_request_is_deduplicated_and_survives_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 100);
    let first = recompute(&engine, "r", &[a()], ranges(&[(0, 20)]));
    let again = recompute(&engine, "r", &[a()], ranges(&[(0, 20)]));
    assert_eq!(first, again);
    engine.close(false).unwrap();

    let engine = open(dir.path(), &probe, settings(true));
    assert_eq!(
        engine.recomputation(&id("r")).unwrap().state,
        RecomputationState::Admitted
    );
    drain(&engine);
    assert_eq!(probe.take("t/a"), [0, 10]);
    engine.close(true).unwrap();
    let engine = open(dir.path(), &probe, settings(true));
    let status = engine.recomputation(&id("r")).unwrap();
    assert_eq!(status.sequence, first.sequence);
    assert_eq!(status.state, RecomputationState::Complete);
    assert!(matches!(
        engine.recomputation(&id("never")),
        Err(Error::NotFound(_))
    ));
    engine.close(true).unwrap();
}

/// `u/b` held by a failure of `t/a` at 150, after a request to recompute
/// it over `[0, 200)`: the windows before the hold are done and the rest
/// wait. Its cap is 141, the first anchor time whose window could read the
/// failed output, so `[141, 200)` remains. Returns the engine.
fn held(dir: &Path, probe: &Probe) -> Engine {
    let engine = built(dir, probe, settings(true), 200);
    probe.raise("a", true);
    write(&engine, "fix", vec![put("src", 155, 2.)]);
    drain(&engine);
    probe.clear();
    recompute(&engine, "r", &[b()], ranges(&[(0, 200)]));
    drain(&engine);
    let done: Vec<Time> = (0..15).map(|k| 10 * k).collect();
    assert_eq!(probe.take("u/b"), done);
    let status = engine.recomputation(&id("r")).unwrap();
    let one = &status.instances[&b()];
    assert_eq!(one.remaining, set(&[(141, 200)]));
    assert_eq!(one.state, InstanceState::Failed);
    assert_eq!(one.held_by, [a()]);
    assert_eq!(status.state, RecomputationState::Failed);
    engine
}

/// Work a failure holds waits for a retry, which resumes it; waiting
/// times out meanwhile, and the work goes on.
#[test]
fn a_retry_resumes_held_work() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = held(dir.path(), &probe);
    probe.raise("a", false);
    engine.retry(id("retry"), [a()].into()).unwrap();
    drain(&engine);
    let resumed = probe.take("u/b");
    assert!(
        [150, 160, 170, 180, 190]
            .iter()
            .all(|t| resumed.contains(t)),
        "{resumed:?}"
    );
    let status = engine.recomputation(&id("r")).unwrap();
    assert_eq!(status.state, RecomputationState::Complete);
    assert_eq!(status.instances[&b()].completed, set(&[(0, 200)]));
    engine.close(true).unwrap();
}

/// What each kind of plan change does to work still to do: an unrelated
/// change, rebinding, and widening leave it; narrowing the bounds
/// supersedes what left them; a redefinition or a removal supersedes the
/// rest, and a new instance under the name never takes it up.
#[test]
fn plan_changes_supersede_only_what_they_must() {
    let remaining = |engine: &Engine| {
        let status = engine.recomputation(&id("r")).unwrap();
        status.instances[&b()].clone()
    };
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = held(dir.path(), &probe);
    let unrelated = Builder(chain())
        .template(
            "v",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("v", "c", &[("p", "other")], &[("x", "src")])
        .build();
    activate(&engine, "unrelated", unrelated.clone());
    drain(&engine);
    assert_eq!(remaining(&engine).remaining, set(&[(141, 200)]));

    // Bounds narrowed to [0, 170): what left them is superseded.
    let narrowed = Builder(unrelated.clone())
        .active("u", "b", Interval::new(0, 170))
        .build();
    activate(&engine, "narrowed", narrowed);
    drain(&engine);
    let one = remaining(&engine);
    assert_eq!(one.remaining, set(&[(141, 170)]));
    assert_eq!(one.superseded, set(&[(170, 200)]));
    assert!(one.reason.as_deref().unwrap().contains("active interval"));
    // Widened again: nothing comes back, nothing more goes.
    activate(&engine, "widened", unrelated.clone());
    drain(&engine);
    assert_eq!(remaining(&engine).remaining, set(&[(141, 170)]));

    // Removed: the rest is superseded, and a new instance under the name
    // does not take it.
    let mut removed = unrelated.clone();
    removed.instances.remove(&b());
    removed.bindings.retain(|x| x.instance != b());
    activate(&engine, "removed", removed);
    drain(&engine);
    let one = remaining(&engine);
    assert_eq!(one.state, InstanceState::Superseded);
    assert!(one.remaining.is_empty());
    assert!(one.reason.as_deref().unwrap().contains("removed"));
    activate(&engine, "back", unrelated);
    probe.raise("a", false);
    engine.retry(id("retry"), [a()].into()).unwrap();
    drain(&engine);
    let one = remaining(&engine);
    assert_eq!(one.state, InstanceState::Superseded);
    assert_eq!(
        engine.recomputation(&id("r")).unwrap().state,
        RecomputationState::Complete
    );
    engine.close(true).unwrap();
}

/// Bindings that change mid-request leave its work to do: the remaining
/// windows are evaluated under the new bindings once the failure holding
/// them is retried.
#[test]
fn rebinding_keeps_the_work() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = held(dir.path(), &probe);
    // `u/b` reads `out` only before 175 now: rebound, not redefined.
    let mut rebound = chain();
    rebound.bindings.retain(|x| x.instance != b());
    let rebound = Builder(rebound)
        .instance_over(
            "u",
            "b",
            &[("p", "top")],
            &[("x", "out", Interval::new(0, 175))],
            Default::default(),
        )
        .build();
    activate(&engine, "rebound", rebound);
    drain(&engine);
    let one = engine.recomputation(&id("r")).unwrap().instances[&b()].clone();
    assert_eq!(one.remaining, set(&[(141, 200)]));
    assert!(one.superseded.is_empty());
    probe.raise("a", false);
    engine.retry(id("retry"), [a()].into()).unwrap();
    drain(&engine);
    let status = engine.recomputation(&id("r")).unwrap();
    assert_eq!(status.state, RecomputationState::Complete);
    assert_eq!(status.instances[&b()].completed, set(&[(0, 200)]));
    // Past 175 the reader reads nothing, so it has no output there.
    let top: Vec<Time> = numbers(&engine, "top")
        .into_iter()
        .map(|(t, _)| t)
        .collect();
    assert!(top.iter().all(|t| *t < 180), "{top:?}");
    engine.close(true).unwrap();
}

/// A redefinition supersedes what is left, since its rebuild evaluates
/// every window.
#[test]
fn a_redefinition_supersedes_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = held(dir.path(), &probe);
    activate(
        &engine,
        "redefined",
        Builder(chain()).version("u", "max-2").build(),
    );
    drain(&engine);
    let status = engine.recomputation(&id("r")).unwrap();
    let one = &status.instances[&b()];
    assert_eq!(one.state, InstanceState::Superseded);
    assert!(one.reason.as_deref().unwrap().contains("redefined"));
    engine.close(true).unwrap();
}

/// Requests overlapping in time keep their own progress: an evaluation
/// made before a request was applied does not count toward it, and one
/// made after counts toward every request that wants it.
#[test]
fn overlapping_requests_keep_their_own_progress() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = held(dir.path(), &probe);
    // `r` evaluated [0, 150) already; `later` wants [100, 200) again.
    recompute(&engine, "later", &[b()], ranges(&[(100, 200)]));
    drain(&engine);
    assert_eq!(probe.take("u/b"), [100, 110, 120, 130, 140]);
    let later = engine.recomputation(&id("later")).unwrap();
    assert_eq!(later.instances[&b()].remaining, set(&[(141, 200)]));
    // A restart with the shared work pending keeps both requests' rows.
    engine.close(false).unwrap();
    let engine = open(dir.path(), &probe, settings(true));
    for name in ["r", "later"] {
        let status = engine.recomputation(&id(name)).unwrap();
        assert_eq!(
            status.instances[&b()].remaining,
            set(&[(141, 200)]),
            "{name}"
        );
    }
    // Once the failure is retried, one evaluation of [150, 200) finishes
    // both.
    probe.raise("a", false);
    engine.retry(id("retry"), [a()].into()).unwrap();
    drain(&engine);
    let resumed = probe.take("u/b");
    for t in [150, 160, 170, 180, 190] {
        assert_eq!(
            resumed.iter().filter(|x| **x == t).count(),
            1,
            "{resumed:?}"
        );
    }
    for name in ["r", "later"] {
        let status = engine.recomputation(&id(name)).unwrap();
        assert_eq!(status.state, RecomputationState::Complete, "{name}");
    }
    engine.close(true).unwrap();
}

/// Two overlapping requests applied together, in either order: each window
/// they share is evaluated once, and each completes with its own ranges.
#[test]
fn overlapping_requests_in_either_order_share_their_windows() {
    for order in [["first", "second"], ["second", "first"]] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::default();
        let engine = built(dir.path(), &probe, small(), 200);
        probe.offset(1.);
        for name in order {
            let r = if name == "first" { (0, 100) } else { (50, 150) };
            recompute(&engine, name, &[a()], ranges(&[r]));
        }
        drain(&engine);
        let every: Vec<Time> = (0..15).map(|k| 10 * k).collect();
        assert_eq!(probe.take("t/a"), every, "{order:?}");
        for (name, r) in [("first", (0, 100)), ("second", (50, 150))] {
            let status = engine.recomputation(&id(name)).unwrap();
            assert_eq!(status.state, RecomputationState::Complete, "{order:?}");
            assert_eq!(status.instances[&a()].completed, set(&[r]), "{order:?}");
        }
        engine.close(true).unwrap();
    }
}

/// A finished request's status is what it did, and stays so: with sparse
/// readings it counts the windows that ran, not the anchors between the
/// first and last reading, and readings inserted, corrected or deleted
/// afterwards, and plan changes, leave it as it was.
#[test]
fn a_finished_request_keeps_what_it_did() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, settings(true));
    write(&engine, "w", vec![put("src", 0, 1.), put("src", 30, 1.)]);
    activate(&engine, "p", chain());
    drain(&engine);
    probe.clear();
    probe.offset(1.);
    recompute(&engine, "r", &[a()], None);
    drain(&engine);
    assert_eq!(probe.take("t/a"), [0, 30]);
    let done = engine.recomputation(&id("r")).unwrap();
    assert_eq!(done.state, RecomputationState::Complete);
    let one = &done.instances[&a()];
    // Two windows ran; the four anchors from 0 to 30 are not the count.
    assert_eq!(one.windows.evaluated, 2);
    assert_eq!(one.windows.remaining, Some(0));
    let same = |what: &str| {
        let now = engine.recomputation(&id("r")).unwrap();
        assert_eq!(now.state, RecomputationState::Complete, "{what}");
        assert_eq!(now.instances, done.instances, "{what}");
    };
    write(&engine, "later", vec![put("src", 1000, 1.)]);
    drain(&engine);
    same("a reading at 1000");
    write(&engine, "fix", vec![put("src", 30, 5.)]);
    drain(&engine);
    assert_eq!(probe.take("t/a"), [30, 1000]);
    same("a correction");
    write(&engine, "gone", vec![delete("src", 0)]);
    drain(&engine);
    same("a deletion");
    let narrowed = Builder(chain())
        .active("t", "a", Interval::new(0, 20))
        .build();
    activate(&engine, "narrowed", narrowed);
    drain(&engine);
    same("narrowed bounds");
    let mut removed = chain();
    removed.instances.clear();
    removed.bindings.clear();
    activate(&engine, "removed", removed);
    drain(&engine);
    same("removal");
    engine.close(false).unwrap();
    let engine = open(dir.path(), &probe, settings(true));
    let now = engine.recomputation(&id("r")).unwrap();
    assert_eq!(now.instances, done.instances, "reopened");
    engine.close(true).unwrap();
}

/// A request naming two instances, where `t/a` (active over `[0, 30)`)
/// finishes first and `v/c` takes many passes. While `v/c` works, a
/// correction is ingested, a live pass carries every record past the
/// epoch that applied the request, and retention follows it; then `v/c`
/// fails, the engine is reopened and `v/c` retried. Every row stays
/// throughout, the finished one unchanged, and they go together once the
/// request is finished.
#[test]
fn retention_keeps_a_request_whole_while_work_remains() {
    let timeout = std::time::Duration::from_secs(60);
    let c = InstanceId::new("v", "c");
    let plan = Builder(chain())
        .active("t", "a", Interval::new(0, 30))
        .template(
            "v",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("v", "c", &[("p", "other")], &[("x", "src")])
        .build();
    let mut threaded = small();
    threaded.manual = false;
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = open(dir.path(), &probe, threaded.clone());
    write(&engine, "w", ones(200));
    let built = activate(&engine, "p", plan);
    engine.snapshot_built(built, timeout).unwrap();
    probe.offset(1.);
    probe.hold("v/c", 100);
    recompute(&engine, "r", &[a(), c.clone()], None);
    probe.wait_held();
    let status = |engine: &Engine| engine.recomputation(&id("r")).unwrap();
    // Independent build passes can commit in either order. Holding v/c
    // at 100 does not imply that t/a has published all three windows.
    let deadline = std::time::Instant::now() + timeout;
    let early = loop {
        let now = status(&engine);
        if now.instances[&a()].state != InstanceState::Pending {
            break now;
        }
        assert!(std::time::Instant::now() < deadline, "{now:?}");
        std::thread::yield_now();
    };
    let first = early.instances[&a()].clone();
    assert_eq!(first.state, InstanceState::Complete);
    assert_eq!(first.windows.evaluated, 3);
    assert_eq!(early.instances[&c].state, InstanceState::Pending);
    let applied = early.applied.unwrap();
    // A correction every instance reads, published while `v/c` is held;
    // the live pass over it runs before `v/c` reaches 150.
    let fix = write(&engine, "fix", vec![put("src", 25, 2.)]);
    engine.snapshot_applied(fix, timeout).unwrap();
    probe.hold("v/c", 150);
    probe.wait_held();
    let kept = engine.prune(engine.snapshot().epoch()).unwrap();
    assert!(kept > applied, "retention {kept} applied {applied}");
    let now = status(&engine);
    assert_eq!(now.instances[&a()], first, "after retention");
    assert_eq!(now.instances[&c].state, InstanceState::Pending);
    // `v/c` fails at 150 with work left.
    probe.raise("c", true);
    probe.release();
    let failed = engine.wait_recomputation(&id("r"), timeout).unwrap();
    assert_eq!(failed.state, RecomputationState::Failed);
    assert_eq!(failed.instances[&a()], first, "after the failure");
    assert_eq!(failed.instances[&c].state, InstanceState::Failed);
    engine.prune(engine.snapshot().epoch()).unwrap();
    engine.close(true).unwrap();
    let engine = open(dir.path(), &probe, threaded);
    assert_eq!(
        status(&engine).instances,
        failed.instances,
        "after reopening"
    );
    probe.raise("c", false);
    // Until the retry is applied, the request is still failed.
    let retry = engine.retry(id("retry"), [c.clone()].into()).unwrap();
    engine.snapshot_applied(retry, timeout).unwrap();
    let finished = engine.wait_recomputation(&id("r"), timeout).unwrap();
    assert_eq!(finished.state, RecomputationState::Complete);
    assert_eq!(finished.instances[&a()], first, "after the retry");
    let done = &finished.instances[&c];
    assert_eq!(done.completed, set(&[(Time::MIN, Time::MAX)]));
    assert_eq!(done.windows.evaluated, 20);
    // Finished: retention past it lets the whole request go.
    let after = write(&engine, "after", vec![put("src", 26, 2.)]);
    engine.snapshot_built(after, timeout).unwrap();
    engine.prune(engine.snapshot().epoch()).unwrap();
    match engine.recomputation(&id("r")) {
        Err(Error::NotFound(message)) => assert!(message.contains("retention"), "{message}"),
        other => panic!("expected the request to be gone: {other:?}"),
    }
    engine.close(true).unwrap();
}

/// Waiting returns once the request finishes, and times out while it has
/// not, leaving the work to go on.
#[test]
fn waiting_times_out_and_the_work_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let engine = built(dir.path(), &probe, settings(true), 100);
    recompute(&engine, "r", &[a()], ranges(&[(0, 50)]));
    let short = std::time::Duration::from_millis(20);
    assert!(matches!(
        engine.wait_recomputation(&id("r"), short),
        Err(Error::Timeout)
    ));
    drain(&engine);
    let status = engine.wait_recomputation(&id("r"), short).unwrap();
    assert_eq!(status.state, RecomputationState::Complete);
    engine.close(true).unwrap();
}

const CRASH_PATH: &str = "ESCAPEMENT_RECOMPUTE_CRASH_PATH";
const CRASH_AT: &str = "ESCAPEMENT_RECOMPUTE_CRASH_AT";
const CRASH_PHASE: &str = "ESCAPEMENT_RECOMPUTE_CRASH_PHASE";

/// The child of [`a_recomputation_survives_process_exit`]: steps the store
/// at `CRASH_PATH` with an offset of 1 and exits inside its `CRASH_AT`th
/// publication, before the commit (73) or after it (74).
#[test]
fn recompute_crash_worker() {
    let Some(path) = std::env::var_os(CRASH_PATH) else {
        return;
    };
    let at: usize = std::env::var(CRASH_AT).unwrap().parse().unwrap();
    let before = std::env::var(CRASH_PHASE).unwrap() == "before";
    let store = Arc::new(DuckStore::open(Path::new(&path), &Options::default()).unwrap());
    let hook = store.clone();
    let count = std::sync::atomic::AtomicUsize::new(0);
    let store = crate::common::faulty::Faulty::with_publisher(store, move |epoch, publication| {
        if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 < at {
            return hook.publish(epoch, publication);
        }
        hook.publish_with(epoch, publication, &mut || {
            if before {
                crate::common::exit_now(73);
            }
            Ok(())
        })?;
        crate::common::exit_now(74);
    });
    let probe = Probe::default();
    probe.offset(1.);
    let engine = Engine::open(store, probe.executors(), small()).unwrap();
    while engine.step().unwrap().is_some() {}
    panic!("expected an exit during publication {at}");
}

/// A process that exits while a recomputation of all history is under
/// way, before or after a pass commits, leaves a store that finishes it
/// once reopened: every window ends evaluated under the new code, and the
/// request is complete.
#[test]
fn a_recomputation_survives_process_exit() {
    for phase in ["before", "after"] {
        for at in [1, 3, 6] {
            let dir = tempfile::tempdir().unwrap();
            let probe = Probe::default();
            let engine = built(dir.path(), &probe, small(), 200);
            recompute(&engine, "r", &[a()], None);
            engine.close(false).unwrap();

            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "engine::recompute::recompute_crash_worker"])
                .env(CRASH_PATH, dir.path())
                .env(CRASH_AT, at.to_string())
                .env(CRASH_PHASE, phase)
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(if phase == "before" { 73 } else { 74 }),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );

            probe.offset(1.);
            let engine = open(dir.path(), &probe, small());
            let status = engine.recomputation(&id("r")).unwrap();
            assert_ne!(status.state, RecomputationState::Complete, "{phase} {at}");
            drain(&engine);
            let status = engine.recomputation(&id("r")).unwrap();
            assert_eq!(status.state, RecomputationState::Complete, "{phase} {at}");
            assert!(
                numbers(&engine, "out").iter().all(|(_, x)| *x == 11.),
                "{phase} {at}: {:?}",
                numbers(&engine, "out")
            );
            engine.close(true).unwrap();
        }
    }
}

/// Runs [`recompute_crash_worker`] on the store at `dir`, exiting after
/// its `at`th publication commits.
fn crash_after(dir: &Path, at: usize) {
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "engine::recompute::recompute_crash_worker"])
        .env(CRASH_PATH, dir)
        .env(CRASH_AT, at.to_string())
        .env(CRASH_PHASE, "after")
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(74),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
}

/// Two ranges with an untouched gap, and a process that exits after the
/// first range is done (the plan's D3): reopened, the store keeps the
/// first range complete and evaluates the second only. Every request
/// window ends with the new code, the gap and the rest with the old.
#[test]
fn a_restart_between_two_ranges_keeps_the_first_and_the_gap() {
    let mut between = false;
    for at in 1..=6 {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::default();
        let engine = built(dir.path(), &probe, small(), 200);
        recompute(&engine, "r", &[a()], ranges(&[(20, 40), (120, 140)]));
        engine.close(false).unwrap();
        crash_after(dir.path(), at);

        probe.offset(1.);
        let engine = open(dir.path(), &probe, small());
        let before = engine.recomputation(&id("r")).unwrap().instances[&a()].clone();
        drain(&engine);
        // The reopened engine evaluates only what the request still needed.
        let ran = probe.take("t/a");
        let wanted: Vec<Time> = [20, 30, 120, 130]
            .into_iter()
            .filter(|t| before.remaining.contains(*t))
            .collect();
        assert_eq!(ran, wanted, "at {at}: {before:?}");
        if before.completed == set(&[(20, 40)]) {
            between = true;
        }
        let status = engine.recomputation(&id("r")).unwrap();
        assert_eq!(status.state, RecomputationState::Complete, "at {at}");
        let out: Vec<(Time, f64)> = (0..20)
            .map(|k| 10 * k)
            .map(|t| {
                (
                    t,
                    if [20, 30, 120, 130].contains(&t) {
                        11.
                    } else {
                        10.
                    },
                )
            })
            .collect();
        assert_eq!(numbers(&engine, "out"), out, "at {at}");
        engine.close(true).unwrap();
    }
    assert!(between, "no exit fell between the two ranges");
}

/// A request over a backfill under way (the plan's D1f): the windows
/// before the frontier are evaluated again, those after it are evaluated
/// once, by the backfill, for the request too, and the backfill past the
/// range goes on. Every window runs exactly once, and the result is a
/// fresh build's.
#[test]
fn a_request_over_a_backfill_evaluates_each_window_once() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    probe.offset(1.);
    let engine = open(dir.path(), &probe, small());
    write(&engine, "w", ones(200));
    activate(&engine, "p", chain());
    engine.close(false).unwrap();
    // A process builds part of the history, and exits.
    crash_after(dir.path(), 6);
    let store = Arc::new(DuckStore::open(dir.path(), &Options::default()).unwrap());
    let frontier = store.maintenance(store.published().unwrap()).unwrap()[&a()].frontier;
    assert!(
        (10..150).contains(&frontier),
        "the backfill reached {frontier}"
    );
    let engine = Engine::open(store, probe.executors(), small()).unwrap();
    recompute(&engine, "over", &[a()], ranges(&[(0, 150)]));
    drain(&engine);
    let every: Vec<Time> = (0..20).map(|k| 10 * k).collect();
    assert_eq!(probe.take("t/a"), every);
    let status = engine.recomputation(&id("over")).unwrap();
    assert_eq!(status.state, RecomputationState::Complete);
    assert_eq!(status.instances[&a()].completed, set(&[(0, 150)]));
    assert_eq!(
        numbers(&engine, "out"),
        (0..20).map(|k| (10 * k, 11.)).collect::<Vec<_>>()
    );
    let top = numbers(&engine, "top");
    engine.close(true).unwrap();
    let fresh = tempfile::tempdir().unwrap();
    let again = built(fresh.path(), &probe, small(), 200);
    assert_eq!(numbers(&again, "top"), top);
    again.close(true).unwrap();
}

/// The two-year hourly case of the performance requirement, in small:
/// two 7-day ranges of an hourly instance over two years force exactly
/// 336 windows, however long the history.
#[test]
fn two_weeks_of_hourly_windows_force_336() {
    const HOUR: Time = 3_600_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    // Budgets of a deployment, not the few rows that make other tests
    // split their work: the history is built in a few passes.
    let mut big = settings(true);
    big.repair.row_budget = 1_000_000;
    big.repair.pass_rows = 1_000_000;
    let engine = open(dir.path(), &probe, big);
    let hours = 2 * 365 * 24;
    for (n, part) in (0..hours).collect::<Vec<_>>().chunks(5000).enumerate() {
        let rows = part.iter().map(|h| put("src", h * HOUR, 1.)).collect();
        write(&engine, &format!("w{n}"), rows);
    }
    let plan = Builder::new()
        .template(
            "t",
            "sum",
            Window::buckets(0, HOUR).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .build();
    activate(&engine, "p", plan);
    drain(&engine);
    probe.clear();
    let week = 7 * 24 * HOUR;
    let first = 100 * 24 * HOUR;
    let second = 500 * 24 * HOUR;
    recompute(
        &engine,
        "weeks",
        &[a()],
        ranges(&[(first, first + week), (second, second + week)]),
    );
    drain(&engine);
    assert_eq!(probe.take("t/a").len(), 336);
    let status = engine.recomputation(&id("weeks")).unwrap();
    assert_eq!(status.instances[&a()].windows.evaluated, 336);
    assert_eq!(status.state, RecomputationState::Complete);
    engine.close(true).unwrap();
}

/// The laws, over random ranges (open ends, overlaps and gaps) and pass
/// budgets: exactly the windows anchored in the requested ranges are
/// evaluated, once each; the outputs are what the changed code gives there
/// and the old code elsewhere; the reader runs exactly where they changed,
/// once each; and the
/// request completes with what it asked for and nothing more.
#[test]
fn recomputation_laws() {
    use proptest::prelude::*;
    let config = ProptestConfig {
        cases: 24,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    let range = (0i64..230, 1i64..80, 0u8..6).prop_map(|(start, len, open)| match open {
        0 => (None, Some(start + len)),
        1 => (Some(start), None),
        _ => (Some(start), Some(start + len)),
    });
    proptest!(config, |(
        ranges in prop::option::of(prop::collection::vec(range, 1..4)),
        pass_rows in 4usize..60,
    )| {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::default();
        let mut settings = settings(true);
        settings.repair.pass_rows = pass_rows;
        settings.repair.build_bucket = 10;
        let engine = built(dir.path(), &probe, settings, 200);
        probe.offset(1.);
        let asked: Option<Vec<Interval>> = ranges.as_ref().map(|r| {
            r.iter()
                .map(|(s, e)| Interval::new(s.unwrap_or(Time::MIN), e.unwrap_or(Time::MAX)))
                .collect()
        });
        recompute(&engine, "law", &[a()], asked.clone());
        drain(&engine);
        let wanted: IntervalSet = match &asked {
            None => Interval::ALL.into(),
            Some(r) => r.iter().copied().collect(),
        };
        let expected: Vec<Time> = (0..20).map(|k| 10 * k).filter(|t| wanted.contains(*t)).collect();
        prop_assert_eq!(probe.take("t/a"), expected.clone());
        let out: Vec<(Time, f64)> = (0..20)
            .map(|k| 10 * k)
            .map(|t| (t, if expected.contains(&t) { 11. } else { 10. }))
            .collect();
        prop_assert_eq!(numbers(&engine, "out"), out);
        // The reader runs exactly where `out` changed, and `max` adds the
        // offset too.
        prop_assert_eq!(probe.take("u/b"), expected.clone());
        let top: Vec<(Time, f64)> = (0..20)
            .map(|k| 10 * k)
            .map(|t| (t, if expected.contains(&t) { 12. } else { 10. }))
            .collect();
        prop_assert_eq!(numbers(&engine, "top"), top);
        let status = engine.recomputation(&id("law")).unwrap();
        prop_assert_eq!(status.state, RecomputationState::Complete);
        let one = &status.instances[&a()];
        prop_assert_eq!(&one.requested, &wanted);
        prop_assert_eq!(&one.completed, &wanted);
        prop_assert!(one.remaining.is_empty() && one.superseded.is_empty());
        // The count is the windows that ran for the request, exactly.
        prop_assert_eq!(one.windows.evaluated, expected.len() as u64);
        engine.close(true).unwrap();
    });
}

/// A pass budget of a few rows: the reader's turn on its built side comes
/// after the budget is spent. Postponed, it would get a record reflecting
/// the build's cursor, under which later slices find nothing changed, and
/// its frontier would pass every window without evaluating one. It runs
/// instead, and the reader follows the recomputed values.
#[test]
fn a_reader_follows_a_recomputation_under_a_tiny_budget() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let mut tiny = settings(true);
    tiny.repair.pass_rows = 4;
    tiny.repair.build_bucket = 10;
    let engine = built(dir.path(), &probe, tiny, 200);
    probe.offset(1.);
    recompute(&engine, "r", &[a()], None);
    drain(&engine);
    let every: Vec<Time> = (0..20).map(|k| 10 * k).collect();
    assert_eq!(probe.take("t/a"), every);
    assert_eq!(probe.take("u/b"), every);
    // `max` adds the offset too.
    let out: Vec<(Time, f64)> = every.iter().map(|t| (*t, 11.)).collect();
    let top: Vec<(Time, f64)> = every.iter().map(|t| (*t, 12.)).collect();
    assert_eq!(numbers(&engine, "out"), out);
    assert_eq!(numbers(&engine, "top"), top);
    engine.close(true).unwrap();
}

/// A reader that carries its own output through the rest of the history
/// (`docs/execution.md`, "Build passes") stops where a build pass's budget
/// does, and later build passes go on from there: a recomputation behind
/// it is not carried to the end of the history in one pass, and every
/// window after the change is still evaluated once.
#[test]
fn a_carry_behind_a_recomputation_spreads_over_build_passes() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::default();
    let mut tiny = settings(true);
    tiny.repair.pass_rows = 4;
    tiny.repair.build_bucket = 10;
    let engine = open(dir.path(), &probe, tiny);
    write(&engine, "w", ones(200));
    let plan = Builder::new()
        .template(
            "t",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .template(
            "s",
            "total",
            Window::buckets(0, 10).unwrap(),
            &[
                ("x", RoleSpec::span(0, 0)),
                ("prev", RoleSpec::latest(None).own_ports(["p"])),
            ],
            &["p"],
        )
        .instance("s", "r", &[("p", "running")], &[("x", "out")])
        .build();
    activate(&engine, "p", plan);
    drain(&engine);
    probe.clear();
    let before = engine.snapshot().epoch();

    probe.offset(1.);
    recompute(&engine, "r", &[a()], ranges(&[(50, 70)]));
    drain(&engine);
    let every: Vec<Time> = (5..20).map(|k| 10 * k).collect();
    assert_eq!(probe.take("s/r"), every);
    // `out` is 10 a bucket, 11 where recomputed; every total from 50 on
    // adds the offset as well.
    let mut running = Vec::new();
    let mut total = 0.;
    for k in 0..20 {
        let t = 10 * k;
        total += if (50..70).contains(&t) { 11. } else { 10. };
        if t >= 50 {
            total += 1.;
        }
        running.push((t, total));
    }
    assert_eq!(numbers(&engine, "running"), running);

    // The reader's windows came in more than one build pass, a few at a
    // time.
    let mut passes = Vec::new();
    for r in engine.epochs(before, usize::MAX).unwrap() {
        let Some(note) = &r.note else { continue };
        if note.report.get("pass").and_then(|p| p.as_str()) != Some("build") {
            continue;
        }
        if let Some(n) = note.report["instances"]["s/r"]["evaluated"].as_u64() {
            passes.push(n);
        }
    }
    assert!(passes.len() > 1, "evaluated per build pass: {passes:?}");
    assert!(
        passes.iter().all(|&n| n < 15),
        "evaluated per build pass: {passes:?}"
    );
    engine.close(true).unwrap();
}
