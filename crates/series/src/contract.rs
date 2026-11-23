//! The contract every implementation of [`Store`] must pass.
//!
//! [`store_contract!`](crate::store_contract) expands to one `#[test]` per
//! property, so a failure names the property. It takes an expression of type
//! `fn() -> Option<Box<dyn Fixture>>` that opens a fresh, empty store, or
//! returns `None` when no server is available, in which case the tests print
//! that they were skipped and pass.
//!
//! Each property runs on random histories: several streams; puts of numbers
//! and text; rewrites of the same value; late writes far in the past and at
//! the extremes of time; single and range deletes; keys written more than
//! once in an epoch; empty epochs. Some epochs also activate a plan: an edit
//! of the one before, the same plan again, or a new one. [`MemoryStore`] is
//! the reference.
//!
//! `ESCAPEMENT_CONTRACT_CASES` sets the number of histories per property
//! (default 32).

use crate::batch::{
    EdgeRow, Extent, Reading, Version, edges_rows, extent_rows, readings_batch, readings_rows,
    versions_rows,
};
use crate::changes::{Changes, Op};
use crate::error::Error;
use crate::memory::MemoryStore;
use crate::store::{
    CHANGED_POINTS, Edge, End, LatestRequest, Publication, Store, changed_from_touched,
    plan_streams,
};
use crate::types::{Epoch, Key, NewStream, StreamId, StreamInfo, StreamKind, Value};
use crate::view::{self, View, apply_and_publish};
use escapement_geometry::{Interval, IntervalSet, Time};
use escapement_plan::testing::{Edit, apply as edit_plan, edits, fit, plans};
use escapement_plan::{Binding, Plan};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// A store under test, with whatever it needs kept alive: a temporary
/// directory, a database schema.
pub trait Fixture {
    /// The store.
    fn store(&self) -> &dyn Store;

    /// Closes the store and opens it again from what it saved. Returns
    /// `false` when the store is not durable, and then does nothing.
    fn reopen(&mut self) -> bool;
}

/// Opens a fresh, empty store, or `None` when none is available.
pub type Fresh = dyn Fn() -> Option<Box<dyn Fixture>>;

/// Expands to one `#[test]` for each property of the contract.
///
/// ```ignore
/// escapement_series::store_contract!(my_fixture);
/// ```
#[macro_export]
macro_rules! store_contract {
    ($fresh:expr) => {
        $crate::store_contract!(@each $fresh;
            agrees_with_the_reference,
            equal_writes_make_no_version,
            changed_is_sound_and_tight,
            feed_rebuilds_the_store,
            view_equals_the_next_epoch,
            publication_is_atomic,
            epochs_are_in_order,
            retention,
            reopening,
            readers_see_whole_epochs,
            batches_are_well_formed,
            plans_fit_the_streams
        );
    };
    (@each $fresh:expr; $($name:ident),*) => {
        $(
            #[test]
            fn $name() {
                $crate::contract::$name(&$fresh);
            }
        )*
    };
}

/// The fixture for `MemoryStore`, which is not durable.
pub struct MemoryFixture(MemoryStore);

impl Fixture for MemoryFixture {
    fn store(&self) -> &dyn Store {
        &self.0
    }

    fn reopen(&mut self) -> bool {
        false
    }
}

/// A fresh `MemoryStore`.
pub fn memory() -> Option<Box<dyn Fixture>> {
    Some(Box::new(MemoryFixture(MemoryStore::new())))
}

// ---------------------------------------------------------------------------
// Histories

/// Streams 0 to 2 exist from epoch 1, stream 3 from epoch 2, with no
/// readings. Stream 4 never exists.
const STREAMS: u32 = 3;
const PROBED: u32 = 5;

fn new_streams(epoch_index: usize) -> Vec<NewStream> {
    let info = |id: u32, kind| StreamInfo {
        id: StreamId(id),
        name: format!("s{id}"),
        kind,
    };
    match epoch_index {
        0 => (0..STREAMS)
            .map(|i| {
                info(
                    i,
                    if i % 2 == 0 {
                        StreamKind::Source
                    } else {
                        StreamKind::Derived
                    },
                )
            })
            .collect(),
        1 => vec![info(STREAMS, StreamKind::Derived)],
        _ => Vec::new(),
    }
}

/// Times: mostly a small range, so keys collide, and sometimes far in the
/// past or at the extremes of time.
fn time() -> impl Strategy<Value = Time> {
    prop_oneof![
        12 => 0i64..24,
        1 => (0i64..3).prop_map(|d| -9_000_000_000_000_000_000 + d),
        1 => Just(i64::MIN + 1),
        1 => Just(i64::MAX - 1),
    ]
}

fn value() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Number(0.0)),
        Just(Value::Number(-0.0)),
        Just(Value::Number(1.5)),
        Just(Value::Number(-2.0)),
        Just(Value::Number(1e300)),
        Just(Value::text("a")),
        Just(Value::text("")),
        Just(Value::text("ü, 'quoted' \"text\"\n")),
    ]
}

fn interval() -> impl Strategy<Value = Interval> {
    prop_oneof![
        6 => (time(), 0i64..8).prop_map(|(a, l)| Interval::new(a, a.saturating_add(l))),
        1 => Just(Interval::ALL),
        1 => time().prop_map(|a| Interval::new(i64::MIN, a)),
        1 => time().prop_map(|a| Interval::new(a, i64::MAX)),
        1 => (time(), time()).prop_map(|(a, b)| Interval::new(a, b)),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0..STREAMS, time(), value()).prop_map(|(s, time, value)| Op::Put {
            stream: StreamId(s),
            time,
            value
        }),
        2 => (0..STREAMS, time()).prop_map(|(s, t)| Op::Delete {
            stream: StreamId(s),
            interval: Interval::point(t)
        }),
        1 => (0..STREAMS, interval()).prop_map(|(s, interval)| Op::Delete {
            stream: StreamId(s),
            interval
        }),
    ]
}

fn epoch_ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(op(), 0..7)
}

/// One epoch of a history: its operations, and a plan it activates.
#[derive(Clone, Debug)]
struct Step {
    ops: Vec<Op>,
    plan: Option<Plan>,
}

/// What an epoch does to the plan.
#[derive(Clone, Debug)]
enum PlanStep {
    Keep,
    Again,
    Edit(Vec<Edit>),
    Fresh(Plan),
}

fn plan_step() -> impl Strategy<Value = PlanStep> {
    prop_oneof![
        4 => Just(PlanStep::Keep),
        1 => Just(PlanStep::Again),
        2 => edits().prop_map(PlanStep::Edit),
        1 => plans().prop_map(PlanStep::Fresh),
    ]
}

/// Streams created by plans are numbered from here, clear of the
/// histories' own.
const PLAN_STREAMS: u32 = 100;

fn history_of(
    ops: impl Strategy<Value = Vec<Op>>,
    epochs: std::ops::Range<usize>,
) -> impl Strategy<Value = Vec<Step>> {
    (prop::collection::vec((ops, plan_step()), epochs), plans()).prop_map(|(raw, first)| {
        let mut active: Option<Plan> = None;
        raw.into_iter()
            .map(|(ops, step)| {
                let base = active.as_ref().unwrap_or(&first);
                let plan = match step {
                    PlanStep::Keep => None,
                    PlanStep::Again => Some(base.clone()),
                    PlanStep::Edit(e) => Some(fit(edit_plan(base, &e))),
                    PlanStep::Fresh(p) => Some(fit(p)),
                };
                if let Some(p) = &plan {
                    active = Some(p.clone());
                }
                Step { ops, plan }
            })
            .collect()
    })
}

fn history(epochs: std::ops::Range<usize>) -> impl Strategy<Value = Vec<Step>> {
    history_of(epoch_ops(), epochs)
}

fn streams_probed() -> impl Strategy<Value = Vec<StreamId>> {
    prop::collection::vec((0..PROBED).prop_map(StreamId), 0..4)
}

/// A read with random arguments.
#[derive(Clone, Debug)]
enum Probe {
    Range(Vec<(StreamId, Interval)>),
    Edges(Vec<Edge>),
    Latest(Vec<LatestRequest>),
    Extent(Option<Vec<StreamId>>, Interval),
    /// Epochs are reduced modulo the epoch read, plus one.
    Changed(Vec<StreamId>, u64),
    Versions(Option<Vec<StreamId>>, Interval, Option<u64>),
}

fn probe() -> impl Strategy<Value = Probe> {
    let stream = (0..PROBED).prop_map(StreamId);
    let edge = (stream.clone(), interval(), 0u64..4, any::<bool>()).prop_map(
        |(stream, interval, limit, newest)| Edge {
            stream,
            interval,
            limit,
            end: if newest { End::Newest } else { End::Oldest },
        },
    );
    let latest = (
        stream.clone(),
        time(),
        prop::option::of(1i64..12),
        any::<bool>(),
    )
        .prop_map(|(stream, at, max_age, strict)| LatestRequest {
            stream,
            at,
            max_age,
            strict,
        });
    prop_oneof![
        prop::collection::vec((stream.clone(), interval()), 0..4).prop_map(Probe::Range),
        prop::collection::vec(edge, 0..4).prop_map(Probe::Edges),
        prop::collection::vec(latest, 0..4).prop_map(Probe::Latest),
        (prop::option::of(streams_probed()), interval()).prop_map(|(s, i)| Probe::Extent(s, i)),
        (streams_probed(), any::<u64>()).prop_map(|(s, a)| Probe::Changed(s, a)),
        (
            prop::option::of(streams_probed()),
            interval(),
            prop::option::of(any::<u64>())
        )
            .prop_map(|(s, i, a)| Probe::Versions(s, i, a)),
    ]
}

fn probes() -> impl Strategy<Value = Vec<Probe>> {
    prop::collection::vec(probe(), 1..6)
}

// ---------------------------------------------------------------------------
// Outcomes

/// What a read returned, checked for shape. Numbers compare by their bits,
/// so a store that loses the sign of zero is caught.
#[derive(Debug)]
enum Outcome {
    Readings(Vec<Reading>),
    Edges(Vec<EdgeRow>),
    Extents(Vec<Extent>),
    Changed(Vec<IntervalSet>),
    Versions(Vec<Version>),
    Refused(&'static str),
}

fn refusal(e: &Error) -> &'static str {
    match e {
        Error::OutOfOrder { .. } => "out of order",
        Error::BeforeRetention { .. } => "before retention",
        Error::NotPublished { .. } => "not published",
        Error::NotFinite => "not finite",
        Error::UnknownStream(_) => "unknown stream",
        Error::StreamExists { .. } => "stream exists",
        Error::Conflict(_) => "conflict",
        Error::Invalid(_) => "invalid",
        Error::Backend(_) => "backend",
    }
}

fn same_readings(a: &[Reading], b: &[Reading]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| x.key() == y.key() && x.value.same_bits(&y.value))
}

impl PartialEq for Outcome {
    fn eq(&self, other: &Self) -> bool {
        use Outcome::*;
        match (self, other) {
            (Readings(a), Readings(b)) => same_readings(a, b),
            (Edges(a), Edges(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b).all(|(x, y)| {
                        x.request == y.request
                            && same_readings(
                                std::slice::from_ref(&x.reading),
                                std::slice::from_ref(&y.reading),
                            )
                    })
            }
            (Extents(a), Extents(b)) => a == b,
            (Changed(a), Changed(b)) => a == b,
            (Versions(a), Versions(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b).all(|(x, y)| {
                        x.key() == y.key()
                            && x.since == y.since
                            && x.until == y.until
                            && x.value.same_bits(&y.value)
                    })
            }
            (Refused(a), Refused(b)) => a == b,
            _ => false,
        }
    }
}

type Checked<T> = Result<T, TestCaseError>;

fn malformed(e: Error) -> TestCaseError {
    TestCaseError::fail(format!("malformed batch: {e}"))
}

/// Runs `probe` on `store` as of `epoch`, checking the shape of what comes
/// back.
fn run(store: &dyn Store, epoch: Epoch, probe: &Probe) -> Checked<Outcome> {
    run_view(store, &View::published(epoch), probe, epoch)
}

/// Runs `probe` through `view`. `epoch` is the epoch the view stands for,
/// used to choose the epochs a `Changed` or `Versions` probe names.
fn run_view(store: &dyn Store, view: &View, probe: &Probe, epoch: Epoch) -> Checked<Outcome> {
    let pick = |x: u64| x % (epoch + 1);
    let result = match probe {
        Probe::Range(requests) => {
            view::range(store, view, requests).map(|b| readings_rows(&b).map(Outcome::Readings))
        }
        Probe::Edges(requests) => {
            view::edges(store, view, requests).map(|b| edges_rows(&b, requests).map(Outcome::Edges))
        }
        Probe::Latest(requests) => {
            let asked: Vec<Edge> = requests.iter().map(LatestRequest::edge).collect();
            view::latest(store, view, requests).map(|b| edges_rows(&b, &asked).map(Outcome::Edges))
        }
        Probe::Extent(streams, interval) => {
            view::extent(store, view, streams.as_deref(), *interval)
                .map(|b| extent_rows(&b).map(Outcome::Extents))
        }
        Probe::Changed(streams, after) => {
            if view.changes.is_some() {
                view::changed(store, view, streams, pick(*after).min(view.epoch))
                    .map(|s| Ok(Outcome::Changed(s)))
            } else {
                store
                    .changed(streams, pick(*after), epoch)
                    .map(|s| Ok(Outcome::Changed(s)))
            }
        }
        Probe::Versions(streams, interval, after) => store
            .versions(epoch, streams.as_deref(), *interval, after.map(pick))
            .map(|b| versions_rows(&b).map(Outcome::Versions)),
    };
    match result {
        Ok(Ok(outcome)) => Ok(outcome),
        Ok(Err(e)) => Err(malformed(e)),
        Err(e) => Ok(Outcome::Refused(refusal(&e))),
    }
}

fn compare(
    subject: &dyn Store,
    reference: &dyn Store,
    probes: &[Probe],
    epoch: Epoch,
) -> Checked<()> {
    for probe in probes {
        let got = run(subject, epoch, probe)?;
        let want = run(reference, epoch, probe)?;
        prop_assert_eq!(&got, &want, "{:?} as of epoch {}", probe, epoch);
    }
    Ok(())
}

/// Every read of every probe, and the whole snapshot, at every epoch.
fn compare_all(subject: &dyn Store, reference: &dyn Store, probes: &[Probe]) -> Checked<()> {
    let published = reference.published().map_err(fail)?;
    prop_assert_eq!(subject.published().map_err(fail)?, published);
    prop_assert_eq!(
        subject.retention().map_err(fail)?,
        reference.retention().map_err(fail)?
    );
    prop_assert_eq!(
        subject.streams().map_err(fail)?,
        reference.streams().map_err(fail)?
    );
    let mut all = probes.to_vec();
    all.push(everything());
    all.push(Probe::Versions(None, Interval::ALL, None));
    for epoch in 0..=published + 1 {
        compare(subject, reference, &all, epoch)?;
    }
    compare_plans(subject, reference)
}

/// The plan at every epoch, and a refusal after the published one.
fn compare_plans(subject: &dyn Store, reference: &dyn Store) -> Checked<()> {
    let published = reference.published().map_err(fail)?;
    for epoch in 0..=published {
        prop_assert_eq!(
            subject.plan(epoch).map_err(fail)?,
            reference.plan(epoch).map_err(fail)?,
            "the plan as of epoch {}",
            epoch
        );
    }
    prop_assert!(
        matches!(subject.plan(published + 1), Err(Error::NotPublished { .. })),
        "{}",
        "a plan after the published epoch was not refused"
    );
    Ok(())
}

fn everything() -> Probe {
    Probe::Range((0..PROBED).map(|s| (StreamId(s), Interval::ALL)).collect())
}

fn fail(e: Error) -> TestCaseError {
    TestCaseError::fail(format!("store call failed: {e}"))
}

fn snapshot(store: &dyn Store, epoch: Epoch) -> Checked<Vec<Reading>> {
    match run(store, epoch, &everything())? {
        Outcome::Readings(r) => Ok(r),
        other => Err(TestCaseError::fail(format!(
            "reading everything: {other:?}"
        ))),
    }
}

/// Publishes each epoch of `history` on every store given.
fn publish_history(stores: &[&dyn Store], history: &[Step], offset: usize) -> Checked<()> {
    for (i, step) in history.iter().enumerate() {
        for store in stores {
            publish_step(*store, i + offset, step).map_err(fail)?;
        }
    }
    Ok(())
}

/// The streams `plan` needs on `store` once `adding` is added, numbered
/// from [`PLAN_STREAMS`] or after the highest id.
fn streams_for(
    store: &dyn Store,
    adding: &[NewStream],
    plan: &Plan,
) -> Result<Vec<NewStream>, Error> {
    let mut known = store.streams()?;
    known.extend(adding.iter().cloned());
    let next = known
        .iter()
        .map(|s| s.id.0 + 1)
        .max()
        .unwrap_or(0)
        .max(PLAN_STREAMS);
    plan_streams(plan, &known, StreamId(next))
}

/// Publishes the epoch `step` describes, the `index`th of its history:
/// its readings, the history's streams for that epoch, and its plan with
/// the streams the plan needs.
fn publish_step(store: &dyn Store, index: usize, step: &Step) -> Result<Epoch, Error> {
    let base = store.published()?;
    let mut changes = Changes::new(base);
    view::apply(store, &mut changes, &step.ops)?;
    let mut streams = new_streams(index);
    if let Some(plan) = &step.plan {
        let more = streams_for(store, &streams, plan)?;
        streams.extend(more);
    }
    let publication = Publication::new(&streams, &changes);
    let publication = match &step.plan {
        Some(plan) => publication.activating(plan),
        None => publication,
    };
    store.publish(base + 1, &publication)?;
    Ok(base + 1)
}

// ---------------------------------------------------------------------------
// Running

fn cases() -> u32 {
    std::env::var("ESCAPEMENT_CONTRACT_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32)
}

fn runner(cases: u32) -> TestRunner {
    TestRunner::new(Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    })
}

/// Runs `test` on random values of `strategy`, each with a fresh fixture.
fn check<S: Strategy>(
    name: &str,
    fresh: &Fresh,
    cases: u32,
    strategy: S,
    test: impl Fn(&mut dyn Fixture, S::Value) -> Checked<()>,
) where
    S::Value: Clone,
{
    if fresh().is_none() {
        eprintln!("{name}: skipped, no store is available");
        return;
    }
    let result = runner(cases).run(&strategy, |value| {
        let mut fixture = fresh().ok_or_else(|| TestCaseError::fail("the store went away"))?;
        test(fixture.as_mut(), value)
    });
    if let Err(e) = result {
        panic!("{name}: {e}");
    }
}

// ---------------------------------------------------------------------------
// The properties

/// Every read agrees with the reference, at every epoch, after every
/// publication.
pub fn agrees_with_the_reference(fresh: &Fresh) {
    check(
        "agrees_with_the_reference",
        fresh,
        cases(),
        (history(1..8), probes()),
        |fixture, (history, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            // The plan each epoch activated, or the one before.
            let mut expected = vec![Plan::default()];
            for (i, step) in history.iter().enumerate() {
                publish_step(store, i, step).map_err(fail)?;
                publish_step(&reference, i, step).map_err(fail)?;
                let e = i as Epoch + 1;
                compare(store, &reference, &probes, e)?;
                compare(store, &reference, &probes, (e * 7 + 3) % (e + 1))?;
                let active = step.plan.clone().unwrap_or_else(|| expected[i].clone());
                prop_assert_eq!(&store.plan(e).map_err(fail)?, &active);
                expected.push(active);
            }
            for (e, plan) in expected.iter().enumerate() {
                prop_assert_eq!(&store.plan(e as Epoch).map_err(fail)?, plan);
            }
            compare_all(store, &reference, &probes)
        },
    );
}

/// Rewriting a held value, or writing another and then the held one in the
/// same epoch, makes no version.
pub fn equal_writes_make_no_version(fresh: &Fresh) {
    check(
        "equal_writes_make_no_version",
        fresh,
        cases(),
        (history(1..6), prop::collection::vec(any::<bool>(), 0..32)),
        |fixture, (history, mask)| {
            let store = fixture.store();
            publish_history(&[store], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let before = run(store, p, &Probe::Versions(None, Interval::ALL, None))?;
            let current = snapshot(store, p)?;
            let mut ops = Vec::new();
            for (r, flip) in current
                .iter()
                .zip(mask.iter().chain(std::iter::repeat(&true)))
            {
                if *flip {
                    ops.push(Op::Put {
                        stream: r.stream,
                        time: r.time,
                        value: Value::text("other"),
                    });
                }
                ops.push(Op::Put {
                    stream: r.stream,
                    time: r.time,
                    value: r.value.clone(),
                });
            }
            let e = apply_and_publish(store, &[], &ops).map_err(fail)?;
            prop_assert_eq!(e, p + 1);
            let feed = run(store, e, &Probe::Versions(None, Interval::ALL, Some(p)))?;
            prop_assert_eq!(feed, Outcome::Versions(Vec::new()));
            let after = run(store, e, &Probe::Versions(None, Interval::ALL, None))?;
            prop_assert_eq!(after, before);
            let streams: Vec<StreamId> = (0..PROBED).map(StreamId).collect();
            let changed = store.changed(&streams, p, e).map_err(fail)?;
            prop_assert!(changed.iter().all(IntervalSet::is_empty));
            Ok(())
        },
    );
}

/// `changed` holds every key that differs, and exactly the touched keys
/// when there are few of them. Many touched keys are coalesced into at most
/// `CHANGED_POINTS` intervals that still hold them all.
pub fn changed_is_sound_and_tight(fresh: &Fresh) {
    check(
        "changed_is_sound_and_tight",
        fresh,
        cases(),
        history(1..8),
        |fixture, history| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let streams: Vec<StreamId> = (0..PROBED).map(StreamId).collect();
            for through in 0..=p {
                for after in 0..=through {
                    let got = store.changed(&streams, after, through).map_err(fail)?;
                    let old: BTreeMap<Key, Value> = snapshot(&reference, after)?
                        .into_iter()
                        .map(|r| (r.key(), r.value))
                        .collect();
                    let new: BTreeMap<Key, Value> = snapshot(&reference, through)?
                        .into_iter()
                        .map(|r| (r.key(), r.value))
                        .collect();
                    for key in old.keys().chain(new.keys()) {
                        if old.get(key) != new.get(key) {
                            prop_assert!(
                                got[key.stream.0 as usize].contains(key.time),
                                "{:?} differs between {} and {} but is not in changed",
                                key,
                                after,
                                through
                            );
                        }
                    }
                    for (stream, set) in streams.iter().zip(&got) {
                        let feed = versions_rows(
                            &reference
                                .versions(through, Some(&[*stream]), Interval::ALL, Some(after))
                                .map_err(fail)?,
                        )
                        .map_err(malformed)?;
                        let touched = changed_from_touched(feed.iter().map(|v| v.time));
                        prop_assert_eq!(set, &touched);
                    }
                }
            }
            Ok(())
        },
    );
    // Many touched keys in one stream.
    if let Some(fixture) = fresh() {
        let store = fixture.store();
        let mut ops: Vec<Op> = (0..1500)
            .map(|k| Op::Put {
                stream: StreamId(0),
                time: k * 3,
                value: Value::Number(k as f64),
            })
            .collect();
        ops.push(Op::Put {
            stream: StreamId(1),
            time: 5,
            value: Value::Number(1.0),
        });
        apply_and_publish(store, &new_streams(0), &ops).expect("publish");
        let got = store
            .changed(&[StreamId(0), StreamId(1)], 0, 1)
            .expect("changed");
        assert!(got[0].len() <= CHANGED_POINTS);
        assert!((0..1500).all(|k| got[0].contains(k * 3)));
        assert_eq!(got[0], changed_from_touched((0..1500).map(|k| k * 3)));
        assert_eq!(got[1], IntervalSet::from(Interval::point(5)));
    }
}

/// A copy that applies the change feed at random intervals ends with the
/// store's versions, and gives the same readings as of every epoch.
pub fn feed_rebuilds_the_store(fresh: &Fresh) {
    check(
        "feed_rebuilds_the_store",
        fresh,
        cases(),
        (history(1..10), prop::collection::vec(any::<bool>(), 10)),
        |fixture, (history, pulls)| {
            let store = fixture.store();
            let mut copy: BTreeMap<(Key, Epoch), (Value, Option<Epoch>)> = BTreeMap::new();
            let mut cursor = 0;
            let mut pull = |copy: &mut BTreeMap<_, _>| -> Checked<()> {
                let through = store.published().map_err(fail)?;
                let rows = versions_rows(
                    &store
                        .versions(through, None, Interval::ALL, Some(cursor))
                        .map_err(fail)?,
                )
                .map_err(malformed)?;
                for v in rows {
                    copy.insert((v.key(), v.since), (v.value, v.until));
                }
                cursor = through;
                Ok(())
            };
            for (i, step) in history.iter().enumerate() {
                publish_step(store, i, step).map_err(fail)?;
                if pulls[i] {
                    pull(&mut copy)?;
                }
            }
            pull(&mut copy)?;
            let p = store.published().map_err(fail)?;
            let held: Vec<Version> = copy
                .iter()
                .map(|((key, since), (value, until))| Version {
                    stream: key.stream,
                    time: key.time,
                    value: value.clone(),
                    since: *since,
                    until: *until,
                })
                .collect();
            prop_assert_eq!(
                run(store, p, &Probe::Versions(None, Interval::ALL, None))?,
                Outcome::Versions(held)
            );
            for e in 0..=p {
                let from_copy: Vec<Reading> = copy
                    .iter()
                    .filter(|((_, since), (_, until))| *since <= e && until.is_none_or(|u| u > e))
                    .map(|((key, _), (value, _))| Reading {
                        stream: key.stream,
                        time: key.time,
                        value: value.clone(),
                    })
                    .collect();
                prop_assert_eq!(
                    Outcome::Readings(snapshot(store, e)?),
                    Outcome::Readings(from_copy)
                );
            }
            Ok(())
        },
    );
}

/// Every read through the epoch being built equals the same read of the
/// next epoch once it is published.
pub fn view_equals_the_next_epoch(fresh: &Fresh) {
    check(
        "view_equals_the_next_epoch",
        fresh,
        cases(),
        (
            history(0..6),
            prop::collection::vec(epoch_ops(), 1..3),
            probes(),
        ),
        |fixture, (history, extra, probes)| {
            let store = fixture.store();
            publish_history(&[store], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let mut changes = Changes::new(p);
            for ops in &extra {
                view::apply(store, &mut changes, ops).map_err(fail)?;
            }
            let readable: Vec<Probe> = probes
                .into_iter()
                .filter(|p| !matches!(p, Probe::Versions(..)))
                .chain([everything()])
                .collect();
            let view = View::building(&changes);
            let seen: Vec<Outcome> = readable
                .iter()
                .map(|probe| run_view(store, &view, probe, p))
                .collect::<Checked<_>>()?;
            store
                .publish(
                    p + 1,
                    &Publication::new(&new_streams(history.len()), &changes),
                )
                .map_err(fail)?;
            for (probe, seen) in readable.iter().zip(seen) {
                let after = match probe {
                    Probe::Changed(streams, a) => Outcome::Changed(
                        store
                            .changed(streams, (a % (p + 1)).min(p), p + 1)
                            .map_err(fail)?,
                    ),
                    other => run(store, p + 1, other)?,
                };
                prop_assert_eq!(&seen, &after, "{:?} over epoch {}", probe, p);
            }
            Ok(())
        },
    );
}

/// A publication that fails partway leaves the store as it was.
pub fn publication_is_atomic(fresh: &Fresh) {
    check(
        "publication_is_atomic",
        fresh,
        cases(),
        (history(1..6), epoch_ops(), any::<bool>(), plans(), probes()),
        |fixture, (history, ops, absent, plan, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let current = snapshot(store, p)?;
            // Real changes first, so the backend moves rows before it finds
            // the false one.
            let mut changes = Changes::new(p);
            view::apply(store, &mut changes, &ops).map_err(fail)?;
            let good = changes.clone();
            let lie = match (absent, current.first()) {
                (false, Some(held)) if changes.get(&held.key()).is_none() => {
                    // A key that exists, claimed absent.
                    let op = Op::Put {
                        stream: held.stream,
                        time: held.time,
                        value: Value::text("claimed new"),
                    };
                    (op, Vec::new())
                }
                _ => {
                    // A key that does not exist, claimed present.
                    let key = Key::new(StreamId(0), 1_000);
                    let op = Op::Delete {
                        stream: key.stream,
                        interval: Interval::point(key.time),
                    };
                    let claimed = Reading {
                        stream: key.stream,
                        time: key.time,
                        value: Value::Number(7.0),
                    };
                    (op, vec![claimed])
                }
            };
            changes
                .apply(std::slice::from_ref(&lie.0), &readings_batch(&lie.1))
                .map_err(fail)?;
            // The false publication also adds streams and activates a plan.
            let mut extra = vec![StreamInfo {
                id: StreamId(7),
                name: "s7".into(),
                kind: StreamKind::Derived,
            }];
            let plan = fit(plan);
            let more = streams_for(store, &extra, &plan).map_err(fail)?;
            extra.extend(more);
            let result =
                store.publish(p + 1, &Publication::new(&extra, &changes).activating(&plan));
            prop_assert!(
                matches!(result, Err(Error::Conflict(_))),
                "a false publication returned {:?}",
                result.map_err(|e| e.to_string())
            );
            prop_assert_eq!(store.stream_ids(&["s7"]).map_err(fail)?, vec![None]);
            compare_all(store, &reference, &probes)?;
            // The store is still usable.
            let publication = Publication::new(&extra, &good).activating(&plan);
            store.publish(p + 1, &publication).map_err(fail)?;
            reference.publish(p + 1, &publication).map_err(fail)?;
            prop_assert_eq!(&store.plan(p + 1).map_err(fail)?, &plan);
            compare_all(store, &reference, &probes)
        },
    );
}

/// Publishing any epoch but the next is refused, and changes nothing.
pub fn epochs_are_in_order(fresh: &Fresh) {
    check(
        "epochs_are_in_order",
        fresh,
        cases(),
        (history(1..5), epoch_ops(), probes()),
        |fixture, (history, ops, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let mut changes = Changes::new(p);
            view::apply(store, &mut changes, &ops).map_err(fail)?;
            for epoch in [p, p + 2, 0] {
                let result = store.publish(epoch, &Publication::new(&[], &changes));
                prop_assert!(
                    matches!(result, Err(Error::OutOfOrder { .. })),
                    "{}",
                    "an out-of-order publication was not refused"
                );
            }
            for base in [p.wrapping_sub(1), p + 1] {
                let stale = Changes::new(base);
                let result = store.publish(p + 1, &Publication::new(&[], &stale));
                prop_assert!(
                    matches!(result, Err(Error::OutOfOrder { .. })),
                    "{}",
                    "an out-of-order publication was not refused"
                );
            }
            compare_all(store, &reference, &probes)?;
            store
                .publish(p + 1, &Publication::new(&[], &changes))
                .map_err(fail)?;
            reference
                .publish(p + 1, &Publication::new(&[], &changes))
                .map_err(fail)?;
            compare_all(store, &reference, &probes)
        },
    );
}

/// After pruning, reads at or after the retention point are unchanged, reads
/// before it are refused, and current values are untouched.
pub fn retention(fresh: &Fresh) {
    check(
        "retention",
        fresh,
        cases(),
        (history(2..8), any::<u64>(), epoch_ops(), probes()),
        |fixture, (history, h, more, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let current = snapshot(store, p)?;
            let full: Vec<Outcome> = (0..=p)
                .map(|e| run(store, e, &everything()))
                .collect::<Checked<_>>()?;
            let plans: Vec<Plan> = (0..=p)
                .map(|e| store.plan(e).map_err(fail))
                .collect::<Checked<_>>()?;
            let h = 1 + h % p;
            store.prune(h).map_err(fail)?;
            reference.prune(h).map_err(fail)?;
            prop_assert_eq!(store.retention().map_err(fail)?, h);
            prop_assert_eq!(
                Outcome::Readings(snapshot(store, p)?),
                Outcome::Readings(current)
            );
            // Pruning removes no plan rows: every plan is still readable.
            for (e, plan) in plans.iter().enumerate() {
                prop_assert_eq!(&store.plan(e as Epoch).map_err(fail)?, plan);
            }
            for (e, before) in full.iter().enumerate() {
                let now = run(store, e as Epoch, &everything())?;
                if (e as Epoch) < h {
                    prop_assert_eq!(now, Outcome::Refused("before retention"));
                } else {
                    prop_assert_eq!(&now, before);
                }
            }
            let refused = store.changed(&[StreamId(0)], h - 1, p);
            prop_assert!(
                matches!(refused, Err(Error::BeforeRetention { .. })),
                "{}",
                "a read before the retention point was not refused"
            );
            let refused = store.versions(p, None, Interval::ALL, Some(h - 1));
            prop_assert!(
                matches!(refused, Err(Error::BeforeRetention { .. })),
                "{}",
                "a read before the retention point was not refused"
            );
            compare_all(store, &reference, &probes)?;
            // An earlier point changes nothing; a later one is refused.
            store.prune(h - 1).map_err(fail)?;
            prop_assert_eq!(store.retention().map_err(fail)?, h);
            prop_assert!(
                matches!(store.prune(p + 1), Err(Error::NotPublished { .. })),
                "{}",
                "pruning past the published epoch was not refused"
            );
            apply_and_publish(store, &[], &more).map_err(fail)?;
            apply_and_publish(&reference, &[], &more).map_err(fail)?;
            compare_all(store, &reference, &probes)
        },
    );
}

/// After closing and reopening a durable store, every read is unchanged.
pub fn reopening(fresh: &Fresh) {
    let durable = fresh().is_some_and(|mut f| f.reopen());
    if !durable {
        eprintln!("reopening: skipped, the store is not durable");
        return;
    }
    check(
        "reopening",
        fresh,
        cases(),
        (history(1..6), history(0..4), any::<bool>(), probes()),
        |fixture, (first, second, prune, probes)| {
            let reference = MemoryStore::new();
            publish_history(&[fixture.store(), &reference], &first, 0)?;
            prop_assert!(fixture.reopen());
            compare_all(fixture.store(), &reference, &probes)?;
            if prune {
                let p = reference.published().map_err(fail)?;
                fixture.store().prune(p).map_err(fail)?;
                reference.prune(p).map_err(fail)?;
            }
            publish_history(&[fixture.store(), &reference], &second, first.len())?;
            prop_assert!(fixture.reopen());
            compare_all(fixture.store(), &reference, &probes)
        },
    );
}

/// Threads reading at fixed epochs while epochs publish always get the
/// reference's answer for their epoch.
pub fn readers_see_whole_epochs(fresh: &Fresh) {
    check(
        "readers_see_whole_epochs",
        fresh,
        cases().div_ceil(8),
        (
            history_of(prop::collection::vec(op(), 4..16), 10..20),
            probes(),
        ),
        |fixture, (history, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[&reference], &history, 0)?;
            let mut all = probes.clone();
            all.push(everything());
            let done = AtomicBool::new(false);
            let failures = Mutex::new(Vec::<String>::new());
            let reads = Mutex::new(0usize);
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| {
                        let mut seen = 0;
                        // One more round after the publisher finishes.
                        let mut last = false;
                        loop {
                            last |= done.load(Ordering::Acquire);
                            let epoch = match store.published() {
                                Ok(e) => e,
                                Err(e) => {
                                    failures.lock().unwrap().push(e.to_string());
                                    return;
                                }
                            };
                            for probe in &all {
                                let got = run(store, epoch, probe);
                                let want = run(&reference, epoch, probe);
                                match (got, want) {
                                    (Ok(g), Ok(w)) if g == w => seen += 1,
                                    (g, w) => failures.lock().unwrap().push(format!(
                                        "{probe:?} as of epoch {epoch}: got {g:?}, want {w:?}"
                                    )),
                                }
                            }
                            match (store.plan(epoch), reference.plan(epoch)) {
                                (Ok(g), Ok(w)) if g == w => seen += 1,
                                (g, w) => failures.lock().unwrap().push(format!(
                                    "the plan as of epoch {epoch}: got {g:?}, want {w:?}"
                                )),
                            }
                            if last {
                                break;
                            }
                        }
                        *reads.lock().unwrap() += seen;
                    });
                }
                // Readers stop even if publishing panics.
                struct Done<'a>(&'a AtomicBool);
                impl Drop for Done<'_> {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Release);
                    }
                }
                let finished = Done(&done);
                let published = publish_history(&[store], &history, 0);
                drop(finished);
                if let Err(e) = published {
                    failures.lock().unwrap().push(e.to_string());
                }
            });
            let failures = failures.into_inner().unwrap();
            prop_assert!(failures.is_empty(), "{}", failures.join("\n"));
            prop_assert!(*reads.lock().unwrap() > 0);
            Ok(())
        },
    );
}

/// Every batch matches its schema and order, with no repeated key.
pub fn batches_are_well_formed(fresh: &Fresh) {
    check(
        "batches_are_well_formed",
        fresh,
        cases(),
        (history(1..8), probes()),
        |fixture, (history, probes)| {
            let store = fixture.store();
            for (i, step) in history.iter().enumerate() {
                publish_step(store, i, step).map_err(fail)?;
                let e = i as Epoch + 1;
                for probe in &probes {
                    run(store, e, probe)?;
                    run(store, e / 2, probe)?;
                }
                run(store, e, &everything())?;
                run(store, e, &Probe::Versions(None, Interval::ALL, None))?;
                run(store, e, &Probe::Versions(None, Interval::ALL, Some(e / 2)))?;
            }
            Ok(())
        },
    );
}

/// A plan must fit the streams. An output naming a source stream, a
/// binding of a stream that does not exist, and a binding of a derived
/// stream that no instance outputs are each refused, and change nothing.
pub fn plans_fit_the_streams(fresh: &Fresh) {
    check(
        "plans_fit_the_streams",
        fresh,
        cases(),
        (history(1..4), plans(), probes()),
        |fixture, (history, plan, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let plan = fit(plan);
            let streams = streams_for(store, &[], &plan).map_err(fail)?;
            let Some((id, instance)) = plan.instances.iter().next() else {
                return Ok(());
            };
            let role = escapement_plan::testing::bound_roles(&plan, id)[0].clone();
            let mut wrong = Vec::new();
            // An output renamed to a source stream, which s0 is.
            let mut source_output = plan.clone();
            let port = instance.outputs.keys().next().expect("a port").clone();
            source_output
                .instances
                .get_mut(id)
                .expect("exists")
                .outputs
                .insert(port, "s0".into());
            source_output
                .bindings
                .retain(|b| !b.stream.starts_with("out:"));
            wrong.push(("an output naming a source stream", source_output));
            // A binding of a stream that is neither in the store nor added.
            let mut unknown = plan.clone();
            unknown
                .bindings
                .insert(Binding::new(id.clone(), &role, "nonesuch"));
            wrong.push(("a binding of a stream that does not exist", unknown));
            // A binding of a derived stream, s1, that no instance outputs.
            let mut orphan = plan.clone();
            orphan
                .bindings
                .insert(Binding::new(id.clone(), &role, "s1"));
            wrong.push(("a binding of a derived stream nothing outputs", orphan));
            let changes = Changes::new(p);
            for (what, bad) in &wrong {
                let result =
                    store.publish(p + 1, &Publication::new(&streams, &changes).activating(bad));
                prop_assert!(
                    matches!(result, Err(Error::Invalid(_))),
                    "{} returned {:?}",
                    what,
                    result.map_err(|e| e.to_string())
                );
                compare_all(store, &reference, &probes)?;
            }
            // The plan itself is accepted.
            let publication = Publication::new(&streams, &changes).activating(&plan);
            store.publish(p + 1, &publication).map_err(fail)?;
            reference.publish(p + 1, &publication).map_err(fail)?;
            compare_all(store, &reference, &probes)
        },
    );
}
