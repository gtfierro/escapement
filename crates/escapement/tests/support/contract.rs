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

use crate::support::memory::MemoryStore;
use crate::support::plan::{Edit, apply as edit_plan, bounded_plans, edits, fit, plans};
use escapement::geometry::Window;
use escapement::geometry::{Interval, IntervalSet, Time};
use escapement::plan::{Binding, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template};
use escapement::series::Error;
use escapement::series::batch::{EdgeRow, Extent, Reading, Version};
use escapement::series::view::{self, View, apply_and_publish};
use escapement::series::{
    CHANGED_POINTS, Edge, End, LatestRequest, Publication, Store, changed_buckets,
    changed_from_touched, plan_streams,
};
use escapement::series::{Changes, Op};
use escapement::series::{Entry, EpochNote, Module, Request, RequestId, Row, Sequence};
use escapement::series::{Epoch, Key, NewStream, StreamId, StreamInfo, StreamKind, Value, Values};
use escapement::series::{Record, RecordChanges, RecordError};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use std::collections::{BTreeMap, BTreeSet};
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
/// crate::store_contract!(my_fixture);
/// ```
macro_rules! store_contract {
    ($fresh:expr) => {
        crate::support::contract::store_contract!(@each $fresh;
            agrees_with_the_reference,
            equal_writes_make_no_version,
            changed_is_sound_and_tight,
            changed_since_covers_changed,
            changed_since_counts_key_transitions,
            versions_rebuild_the_store,
            view_equals_the_next_epoch,
            publication_is_atomic,
            epochs_are_in_order,
            retention,
            reopening,
            readers_see_whole_epochs,
            batches_are_well_formed,
            plans_fit_the_streams,
            records_are_checked,
            rebased_changes_publish_over_other_streams,
            evaluated_moves_forward_with_publications,
            large_activations_end_every_row,
            log_agrees_with_the_reference
        );
    };
    (@each $fresh:expr; $($name:ident),*) => {
        $(
            #[test]
            fn $name() {
                crate::support::contract::$name(&$fresh);
            }
        )*
    };
    // Tests a backend is known to fail, kept to run by name.
    (@ignored $reason:literal; $fresh:expr; $($name:ident),*) => {
        $(
            #[test]
            #[ignore = $reason]
            fn $name() {
                crate::support::contract::$name(&$fresh);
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

fn names() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("s0".to_owned()),
        Just("new stream".to_owned()),
        Just("ü 'quoted' \"name\"".to_owned()),
    ]
}

fn row() -> impl Strategy<Value = Row> {
    (names(), time(), prop::option::weighted(0.8, value())).prop_map(|(stream, time, value)| Row {
        stream,
        time,
        value,
    })
}

fn instance() -> impl Strategy<Value = InstanceId> {
    (0..3u8, 0..3u8).prop_map(|(t, k)| InstanceId::new(format!("t{t}"), format!("k{k}")))
}

/// Requests of every kind, activations with activity bounds among them.
pub fn requests() -> impl Strategy<Value = Request> {
    prop_oneof![
        4 => (
            prop::collection::vec((names(), interval()), 0..3),
            prop::collection::vec(row(), 0..6),
        )
            .prop_map(|(deletes, rows)| Request::Write { deletes, rows }),
        1 => bounded_plans().prop_map(Request::Activate),
        1 => prop::collection::btree_set(instance(), 0..3).prop_map(Request::Retry),
        1 => prop::collection::btree_map(names(), (0..8u32).prop_map(StreamId), 0..3)
            .prop_map(Request::Retire),
    ]
}

/// One step of a log's history.
#[derive(Clone, Debug)]
enum LogStep {
    /// Requests under the identities at these indices, with the modules
    /// at these indices and digests, keeping identities `keep` back.
    Append {
        entries: Vec<(usize, Request)>,
        modules: Vec<(usize, usize)>,
        keep: u64,
    },
    /// An epoch that applies the requests through the applied sequence
    /// plus `ahead`, which may be past the last accepted one, or before
    /// the applied one when `ahead` is negative.
    Publish {
        ahead: i64,
        note: bool,
    },
    Reopen,
}

fn log_step() -> impl Strategy<Value = LogStep> {
    prop_oneof![
        4 => (
            prop::collection::vec((0..IDENTITIES, requests()), 0..4),
            prop::collection::vec((0..MODULES, 0..2usize), 0..2),
            0..6u64,
        )
            .prop_map(|(entries, modules, keep)| LogStep::Append {
                entries,
                modules,
                keep
            }),
        3 => (-1..5i64, any::<bool>()).prop_map(|(ahead, note)| LogStep::Publish { ahead, note }),
        1 => Just(LogStep::Reopen),
    ]
}

/// One epoch of a history: its operations, a plan it activates, and the
/// records it sets and clears.
#[derive(Clone, Debug)]
struct Step {
    ops: Vec<Op>,
    plan: Option<Plan>,
    records: Vec<RecordSlot>,
}

/// A record an epoch sets or clears, for the instance at `instance` modulo
/// the number in the plan after it. Its `reflects` is reduced modulo the
/// base epoch plus one.
#[derive(Clone, Debug)]
struct RecordSlot {
    instance: usize,
    record: Option<(u8, u64, i64, Option<RecordError>)>,
}

fn message() -> impl Strategy<Value = String> {
    prop_oneof![
        Just(String::new()),
        Just("ValueError: raised at a/60".to_owned()),
        Just("ü, 'quoted' \"text\"\n\t\\ \u{0} end".to_owned()),
    ]
}

fn record_error() -> impl Strategy<Value = RecordError> {
    let windows = prop::collection::vec(interval(), 0..3).prop_map(|v| {
        v.into_iter()
            .filter(|i| !i.is_empty())
            .collect::<IntervalSet>()
    });
    (
        prop::sample::select(vec!["raised", "limit", "crashed"]),
        message(),
        windows,
    )
        .prop_map(|(kind, message, windows)| RecordError::Failed {
            kind: kind.to_owned(),
            message,
            windows,
        })
}

fn record_slots() -> impl Strategy<Value = Vec<RecordSlot>> {
    let slot = (
        any::<usize>(),
        prop::option::weighted(
            0.7,
            (
                0u8..3,
                any::<u64>(),
                prop_oneof![
                    7 => Just(i64::MIN),
                    1 => Just(i64::MAX),
                    2 => -1000i64..1000,
                ],
                prop::option::weighted(0.6, record_error()),
            ),
        ),
    )
        .prop_map(|(instance, record)| RecordSlot { instance, record });
    prop_oneof![
        2 => Just(Vec::new()),
        3 => prop::collection::vec(slot, 1..4),
    ]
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
    (
        prop::collection::vec((ops, plan_step(), record_slots()), epochs),
        plans(),
    )
        .prop_map(|(raw, first)| {
            let mut active: Option<Plan> = None;
            raw.into_iter()
                .map(|(ops, step, records)| {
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
                    Step { ops, plan, records }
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
    FilteredRange(Vec<(StreamId, Interval)>, Values),
    StreamRange(Vec<StreamId>, Interval, bool, Option<Values>, usize),
    Edges(Vec<Edge>),
    FilteredEdges(Vec<Edge>, Values),
    Latest(Vec<LatestRequest>),
    Extent(Option<Vec<StreamId>>, Interval),
    FilteredExtent(Option<Vec<StreamId>>, Interval, Values),
    /// Counts in buckets of a width: small, so buckets hold several keys
    /// and some start before zero, or wide enough to hold every time.
    Counts(Vec<StreamId>, Interval, i64),
    /// Epochs are reduced modulo the epoch read, plus one.
    Changed(Vec<StreamId>, u64),
    Versions(Option<Vec<StreamId>>, Interval, Option<u64>),
}

fn probe() -> impl Strategy<Value = Probe> {
    let stream = (0..PROBED).prop_map(StreamId);
    let values_kind = prop_oneof![Just(Values::Number), Just(Values::Text)];
    let distinct_streams = prop::collection::vec(0..PROBED, 0..=PROBED as usize).prop_map(|v| {
        let mut seen = Vec::new();
        for s in v {
            let id = StreamId(s);
            if !seen.contains(&id) {
                seen.push(id);
            }
        }
        seen
    });
    let edge = || {
        (stream.clone(), interval(), 0u64..4, any::<bool>()).prop_map(
            |(stream, interval, limit, newest)| Edge {
                stream,
                interval,
                limit,
                end: if newest { End::Newest } else { End::Oldest },
            },
        )
    };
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
        (
            prop::collection::vec((stream.clone(), interval()), 0..4),
            values_kind.clone(),
        )
            .prop_map(|(r, v)| Probe::FilteredRange(r, v)),
        // Enough intervals that a store reads them as a group does: past
        // DuckDB's literal terms, joined to a table of intervals.
        prop::collection::vec((stream.clone(), interval()), 9..80).prop_map(Probe::Range),
        (
            prop::collection::vec((stream.clone(), interval()), 9..80),
            values_kind.clone(),
        )
            .prop_map(|(r, v)| Probe::FilteredRange(r, v)),
        (
            distinct_streams,
            interval(),
            any::<bool>(),
            prop::option::of(values_kind.clone()),
            1usize..4,
        )
            .prop_map(|(s, i, n, v, p)| Probe::StreamRange(s, i, n, v, p)),
        prop::collection::vec(edge(), 0..4).prop_map(Probe::Edges),
        (prop::collection::vec(edge(), 0..4), values_kind.clone())
            .prop_map(|(e, v)| Probe::FilteredEdges(e, v)),
        prop::collection::vec(latest, 0..4).prop_map(Probe::Latest),
        (prop::option::of(streams_probed()), interval()).prop_map(|(s, i)| Probe::Extent(s, i)),
        (prop::option::of(streams_probed()), interval(), values_kind)
            .prop_map(|(s, i, v)| Probe::FilteredExtent(s, i, v)),
        (
            streams_probed(),
            interval(),
            prop_oneof![1i64..7, Just(i64::MAX / 2), Just(i64::MAX)]
        )
            .prop_map(|(s, i, w)| Probe::Counts(s, i, w)),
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
    Counts(Vec<escapement::series::Count>),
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
            (Counts(a), Counts(b)) => a == b,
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
        Probe::Range(requests) => view::range(store, view, requests).map(Outcome::Readings),
        Probe::FilteredRange(requests, values) => store
            .range(epoch, requests, Some(*values))
            .map(Outcome::Readings),
        Probe::StreamRange(streams, interval, newest_first, values, page_rows) => store
            .stream_range(
                epoch,
                streams,
                *interval,
                *newest_first,
                *values,
                *page_rows,
            )
            .and_then(|streamed| match streamed {
                Some(pages) => {
                    let mut out = Vec::new();
                    for page in pages {
                        out.extend(page?);
                    }
                    Ok(out)
                }
                None => {
                    let reqs: Vec<(StreamId, Interval)> =
                        streams.iter().map(|&s| (s, *interval)).collect();
                    let found = store.range(epoch, &reqs, *values)?;
                    let mut by_stream: BTreeMap<StreamId, Vec<Reading>> = BTreeMap::new();
                    for r in found {
                        by_stream.entry(r.stream).or_default().push(r);
                    }
                    let mut out = Vec::new();
                    for s in streams {
                        if let Some(mut rows) = by_stream.remove(s) {
                            if *newest_first {
                                rows.reverse();
                            }
                            out.extend(rows);
                        }
                    }
                    Ok(out)
                }
            })
            .map(Outcome::Readings),
        Probe::Edges(requests) => view::edges(store, view, requests).map(Outcome::Edges),
        Probe::FilteredEdges(requests, values) => store
            .edges(epoch, requests, Some(*values))
            .map(Outcome::Edges),
        Probe::Latest(requests) => view::latest(store, view, requests).map(Outcome::Edges),
        Probe::Extent(streams, interval) => {
            view::extent(store, view, streams.as_deref(), *interval).map(Outcome::Extents)
        }
        Probe::FilteredExtent(streams, interval, values) => store
            .extent(epoch, streams.as_deref(), *interval, Some(*values))
            .map(Outcome::Extents),
        // A view has no counts of its own: they are what its readings
        // give, bucketed as the store's default does.
        Probe::Counts(streams, interval, width) if view.changes.is_some() => {
            let distinct: BTreeSet<StreamId> = streams.iter().copied().collect();
            let requests: Vec<(StreamId, Interval)> =
                distinct.iter().map(|s| (*s, *interval)).collect();
            view::range(store, view, &requests).map(|found| {
                let mut counted: BTreeMap<(StreamId, i64), u64> = BTreeMap::new();
                for r in found {
                    *counted
                        .entry((r.stream, r.time.div_euclid(*width)))
                        .or_default() += 1;
                }
                Outcome::Counts(
                    counted
                        .into_iter()
                        .map(|((s, k), n)| escapement::series::Count::new(s, k, *width, n))
                        .collect(),
                )
            })
        }
        Probe::Counts(streams, interval, width) => store
            .counts(epoch, streams, *interval, *width)
            .map(Outcome::Counts),
        Probe::Changed(streams, after) => {
            if view.changes.is_some() {
                view::changed(store, view, streams, pick(*after).min(view.epoch))
                    .map(Outcome::Changed)
            } else {
                store
                    .changed(streams, pick(*after), epoch)
                    .map(Outcome::Changed)
            }
        }
        Probe::Versions(streams, interval, after) => store
            .versions(epoch, streams.as_deref(), *interval, after.map(pick))
            .map(Outcome::Versions),
    };
    match result {
        Ok(outcome) => Ok(outcome),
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
        subject.streams().map_err(fail)?.list(),
        reference.streams().map_err(fail)?.list()
    );
    let mut all = probes.to_vec();
    all.push(everything());
    all.push(Probe::Versions(None, Interval::ALL, None));
    for epoch in 0..=published + 1 {
        compare(subject, reference, &all, epoch)?;
    }
    compare_plans(subject, reference)?;
    compare_records(subject, reference)?;
    compare_log(subject, reference)
}

/// The identities of the log's generated requests.
const IDENTITIES: usize = 6;
/// The modules of the log's generated activations, each at two digests.
const MODULES: usize = 2;

fn identity(i: usize) -> RequestId {
    RequestId::new(format!("source{}", i % 2), format!("r{i}"))
}

fn module(i: usize, digest: usize) -> Module {
    Module {
        module: format!("pkg.m{i}"),
        digest: format!("{digest:064x}"),
        file: format!("/srv/pkg/m{i}.py"),
        package: digest == 1,
        bytes: format!("def f{i}(rows, context):\n    return {digest}\n").into_bytes(),
    }
}

/// The encoding of each pending request, which tells `-0.0` from `0.0`.
fn encoded(pending: Vec<(Sequence, Request)>) -> Checked<Vec<(Sequence, String)>> {
    pending
        .into_iter()
        .map(|(s, r)| Ok((s, r.encode().map_err(fail)?)))
        .collect()
}

/// Everything the log holds: its frontiers, every generated identity, the
/// pending requests whole and in pages, the epoch records, the epoch of
/// every sequence, and every generated module.
fn compare_log(subject: &dyn Store, reference: &dyn Store) -> Checked<()> {
    let accepted = reference.accepted().map_err(fail)?;
    prop_assert_eq!(subject.accepted().map_err(fail)?, accepted);
    prop_assert_eq!(
        subject.applied().map_err(fail)?,
        reference.applied().map_err(fail)?
    );
    let ids: Vec<RequestId> = (0..IDENTITIES).map(identity).collect();
    prop_assert_eq!(
        subject.identities(&ids).map_err(fail)?,
        reference.identities(&ids).map_err(fail)?
    );
    for (after, limit) in [(0, usize::MAX), (1, 2), (accepted.saturating_sub(1), 1)] {
        prop_assert_eq!(
            encoded(subject.pending(after, limit).map_err(fail)?)?,
            encoded(reference.pending(after, limit).map_err(fail)?)?,
            "pending after {} at most {}",
            after,
            limit
        );
    }
    let published = reference.published().map_err(fail)?;
    for (after, limit) in [(0, usize::MAX), (published.saturating_sub(1), 1)] {
        prop_assert_eq!(
            subject.epochs(after, limit).map_err(fail)?,
            reference.epochs(after, limit).map_err(fail)?
        );
    }
    for epoch in 0..=published + 1 {
        prop_assert_eq!(
            subject.applied_at(epoch).map_err(|e| refusal(&e)),
            reference.applied_at(epoch).map_err(|e| refusal(&e)),
            "the last request applied by epoch {}",
            epoch
        );
    }
    let sequences: Vec<Sequence> = (0..=accepted + 1).collect();
    prop_assert_eq!(
        subject.epochs_of(&sequences).map_err(fail)?,
        reference.epochs_of(&sequences).map_err(fail)?
    );
    for m in 0..MODULES {
        for d in 0..2 {
            let Module { module, digest, .. } = module(m, d);
            prop_assert_eq!(
                subject.module(&module, &digest).map_err(fail)?,
                reference.module(&module, &digest).map_err(fail)?
            );
        }
    }
    Ok(())
}

/// The records at every epoch, and a refusal after the published one.
fn compare_records(subject: &dyn Store, reference: &dyn Store) -> Checked<()> {
    let published = reference.published().map_err(fail)?;
    for epoch in 0..=published {
        prop_assert_eq!(
            subject.maintenance(epoch).map_err(fail)?,
            reference.maintenance(epoch).map_err(fail)?,
            "the records as of epoch {}",
            epoch
        );
    }
    prop_assert!(
        matches!(
            subject.maintenance(published + 1),
            Err(Error::NotPublished { .. })
        ),
        "{}",
        "records after the published epoch were not refused"
    );
    Ok(())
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
    for through in 0..=published {
        for after in std::iter::once(None).chain((0..=through).map(Some)) {
            prop_assert_eq!(
                subject.plan_versions(through, after).map_err(fail)?,
                reference.plan_versions(through, after).map_err(fail)?,
                "the plan's versions through {} after {:?}",
                through,
                after
            );
        }
    }
    prop_assert!(
        subject.plan_versions(published + 1, None).is_err()
            && subject
                .plan_versions(published, Some(published + 1))
                .is_err(),
        "{}",
        "plan versions past the published epoch were not refused"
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
    let known = store.streams()?;
    let next = adding
        .iter()
        .map(|s| s.id.0 + 1)
        .fold(known.next().0, u32::max)
        .max(PLAN_STREAMS);
    let kind = |name: &str| match adding.iter().find(|s| s.name == name) {
        Some(s) => Some(s.kind),
        None => known.get(name).map(|(_, kind)| kind),
    };
    plan_streams(plan, kind, StreamId(next))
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
    let records = step_records(store, step)?;
    let publication = Publication::new(&streams, &changes).recording(&records);
    let publication = match &step.plan {
        Some(plan) => publication.activating(plan),
        None => publication,
    };
    store.publish(base + 1, &publication)?;
    Ok(base + 1)
}

/// The records `step` sets and clears on `store`: its slots, resolved
/// against the plan after it, and a clearing of every record of an instance
/// that plan removes.
fn step_records(store: &dyn Store, step: &Step) -> Result<RecordChanges, Error> {
    let base = store.published()?;
    let after = match &step.plan {
        Some(plan) => plan.clone(),
        None => store.plan(base)?,
    };
    let mut changes = RecordChanges::new();
    for id in store.maintenance(base)?.into_keys() {
        if !after.instances.contains_key(&id) {
            changes.insert(id, None);
        }
    }
    let ids: Vec<&InstanceId> = after.instances.keys().collect();
    if !ids.is_empty() {
        for slot in &step.records {
            let id = ids[slot.instance % ids.len()];
            let record = slot.record.as_ref().map(|(d, r, frontier, error)| Record {
                definition: format!("d{d}"),
                reflects: r % (base + 1),
                frontier: *frontier,
                error: error.clone(),
            });
            changes.insert(id.clone(), record);
        }
    }
    Ok(changes)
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
                        let feed = reference
                            .versions(through, Some(&[*stream]), Interval::ALL, Some(after))
                            .map_err(fail)?;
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

/// `changed_since` finds every stream `changed` reports a change for and
/// covers its answer, is exact for a stream with few key transitions, and
/// agrees with the reference on every count and set. Many touched keys are
/// grouped into at most `CHANGED_POINTS` intervals that still hold them.
pub fn changed_since_covers_changed(fresh: &Fresh) {
    check(
        "changed_since_covers_changed",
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
                    let got = store.changed_since(after, through).map_err(fail)?;
                    prop_assert_eq!(
                        &got,
                        &reference.changed_since(after, through).map_err(fail)?,
                        "changed_since({}, {})",
                        after,
                        through
                    );
                    let changed = store.changed(&streams, after, through).map_err(fail)?;
                    for (stream, set) in streams.iter().zip(&changed) {
                        let Some((transitions, since)) = got.get(stream) else {
                            prop_assert!(set.is_empty(), "{:?} is missing", stream);
                            continue;
                        };
                        prop_assert!(*transitions > 0);
                        prop_assert!(set.subtract(since).is_empty(), "{:?}", stream);
                        if *transitions <= CHANGED_POINTS as u64 {
                            prop_assert_eq!(since, set);
                        }
                    }
                }
            }
            prop_assert!(
                store.changed_since(p, p + 1).is_err(),
                "{}",
                "changes through an unpublished epoch were not refused"
            );
            Ok(())
        },
    );
    // Many touched keys in one stream, far apart, and one at each end.
    if let Some(fixture) = fresh() {
        let store = fixture.store();
        let mut ops: Vec<Op> = (0..1500)
            .map(|k| Op::Put {
                stream: StreamId(0),
                time: k * 1_000_003 - 700_000_000,
                value: Value::Number(k as f64),
            })
            .collect();
        for time in [i64::MIN + 1, i64::MAX - 1] {
            ops.push(Op::Put {
                stream: StreamId(2),
                time,
                value: Value::Number(1.0),
            });
        }
        apply_and_publish(store, &new_streams(0), &ops).expect("publish");
        let got = store.changed_since(0, 1).expect("changed_since");
        let (versions, set) = &got[&StreamId(0)];
        assert_eq!(*versions, 1500);
        assert!(set.len() <= CHANGED_POINTS);
        assert!((0..1500).all(|k| set.contains(k * 1_000_003 - 700_000_000)));
        let times: Vec<i64> = (0..1500).map(|k| k * 1_000_003 - 700_000_000).collect();
        assert_eq!(set, &changed_buckets(&times));
        assert_eq!(
            got[&StreamId(2)].1,
            [Interval::point(i64::MIN + 1), Interval::point(i64::MAX - 1)]
                .into_iter()
                .collect::<IntervalSet>()
        );
        assert_eq!(got.len(), 2);
    }
}

/// One count per (key, change epoch), independent of the number of
/// history rows covering the interval or how many times a key was touched.
pub fn changed_since_counts_key_transitions(fresh: &Fresh) {
    let Some(fixture) = fresh() else {
        return;
    };
    let store = fixture.store();
    let stream = StreamId(0);
    let time = -1;
    let put = |n| Op::Put {
        stream,
        time,
        value: Value::Number(n),
    };
    let deleted = Op::Delete {
        stream,
        interval: Interval::point(time),
    };
    apply_and_publish(store, &new_streams(0), &[put(90.0)]).unwrap();
    apply_and_publish(store, &[], &[put(91.0)]).unwrap();
    apply_and_publish(store, &[], &[deleted]).unwrap();
    apply_and_publish(store, &[], &[put(90.0)]).unwrap();
    apply_and_publish(store, &[], &[put(91.0), put(90.0)]).unwrap();

    // Through 5 the original value has been restored. The intervening
    // replacement, deletion and reinsertion must remain discoverable.
    for (after, through, count) in [(0, 5, 4), (1, 2, 1), (1, 3, 2), (1, 4, 3), (2, 4, 2)] {
        let expected =
            BTreeMap::from([(stream, (count, IntervalSet::from(Interval::point(time))))]);
        assert_eq!(
            store.changed_since(after, through).unwrap(),
            expected,
            "({after}, {through}]"
        );
    }
    assert!(store.changed_since(4, 5).unwrap().is_empty());
}

/// A copy that pulls `versions` after its cursor at random intervals ends
/// with the store's versions, and gives the same readings as of every epoch.
pub fn versions_rebuild_the_store(fresh: &Fresh) {
    check(
        "versions_rebuild_the_store",
        fresh,
        cases(),
        (history(1..10), prop::collection::vec(any::<bool>(), 10)),
        |fixture, (history, pulls)| {
            let store = fixture.store();
            let mut copy: BTreeMap<(Key, Epoch), (Value, Option<Epoch>)> = BTreeMap::new();
            let mut cursor = 0;
            let mut pull = |copy: &mut BTreeMap<_, _>| -> Checked<()> {
                let through = store.published().map_err(fail)?;
                let rows = store
                    .versions(through, None, Interval::ALL, Some(cursor))
                    .map_err(fail)?;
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
                .filter(|p| {
                    !matches!(
                        p,
                        Probe::Versions(..)
                            | Probe::FilteredRange(..)
                            | Probe::StreamRange(..)
                            | Probe::FilteredEdges(..)
                            | Probe::FilteredExtent(..)
                    )
                })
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
                .apply(std::slice::from_ref(&lie.0), &lie.1)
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
            // It also sets records.
            let mut records = clearing_removed(store, p, &plan).map_err(fail)?;
            if let Some(id) = plan.instances.keys().next() {
                records.insert(
                    id.clone(),
                    Some(Record {
                        definition: "d".into(),
                        reflects: p,
                        frontier: i64::MIN,
                        error: None,
                    }),
                );
            }
            // And it applies requests.
            let entries: Vec<Entry> = (0..2)
                .map(|i| Entry::new(identity(i), Request::Retry(Default::default())))
                .collect::<escapement::series::Result<_>>()
                .map_err(fail)?;
            let accepted = store.append(&entries, &[], &[], 0).map_err(fail)?;
            reference.append(&entries, &[], &[], 0).map_err(fail)?;
            let publication = |changes| {
                Publication::new(&extra, changes)
                    .activating(&plan)
                    .recording(&records)
                    .through(accepted)
            };
            let result = store.publish(p + 1, &publication(&changes));
            prop_assert!(
                matches!(result, Err(Error::Conflict(_))),
                "a false publication returned {:?}",
                result.map_err(|e| e.to_string())
            );
            prop_assert_eq!(store.streams().map_err(fail)?.id("s7"), None);
            compare_all(store, &reference, &probes)?;
            // The store is still usable.
            store.publish(p + 1, &publication(&good)).map_err(fail)?;
            reference
                .publish(p + 1, &publication(&good))
                .map_err(fail)?;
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
            // The reference is pruned below too, so its records are
            // compared; they must survive pruning in both.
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
            // Pruning removes no plan rows or records: every plan and every
            // epoch's records are still readable.
            for (e, plan) in plans.iter().enumerate() {
                prop_assert_eq!(&store.plan(e as Epoch).map_err(fail)?, plan);
                prop_assert_eq!(
                    store.maintenance(e as Epoch).map_err(fail)?,
                    reference.maintenance(e as Epoch).map_err(fail)?
                );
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
                            match (store.maintenance(epoch), reference.maintenance(epoch)) {
                                (Ok(g), Ok(w)) if g == w => seen += 1,
                                (g, w) => failures.lock().unwrap().push(format!(
                                    "the records as of epoch {epoch}: got {g:?}, want {w:?}"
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
            let role = crate::support::plan::bound_roles(&plan, id)[0].clone();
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
            let clear = clearing_removed(store, p, &plan).map_err(fail)?;
            for (what, bad) in &wrong {
                let result = store.publish(
                    p + 1,
                    &Publication::new(&streams, &changes)
                        .activating(bad)
                        .recording(&clear),
                );
                prop_assert!(
                    matches!(result, Err(Error::Invalid(_))),
                    "{} returned {:?}",
                    what,
                    result.map_err(|e| e.to_string())
                );
                compare_all(store, &reference, &probes)?;
            }
            // The plan itself is accepted.
            let publication = Publication::new(&streams, &changes)
                .activating(&plan)
                .recording(&clear);
            store.publish(p + 1, &publication).map_err(fail)?;
            reference.publish(p + 1, &publication).map_err(fail)?;
            compare_all(store, &reference, &probes)
        },
    );
}

// ---------------------------------------------------------------------------
// Maintenance records

/// The cursor `G` starts at 0, moves to what a publication sets, anywhere
/// from where it is to the epoch published, and stays where it is when a
/// publication sets none. Each epoch's record holds the cursor as of it, and
/// a publication that would move it back or past its epoch is refused and
/// publishes nothing.
pub fn evaluated_moves_forward_with_publications(fresh: &Fresh) {
    check(
        "evaluated_moves_forward_with_publications",
        fresh,
        cases(),
        prop::collection::vec((any::<bool>(), 0u64..4, any::<bool>()), 1..8),
        |fixture, steps| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            prop_assert_eq!(store.evaluated().map_err(fail)?, 0);
            let mut want = Vec::new();
            for (sets, back, wrong) in steps {
                let p = store.published().map_err(fail)?;
                let g = store.evaluated().map_err(fail)?;
                let changes = Changes::new(p);
                if wrong {
                    // Behind the cursor, or past the epoch.
                    let bad = if g > 0 && back % 2 == 0 { g - 1 } else { p + 2 };
                    for s in [store, &reference as &dyn Store] {
                        let refused =
                            s.publish(p + 1, &Publication::new(&[], &changes).evaluating(bad));
                        prop_assert!(refused.is_err(), "G {} moved to {} at {}", g, bad, p + 1);
                        prop_assert_eq!(s.published().map_err(fail)?, p);
                        prop_assert_eq!(s.evaluated().map_err(fail)?, g);
                    }
                }
                let next = if sets {
                    (p + 1).saturating_sub(back).max(g)
                } else {
                    g
                };
                let publication = Publication::new(&[], &changes);
                let publication = if sets {
                    publication.evaluating(next)
                } else {
                    publication
                };
                for s in [store, &reference as &dyn Store] {
                    s.publish(p + 1, &publication).map_err(fail)?;
                    prop_assert_eq!(s.evaluated().map_err(fail)?, next);
                }
                want.push((p + 1, next));
            }
            for s in [store, &reference as &dyn Store] {
                let got: Vec<(Epoch, Epoch)> = s
                    .epochs(0, usize::MAX)
                    .map_err(fail)?
                    .iter()
                    .map(|r| (r.epoch, r.evaluated))
                    .collect();
                prop_assert_eq!(&got, &want);
            }
            if fixture.reopen() {
                let store = fixture.store();
                prop_assert_eq!(
                    store.evaluated().map_err(fail)?,
                    want.last().map_or(0, |w| w.1)
                );
            }
            Ok(())
        },
    );
}

/// Changes worked out at one epoch and rebased onto a later one publish as
/// they would have, when the epochs in between touched other streams only.
/// Rebased over an epoch that gave one of their keys a value, or took one
/// away, they are refused and change nothing.
pub fn rebased_changes_publish_over_other_streams(fresh: &Fresh) {
    // Ops on stream 1 alone, and ops on every other stream.
    let on = |ops: Vec<Op>, one: bool| -> Vec<Op> {
        ops.into_iter()
            .filter(|op| {
                let stream = match op {
                    Op::Put { stream, .. } | Op::Delete { stream, .. } => *stream,
                };
                (stream == StreamId(1)) == one
            })
            .collect()
    };
    check(
        "rebased_changes_publish_over_other_streams",
        fresh,
        cases(),
        (
            history(1..5),
            epoch_ops(),
            prop::collection::vec(epoch_ops(), 0..3),
            probes(),
        ),
        |fixture, (history, mine, others, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let mut changes = Changes::new(p);
            view::apply(store, &mut changes, &on(mine, true)).map_err(fail)?;
            for ops in others {
                for s in [store, &reference as &dyn Store] {
                    apply_and_publish(s, &[], &on(ops.clone(), false)).map_err(fail)?;
                }
            }
            let q = store.published().map_err(fail)?;
            changes.rebase(q).map_err(fail)?;
            for s in [store, &reference as &dyn Store] {
                s.publish(q + 1, &Publication::new(&[], &changes))
                    .map_err(fail)?;
            }
            compare_all(store, &reference, &probes)
        },
    );
    // A key given a value in between, and a key whose value was taken.
    let Some(fixture) = fresh() else {
        return;
    };
    let store = fixture.store();
    let reference = MemoryStore::new();
    let put = |time, x| Op::Put {
        stream: StreamId(1),
        time,
        value: Value::Number(x),
    };
    let delete = |time| Op::Delete {
        stream: StreamId(1),
        interval: Interval::point(time),
    };
    for s in [store, &reference as &dyn Store] {
        apply_and_publish(s, &new_streams(0), &[put(10, 1.0)]).expect("publish");
    }
    for (mine, between) in [(put(20, 2.0), put(20, 3.0)), (delete(10), delete(10))] {
        let p = store.published().expect("published");
        let mut changes = Changes::new(p);
        view::apply(store, &mut changes, std::slice::from_ref(&mine)).expect("apply");
        for s in [store, &reference as &dyn Store] {
            apply_and_publish(s, &[], std::slice::from_ref(&between)).expect("publish");
        }
        changes.rebase(p + 1).expect("rebase");
        for s in [store, &reference as &dyn Store] {
            let result = s.publish(p + 2, &Publication::new(&[], &changes));
            assert!(
                matches!(result, Err(Error::Conflict(_))),
                "rebased {mine:?} over {between:?}: {result:?}"
            );
        }
        let probes = [everything()];
        if let Err(e) = compare_all(store, &reference, &probes) {
            panic!("rebased_changes_publish_over_other_streams: {e}");
        }
    }
}

/// Clears the record, as of `epoch`, of every instance `plan` does not have.
fn clearing_removed(store: &dyn Store, epoch: Epoch, plan: &Plan) -> Result<RecordChanges, Error> {
    Ok(store
        .maintenance(epoch)?
        .into_keys()
        .filter(|id| !plan.instances.contains_key(id))
        .map(|id| (id, None))
        .collect())
}

/// A record for an instance the plan does not have, and a record that
/// reflects the epoch it is set in or a later one, are each refused and
/// change nothing. A plan that removes an instance with a record ends the
/// record itself, whether or not the publication also clears it.
pub fn records_are_checked(fresh: &Fresh) {
    check(
        "records_are_checked",
        fresh,
        cases(),
        (history(1..5), probes(), any::<bool>()),
        |fixture, (history, probes, also_clear)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let plan = store.plan(p).map_err(fail)?;
            let record = |reflects| {
                Some(Record {
                    definition: "d".into(),
                    reflects,
                    frontier: i64::MIN,
                    error: None,
                })
            };
            let changes = Changes::new(p);
            let refused = |publication: Publication, what: &str| -> Checked<()> {
                let result = store.publish(p + 1, &publication);
                prop_assert!(
                    matches!(result, Err(Error::Invalid(_))),
                    "{} returned {:?}",
                    what,
                    result.map_err(|e| e.to_string())
                );
                compare_all(store, &reference, &probes)
            };
            let nonesuch: RecordChanges = [(InstanceId::new("nonesuch", "k"), record(0))].into();
            refused(
                Publication::new(&[], &changes).recording(&nonesuch),
                "a record for an instance the plan does not have",
            )?;
            let Some(id) = plan.instances.keys().next().cloned() else {
                return Ok(());
            };
            for reflects in [p + 1, p + 2] {
                let late: RecordChanges = [(id.clone(), record(reflects))].into();
                refused(
                    Publication::new(&[], &changes).recording(&late),
                    "a record that reflects its own epoch or a later one",
                )?;
            }
            // Give the instance a record, then remove it.
            let set: RecordChanges = [(id.clone(), record(p))].into();
            for s in [store, &reference as &dyn Store] {
                s.publish(
                    p + 1,
                    &Publication::new(&[], &Changes::new(p)).recording(&set),
                )
                .map_err(fail)?;
            }
            let p = p + 1;
            let empty = Plan::default();
            let changes = Changes::new(p);
            let clear: RecordChanges = if also_clear {
                [(id.clone(), None)].into()
            } else {
                RecordChanges::new()
            };
            let publication = Publication::new(&[], &changes)
                .activating(&empty)
                .recording(&clear);
            store.publish(p + 1, &publication).map_err(fail)?;
            reference.publish(p + 1, &publication).map_err(fail)?;
            prop_assert!(store.maintenance(p + 1).map_err(fail)?.is_empty());
            prop_assert_eq!(
                &store.maintenance(p).map_err(fail)?[&id],
                &record(p - 1).unwrap()
            );
            compare_records(store, &reference)?;
            compare_all(store, &reference, &probes)
        },
    );
}

/// A plan of `n` instances of one template, each reading `s0` or `s2` as
/// `bound` says and with parameter `v`, under a template annotated `note`.
fn large_plan(n: usize, v: i64, bound: &str, note: &str) -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "mean".into(),
        Template {
            function: Function {
                module: "means.py".into(),
                name: "mean".into(),
                digest: "0".into(),
            },
            window: Window::buckets(0, 10).expect("a window"),
            roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["mean".to_string()].into(),
            annotations: Json::from(note),
        },
    );
    for i in 0..n {
        let id = InstanceId::new("mean", format!("k{i:05}"));
        plan.instances.insert(
            id.clone(),
            Instance {
                parameters: [("v".to_string(), Json::from(v))].into_iter().collect(),
                outputs: [("mean".to_string(), format!("out:{i}"))].into(),
                annotations: Json::Null,
                ..Default::default()
            },
        );
        plan.bindings.insert(Binding::new(id, "x", bound));
    }
    plan
}

/// An activation that ends every row of a large plan, and epochs that set,
/// change and end thousands of records, leave every plan and record row as
/// the reference has it, at every epoch: the set-based writes end exactly
/// the rows the row-at-a-time ones did.
pub fn large_activations_end_every_row(fresh: &Fresh) {
    let Some(fixture) = fresh() else {
        eprintln!("large_activations_end_every_row: skipped, no store is available");
        return;
    };
    let store = fixture.store();
    let reference = MemoryStore::new();
    let n = 3000;
    let both = |f: &dyn Fn(&dyn Store) -> Result<Epoch, Error>| {
        let a = f(store).expect("the store publishes");
        let b = f(&reference).expect("the reference publishes");
        assert_eq!(a, b);
        a
    };
    both(&|s| apply_and_publish(s, &new_streams(0), &[]));
    let first = large_plan(n, 1, "s0", "first");
    both(&|s| view::activate(s, &first));
    // Every instance gets a record, then a different one, then half lose
    // theirs: each a set of thousands of rows.
    let ids: Vec<InstanceId> = first.instances.keys().cloned().collect();
    for (definition, keep) in [("d1", n), ("d2", n), ("d2", n / 2)] {
        let records: RecordChanges = ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let record = (i < keep).then(|| Record {
                    definition: definition.into(),
                    reflects: 1,
                    frontier: if i % 3 == 0 { i as i64 } else { i64::MIN },
                    error: None,
                });
                (id.clone(), record)
            })
            .collect();
        both(&|s| {
            let p = s.published()?;
            s.publish(
                p + 1,
                &Publication::new(&[], &Changes::new(p)).recording(&records),
            )?;
            Ok(p + 1)
        });
    }
    // Every template, instance and binding row ends: new parameters, a new
    // annotation and every binding moved to another stream.
    let second = large_plan(n, 2, "s2", "second");
    let e = both(&|s| view::activate(s, &second));
    let history = store.plan_versions(e, Some(e - 1)).expect("versions");
    let ended = |rows: usize| rows * 2;
    assert_eq!(history.templates.len(), ended(1));
    assert_eq!(history.instances.len(), ended(n));
    assert_eq!(history.bindings.len(), ended(n));
    // A plan without the first half removes them and ends their records.
    let mut third = second.clone();
    for id in &ids[..n / 4] {
        third.instances.remove(id);
        third.bindings.retain(|b| &b.instance != id);
    }
    both(&|s| view::activate(s, &third));
    assert_eq!(
        store
            .maintenance(store.published().expect("published"))
            .expect("records")
            .len(),
        n / 2 - n / 4
    );
    let check = |result: Checked<()>| {
        if let Err(e) = result {
            panic!("large_activations_end_every_row: {e}");
        }
    };
    check(compare_plans(store, &reference));
    check(compare_records(store, &reference));
}

/// The log agrees with the reference through appends, epochs that apply
/// requests and reopening: what is pending, which identities are kept,
/// the epoch records and the modules. Appends that repeat an identity, and
/// epochs that apply requests out of range, are refused by both and change
/// nothing.
pub fn log_agrees_with_the_reference(fresh: &Fresh) {
    check(
        "log_agrees_with_the_reference",
        fresh,
        cases(),
        prop::collection::vec(log_step(), 1..12),
        |fixture, steps| {
            let reference = MemoryStore::new();
            for (n, step) in steps.iter().enumerate() {
                let store = fixture.store();
                match step {
                    LogStep::Append {
                        entries,
                        modules,
                        keep,
                    } => {
                        let entries: Vec<Entry> = entries
                            .iter()
                            .map(|(i, request)| {
                                Entry::new(identity(*i), request.clone()).map_err(fail)
                            })
                            .collect::<Checked<_>>()?;
                        let modules: Vec<Module> =
                            modules.iter().map(|&(m, d)| module(m, d)).collect();
                        let got = store.append(&entries, &modules, &[], *keep);
                        let want = reference.append(&entries, &modules, &[], *keep);
                        prop_assert_eq!(
                            got.as_ref().map_err(refusal),
                            want.as_ref().map_err(refusal),
                            "step {}",
                            n
                        );
                    }
                    LogStep::Publish { ahead, note } => {
                        let p = reference.published().map_err(fail)?;
                        let applied = reference.applied().map_err(fail)? as i64;
                        let through = (applied + ahead).max(0) as Sequence;
                        let changes = Changes::new(p);
                        let noted = EpochNote {
                            committed: 1_700_000_000_000_000_000 + n as i64,
                            report: Json::from(format!("epoch {}", p + 1)),
                        };
                        let mut publication = Publication::new(&[], &changes).through(through);
                        if *note {
                            publication = publication.noting(&noted);
                        }
                        let got = store.publish(p + 1, &publication);
                        let want = reference.publish(p + 1, &publication);
                        prop_assert_eq!(
                            got.as_ref().map_err(refusal),
                            want.as_ref().map_err(refusal),
                            "step {}",
                            n
                        );
                    }
                    LogStep::Reopen => {
                        fixture.reopen();
                    }
                }
                compare_log(fixture.store(), &reference)?;
            }
            Ok(())
        },
    );
}

pub(crate) use store_contract;
