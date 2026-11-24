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
    EdgeRow, Extent, FeedRow, Reading, Version, edges_rows, extent_rows, feed_rows, readings_batch,
    readings_rows, versions_rows,
};
use crate::changes::{Changes, Op};
use crate::error::Error;
use crate::log::{Entry, EpochNote, Module, Refresh, Request, RequestId, Row, Sequence};
use crate::maintenance::{Record, RecordChanges, RecordError, Staging};
use crate::memory::MemoryStore;
use crate::store::{
    CHANGED_POINTS, Edge, End, FeedKey, LatestRequest, Publication, Store, changed_from_touched,
    plan_streams,
};
use crate::types::{Epoch, Key, NewStream, StreamId, StreamInfo, StreamKind, Value};
use crate::view::{self, View, apply_and_publish};
use escapement_geometry::{Interval, IntervalSet, Time};
use escapement_plan::testing::{Edit, apply as edit_plan, edits, fit, plans};
use escapement_plan::{Binding, InstanceId, Plan};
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
            feed_pages_the_versions,
            view_equals_the_next_epoch,
            publication_is_atomic,
            epochs_are_in_order,
            retention,
            reopening,
            readers_see_whole_epochs,
            batches_are_well_formed,
            plans_fit_the_streams,
            records_are_checked,
            staging_agrees_with_the_reference,
            log_agrees_with_the_reference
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

/// Requests of every kind.
pub fn requests() -> impl Strategy<Value = Request> {
    prop_oneof![
        4 => (
            prop::collection::vec((names(), interval()), 0..3),
            prop::collection::vec(row(), 0..6),
        )
            .prop_map(|(deletes, rows)| Request::Write { deletes, rows }),
        1 => plans().prop_map(Request::Activate),
        1 => prop::collection::btree_set(instance(), 0..3).prop_map(Request::Retry),
        1 => instance().prop_map(|id| Request::Refresh(Refresh::Apply(id))),
        1 => (instance(), 0..9u64, record_error()).prop_map(|(instance, pinned, error)| {
            Request::Refresh(Refresh::Failed {
                instance,
                pinned,
                error,
            })
        }),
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
    record: Option<(u8, u64, Option<RecordError>)>,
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
    prop_oneof![
        (
            prop::sample::select(vec!["raised", "limit", "crashed"]),
            message(),
            windows
        )
            .prop_map(|(kind, message, windows)| RecordError::Failed {
                kind: kind.to_owned(),
                message,
                windows,
            }),
        (0u8..3, message()).prop_map(|(k, message)| RecordError::Rejected {
            reader: InstanceId::new(format!("t{k}"), "ü/\"k\""),
            message,
        }),
    ]
}

fn record_slots() -> impl Strategy<Value = Vec<RecordSlot>> {
    let slot = (
        any::<usize>(),
        prop::option::weighted(
            0.7,
            (
                0u8..3,
                any::<u64>(),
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
    Edges(Vec<Edge>),
    Latest(Vec<LatestRequest>),
    Extent(Option<Vec<StreamId>>, Interval),
    /// Epochs are reduced modulo the epoch read, plus one.
    Changed(Vec<StreamId>, u64),
    Versions(Option<Vec<StreamId>>, Interval, Option<u64>),
    /// The feed after an epoch, from a key whose epoch is reduced like
    /// the others, skipping and limited.
    Feed(u64, Option<FeedKey>, u64, u64),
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
        (
            any::<u64>(),
            prop::option::of((any::<u64>(), 0..PROBED, time(), any::<bool>()).prop_map(
                |(epoch, stream, time, began)| FeedKey {
                    epoch,
                    stream: StreamId(stream),
                    time,
                    began,
                }
            )),
            prop_oneof![3 => Just(0u64), 1 => 1u64..4],
            prop_oneof![1 => 0u64..4, 1 => Just(u64::MAX)],
        )
            .prop_map(|(a, from, skip, limit)| Probe::Feed(a, from, skip, limit)),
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
    Feed(Vec<FeedRow>),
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
            (Feed(a), Feed(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b).all(|(x, y)| {
                        x.key() == y.key() && x.since == y.since && x.value.same_bits(&y.value)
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
        Probe::Feed(after, from, skip, limit) => {
            let from = from.map(|k| FeedKey {
                epoch: pick(k.epoch),
                ..k
            });
            store
                .feed(pick(*after), epoch, from, *skip, *limit)
                .map(|b| feed_rows(&b).map(Outcome::Feed))
        }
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
    compare_plans(subject, reference)?;
    compare_records(subject, reference)?;
    compare_staging(subject, reference)?;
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

/// Every staged refresh's progress and rows.
fn compare_staging(subject: &dyn Store, reference: &dyn Store) -> Checked<()> {
    let want = reference.staging().map_err(fail)?;
    prop_assert_eq!(&subject.staging().map_err(fail)?, &want);
    let published = reference.published().map_err(fail)?;
    let mut ids: Vec<InstanceId> = want.keys().cloned().collect();
    ids.extend(
        reference
            .plan(published)
            .map_err(fail)?
            .instances
            .into_keys(),
    );
    for id in ids {
        let got = readings_rows(&subject.staged(&id).map_err(fail)?).map_err(malformed)?;
        let want = readings_rows(&reference.staged(&id).map_err(fail)?).map_err(malformed)?;
        prop_assert!(
            same_readings(&got, &want),
            "the rows staged for {}: got {:?}, want {:?}",
            id,
            got,
            want
        );
    }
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
            let record = slot.record.as_ref().map(|(d, r, error)| Record {
                definition: format!("d{d}"),
                reflects: r % (base + 1),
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

/// The feed of `(after, through]` holds a row for each version that began
/// in those epochs and one for each that ended in them, the same as the
/// versions feed, and reading it in pages by key, or by skipping, gives the
/// same rows as reading it whole.
pub fn feed_pages_the_versions(fresh: &Fresh) {
    check(
        "feed_pages_the_versions",
        fresh,
        cases(),
        (history(1..10), 1u64..4),
        |fixture, (history, page)| {
            let store = fixture.store();
            for (i, step) in history.iter().enumerate() {
                publish_step(store, i, step).map_err(fail)?;
            }
            let published = store.published().map_err(fail)?;
            for through in 0..=published {
                for after in 0..=through {
                    let versions = versions_rows(
                        &store
                            .versions(through, None, Interval::ALL, Some(after))
                            .map_err(fail)?,
                    )
                    .map_err(malformed)?;
                    let mut expected = Vec::new();
                    for v in versions {
                        let row = |epoch, began| FeedRow {
                            epoch,
                            stream: v.stream,
                            time: v.time,
                            value: v.value.clone(),
                            since: v.since,
                            began,
                        };
                        if v.since > after {
                            expected.push(row(v.since, true));
                        }
                        if let Some(until) = v.until.filter(|&u| u > after) {
                            expected.push(row(until, false));
                        }
                    }
                    expected.sort_by_key(FeedRow::key);
                    let feed = |from, skip, limit| -> Checked<Vec<FeedRow>> {
                        feed_rows(
                            &store
                                .feed(after, through, from, skip, limit)
                                .map_err(fail)?,
                        )
                        .map_err(malformed)
                    };
                    let whole = feed(None, 0, u64::MAX)?;
                    prop_assert_eq!(
                        Outcome::Feed(whole.clone()),
                        Outcome::Feed(expected),
                        "the feed of ({}, {}]",
                        after,
                        through
                    );
                    let (mut keyed, mut skipped) = (Vec::new(), Vec::new());
                    let mut from = None;
                    loop {
                        let rows = feed(from, 0, page)?;
                        prop_assert!(rows.len() as u64 <= page);
                        from = rows.last().map(FeedRow::key);
                        let done = (rows.len() as u64) < page;
                        keyed.extend(rows);
                        if done {
                            break;
                        }
                    }
                    loop {
                        let rows = feed(None, skipped.len() as u64, page)?;
                        let done = (rows.len() as u64) < page;
                        skipped.extend(rows);
                        if done {
                            break;
                        }
                    }
                    prop_assert_eq!(Outcome::Feed(keyed), Outcome::Feed(whole.clone()));
                    prop_assert_eq!(Outcome::Feed(skipped), Outcome::Feed(whole));
                }
            }
            prop_assert_eq!(
                store
                    .feed(published, published + 1, None, 0, 1)
                    .map_err(|e| refusal(&e)),
                Err("not published")
            );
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
                .filter(|p| !matches!(p, Probe::Versions(..) | Probe::Feed(..)))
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
            // It also sets records and applies a staged refresh.
            let active = store.plan(p).map_err(fail)?;
            let applied: Vec<InstanceId> = stage_one(&[store, &reference], &active, p)?
                .into_iter()
                .filter(|id| plan.instances.contains_key(id))
                .collect();
            let mut records = clearing_removed(store, p, &plan).map_err(fail)?;
            if let Some(id) = plan.instances.keys().next() {
                records.insert(
                    id.clone(),
                    Some(Record {
                        definition: "d".into(),
                        reflects: p,
                        error: None,
                    }),
                );
            }
            // And it applies requests.
            let entries: Vec<Entry> = (0..2)
                .map(|i| Entry {
                    id: identity(i),
                    digest: format!("d{i}"),
                    request: Request::Retry(Default::default()),
                })
                .collect();
            let accepted = store.append(&entries, &[], 0).map_err(fail)?;
            reference.append(&entries, &[], 0).map_err(fail)?;
            let publication = |changes| {
                Publication::new(&extra, changes)
                    .activating(&plan)
                    .recording(&records)
                    .applying(&applied)
                    .through(accepted)
            };
            let result = store.publish(p + 1, &publication(&changes));
            prop_assert!(
                matches!(result, Err(Error::Conflict(_))),
                "a false publication returned {:?}",
                result.map_err(|e| e.to_string())
            );
            prop_assert_eq!(store.stream_ids(&["s7"]).map_err(fail)?, vec![None]);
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
// Records and staged refreshes

/// Stages a refresh of the first instance of `plan` with an output, pinned
/// at `pinned`, on each store. Returns the instance, if there is one.
fn stage_one(stores: &[&dyn Store], plan: &Plan, pinned: Epoch) -> Checked<Option<InstanceId>> {
    let Some((id, instance)) = plan.instances.iter().find(|(_, i)| !i.outputs.is_empty()) else {
        return Ok(None);
    };
    let name = instance.outputs.values().next().expect("an output");
    let stream = stores[0].stream_ids(&[name]).map_err(fail)?[0]
        .ok_or_else(|| TestCaseError::fail(format!("output {name} does not exist")))?;
    let staging = Staging {
        pinned,
        definition: "d".into(),
        finished: Interval::new(0, 10).into(),
        region: Interval::new(0, 10).into(),
    };
    let rows = [Reading {
        stream,
        time: 3,
        value: Value::Number(1.0),
    }];
    for store in stores {
        store.stage(id, &staging, &rows).map_err(fail)?;
    }
    Ok(Some(id.clone()))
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

/// A record for an instance the plan does not have, a record that reflects
/// the epoch it is set in or a later one, a plan that removes an instance
/// with a record without clearing it, and applying a refresh that is not
/// staged are each refused and change nothing. A plan that removes an
/// instance removes its staged refresh.
pub fn records_are_checked(fresh: &Fresh) {
    check(
        "records_are_checked",
        fresh,
        cases(),
        (history(1..5), probes()),
        |fixture, (history, probes)| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            publish_history(&[store, &reference], &history, 0)?;
            let p = store.published().map_err(fail)?;
            let plan = store.plan(p).map_err(fail)?;
            let record = |reflects| {
                Some(Record {
                    definition: "d".into(),
                    reflects,
                    error: None,
                })
            };
            let changes = Changes::new(p);
            let refused = |publication: Publication, what: &str, invalid: bool| -> Checked<()> {
                let result = store.publish(p + 1, &publication);
                let ok = match result {
                    Err(Error::Invalid(_)) => invalid,
                    Err(Error::Conflict(_)) => !invalid,
                    _ => false,
                };
                prop_assert!(
                    ok,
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
                true,
            )?;
            let missing = [InstanceId::new("nonesuch", "k")];
            refused(
                Publication::new(&[], &changes).applying(&missing),
                "applying a refresh that is not staged",
                false,
            )?;
            let Some(id) = plan.instances.keys().next().cloned() else {
                return Ok(());
            };
            for reflects in [p + 1, p + 2] {
                let late: RecordChanges = [(id.clone(), record(reflects))].into();
                refused(
                    Publication::new(&[], &changes).recording(&late),
                    "a record that reflects its own epoch or a later one",
                    true,
                )?;
            }
            // Give the instance a record and a staged refresh, then remove it.
            let set: RecordChanges = [(id.clone(), record(p))].into();
            for s in [store, &reference as &dyn Store] {
                s.publish(
                    p + 1,
                    &Publication::new(&[], &Changes::new(p)).recording(&set),
                )
                .map_err(fail)?;
            }
            let staged = stage_one(&[store, &reference], &plan, p)?;
            let p = p + 1;
            let empty = Plan::default();
            let changes = Changes::new(p);
            let result = store.publish(p + 1, &Publication::new(&[], &changes).activating(&empty));
            prop_assert!(
                matches!(result, Err(Error::Invalid(_))),
                "a plan removing an instance with a record returned {:?}",
                result.map_err(|e| e.to_string())
            );
            compare_all(store, &reference, &probes)?;
            let clear = clearing_removed(store, p, &empty).map_err(fail)?;
            prop_assert!(clear.contains_key(&id));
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
            if staged.is_some() {
                prop_assert!(store.staging().map_err(fail)?.is_empty());
            }
            compare_all(store, &reference, &probes)
        },
    );
}

/// What a history of staged refreshes does next.
#[derive(Clone, Debug)]
enum StagingAction {
    /// Publishes the history's next epoch, if any is left.
    Publish,
    /// Stages part of a refresh of an instance of the active plan: added to
    /// the one there when `reuse` and there is one, otherwise a new one,
    /// which conflicts with any there.
    Stage {
        instance: usize,
        reuse: bool,
        pinned: u64,
        definition: u8,
        finished: Interval,
        region: Interval,
        rows: Vec<(usize, u64, Value)>,
        outside: bool,
    },
    Discard(usize),
    /// Publishes an epoch applying these staged refreshes, and one that is
    /// not staged when `missing`.
    Apply(Vec<usize>, bool),
    Reopen,
}

fn staging_action() -> impl Strategy<Value = StagingAction> {
    let stage = (
        (any::<usize>(), any::<bool>(), any::<u64>(), 0u8..2),
        (interval(), interval()),
        prop::collection::vec((any::<usize>(), any::<u64>(), value()), 0..5),
        prop::bool::weighted(0.1),
    )
        .prop_map(
            |((instance, reuse, pinned, definition), (finished, region), rows, outside)| {
                StagingAction::Stage {
                    instance,
                    reuse,
                    pinned,
                    definition,
                    finished,
                    region,
                    rows,
                    outside,
                }
            },
        );
    prop_oneof![
        2 => Just(StagingAction::Publish),
        6 => stage,
        1 => any::<usize>().prop_map(StagingAction::Discard),
        2 => (prop::collection::vec(any::<usize>(), 0..3), prop::bool::weighted(0.2))
            .prop_map(|(i, m)| StagingAction::Apply(i, m)),
        1 => Just(StagingAction::Reopen),
    ]
}

/// A time in `set`, chosen by `pick`, if the set is not empty.
fn time_in(set: &IntervalSet, pick: u64) -> Option<Time> {
    let intervals = set.intervals();
    let i = intervals.get(pick as usize % intervals.len().max(1))?;
    let (start, end) = (
        (i.start as i128).max(Time::MIN as i128 + 1),
        (i.end as i128).min(Time::MAX as i128),
    );
    (start < end).then(|| (start + (pick as i128) % (end - start)) as Time)
}

/// Any history of staging, discarding, applying, publishing and reopening
/// leaves the same staged refreshes as the reference, refuses the same
/// calls, and never changes a read of readings.
pub fn staging_agrees_with_the_reference(fresh: &Fresh) {
    check(
        "staging_agrees_with_the_reference",
        fresh,
        cases(),
        (
            history(1..5),
            prop::collection::vec(staging_action(), 1..14),
            probes(),
        ),
        |fixture, (history, actions, probes)| {
            let reference = MemoryStore::new();
            let mut steps = history.iter().enumerate();
            let (i, first) = steps.next().expect("one epoch");
            publish_step(fixture.store(), i, first).map_err(fail)?;
            publish_step(&reference, i, first).map_err(fail)?;
            let same = |got: Result<(), Error>, want: Result<(), Error>, what: &str| {
                prop_assert_eq!(
                    got.as_ref().map_err(refusal),
                    want.as_ref().map_err(refusal),
                    "{}: got {:?}, want {:?}",
                    what,
                    got.as_ref().map_err(|e| e.to_string()),
                    want.as_ref().map_err(|e| e.to_string())
                );
                Ok(())
            };
            for action in &actions {
                let store = fixture.store();
                let p = reference.published().map_err(fail)?;
                let plan = reference.plan(p).map_err(fail)?;
                let staged = reference.staging().map_err(fail)?;
                match action {
                    StagingAction::Publish => {
                        if let Some((i, step)) = steps.next() {
                            publish_step(store, i, step).map_err(fail)?;
                            publish_step(&reference, i, step).map_err(fail)?;
                        }
                    }
                    StagingAction::Stage {
                        instance,
                        reuse,
                        pinned,
                        definition,
                        finished,
                        region,
                        rows,
                        outside,
                    } => {
                        let ids: Vec<(&InstanceId, &escapement_plan::Instance)> = plan
                            .instances
                            .iter()
                            .filter(|(_, i)| !i.outputs.is_empty())
                            .collect();
                        if ids.is_empty() {
                            continue;
                        }
                        let (id, planned) = ids[instance % ids.len()];
                        let mut staging = match (reuse, staged.get(id)) {
                            (true, Some(there)) => there.clone(),
                            _ => Staging {
                                pinned: pinned % (p + 1),
                                definition: format!("d{definition}"),
                                finished: IntervalSet::new(),
                                region: IntervalSet::new(),
                            },
                        };
                        if !finished.is_empty() {
                            staging.finished.insert(*finished);
                        }
                        if !region.is_empty() {
                            staging.region.insert(*region);
                        }
                        let outputs: Vec<&str> =
                            planned.outputs.values().map(String::as_str).collect();
                        let streams: Vec<StreamId> = reference
                            .stream_ids(&outputs)
                            .map_err(fail)?
                            .into_iter()
                            .flatten()
                            .collect();
                        let mut staged_rows: Vec<Reading> = rows
                            .iter()
                            .filter_map(|(port, pick, value)| {
                                Some(Reading {
                                    stream: streams[port % streams.len()],
                                    time: time_in(&staging.region, *pick)?,
                                    value: value.clone(),
                                })
                            })
                            .collect();
                        if *outside && !staging.region.contains(1_000_000) {
                            staged_rows.push(Reading {
                                stream: streams[0],
                                time: 1_000_000,
                                value: Value::Number(1.0),
                            });
                        }
                        same(
                            store.stage(id, &staging, &staged_rows),
                            reference.stage(id, &staging, &staged_rows),
                            "stage",
                        )?;
                    }
                    StagingAction::Discard(k) => {
                        let ids: Vec<&InstanceId> =
                            staged.keys().chain(plan.instances.keys()).collect();
                        if let Some(id) = ids.get(k % ids.len().max(1)) {
                            same(store.discard(id), reference.discard(id), "discard")?;
                        }
                    }
                    StagingAction::Apply(picks, missing) => {
                        let ids: Vec<&InstanceId> = staged.keys().collect();
                        let mut applied: Vec<InstanceId> = Vec::new();
                        if !ids.is_empty() {
                            for k in picks {
                                let id = ids[k % ids.len()];
                                if !applied.contains(id) {
                                    applied.push(id.clone());
                                }
                            }
                        }
                        if *missing {
                            applied.push(InstanceId::new("nonesuch", "k"));
                        }
                        let mut ops = Vec::new();
                        for id in &applied {
                            for r in readings_rows(&reference.staged(id).map_err(fail)?)
                                .map_err(malformed)?
                            {
                                ops.push(Op::Put {
                                    stream: r.stream,
                                    time: r.time,
                                    value: r.value,
                                });
                            }
                        }
                        let mut changes = Changes::new(p);
                        view::apply(&reference, &mut changes, &ops).map_err(fail)?;
                        let publication = Publication::new(&[], &changes).applying(&applied);
                        same(
                            store.publish(p + 1, &publication),
                            reference.publish(p + 1, &publication),
                            "apply",
                        )?;
                    }
                    StagingAction::Reopen => {
                        fixture.reopen();
                    }
                }
                compare_staging(fixture.store(), &reference)?;
            }
            compare_all(fixture.store(), &reference, &probes)
        },
    );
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
            let digest = |r: &Request| {
                r.encode()
                    .map(|e| format!("{}:{}", e.len(), e.chars().take(16).collect::<String>()))
            };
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
                                Ok(Entry {
                                    id: identity(*i),
                                    digest: digest(request).map_err(fail)?,
                                    request: request.clone(),
                                })
                            })
                            .collect::<Checked<_>>()?;
                        let modules: Vec<Module> =
                            modules.iter().map(|&(m, d)| module(m, d)).collect();
                        let got = store.append(&entries, &modules, *keep);
                        let want = reference.append(&entries, &modules, *keep);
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
                            report: crate::plan::Json::from(format!("epoch {}", p + 1)),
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
