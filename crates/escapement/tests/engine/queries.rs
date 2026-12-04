//! The query interface's laws, on the memory store, DuckDB and PostgreSQL:
//!
//! - **Queries answer from the snapshot.** For random streams, ranges,
//!   limits, orders, kinds of value and epochs, each call equals the
//!   answer computed from what was stored when the epoch was published.
//! - **The feed integrates to the snapshot.** Pulling `versions(after)` and
//!   `plan_versions(after)` into a second store, at random points, leaves
//!   it reading as the first did at every epoch, with the same versions and
//!   plan rows.
//! - **The change feed folds to the snapshot.** `changes(after)` numbers
//!   each epoch's changes from 0, agrees with `versions(after)`, carries
//!   the epoch's data to the snapshot's, and resumes by skipping.
//! - **A snapshot knows the last request it reflects.**
//! - **Snapshots do not move.** Snapshots and reads begun at each epoch,
//!   and finished after later ones, all see their epoch.
//! - **Backends agree** on every call.

use crate::common::{Backend, request, runner, settings, write};
use crate::support::MemoryStore;
use crate::support::plan::plans;
use crate::support::repair::{
    Flavor, Series, Step, after, prepare_with, refreshing_steps, step_writes,
};
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, DictionaryArray, Float64Array, Int8Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt64Array,
};
use escapement::geometry::{Interval, IntervalSet, Time};
use escapement::plan::{Freshness, Plan};
use escapement::series::{
    Changes, Epoch, Op, Publication, Store, StreamId, StreamInfo, StreamKind, Value, view,
};
use escapement::{
    Batches, Description, Engine, Range, Read, Reason, RequestId, Sequence, Snapshot, Values,
    changes_schema, readings_schema, versions_schema,
};
use proptest::prelude::*;
use proptest::sample::Index;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const FLAVOR: Flavor = Flavor::MIXED;

/// One row of a result: stream, time, value, and for versions the epochs.
type Row = (String, Time, Value, Option<(Epoch, Option<Epoch>)>);

/// The rows of `batches`, checking each batch's schema and size: at most
/// `batch_rows`, and only the last smaller.
fn rows(batches: Batches, batch_rows: usize, versions: bool) -> Result<Vec<Row>, TestCaseError> {
    let schema = if versions {
        versions_schema()
    } else {
        readings_schema()
    };
    prop_assert_eq!(batches.schema(), schema.clone());
    let batches: Vec<RecordBatch> = batches.collect::<Result<_, _>>().map_err(fail)?;
    let mut out = Vec::new();
    for (k, batch) in batches.iter().enumerate() {
        prop_assert_eq!(batch.schema(), schema.clone());
        prop_assert!(batch.num_rows() > 0, "an empty batch");
        prop_assert!(
            batch.num_rows() <= batch_rows,
            "a batch of {}",
            batch.num_rows()
        );
        if k + 1 < batches.len() {
            prop_assert_eq!(
                batch.num_rows(),
                batch_rows,
                "a short batch before the last"
            );
        }
        out.extend(decode(batch));
    }
    Ok(out)
}

fn decode(batch: &RecordBatch) -> Vec<Row> {
    let column = |i: usize| batch.column(i).as_any();
    let stream = column(0)
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    let names = stream
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let time = column(1)
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    let number = column(2).downcast_ref::<Float64Array>().unwrap();
    let text = column(3).downcast_ref::<StringArray>().unwrap();
    let epochs = (batch.num_columns() == 6).then(|| {
        (
            column(4).downcast_ref::<UInt64Array>().unwrap(),
            column(5).downcast_ref::<UInt64Array>().unwrap(),
        )
    });
    (0..batch.num_rows())
        .map(|i| {
            let value = if number.is_null(i) {
                Value::Text(text.value(i).to_owned())
            } else {
                assert!(text.is_null(i), "a number and a text");
                Value::Number(number.value(i))
            };
            let name = names.value(stream.keys().value(i) as usize).to_owned();
            let epochs = epochs.map(|(s, u)| (s.value(i), (!u.is_null(i)).then(|| u.value(i))));
            (name, time.value(i), value, epochs)
        })
        .collect()
}

/// One change: stream, time, value, since, epoch, ordinal, weight.
type ChangeRow = (String, Time, Value, Epoch, Epoch, u64, i8);

/// The rows of `changes` batches, checking each batch's schema and size.
fn changes(batches: Batches, batch_rows: usize) -> Result<Vec<ChangeRow>, TestCaseError> {
    prop_assert_eq!(batches.schema(), changes_schema());
    let batches: Vec<RecordBatch> = batches.collect::<Result<_, _>>().map_err(fail)?;
    let mut out = Vec::new();
    for (k, batch) in batches.iter().enumerate() {
        prop_assert_eq!(batch.schema(), changes_schema());
        prop_assert!(batch.num_rows() > 0 && batch.num_rows() <= batch_rows);
        if k + 1 < batches.len() {
            prop_assert_eq!(
                batch.num_rows(),
                batch_rows,
                "a short batch before the last"
            );
        }
        let u64s = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
        };
        let (since, epoch, ordinal) = (u64s(4), u64s(5), u64s(6));
        let weight = batch
            .column(7)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        for (i, (name, time, value, _)) in decode(batch).into_iter().enumerate() {
            out.push((
                name,
                time,
                value,
                since.value(i),
                epoch.value(i),
                ordinal.value(i),
                weight.value(i),
            ));
        }
    }
    Ok(out)
}

fn fail(e: impl std::fmt::Display) -> TestCaseError {
    TestCaseError::fail(e.to_string())
}

// ---------------------------------------------------------------------------
// Histories

/// What was stored when an epoch was published, and the snapshot then.
struct Published {
    epoch: Epoch,
    /// The last request applied when it was published.
    applied: Sequence,
    /// Every stream's readings.
    data: BTreeMap<String, Series>,
    plan: Plan,
    snapshot: Snapshot,
    /// A read of every stream begun then, with one batch taken.
    begun: Option<(Vec<Row>, Batches)>,
}

/// A manual engine running a history, and what each epoch published.
struct Run {
    backend: Backend,
    engine: Engine,
    plan: Plan,
    sent: usize,
    published: Vec<Published>,
    batch_rows: usize,
}

impl Run {
    fn new(backend: Backend, batch_rows: usize) -> Self {
        let mut s = settings(true);
        s.batch_rows = batch_rows;
        let engine = backend.engine(s);
        let mut run = Self {
            backend,
            engine,
            plan: Plan::default(),
            sent: 0,
            published: Vec::new(),
            batch_rows,
        };
        run.capture();
        run
    }

    fn id(&mut self) -> RequestId {
        self.sent += 1;
        RequestId::new("test", self.sent.to_string())
    }

    fn activate(&mut self, plan: Plan) {
        let id = self.id();
        self.engine.activate(id, plan.clone(), Vec::new()).unwrap();
        self.plan = plan;
        self.epochs();
    }

    /// Sends `step`'s requests and builds every epoch they ask for.
    fn step(&mut self, step: &Step) {
        if let Step::Refresh(..) = step {
            self.engine.refresh_once().unwrap();
            self.epochs();
            return;
        }
        let writes = step_writes(step);
        if !writes.is_empty() {
            let id = self.id();
            write(&self.engine, id, request(writes)).unwrap();
        }
        let (plan, retry) = after(&self.plan, step, FLAVOR);
        if let Some(plan) = plan {
            let id = self.id();
            self.engine.activate(id, plan.clone(), Vec::new()).unwrap();
            self.plan = plan;
        }
        if !retry.is_empty() {
            let id = self.id();
            self.engine.retry(id, retry).unwrap();
        }
        self.epochs();
    }

    fn epochs(&mut self) {
        while self.engine.step().unwrap().is_some() {
            self.capture();
        }
    }

    fn capture(&mut self) {
        let store = self.backend.store();
        let snapshot = self.engine.snapshot();
        let epoch = snapshot.epoch();
        let names = all_names(&*store);
        let data = names
            .iter()
            .map(|n| (n.clone(), crate::support::repair::stored(&*store, epoch, n)))
            .collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut batches = snapshot
            .read(&Read {
                streams: &refs,
                range: Range::ALL,
                limit: None,
                newest_first: false,
                values: None,
            })
            .unwrap();
        let first = batches
            .next()
            .map(|b| decode(&b.unwrap()))
            .unwrap_or_default();
        self.published.push(Published {
            epoch,
            applied: self.engine.status().applied,
            data,
            plan: store.plan(epoch).unwrap(),
            snapshot,
            begun: Some((first, batches)),
        });
    }
}

fn all_names(store: &dyn Store) -> Vec<String> {
    let mut names: Vec<String> = store
        .streams()
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    names.sort();
    names
}

/// A random history: a plan, then steps with failures and refreshes.
fn histories() -> impl Strategy<Value = (Plan, Vec<Step>, usize)> {
    (
        plans().prop_map(|p| prepare_with(p, FLAVOR)),
        refreshing_steps(8),
        prop_oneof![Just(1usize), 2usize..6, Just(65_536)],
    )
}

fn run(backend: Backend, plan: &Plan, steps: &[Step], batch_rows: usize) -> Run {
    let mut run = Run::new(backend, batch_rows);
    run.activate(plan.clone());
    for step in steps {
        run.step(step);
    }
    run
}

// ---------------------------------------------------------------------------
// Queries and their answers

/// One of every call, with its arguments drawn from indices.
#[derive(Clone, Debug)]
struct Query {
    epoch: Index,
    /// Streams by index into every name, or every stream.
    streams: Option<Vec<Index>>,
    start: Option<Time>,
    end: Option<Time>,
    limit: Option<usize>,
    newest_first: bool,
    /// The kind of value `read` keeps, or every reading.
    values: Option<Values>,
    since: Index,
    /// How many of the first epoch's changes to skip, and the most rows.
    skip: u64,
    changes: Option<u64>,
}

fn queries() -> impl Strategy<Value = Vec<Query>> {
    let time = || prop::option::weighted(0.7, -90i64..170);
    let query = (
        any::<Index>(),
        prop::option::weighted(0.8, prop::collection::vec(any::<Index>(), 0..4)),
        time(),
        time(),
        prop::option::weighted(0.4, 0usize..4),
        (
            any::<bool>(),
            prop::option::weighted(0.5, prop_oneof![Just(Values::Number), Just(Values::Text)]),
        ),
        any::<Index>(),
        (0u64..4, prop::option::weighted(0.5, 0u64..8)),
    )
        .prop_map(
            |(
                epoch,
                streams,
                start,
                end,
                limit,
                (newest_first, values),
                since,
                (skip, changes),
            )| {
                Query {
                    epoch,
                    streams,
                    start,
                    end,
                    limit,
                    newest_first,
                    values,
                    since,
                    skip,
                    changes,
                }
            },
        );
    prop::collection::vec(query, 1..10)
}

/// What one query answered: every call's result, as values to compare.
#[derive(Debug, PartialEq)]
struct Answer {
    read: Vec<Row>,
    extent: Vec<(String, u64, Time, Time)>,
    changed: BTreeMap<String, IntervalSet>,
    describe: Vec<Description>,
    plan: Plan,
    versions: Vec<Row>,
    /// The whole feed since the epoch, and the same feed resumed.
    changes: Vec<ChangeRow>,
    resumed: Vec<ChangeRow>,
    applied: Sequence,
}

/// The query's streams, as named.
fn names_of(q: &Query, names: &[String]) -> Option<Vec<String>> {
    q.streams.as_ref().map(|s| {
        s.iter()
            .filter(|_| !names.is_empty())
            .map(|i| names[i.index(names.len())].clone())
            .collect()
    })
}

fn ask(run: &Run, q: &Query) -> Result<Answer, TestCaseError> {
    let published = &run.published[q.epoch.index(run.published.len())];
    let snapshot = &published.snapshot;
    let names = all_names(&*run.backend.store());
    let named = names_of(q, &names);
    let streams: Option<Vec<&str>> = named
        .as_ref()
        .map(|n| n.iter().map(String::as_str).collect());
    let every: Vec<&str> = names.iter().map(String::as_str).collect();
    let range = Range::new(q.start, q.end);
    let read = snapshot
        .read(&Read {
            streams: streams.as_deref().unwrap_or(&every),
            range,
            limit: q.limit,
            newest_first: q.newest_first,
            values: q.values,
        })
        .map_err(fail)?;
    let since = run.published[q.since.index(run.published.len())]
        .epoch
        .min(published.epoch);
    Ok(Answer {
        read: rows(read, run.batch_rows, false)?,
        extent: snapshot
            .extent(streams.as_deref(), range)
            .map_err(fail)?
            .into_iter()
            .map(|e| (e.stream, e.count, e.first, e.last))
            .collect(),
        changed: snapshot
            .changed_since(since, streams.as_deref())
            .map_err(fail)?,
        describe: snapshot.describe(streams.as_deref()).map_err(fail)?,
        plan: snapshot.plan().map_err(fail)?,
        versions: rows(
            snapshot
                .versions(streams.as_deref(), range, Some(since))
                .map_err(fail)?,
            run.batch_rows,
            true,
        )?,
        changes: changes(
            snapshot.changes(since, 0, None).map_err(fail)?,
            run.batch_rows,
        )?,
        resumed: changes(
            snapshot.changes(since, q.skip, q.changes).map_err(fail)?,
            run.batch_rows,
        )?,
        applied: snapshot.applied(),
    })
}

/// Each answer of `q` against what was stored when its epochs published.
fn check(run: &Run, q: &Query, answer: &Answer) -> Result<(), TestCaseError> {
    let published = &run.published[q.epoch.index(run.published.len())];
    let (epoch, data) = (published.epoch, &published.data);
    let names = all_names(&*run.backend.store());
    let named: Vec<String> = names_of(q, &names)
        .map(|n| n.into_iter().collect::<BTreeSet<_>>().into_iter().collect())
        .unwrap_or_else(|| names.clone());
    let interval = Range::new(q.start, q.end).interval();
    let within = |name: &str| -> Vec<(Time, Value)> {
        data.get(name)
            .into_iter()
            .flatten()
            .filter(|(t, _)| interval.contains(**t))
            .map(|(t, v)| (*t, v.clone()))
            .collect()
    };

    let mut read = Vec::new();
    for name in &named {
        // The filter comes before the limit: a limited read of one kind
        // returns that kind's first or last readings.
        let mut found: Vec<(Time, Value)> = within(name)
            .into_iter()
            .filter(|(_, v)| q.values.is_none_or(|kind| kind.keeps(v)))
            .collect();
        if q.newest_first {
            found.reverse();
        }
        found.truncate(q.limit.unwrap_or(usize::MAX));
        read.extend(found.into_iter().map(|(t, v)| (name.clone(), t, v, None)));
    }
    prop_assert_eq!(&answer.read, &read, "read at epoch {}: {:?}", epoch, q);

    let extent: Vec<(String, u64, Time, Time)> = named
        .iter()
        .filter_map(|name| {
            let found = within(name);
            Some((
                name.clone(),
                found.len() as u64,
                found.first()?.0,
                found.last()?.0,
            ))
        })
        .collect();
    prop_assert_eq!(&answer.extent, &extent, "extent at epoch {}", epoch);

    // What changed holds every reading that differs from the earlier epoch.
    let since = run.published[q.since.index(run.published.len())]
        .epoch
        .min(epoch);
    let then = &run
        .published
        .iter()
        .find(|p| p.epoch == since)
        .unwrap()
        .data;
    for name in &named {
        let (a, b) = (
            then.get(name).cloned().unwrap_or_default(),
            data.get(name).cloned().unwrap_or_default(),
        );
        let keys: BTreeSet<Time> = a.keys().chain(b.keys()).copied().collect();
        for t in keys.into_iter().filter(|t| a.get(t) != b.get(t)) {
            let set = answer.changed.get(name);
            prop_assert!(
                set.is_some_and(|s| s.contains(t)),
                "{} at {} changed after {} and is not in {:?}",
                name,
                t,
                since,
                set
            );
        }
    }
    prop_assert!(answer.changed.keys().all(|n| named.contains(n)));

    // The versions after `since`, folded onto what was stored then, give
    // what is stored now.
    let mut folded: BTreeMap<String, Series> = named
        .iter()
        .map(|n| (n.clone(), then.get(n).cloned().unwrap_or_default()))
        .collect();
    for (name, t, value, epochs) in &answer.versions {
        let (s, u) = epochs.expect("epochs");
        prop_assert!(interval.contains(*t));
        prop_assert!(s <= epoch && u.is_none_or(|u| u > since && u <= epoch));
        prop_assert!(
            s > since || u.is_some(),
            "a version from before {} that did not end",
            since
        );
        let series = folded.get_mut(name).unwrap();
        if u.is_some() {
            series.remove(t);
        }
        if u.is_none() {
            series.insert(*t, value.clone());
        }
    }
    for name in &named {
        let stored: Series = data
            .get(name)
            .into_iter()
            .flatten()
            .filter(|(t, _)| interval.contains(**t))
            .map(|(t, v)| (*t, v.clone()))
            .collect();
        let got: Series = folded[name]
            .iter()
            .filter(|(t, _)| interval.contains(**t))
            .map(|(t, v)| (*t, v.clone()))
            .collect();
        prop_assert_eq!(got, stored, "{} folded from {} to {}", name, since, epoch);
    }

    prop_assert_eq!(&answer.plan, &published.plan);
    fed(run, published, since, q, answer)?;
    described(run, published, &named, &answer.describe)
}

/// The change feed from `since` against the versions and the data of both
/// epochs, and the last request applied.
fn fed(
    run: &Run,
    published: &Published,
    since: Epoch,
    q: &Query,
    answer: &Answer,
) -> Result<(), TestCaseError> {
    let epoch = published.epoch;
    prop_assert_eq!(
        answer.applied,
        published.applied,
        "applied at epoch {}",
        epoch
    );
    let again = run.engine.snapshot_at(epoch).map_err(fail)?;
    prop_assert_eq!(again.applied(), published.applied);

    // Each epoch's changes are numbered from 0, in epochs after `since`.
    let mut next: Option<(Epoch, u64)> = None;
    for (_, _, _, s, e, ordinal, weight) in &answer.changes {
        prop_assert!(since < *e && *e <= epoch, "a change in epoch {}", e);
        let well_formed = if *weight == 1 {
            s == e
        } else {
            *weight == -1 && s < e
        };
        prop_assert!(
            well_formed,
            "a change of weight {} to a version since {}",
            weight,
            s
        );
        let expected = match next {
            Some((last, n)) if last == *e => n,
            Some((last, _)) => {
                prop_assert!(last < *e, "epochs out of order");
                0
            }
            None => 0,
        };
        prop_assert_eq!(*ordinal, expected, "ordinal in epoch {}", e);
        next = Some((*e, ordinal + 1));
    }

    // The same changes as the versions feed, as a multiset.
    let snapshot = &published.snapshot;
    let versions = rows(
        snapshot
            .versions(None, Range::ALL, Some(since))
            .map_err(fail)?,
        run.batch_rows,
        true,
    )?;
    let mut expected: Vec<(String, Time, Epoch, Epoch, i8)> = Vec::new();
    for (name, t, _, epochs) in &versions {
        let (s, u) = epochs.unwrap();
        if s > since {
            expected.push((name.clone(), *t, s, s, 1));
        }
        if let Some(u) = u {
            expected.push((name.clone(), *t, s, u, -1));
        }
    }
    let mut got: Vec<(String, Time, Epoch, Epoch, i8)> = answer
        .changes
        .iter()
        .map(|(n, t, _, s, e, _, w)| (n.clone(), *t, *s, *e, *w))
        .collect();
    expected.sort();
    got.sort();
    prop_assert_eq!(got, expected, "changes after {} at {}", since, epoch);

    // Folded epoch by epoch onto the data then, they give the data now.
    let then = &run
        .published
        .iter()
        .find(|p| p.epoch == since)
        .unwrap()
        .data;
    let mut folded = then.clone();
    for (name, t, value, _, _, _, weight) in &answer.changes {
        let series = folded.entry(name.clone()).or_default();
        if *weight == 1 {
            prop_assert!(
                series.insert(*t, value.clone()).is_none(),
                "an add over a value"
            );
        } else {
            let removed = series.remove(t);
            prop_assert_eq!(removed.as_ref(), Some(value), "a removal of another value");
        }
    }
    folded.retain(|_, s| !s.is_empty());
    let mut now = published.data.clone();
    now.retain(|_, s| !s.is_empty());
    prop_assert_eq!(folded, now, "the feed from {} to {}", since, epoch);

    // Resuming skips the first epoch's first changes, and stops at the limit.
    let mut resumed: Vec<ChangeRow> = answer
        .changes
        .iter()
        .filter(|c| c.4 != since + 1 || c.5 >= q.skip)
        .cloned()
        .collect();
    resumed.truncate(q.changes.map_or(usize::MAX, |n| n as usize));
    prop_assert_eq!(
        &answer.resumed,
        &resumed,
        "resumed with {:?}",
        (q.skip, q.changes)
    );
    Ok(())
}

/// `describe` against the records and plan of the epoch.
fn described(
    run: &Run,
    published: &Published,
    named: &[String],
    got: &[Description],
) -> Result<(), TestCaseError> {
    let store = run.backend.store();
    let kinds: BTreeMap<String, StreamKind> = store
        .streams()
        .unwrap()
        .into_iter()
        .map(|s| (s.name, s.kind))
        .collect();
    let records = store.maintenance(published.epoch).unwrap();
    let plan = &published.plan;
    let owners: BTreeMap<&str, &escapement::plan::InstanceId> =
        plan.outputs().map(|(s, id, _)| (s, id)).collect();
    prop_assert_eq!(
        got.iter().map(|d| d.stream.clone()).collect::<Vec<_>>(),
        named.to_vec()
    );
    for d in got {
        prop_assert_eq!(d.kind, kinds[&d.stream]);
        prop_assert_eq!(d.instance.as_ref(), owners.get(d.stream.as_str()).copied());
        let record = d.instance.as_ref().and_then(|i| records.get(i));
        prop_assert_eq!(d.behind.is_some(), record.is_some(), "{}", d.stream);
        let (Some(behind), Some(record), Some(id)) = (&d.behind, record, &d.instance) else {
            continue;
        };
        prop_assert_eq!(behind.reflects, record.reflects);
        match &behind.reason {
            Reason::Error(e) => prop_assert_eq!(Some(e), record.error.as_ref()),
            Reason::Held { by } => {
                prop_assert!(record.error.is_none());
                prop_assert!(!by.is_empty(), "{} held by nothing", id);
                for h in by {
                    prop_assert!(
                        records[h].error.is_some(),
                        "{} held by {}, which has no error",
                        id,
                        h
                    );
                    prop_assert!(plan.templates[&h.template].freshness == Freshness::Synchronous);
                }
            }
            Reason::Refreshing => {
                prop_assert!(record.error.is_none());
                prop_assert!(plan.templates[&id.template].freshness == Freshness::Asynchronous);
            }
            Reason::Backfilling => {
                let is_backfilling = matches!(
                    record.error,
                    Some(escapement::RecordError::Backfilling { .. })
                );
                prop_assert!(is_backfilling);
            }
        }
    }
    Ok(())
}

/// Every read begun when an epoch published, finished now, and every
/// snapshot, still sees its epoch.
fn unmoved(run: &mut Run) -> Result<(), TestCaseError> {
    for p in &mut run.published {
        prop_assert_eq!(p.snapshot.epoch(), p.epoch);
        let (mut found, rest) = p.begun.take().unwrap();
        found.extend(rows(rest, run.batch_rows, false)?);
        let expected: Vec<Row> = p
            .data
            .iter()
            .flat_map(|(n, s)| s.iter().map(move |(t, v)| (n.clone(), *t, v.clone(), None)))
            .collect();
        prop_assert_eq!(found, expected, "a read begun at epoch {}", p.epoch);
    }
    Ok(())
}

fn answers_from_the_snapshot(backend: &dyn Fn() -> Backend, cases: u32) {
    runner(cases)
        .run(
            &(histories(), queries()),
            |((plan, steps, batch_rows), queries)| {
                let mut run = run(backend(), &plan, &steps, batch_rows);
                for q in &queries {
                    let answer = ask(&run, q)?;
                    check(&run, q, &answer)?;
                }
                unmoved(&mut run)
            },
        )
        .unwrap();
}

#[test]
fn queries_answer_from_the_snapshot_on_memory() {
    answers_from_the_snapshot(&Backend::memory, 64);
}

#[test]
fn queries_answer_from_the_snapshot_on_duckdb() {
    answers_from_the_snapshot(&Backend::duckdb, 8);
}

#[cfg(feature = "postgres")]
#[test]
fn queries_answer_from_the_snapshot_on_postgres() {
    answers_from_the_snapshot(&Backend::postgres, 4);
}

// ---------------------------------------------------------------------------
// The feed

/// A second store that follows the first through its feed.
struct Follower {
    store: Arc<MemoryStore>,
}

impl Follower {
    /// Pulls every epoch after the follower's up to `leader`'s.
    fn pull(&self, leader: &Snapshot) -> Result<(), TestCaseError> {
        let store = &*self.store;
        let (a, t) = (store.published().unwrap(), leader.epoch());
        if t <= a {
            return Ok(());
        }
        let batches: Vec<RecordBatch> = leader
            .versions(None, Range::ALL, Some(a))
            .map_err(fail)?
            .collect::<Result<_, _>>()
            .map_err(fail)?;
        let versions: Vec<Row> = batches.iter().flat_map(decode).collect();
        // The plan rows: the follower's, with the feed's ended and added.
        let mut history = store.plan_versions(a, None).unwrap();
        let feed = leader.plan_versions(Some(a)).map_err(fail)?;
        fn merge<T: Clone + PartialEq>(
            mine: &mut Vec<escapement::series::Dated<T>>,
            feed: &[escapement::series::Dated<T>],
            a: Epoch,
        ) {
            for d in feed {
                if d.since <= a {
                    let open = mine
                        .iter_mut()
                        .find(|m| m.row == d.row && m.since == d.since && m.until.is_none())
                        .expect("an open row the feed ends");
                    open.until = d.until;
                } else {
                    mine.push(d.clone());
                }
            }
        }
        merge(&mut history.templates, &feed.templates, a);
        merge(&mut history.instances, &feed.instances, a);
        merge(&mut history.bindings, &feed.bindings, a);

        // Every stream the leader has, added in the first epoch pulled.
        let mut ids: BTreeMap<String, StreamId> = store
            .streams()
            .unwrap()
            .into_iter()
            .map(|s| (s.name, s.id))
            .collect();
        let mut next = ids.values().map(|s| s.0 + 1).max().unwrap_or(0);
        let mut added = Vec::new();
        for d in leader.describe(None).map_err(fail)? {
            if !ids.contains_key(&d.stream) {
                ids.insert(d.stream.clone(), StreamId(next));
                added.push(StreamInfo {
                    id: StreamId(next),
                    name: d.stream,
                    kind: d.kind,
                });
                next += 1;
            }
        }
        for k in a + 1..=t {
            let mut ops = Vec::new();
            for (name, time, _, epochs) in &versions {
                if epochs.unwrap().1 == Some(k) {
                    ops.push(Op::Delete {
                        stream: ids[name],
                        interval: Interval::point(*time),
                    });
                }
            }
            for (name, time, value, epochs) in &versions {
                if epochs.unwrap().0 == k {
                    ops.push(Op::Put {
                        stream: ids[name],
                        time: *time,
                        value: value.clone(),
                    });
                }
            }
            let mut changes = Changes::new(k - 1);
            view::apply(store, &mut changes, &ops).unwrap();
            let plan = Plan::from_rows(&history.at(k)).unwrap();
            let streams = if k == a + 1 {
                std::mem::take(&mut added)
            } else {
                Vec::new()
            };
            let mut publication = Publication::new(&streams, &changes);
            if plan != store.plan(k - 1).unwrap() {
                publication = publication.activating(&plan);
            }
            store.publish(k, &publication).map_err(fail)?;
        }
        Ok(())
    }
}

fn feed_integrates(backend: &dyn Fn() -> Backend, cases: u32) {
    let strategy = (
        histories(),
        prop::collection::vec(prop::bool::weighted(0.4), 16),
    );
    runner(cases)
        .run(&strategy, |((plan, steps, batch_rows), pulls)| {
            let follower = Follower {
                store: Arc::new(MemoryStore::new()),
            };
            let mut run = Run::new(backend(), batch_rows);
            run.activate(plan.clone());
            for (k, step) in steps.iter().enumerate() {
                run.step(step);
                if pulls[k % pulls.len()] {
                    follower.pull(&run.engine.snapshot())?;
                }
            }
            follower.pull(&run.engine.snapshot())?;
            // The follower, read through an engine of its own.
            let engine = Engine::open(follower.store.clone(), crate::common::reference(), {
                let mut s = settings(true);
                s.batch_rows = batch_rows;
                s
            })
            .unwrap();
            let t = run.engine.snapshot().epoch();
            prop_assert_eq!(engine.snapshot().epoch(), t);
            let leader = run.engine.snapshot();
            let mine = engine.snapshot();
            prop_assert_eq!(
                mine.plan_versions(None).map_err(fail)?,
                leader.plan_versions(None).map_err(fail)?
            );
            prop_assert_eq!(
                rows(
                    mine.versions(None, Range::ALL, None).map_err(fail)?,
                    batch_rows,
                    true
                )?,
                rows(
                    leader.versions(None, Range::ALL, None).map_err(fail)?,
                    batch_rows,
                    true
                )?
            );
            for p in &run.published {
                let names: Vec<String> = p.data.keys().cloned().collect();
                let refs: Vec<&str> = names.iter().map(String::as_str).collect();
                let read = |s: Snapshot| {
                    s.read(&Read {
                        streams: &refs,
                        range: Range::ALL,
                        limit: None,
                        newest_first: false,
                        values: None,
                    })
                };
                let theirs = engine.snapshot_at(p.epoch).map_err(fail)?;
                prop_assert_eq!(
                    rows(read(theirs).map_err(fail)?, batch_rows, false)?,
                    rows(read(p.snapshot.clone()).map_err(fail)?, batch_rows, false)?,
                    "epoch {}",
                    p.epoch
                );
                prop_assert_eq!(
                    engine.snapshot_at(p.epoch).unwrap().plan().map_err(fail)?,
                    p.plan.clone()
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn the_feed_integrates_to_the_snapshot_on_memory() {
    feed_integrates(&Backend::memory, 48);
}

#[test]
fn the_feed_integrates_to_the_snapshot_on_duckdb() {
    feed_integrates(&Backend::duckdb, 6);
}

#[cfg(feature = "postgres")]
#[test]
fn the_feed_integrates_to_the_snapshot_on_postgres() {
    feed_integrates(&Backend::postgres, 3);
}

// ---------------------------------------------------------------------------
// Backends agree

#[test]
fn backends_agree() {
    let backends: &[fn() -> Backend] = &[
        Backend::memory,
        Backend::duckdb,
        #[cfg(feature = "postgres")]
        Backend::postgres,
    ];
    runner(4)
        .run(
            &(histories(), queries()),
            |((plan, steps, batch_rows), queries)| {
                let runs: Vec<Run> = backends
                    .iter()
                    .map(|b| run(b(), &plan, &steps, batch_rows))
                    .collect();
                for q in &queries {
                    let first = ask(&runs[0], q)?;
                    for other in &runs[1..] {
                        prop_assert_eq!(
                            &ask(other, q)?,
                            &first,
                            "{} and memory: {:?}",
                            other.backend.name,
                            q
                        );
                    }
                }
                let preview = |r: &Run| r.engine.preview(&r.plan).unwrap();
                for other in &runs[1..] {
                    prop_assert_eq!(
                        preview(other),
                        preview(&runs[0]),
                        "{}: preview",
                        other.backend.name
                    );
                }
                Ok(())
            },
        )
        .unwrap();
}

#[test]
fn skewed_streams_take_one_bounded_page_per_batch() {
    use crate::common::faulty::Faulty;
    use crate::common::fixture::{Raising, executors, put, write};

    let store = Faulty::new(Arc::new(MemoryStore::new()));
    let mut settings = settings(true);
    settings.batch_rows = 2;
    let engine = Engine::open(store.clone(), executors(&Raising::default()), settings).unwrap();
    write(
        &engine,
        "seed",
        [0, 1, 2, 3, 4, 10_000].map(|t| put("src", t, 1.0)).into(),
    );
    engine.step().unwrap();

    for (limit, newest_first, first) in
        [(None, false, vec![0, 1]), (Some(4), true, vec![10_000, 4])]
    {
        let mut batches = engine
            .snapshot()
            .read(&Read {
                streams: &["src"],
                range: Range::ALL,
                limit,
                newest_first,
                values: None,
            })
            .unwrap();
        let batch = batches.next().unwrap().unwrap();
        assert_eq!(
            decode(&batch).into_iter().map(|r| r.1).collect::<Vec<_>>(),
            first
        );
        store.fail("edges", 1);
        assert!(batches.next().unwrap().is_err());
        assert!(batches.next().is_none());
    }
}

#[test]
fn duckdb_newest_readings_keep_the_sign_of_zero() {
    use crate::common::fixture::{put, write};

    let backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    write(&engine, "seed", vec![put("a", 1, -0.0), put("b", 1, 0.0)]);
    engine.step().unwrap();
    let pinned = engine.snapshot();
    write(&engine, "correct", vec![put("a", 1, 2.0)]);
    engine.step().unwrap();

    let found = pinned
        .read(&Read {
            streams: &["b", "a"],
            range: Range::ALL,
            limit: Some(1),
            newest_first: true,
            values: None,
        })
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let values = found
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(values.value(0).to_bits(), (-0.0_f64).to_bits());
    assert_eq!(values.value(1).to_bits(), 0.0_f64.to_bits());
}

#[test]
fn empty_value_mode_read_skips_range_and_edges() {
    use crate::common::faulty::Faulty;
    use crate::common::fixture::{Raising, executors, put, text, write};
    use escapement::store::{DuckStore, Options};

    let dir = tempfile::tempdir().unwrap();
    let duck = DuckStore::open(&dir.path().join("empty_mode.duckdb"), &Options::default()).unwrap();
    let store = Faulty::new(Arc::new(duck));
    let mut cfg = settings(true);
    cfg.batch_rows = 4;
    let engine = Engine::open(store.clone(), executors(&Raising::default()), cfg).unwrap();

    let mut rows = Vec::new();
    for t in 0..50 {
        rows.push(text("only_text", t, "hello"));
        rows.push(put("only_num", t, t as f64));
    }
    write(&engine, "seed", rows);
    engine.step().unwrap();
    let snapshot = engine.snapshot();

    // Reading the absent kind must short-circuit at `extent` without ever
    // scanning data via `range`, `stream_range`, or `edges`.
    store.fail("range", 10);
    store.fail("edges", 10);
    let empty_num: Vec<_> = snapshot
        .read(&Read {
            streams: &["only_text"],
            range: Range::ALL,
            limit: None,
            newest_first: false,
            values: Some(Values::Number),
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(empty_num.is_empty());

    let empty_text: Vec<_> = snapshot
        .read(&Read {
            streams: &["only_num"],
            range: Range::ALL,
            limit: None,
            newest_first: true,
            values: Some(Values::Text),
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(empty_text.is_empty());
}

#[test]
#[ignore = "loads the 14.5-million-reading Benicia fixture"]
fn newest_readings_at_benicia_scale() {
    use crate::support::fixture::{Shape, load, show};
    use escapement::series::{Edge, End};
    use escapement::store::DAY;
    use std::hint::black_box;
    use std::time::{Duration, Instant};

    let median = |call: &mut dyn FnMut()| -> Duration {
        for _ in 0..3 {
            call();
        }
        let mut elapsed = Vec::with_capacity(20);
        for _ in 0..20 {
            let start = Instant::now();
            call();
            elapsed.push(start.elapsed());
        }
        elapsed.sort_unstable();
        elapsed[elapsed.len() / 2]
    };

    let backend = Backend::duckdb();
    let store = backend.store();
    let shape = Shape::default();
    println!("fixture loaded in {}", show(load(&*store, &shape).unwrap()));
    let engine = backend.engine(settings(true));
    let snapshot = engine.snapshot();
    let names: Vec<_> = (0..shape.streams).map(|s| shape.name(s)).collect();
    let names: Vec<_> = names.iter().map(String::as_str).collect();

    for (label, range, limit) in [
        (
            "newest reading per stream, one day",
            Range::new(shape.end() - DAY, shape.end()),
            1,
        ),
        ("newest three per stream, unbounded", Range::ALL, 3),
    ] {
        let read = Read {
            streams: &names,
            range,
            limit: Some(limit),
            newest_first: true,
            values: None,
        };
        let interval = range.interval();
        let edges: Vec<_> = (0..shape.streams)
            .map(|s| Edge {
                stream: StreamId(s),
                interval,
                limit: limit as u64,
                end: End::Newest,
            })
            .collect();
        let engine_time = median(&mut || {
            let rows: usize = snapshot
                .read(black_box(&read))
                .unwrap()
                .map(|batch| black_box(batch.unwrap()).num_rows())
                .sum();
            assert_eq!(rows, names.len() * limit);
        });
        let edges_time = median(&mut || {
            let rows = black_box(store.edges(snapshot.epoch(), &edges, None).unwrap()).len();
            assert_eq!(rows, names.len() * limit);
        });
        println!(
            "{label}: engine {}, Store::edges {}",
            show(engine_time),
            show(edges_time)
        );
        if interval != Interval::ALL {
            let requests: Vec<_> = edges.iter().map(|e| (e.stream, e.interval)).collect();
            let range_time = median(&mut || {
                let rows = black_box(store.range(snapshot.epoch(), &requests, None).unwrap()).len();
                assert_eq!(rows, names.len() * 1440);
            });
            println!("Store::range for the same day: {}", show(range_time));
        }
    }
}
