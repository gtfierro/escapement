//! The query interface: reads as of a snapshot, by stream name, in long
//! form (decision 10), and what a reader can learn about each stream.
//!
//! Streams are named by their readers, and a stream exists once a request
//! puts a reading in it or a plan names it as an output. Until then it holds
//! no readings, so the reads of readings ([`Snapshot::read`],
//! [`Snapshot::extent`], [`Snapshot::versions`] and
//! [`Snapshot::changed_since`]) answer a name no stream has as they would a
//! stream with nothing in it. [`Snapshot::describe`] refuses a name
//! absent at the snapshot. [`Snapshot::changed_since`] also considers
//! the earlier endpoint so clients can invalidate a retired name.

use crate::geometry::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{Active, Class, Dag, InstanceId};
pub use crate::series::Values;
use crate::series::batch::Reading;
use crate::series::{
    Edge, End, Epoch, PlanHistory, RecordError, Records, Store, StreamId, StreamKind, Value,
};
use crate::{Error, Lease, Leases, Result, Snapshot};
use arrow_array::builder::{Float64Builder, StringBuilder, UInt64Builder};
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Int32Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, OnceLock};

/// Times from `start`, included, to `end`, excluded. Either may be open.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Range {
    /// The first time, or none for no bound.
    pub start: Option<Time>,
    /// The time after the last, or none for no bound.
    pub end: Option<Time>,
}

impl Range {
    /// Every time.
    pub const ALL: Self = Self {
        start: None,
        end: None,
    };

    /// From `start` to `end`.
    pub fn new(start: impl Into<Option<Time>>, end: impl Into<Option<Time>>) -> Self {
        Self {
            start: start.into(),
            end: end.into(),
        }
    }

    /// As an interval: empty when `end` is not after `start`.
    pub fn interval(&self) -> Interval {
        Interval::new(
            self.start.unwrap_or(UNBOUNDED_START),
            self.end.unwrap_or(UNBOUNDED_END),
        )
    }
}

/// A read of readings.
#[derive(Clone, Copy, Debug)]
pub struct Read<'a> {
    /// The streams, by name. Each is read once, in name order. A name no
    /// stream has reads as a stream with no readings.
    pub streams: &'a [&'a str],
    /// The times.
    pub range: Range,
    /// The most readings of each stream: the first ones, or with
    /// `newest_first` the last ones. It counts only the readings `values`
    /// keeps.
    pub limit: Option<usize>,
    /// Each stream's readings newest first.
    pub newest_first: bool,
    /// Only the numbers or only the text, or with `None` every reading.
    pub values: Option<Values>,
}

/// Record batches, read as they are taken. Each holds at most the engine's
/// `batch_rows` rows; together they hold the rows ordered by stream name
/// and then time. The `stream` column's dictionary is the same in every
/// batch: the names read.
pub struct Batches {
    schema: SchemaRef,
    pages: Pages,
    /// The streams' names, by index in the dictionary.
    names: Arc<StringArray>,
    rows: VecDeque<Row>,
    batch_rows: usize,
    done: bool,
    lease: Option<Arc<Lease>>,
}

type Pages = Box<dyn Iterator<Item = Result<Vec<Row>>> + Send>;

/// One row of a result: the stream's index in the dictionary, the time,
/// the value, and what the result adds to a reading.
struct Row {
    stream: i32,
    time: Time,
    value: Value,
    extra: Extra,
}

/// What a row holds beyond a reading.
#[derive(Clone, Copy)]
enum Extra {
    /// Nothing: a reading.
    None,
    /// A version's `since` and `until`.
    Version(Epoch, Option<Epoch>),
}

impl Batches {
    /// The schema of every batch.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn batch(&mut self, n: usize) -> Result<RecordBatch> {
        let rows: Vec<Row> = self.rows.drain(..n).collect();
        let keys = Int32Array::from_iter_values(rows.iter().map(|r| r.stream));
        let stream = DictionaryArray::<Int32Type>::try_new(keys, self.names.clone())
            .map_err(|e| Error::Fault(format!("building a batch: {e}")))?;
        let time = TimestampNanosecondArray::from_iter_values(rows.iter().map(|r| r.time))
            .with_timezone("UTC");
        let mut number = Float64Builder::with_capacity(n);
        let mut text = StringBuilder::new();
        for r in &rows {
            match &r.value {
                Value::Number(x) => {
                    number.append_value(*x);
                    text.append_null();
                }
                Value::Text(s) => {
                    number.append_null();
                    text.append_value(s);
                }
            }
        }
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(stream),
            Arc::new(time),
            Arc::new(number.finish()),
            Arc::new(text.finish()),
        ];
        match rows.first().map(|r| r.extra) {
            None | Some(Extra::None) => {}
            Some(Extra::Version(..)) => {
                let mut since = UInt64Builder::with_capacity(n);
                let mut until = UInt64Builder::with_capacity(n);
                for r in &rows {
                    let Extra::Version(s, u) = r.extra else {
                        unreachable!("a batch of versions")
                    };
                    since.append_value(s);
                    until.append_option(u);
                }
                columns.push(Arc::new(since.finish()));
                columns.push(Arc::new(until.finish()));
            }
        }
        RecordBatch::try_new(self.schema.clone(), columns)
            .map_err(|e| Error::Fault(format!("building a batch: {e}")))
    }
}

impl Iterator for Batches {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.done && self.rows.len() < self.batch_rows {
            match self.pages.next() {
                Some(Ok(rows)) => self.rows.extend(rows),
                Some(Err(e)) => {
                    self.done = true;
                    self.lease.take();
                    self.rows.clear();
                    return Some(Err(e));
                }
                None => {
                    self.done = true;
                    self.lease.take();
                }
            }
        }
        if self.rows.is_empty() {
            return None;
        }
        let n = self.rows.len().min(self.batch_rows);
        Some(self.batch(n))
    }
}

/// The schema of a read's batches.
pub fn readings_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| Arc::new(Schema::new(reading_fields().to_vec())))
        .clone()
}

/// The schema of [`Snapshot::versions`]'s batches: a read's, and the
/// epochs each version began and ended.
pub fn versions_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            let mut fields = reading_fields().to_vec();
            fields.push(Field::new("since", DataType::UInt64, false));
            fields.push(Field::new("until", DataType::UInt64, true));
            Arc::new(Schema::new(fields))
        })
        .clone()
}

fn reading_fields() -> [Field; 4] {
    [
        Field::new(
            "stream",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("number", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ]
}

/// How much of a stream lies in a range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extent {
    /// The stream.
    pub stream: String,
    /// Its readings in the range. At least one.
    pub count: u64,
    /// The time of the first.
    pub first: Time,
    /// The time of the last.
    pub last: Time,
}

/// What a stream is, and for a derived one, how current.
#[derive(Clone, Debug, PartialEq)]
pub struct Description {
    /// The stream.
    pub stream: String,
    /// The stream's ID at the snapshot: what names this lifetime of the
    /// name, and what [`crate::Engine::retire`] checks.
    pub id: StreamId,
    /// Source or derived.
    pub kind: StreamKind,
    /// The instance that outputs a derived stream, if one does at the
    /// snapshot.
    pub instance: Option<InstanceId>,
    /// Why its instance is behind, if it is. `None` for a source stream, or
    /// one that reflects the snapshot.
    pub behind: Option<Behind>,
}

/// How far a derived stream's instance is behind, and why.
#[derive(Clone, Debug, PartialEq)]
pub struct Behind {
    /// The first anchor not built: windows anchored before it are current.
    /// `UNBOUNDED_START` when nothing is.
    pub frontier: Time,
    /// The epoch the output from the frontier on reflects, or a later one.
    pub reflects: Epoch,
    /// Why.
    pub reason: Reason,
}

/// Why an instance is behind: the first that applies, as the design's
/// maintenance record says.
#[derive(Clone, Debug, PartialEq)]
pub enum Reason {
    /// Its function failed.
    Error(RecordError),
    /// It reads an instance that is behind. `by` holds the failed,
    /// building or activating instances upstream that hold it.
    Held {
        /// The failed, building or activating instances, in (template,
        /// key) order.
        by: Vec<InstanceId>,
    },
    /// Its own windows are being built, and no input holds it.
    Backfilling,
    /// Its template is paused (`docs/freshness.md`, "Pausing"): nothing of
    /// it is evaluated until it is resumed, whatever its inputs do. A
    /// reader of it is [`Reason::Held`], with it among `by`.
    Paused {
        /// The epoch that paused the template.
        since: Epoch,
    },
    /// A plan activated after the cursor `G` adds it, redefines it or
    /// rebinds it, and the evaluator has not reached that activation: its
    /// output is still the one the plan at `G` made, or none. The next
    /// live pass gives it a frontier, or applies small rebinds at once.
    /// `frontier` is `UNBOUNDED_START` and `reflects` is its record's, or
    /// the cursor.
    Activating,
}

/// The plan's rows as the snapshot sees them, with their epochs.
pub type PlanRows = PlanHistory;

impl Snapshot {
    /// The readings of each stream in the range, as of the snapshot, in
    /// batches read as they are taken. A name no stream has contributes no
    /// rows; the batches have [`readings_schema`] whatever they hold.
    ///
    /// With `values`, the filter is applied as the store is read, before
    /// the limit, so a limited read returns as many readings of that kind
    /// as the stream has, up to the limit, however many of the other kind
    /// lie between them.
    pub fn read(&self, read: &Read) -> Result<Batches> {
        let lease = Arc::clone(&self.lease);
        self.readable()?;
        let streams = self.known(read.streams)?;
        let interval = read.range.interval();
        let pages = match read.limit {
            Some(limit) => {
                self.edges_pages(&streams, interval, limit, read.newest_first, read.values)
            }
            None => self.range_pages(&streams, interval, read.newest_first, read.values)?,
        };
        Ok(self.batches(readings_schema(), &streams, pages, lease))
    }

    /// How much of each stream lies in the range, for the streams with a
    /// reading there, in name order. Every stream with none named. Names
    /// no stream has are left out, not refused: they have no readings.
    pub fn extent(&self, streams: Option<&[&str]>, range: Range) -> Result<Vec<Extent>> {
        let streams = self.known_or_all(streams)?;
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        let found = self
            .store
            .extent(self.epoch, Some(&ids), range.interval(), None)?;
        let names: BTreeMap<StreamId, &str> =
            streams.iter().map(|(n, id)| (*id, n.as_str())).collect();
        let mut out: Vec<Extent> = found
            .into_iter()
            .map(|e| Extent {
                stream: names[&e.stream].to_owned(),
                count: e.count,
                first: e.first,
                last: e.last,
            })
            .collect();
        out.sort_by(|a, b| a.stream.cmp(&b.stream));
        Ok(out)
    }

    /// What each stream is, in name order: every stream with none named.
    /// A name no stream has is refused with [`Error::NotFound`]: it has no
    /// kind to report. On DuckDB an ended output leaves the catalog at
    /// activation. Earlier snapshots still describe its old lifetime.
    pub fn describe(&self, streams: Option<&[&str]>) -> Result<Vec<Description>> {
        let known = self.store.streams()?.at(self.epoch);
        // Shared with the store, not copied: a copy of Eichler's plan cost
        // 90 ms in every call.
        let plan = self.store.active(self.epoch)?;
        let named: Vec<(String, StreamId, StreamKind)> = match streams {
            Some(names) => {
                let unique: BTreeSet<&str> = names.iter().copied().collect();
                let found: Vec<(&str, Option<(StreamId, StreamKind)>)> =
                    unique.into_iter().map(|n| (n, known.get(n))).collect();
                let missing: Vec<&str> = found
                    .iter()
                    .filter(|(_, f)| f.is_none())
                    .map(|(n, _)| *n)
                    .collect();
                if !missing.is_empty() {
                    return Err(Error::NotFound(format!("no stream named {missing:?}")));
                }
                found
                    .into_iter()
                    .filter_map(|(n, f)| f.map(|(id, kind)| (n.to_owned(), id, kind)))
                    .collect()
            }
            None => {
                let mut all: Vec<(String, StreamId, StreamKind)> = known
                    .list()
                    .into_iter()
                    .map(|s| (s.name, s.id, s.kind))
                    .collect();
                all.sort_by(|a, b| a.0.cmp(&b.0));
                all
            }
        };
        let records = self.store.maintenance(self.epoch)?;
        let dag = plan.dag().map_err(|e| Error::Fault(format!("plan: {e}")))?;
        let cursor = self.evaluated()?;
        let activating = self.activating(cursor, &plan)?;
        let behind_of = Behinds {
            dag,
            records: &records,
            reached: reached(&plan, &activating),
            activating: &activating,
            cursor,
            paused: self.store.pauses(self.epoch)?,
        };
        Ok(named
            .into_iter()
            .map(|(name, id, kind)| {
                let instance = dag.owner(&name).map(|(id, _)| id.clone());
                let behind = instance.as_ref().and_then(|i| behind_of.behind(i));
                Description {
                    stream: name,
                    id,
                    kind,
                    instance,
                    behind,
                }
            })
            .collect())
    }

    /// Unfinished instances at this snapshot, once per instance regardless
    /// of output count. Reasons and frontiers agree with [Self::describe].
    /// After evaluation reaches a target epoch, records reflecting an older
    /// epoch may still need work through that target (docs/freshness.md,
    /// "Maintenance records"). Check plan identity separately.
    pub fn behind(&self) -> Result<BTreeMap<InstanceId, Behind>> {
        let plan = self.store.active(self.epoch)?;
        let records = self.store.maintenance(self.epoch)?;
        self.behind_of(&plan, &records, None)
    }

    /// Why each of `ids` (all when absent) is behind, as `describe` gives it
    /// for their outputs, under `plan` and `records`, the plan and records
    /// at the snapshot. Instances that are current, or not in the plan,
    /// are left out.
    pub(crate) fn behind_of(
        &self,
        plan: &Active,
        records: &Records,
        ids: Option<Vec<&InstanceId>>,
    ) -> Result<BTreeMap<InstanceId, Behind>> {
        let cursor = self.evaluated()?;
        let activating = self.activating(cursor, plan)?;
        // An idle observation is common even on wide plans. No record
        // and no unreached activation means no holds either, so avoid
        // rebuilding the output index and visiting every instance.
        if records.is_empty() && activating.is_empty() {
            return Ok(BTreeMap::new());
        }
        let dag = plan.dag().map_err(|e| Error::Fault(format!("plan: {e}")))?;
        // Without an unreached activation only recorded instances can
        // be behind. A sparse repair should cost no walk of current scopes.
        let ids = ids.unwrap_or_else(|| {
            if activating.is_empty() {
                records.keys().collect()
            } else {
                plan.instances.keys().collect()
            }
        });
        let behind_of = Behinds {
            dag,
            records,
            reached: reached(plan, &activating),
            activating: &activating,
            cursor,
            paused: self.store.pauses(self.epoch)?,
        };
        Ok(ids
            .into_iter()
            .filter(|id| plan.instances.contains_key(*id))
            .filter_map(|id| Some((id.clone(), behind_of.behind(id)?)))
            .collect())
    }

    /// The instances of `plan`, the plan at the snapshot, that a plan
    /// activated after the cursor `cursor` adds, redefines or rebinds: the
    /// evaluator has not reached that activation (`docs/execution.md`,
    /// "Two kinds of epoch"). Empty unless an epoch in
    /// `(cursor, snapshot]` activated a plan, which costs one read of the
    /// epoch rows; only then is the plan at the cursor loaded and compared.
    /// A plan activated and then put back before the evaluator reached
    /// either compares equal, and activates nothing.
    fn activating(&self, cursor: Epoch, plan: &Active) -> Result<BTreeSet<InstanceId>> {
        if cursor >= self.epoch {
            return Ok(BTreeSet::new());
        }
        let span = usize::try_from(self.epoch - cursor).unwrap_or(usize::MAX);
        let activated = (self.store.epoch_headers(cursor, span)?)
            .iter()
            .any(|r| r.epoch <= self.epoch && r.activated);
        if !activated {
            return Ok(BTreeSet::new());
        }
        let then = self.store.active(cursor)?;
        let comparison = crate::repair::compare_at(&*self.store, cursor, &then, self.epoch, plan)?;
        Ok(comparison
            .instances
            .into_iter()
            .filter(|(id, class)| {
                matches!(class, Class::New | Class::Redefined | Class::Rebound)
                    && plan.instances.contains_key(id)
            })
            .map(|(id, _)| id)
            .collect())
    }

    /// For each stream that changed after epoch `epoch`, a set of times
    /// that holds every reading that differs at the snapshot: exact for a
    /// few changes, and otherwise intervals covering them. A name that
    /// ended or changed identity invalidates the entire timeline. With
    /// no names, include streams that existed at either endpoint.
    pub fn changed_since(
        &self,
        epoch: Epoch,
        streams: Option<&[&str]>,
    ) -> Result<BTreeMap<String, IntervalSet>> {
        let _lease = Leases::acquire(&self.leases, &*self.store, Some(epoch))?;
        let published = self.store.published()?;
        let retention = self.store.retention()?;
        crate::series::check_read(self.epoch, published, retention)?;
        if epoch > self.epoch {
            return Err(Error::Refused(format!(
                "changes since epoch {epoch}, which is after the snapshot's {}",
                self.epoch
            )));
        }
        crate::series::check_read(epoch, published, retention)?;
        let current = self.known_or_all(streams)?;
        let ids: Vec<StreamId> = current.iter().map(|(_, id)| *id).collect();
        let sets = self.store.changed(&ids, epoch, self.epoch)?;
        let mut changes: BTreeMap<_, _> = current
            .into_iter()
            .zip(sets)
            .filter(|(_, set)| !set.is_empty())
            .map(|((name, _), set)| (name, set))
            .collect();
        // Ending a lifetime writes no per-key changes. A client caching
        // the old ID must invalidate the name even across an empty gap.
        if self.store.retires_outputs() && epoch < self.epoch {
            let catalog = self.store.streams()?;
            let before = catalog.at(epoch);
            let after = catalog.at(self.epoch);
            let mut check = |name: &str| {
                if let Some(old) = before.id(name)
                    && after.id(name) != Some(old)
                {
                    changes.insert(name.to_owned(), Interval::ALL.into());
                }
            };
            match streams {
                Some(names) => names.iter().for_each(|name| check(name)),
                None => before.list().iter().for_each(|s| check(&s.name)),
            }
        }
        Ok(changes)
    }

    /// Every version of each stream in the range the snapshot can see, a
    /// version that ends after it with no `until`; with `after`, only those
    /// that began or ended after that epoch. Ordered by stream name, time
    /// and `since`. Every stream with none named; a name no stream has has
    /// no versions.
    pub fn versions(
        &self,
        streams: Option<&[&str]>,
        range: Range,
        after: Option<Epoch>,
    ) -> Result<Batches> {
        let lease = Leases::acquire(&self.leases, &*self.store, after)?;
        crate::series::check_versions(
            self.epoch,
            after,
            self.store.published()?,
            self.store.retention()?,
        )?;
        let streams = self.known_or_all(streams)?;
        let (store, epoch, interval) = (self.store.clone(), self.epoch, range.interval());
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        // One stream at a time, so that a long history is never held whole.
        let pages = ids.into_iter().enumerate().map(move |(k, id)| {
            let found = store.versions(epoch, Some(&[id]), interval, after)?;
            Ok(found
                .into_iter()
                .map(|v| Row {
                    stream: k as i32,
                    time: v.time,
                    value: v.value,
                    extra: Extra::Version(v.since, v.until),
                })
                .collect())
        });
        Ok(self.batches(versions_schema(), &streams, Box::new(pages), lease))
    }

    /// The plan's rows the snapshot can see, with their epochs; with
    /// `after`, only those that began or ended after that epoch.
    pub fn plan_versions(&self, after: Option<Epoch>) -> Result<PlanRows> {
        Ok(self.store.plan_versions(self.epoch, after)?)
    }

    /// Read one template's retained plan rows through an earlier inclusive
    /// endpoint. Reading retention can advance past both ends of the page.
    pub fn template_versions(
        &self,
        template: &str,
        after: Option<Epoch>,
        through: Epoch,
    ) -> Result<PlanRows> {
        if through > self.epoch {
            return Err(Error::Refused(
                "plan history ends after the snapshot".into(),
            ));
        }
        Ok(self.store.template_versions(template, through, after)?)
    }

    /// Refuses a snapshot before the retention point.
    fn readable(&self) -> Result<()> {
        let store = &*self.store;
        crate::series::check_read(self.epoch, store.published()?, store.retention()?)?;
        Ok(())
    }

    /// The named streams readable at the snapshot, each once, in name
    /// order, with their ids. A name no stream has, or a derived stream the
    /// snapshot's plan does not output, is left out ([`readable`]).
    fn known(&self, names: &[&str]) -> Result<Vec<(String, StreamId)>> {
        let names: BTreeSet<&str> = names.iter().copied().collect();
        let names: Vec<&str> = names.into_iter().collect();
        let known = self.store.streams()?.at(self.epoch);
        let found: Vec<Option<(StreamId, StreamKind)>> =
            names.iter().map(|n| known.get(n)).collect();
        // The plan is read only for a derived stream; the store keeps the
        // current one.
        let plan = match found
            .iter()
            .any(|f| matches!(f, Some((_, StreamKind::Derived))))
        {
            true => Some(self.store.active(self.epoch)?),
            false => None,
        };
        Ok(names
            .into_iter()
            .zip(found)
            .filter_map(|(n, found)| {
                let (id, kind) = found?;
                let readable = match &plan {
                    Some(plan) => readable(plan, n, kind),
                    None => kind == StreamKind::Source,
                };
                readable.then(|| (n.to_owned(), id))
            })
            .collect())
    }

    /// [`Snapshot::known`], or every stream for `None`.
    fn known_or_all(&self, names: Option<&[&str]>) -> Result<Vec<(String, StreamId)>> {
        match names {
            Some(names) => self.known(names),
            None => self.all(),
        }
    }

    /// Every stream readable at the snapshot, in name order, with its id.
    fn all(&self) -> Result<Vec<(String, StreamId)>> {
        let plan = self.store.active(self.epoch)?;
        let mut all: Vec<(String, StreamId)> = self
            .store
            .streams()?
            .at(self.epoch)
            .list()
            .into_iter()
            .filter(|s| readable(&plan, &s.name, s.kind))
            .map(|s| (s.name, s.id))
            .collect();
        all.sort();
        Ok(all)
    }

    fn batches(
        &self,
        schema: SchemaRef,
        streams: &[(String, StreamId)],
        pages: Pages,
        lease: Arc<Lease>,
    ) -> Batches {
        Batches {
            schema,
            pages,
            names: Arc::new(streams.iter().map(|(n, _)| Some(n.as_str())).collect()),
            rows: VecDeque::new(),
            batch_rows: self.batch_rows.max(1),
            done: false,
            lease: Some(lease),
        }
    }

    /// With a limit: each stream's first or last readings, as many streams
    /// to a call as fit in a batch. `values` is pushed into storage, so a
    /// grouped call already returns every matching reading up to `limit`.
    fn edges_pages(
        &self,
        streams: &[(String, StreamId)],
        interval: Interval,
        limit: usize,
        newest_first: bool,
        values: Option<Values>,
    ) -> Pages {
        let (store, epoch) = (self.store.clone(), self.epoch);
        let page_size = self.batch_rows.max(1);
        if limit == 0 || interval.is_empty() {
            return Box::new(std::iter::empty());
        }
        let end = if newest_first {
            End::Newest
        } else {
            End::Oldest
        };
        let edge = move |stream| Edge {
            stream,
            interval,
            end,
            limit: limit as u64,
        };
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        if limit > page_size {
            return Box::new(
                ids.into_iter()
                    .enumerate()
                    .flat_map(move |(index, stream)| {
                        EdgePages::new(
                            store.clone(),
                            epoch,
                            index,
                            edge(stream),
                            page_size as u64,
                            values,
                        )
                    }),
            );
        }
        let per_call = page_size / limit;
        let groups: Vec<Vec<(usize, StreamId)>> = ids
            .into_iter()
            .enumerate()
            .collect::<Vec<_>>()
            .chunks(per_call)
            .map(<[_]>::to_vec)
            .collect();
        Box::new(groups.into_iter().map(move |group| {
            let requests: Vec<Edge> = group.iter().map(|(_, stream)| edge(*stream)).collect();
            let mut found: Vec<Vec<Reading>> = vec![Vec::new(); group.len()];
            for r in store.edges(epoch, &requests, values)? {
                found[r.request as usize].push(r.reading);
            }
            let mut rows = Vec::new();
            for (&(index, _), readings) in group.iter().zip(found) {
                rows.extend(readings.into_iter().map(|r| Row {
                    stream: index as i32,
                    time: r.time,
                    value: r.value,
                    extra: Extra::None,
                }));
            }
            Ok(rows)
        }))
    }

    /// With no limit: every reading matching `values`.
    ///
    /// First queries exact per-stream extents (with `values` pushed to SQL),
    /// so streams with no readings of the requested kind are skipped before
    /// any data scan. Small reads that fit in one batch use a single
    /// [`Store::range`] call. Larger reads are grouped to bound sort memory
    /// and use [`Store::stream_range`] when the backend supports single-scan
    /// streaming, falling back to paged [`Store::range`] / [`EdgePages`]
    /// calls otherwise.
    fn range_pages(
        &self,
        streams: &[(String, StreamId)],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
    ) -> Result<Pages> {
        let (store, epoch) = (self.store.clone(), self.epoch);
        let batch_rows = self.batch_rows.max(1) as u64;
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        let found = if ids.is_empty() || interval.is_empty() {
            Vec::new()
        } else {
            store.extent(epoch, Some(&ids), interval, values)?
        };
        let extents: BTreeMap<StreamId, (u64, Interval)> = found
            .into_iter()
            .map(|e| {
                let hull = Interval::new(e.first, e.last.saturating_add(1));
                (e.stream, (e.count, hull))
            })
            .collect();
        let present: Vec<(usize, StreamId, u64, Interval)> = ids
            .iter()
            .enumerate()
            .filter_map(|(k, id)| {
                let &(count, hull) = extents.get(id)?;
                Some((k, *id, count, hull))
            })
            .collect();
        if present.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        let total = present
            .iter()
            .fold(0u64, |acc, &(_, _, count, _)| acc.saturating_add(count));
        if total <= batch_rows {
            let call: Vec<(usize, StreamId, Interval)> =
                present.into_iter().map(|(k, s, _, h)| (k, s, h)).collect();
            return Ok(range_call(store, epoch, call, newest_first, values));
        }

        // Bound each streaming scan to ~64 batches (4M rows at default
        // batch_rows) so multi-stream reads avoid giant sorts while a single
        // huge stream still completes in one scan.
        let group_limit = batch_rows.saturating_mul(64);
        let mut groups: Vec<Vec<(usize, StreamId, u64, Interval)>> = Vec::new();
        let mut current: Vec<(usize, StreamId, u64, Interval)> = Vec::new();
        let mut held = 0u64;
        for item in present {
            let count = item.2;
            if held > 0 && held.saturating_add(count) > group_limit {
                groups.push(std::mem::take(&mut current));
                held = 0;
            }
            current.push(item);
            held = held.saturating_add(count);
        }
        if !current.is_empty() {
            groups.push(current);
        }

        Ok(Box::new(groups.into_iter().flat_map(
            move |group| -> Pages {
                let stream_ids: Vec<StreamId> = group.iter().map(|&(_, s, _, _)| s).collect();
                // Every stream's hull lies inside the query `interval`, so their
                // combined hull selects the exact readings of every stream in the
                // group within `interval`.
                let hull = group
                    .iter()
                    .map(|&(_, _, _, h)| h)
                    .reduce(|a, b| a.hull(&b))
                    .expect("non-empty group");
                // Batches owns the epoch lease until all pages have been
                // consumed, including while a slow consumer is suspended.
                match store.leased_stream_range(
                    epoch,
                    &stream_ids,
                    hull,
                    newest_first,
                    values,
                    batch_rows as usize,
                ) {
                    Ok(Some(pages)) => {
                        let index: BTreeMap<StreamId, i32> =
                            group.iter().map(|&(k, s, _, _)| (s, k as i32)).collect();
                        Box::new(pages.map(move |page| {
                            let readings = page?;
                            Ok(readings
                                .into_iter()
                                .map(|r| Row {
                                    stream: index[&r.stream],
                                    time: r.time,
                                    value: r.value,
                                    extra: Extra::None,
                                })
                                .collect())
                        }))
                    }
                    Ok(None) => paged_range_group(
                        store.clone(),
                        epoch,
                        group,
                        batch_rows,
                        newest_first,
                        values,
                    ),
                    Err(e) => Box::new(std::iter::once(Err(e.into()))),
                }
            },
        )))
    }
}

/// Reads `call` with one [`Store::range`] query and emits rows in `call`'s
/// stream order, reversing each stream when `newest_first`.
fn range_call(
    store: Arc<dyn Store>,
    epoch: Epoch,
    call: Vec<(usize, StreamId, Interval)>,
    newest_first: bool,
    values: Option<Values>,
) -> Pages {
    Box::new(std::iter::once_with(move || {
        let requests: Vec<(StreamId, Interval)> = call.iter().map(|(_, s, i)| (*s, *i)).collect();
        let found = store.range(epoch, &requests, values)?;
        let mut by_stream: BTreeMap<StreamId, Vec<Row>> = BTreeMap::new();
        let index: BTreeMap<StreamId, usize> = call.iter().map(|(k, s, _)| (*s, *k)).collect();
        for r in found {
            by_stream.entry(r.stream).or_default().push(Row {
                stream: index[&r.stream] as i32,
                time: r.time,
                value: r.value,
                extra: Extra::None,
            });
        }
        let mut rows = Vec::new();
        for (_, s, _) in &call {
            if let Some(mut found) = by_stream.remove(s) {
                if newest_first {
                    found.reverse();
                }
                rows.extend(found);
            }
        }
        Ok(rows)
    }))
}

/// Fallback planner when a backend does not implement [`Store::stream_range`]:
/// packs small streams into [`Store::range`] calls up to `batch_rows` and
/// pages larger streams with [`EdgePages`].
fn paged_range_group(
    store: Arc<dyn Store>,
    epoch: Epoch,
    group: Vec<(usize, StreamId, u64, Interval)>,
    batch_rows: u64,
    newest_first: bool,
    values: Option<Values>,
) -> Pages {
    enum Page {
        Range(Vec<(usize, StreamId, Interval)>),
        Stream(usize, Edge),
    }
    let mut calls = Vec::new();
    let mut call: Vec<(usize, StreamId, Interval)> = Vec::new();
    let mut held = 0u64;
    for (k, id, count, hull) in group {
        if held > 0 && held + count > batch_rows {
            calls.push(Page::Range(std::mem::take(&mut call)));
            held = 0;
        }
        if count <= batch_rows {
            call.push((k, id, hull));
            held += count;
            continue;
        }
        calls.push(Page::Stream(
            k,
            Edge {
                stream: id,
                interval: hull,
                end: if newest_first {
                    End::Newest
                } else {
                    End::Oldest
                },
                limit: count,
            },
        ));
    }
    if !call.is_empty() {
        calls.push(Page::Range(call));
    }
    Box::new(calls.into_iter().flat_map(move |page| -> Pages {
        match page {
            Page::Range(call) => range_call(store.clone(), epoch, call, newest_first, values),
            Page::Stream(index, edge) => Box::new(EdgePages::new(
                store.clone(),
                epoch,
                index,
                edge,
                batch_rows,
                values,
            )),
        }
    }))
}

/// One stream's first or last readings matching `values`, read a page at a
/// time by the time of the last reading each call returned. `edge.limit`
/// counts the readings still to read, and `edge.interval` the times not yet
/// read.
struct EdgePages {
    store: Arc<dyn Store>,
    epoch: Epoch,
    index: i32,
    edge: Edge,
    page: u64,
    values: Option<Values>,
}

impl EdgePages {
    fn new(
        store: Arc<dyn Store>,
        epoch: Epoch,
        index: usize,
        edge: Edge,
        page: u64,
        values: Option<Values>,
    ) -> Self {
        Self {
            store,
            epoch,
            index: index as i32,
            edge,
            page,
            values,
        }
    }

    /// Takes the readings a call asking for `asked` returned, in the order
    /// read: moves the interval past the last of them and decrements the
    /// remaining limit. A call that returned fewer than it asked for has read
    /// every matching reading left, which ends the stream.
    fn keep(&mut self, readings: Vec<Reading>, asked: u64) -> Vec<Row> {
        let read = readings.len() as u64;
        if let Some(last) = readings.last() {
            match self.edge.end {
                End::Newest => self.edge.interval.end = last.time,
                End::Oldest => self.edge.interval.start = last.time + 1,
            }
        }
        let kept: Vec<Row> = readings
            .into_iter()
            .take(self.edge.limit as usize)
            .map(|r| Row {
                stream: self.index,
                time: r.time,
                value: r.value,
                extra: Extra::None,
            })
            .collect();
        self.edge.limit = if read < asked {
            0
        } else {
            self.edge.limit - kept.len() as u64
        };
        kept
    }
}

impl Iterator for EdgePages {
    type Item = Result<Vec<Row>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.edge.limit == 0 || self.edge.interval.is_empty() {
            return None;
        }
        let ask = self.edge.limit.min(self.page);
        let page = Edge {
            limit: ask,
            ..self.edge
        };
        let found = self.store.edges(self.epoch, &[page], self.values);
        match found {
            Ok(rows) => Some(Ok(
                self.keep(rows.into_iter().map(|r| r.reading).collect(), ask)
            )),
            Err(e) => {
                self.edge.limit = 0;
                Some(Err(e.into()))
            }
        }
    }
}

/// What `describe` works out each instance's [`Behind`] from: the plan and
/// the records at the snapshot, the instances an activation the evaluator
/// has not reached changes, and the cursor `G`.
struct Behinds<'a> {
    dag: &'a Dag,
    records: &'a Records,
    activating: &'a BTreeSet<InstanceId>,
    /// The instances that read an activating one, at any depth.
    reached: BTreeSet<InstanceId>,
    cursor: Epoch,
    /// The templates paused at the snapshot.
    paused: BTreeMap<String, Epoch>,
}

/// The instances of `plan` that read one of `activating`, directly or
/// through others, and are not activating themselves. Walked from the
/// activating instances' outputs through the plan's stream index, so it
/// costs nothing when no activation is pending.
fn reached(plan: &Active, activating: &BTreeSet<InstanceId>) -> BTreeSet<InstanceId> {
    let mut reached = BTreeSet::new();
    let mut stack: Vec<&InstanceId> = activating.iter().collect();
    while let Some(id) = stack.pop() {
        let Some(instance) = plan.instances.get(id) else {
            continue;
        };
        for stream in instance.outputs.values() {
            for b in plan.bound(stream) {
                if !activating.contains(&b.instance) && reached.insert(b.instance.clone()) {
                    stack.push(&b.instance);
                }
            }
        }
    }
    reached
}

impl Behinds<'_> {
    /// Whether `id` holds its readers: it has a record, an activation the
    /// evaluator has not reached changes it, or it reads one that does.
    fn is_behind(&self, id: &InstanceId) -> bool {
        self.records.contains_key(id) || self.activating.contains(id) || self.reached.contains(id)
    }

    /// Why `id` is behind at the snapshot, if it is. In the design's order
    /// (section 1), with `activating` first: until the evaluator reaches
    /// the activation, the record, if any, describes the instance as the
    /// plan before it had it.
    fn behind(&self, id: &InstanceId) -> Option<Behind> {
        let record = self.records.get(id);
        if self.activating.contains(id) {
            return Some(Behind {
                frontier: UNBOUNDED_START,
                reflects: record.map_or(self.cursor, |r| r.reflects),
                reason: Reason::Activating,
            });
        }
        let upstream = self.upstream(id);
        if record.is_none() && upstream.is_empty() {
            return None;
        }
        let paused = self.paused.get(&id.template);
        let reason = match (record.and_then(|r| r.error.clone()), paused) {
            (Some(error), _) => Reason::Error(error),
            (None, Some(since)) => Reason::Paused { since: *since },
            (None, None) if upstream.is_empty() => Reason::Backfilling,
            (None, None) => Reason::Held {
                by: self.holders(upstream),
            },
        };
        Some(match record {
            Some(r) => Behind {
                frontier: r.frontier,
                reflects: r.reflects,
                reason,
            },
            // A reader of an activating instance has no record until the
            // evaluator reaches the activation and holds it at its cap.
            // Its output reflects the cursor, under its input's old
            // output.
            None => Behind {
                frontier: UNBOUNDED_START,
                reflects: self.cursor,
                reason,
            },
        })
    }

    /// The instances `id` reads that hold it. For an instance with a
    /// record, every input that is behind on its own account. One with no
    /// record is current at the cursor, whatever its inputs' records say
    /// (a binding may end before an input's frontier); only an activating
    /// input holds it, since the evaluator has yet to work out its cap.
    fn upstream(&self, id: &InstanceId) -> Vec<InstanceId> {
        let recorded = self.records.contains_key(id);
        // The validated DAG already deduplicates and sorts sources.
        self.dag
            .sources(id)
            .iter()
            .filter(|s| match recorded {
                true => self.is_behind(s),
                false => self.activating.contains(*s) || self.reached.contains(*s),
            })
            .cloned()
            .collect()
    }

    /// The failed, building or activating instances upstream that hold an
    /// instance whose inputs that are behind are `upstream`, through
    /// instances that are only held.
    fn holders(&self, upstream: Vec<InstanceId>) -> Vec<InstanceId> {
        let mut found = BTreeSet::new();
        let mut seen = BTreeSet::new();
        let mut stack = upstream;
        while let Some(next) = stack.pop() {
            if !seen.insert(next.clone()) {
                continue;
            }
            // Failed, activating, or behind with no input that is: its own
            // work holds the readers. Otherwise it is only held, and what
            // holds it holds them.
            let above = self.upstream(&next);
            let failed = (self.records.get(&next)).is_some_and(|r| r.error.is_some());
            if failed || self.activating.contains(&next) || above.is_empty() {
                found.insert(next);
            } else {
                stack.extend(above);
            }
        }
        found.into_iter().collect()
    }
}

/// Whether a stream of `kind` named `name` can be read at an epoch whose
/// plan is `plan`: a source stream always, and a derived stream only while
/// the plan has an instance that outputs it (`docs/model.md`,
/// "The graph"). Resolve the lifetime first so a later
/// plan reusing the name cannot expose readings from its former owner.
fn readable(plan: &crate::plan::Active, name: &str, kind: StreamKind) -> bool {
    match kind {
        StreamKind::Source => true,
        StreamKind::Derived => plan.dag().is_ok_and(|d| d.owner(name).is_some()),
    }
}
