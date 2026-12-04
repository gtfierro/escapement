//! The query interface: reads as of a snapshot, by stream name, in long
//! form (decision 10), and what a reader can learn about each stream.
//!
//! Streams are named by their readers, and a stream exists once a request
//! puts a reading in it or a plan names it as an output. Until then it holds
//! no readings, so the reads of readings ([`Snapshot::read`],
//! [`Snapshot::extent`], [`Snapshot::versions`] and
//! [`Snapshot::changed_since`]) answer a name no stream has as they would a
//! stream with nothing in it. Only [`Snapshot::describe`], which reports
//! what a stream is, refuses one.

use crate::geometry::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{Freshness, InstanceId, Plan};
pub use crate::series::Values;
use crate::series::batch::Reading;
use crate::series::{
    Edge, End, Epoch, FeedKey, PlanHistory, RecordError, Records, Store, StreamId, StreamKind,
    Value,
};
use crate::{Error, Lease, Leases, Result, Snapshot};
use arrow_array::builder::{Float64Builder, Int8Builder, StringBuilder, UInt64Builder};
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
/// and then time, or for [`Snapshot::changes`] in feed order. The `stream`
/// column's dictionary is the same in every batch: the names read.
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
    /// A change in the feed.
    Change {
        since: Epoch,
        epoch: Epoch,
        ordinal: u64,
        weight: i8,
    },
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
            Some(Extra::Change { .. }) => {
                let mut since = UInt64Builder::with_capacity(n);
                let mut epoch = UInt64Builder::with_capacity(n);
                let mut ordinal = UInt64Builder::with_capacity(n);
                let mut weight = Int8Builder::with_capacity(n);
                for r in &rows {
                    let Extra::Change {
                        since: s,
                        epoch: e,
                        ordinal: o,
                        weight: w,
                    } = r.extra
                    else {
                        unreachable!("a batch of changes")
                    };
                    since.append_value(s);
                    epoch.append_value(e);
                    ordinal.append_value(o);
                    weight.append_value(w);
                }
                columns.push(Arc::new(since.finish()));
                columns.push(Arc::new(epoch.finish()));
                columns.push(Arc::new(ordinal.finish()));
                columns.push(Arc::new(weight.finish()));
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

/// The schema of [`Snapshot::changes`]' batches: a read's, then the
/// version's `since`, and the change's `epoch`, its `ordinal` within the
/// epoch, and its `weight`: 1 for a version that began, -1 for one that
/// ended.
pub fn changes_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            let mut fields = reading_fields().to_vec();
            fields.push(Field::new("since", DataType::UInt64, false));
            fields.push(Field::new("epoch", DataType::UInt64, false));
            fields.push(Field::new("ordinal", DataType::UInt64, false));
            fields.push(Field::new("weight", DataType::Int8, false));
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
    /// The epoch its stored output reflects.
    pub reflects: Epoch,
    /// Why.
    pub reason: Reason,
}

/// Why an instance is behind: the first that applies, as the design's
/// maintenance record says.
#[derive(Clone, Debug, PartialEq)]
pub enum Reason {
    /// Its function failed, or a reader rejected its refresh.
    Error(RecordError),
    /// It reads a synchronous instance that is behind. `by` holds the
    /// failed instances upstream that hold it.
    Held {
        /// The failed instances, in (template, key) order.
        by: Vec<InstanceId>,
    },
    /// It is asynchronous, and its refresh has not finished.
    Refreshing,
    /// It is being backfilled across bounded epochs.
    Backfilling,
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
    /// kind to report.
    pub fn describe(&self, streams: Option<&[&str]>) -> Result<Vec<Description>> {
        let all = self.store.streams()?;
        let by_name: BTreeMap<&str, (StreamId, StreamKind)> = all
            .iter()
            .map(|s| (s.name.as_str(), (s.id, s.kind)))
            .collect();
        let named: Vec<(String, StreamKind)> = match streams {
            Some(names) => {
                let unique: BTreeSet<&str> = names.iter().copied().collect();
                let missing: Vec<&str> = unique
                    .iter()
                    .copied()
                    .filter(|n| !by_name.contains_key(n))
                    .collect();
                if !missing.is_empty() {
                    return Err(Error::NotFound(format!("no stream named {missing:?}")));
                }
                unique
                    .into_iter()
                    .map(|n| (n.to_owned(), by_name[n].1))
                    .collect()
            }
            None => by_name
                .iter()
                .map(|(&name, &(_, kind))| (name.to_owned(), kind))
                .collect(),
        };
        let plan = self.store.plan(self.epoch)?;
        let records = self.store.maintenance(self.epoch)?;
        let owners: BTreeMap<&str, &InstanceId> =
            plan.outputs().map(|(stream, id, _)| (stream, id)).collect();
        Ok(named
            .into_iter()
            .map(|(name, kind)| {
                let instance = owners.get(name.as_str()).map(|i| (*i).clone());
                let behind = instance
                    .as_ref()
                    .and_then(|i| behind(&plan, &records, &owners, i));
                Description {
                    stream: name,
                    kind,
                    instance,
                    behind,
                }
            })
            .collect())
    }

    /// For each stream that changed after epoch `epoch`, a set of times
    /// that holds every reading that differs at the snapshot: exact for a
    /// few changes, and otherwise intervals covering them. Every stream
    /// with none named; a name no stream has did not change.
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
        let streams = self.known_or_all(streams)?;
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        let sets = self.store.changed(&ids, epoch, self.epoch)?;
        Ok(streams
            .into_iter()
            .zip(sets)
            .filter(|(_, set)| !set.is_empty())
            .map(|((name, _), set)| (name, set))
            .collect())
    }

    /// Every version of each stream in the range the snapshot can see, a
    /// version that ends after it with no `until`; with `after`, only those
    /// that began or ended after that epoch: the change feed. Ordered by
    /// stream name, time and `since`. Every stream with none named; a name
    /// no stream has has no versions.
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

    /// The change feed from epoch `after` through the snapshot: a row for
    /// each version that began in those epochs, with weight 1, and for
    /// each that ended in them, with weight -1. Each row has an ordinal,
    /// its place among its epoch's changes from 0, and the rows are ordered
    /// by epoch and ordinal: within an epoch by stream, in the order the
    /// streams were added, then time, and an ending before a beginning.
    ///
    /// `skip` passes over that many of the first epoch's changes, to resume
    /// after the change numbered `skip - 1` in epoch `after + 1`; `limit`
    /// returns at most that many rows. Rows are read from storage a page
    /// at a time as the batches are taken, over windows of epochs that
    /// widen while they hold few changes.
    pub fn changes(&self, after: Epoch, skip: u64, limit: Option<u64>) -> Result<Batches> {
        let lease = Leases::acquire(&self.leases, &*self.store, Some(after))?;
        crate::series::check_feed(
            after,
            self.epoch,
            self.store.published()?,
            self.store.retention()?,
        )?;
        let streams = self.all()?;
        let index: BTreeMap<StreamId, i32> = streams
            .iter()
            .enumerate()
            .map(|(k, (_, id))| (*id, k as i32))
            .collect();
        let feed = Feed {
            store: self.store.clone(),
            through: self.epoch,
            after,
            width: 1,
            from: None,
            skip,
            left: limit.unwrap_or(u64::MAX),
            page: self.batch_rows.max(1) as u64,
            taken: 0,
            next: (after.saturating_add(1), skip),
            index,
        };
        Ok(self.batches(changes_schema(), &streams, Box::new(feed), lease))
    }

    /// The plan's rows the snapshot can see, with their epochs; with
    /// `after`, only those that began or ended after that epoch.
    pub fn plan_versions(&self, after: Option<Epoch>) -> Result<PlanRows> {
        Ok(self.store.plan_versions(self.epoch, after)?)
    }

    /// Refuses a snapshot before the retention point.
    fn readable(&self) -> Result<()> {
        let store = &*self.store;
        crate::series::check_read(self.epoch, store.published()?, store.retention()?)?;
        Ok(())
    }

    /// The named streams the store has, each once, in name order, with
    /// their ids. A name no stream has is left out.
    fn known(&self, names: &[&str]) -> Result<Vec<(String, StreamId)>> {
        let names: BTreeSet<&str> = names.iter().copied().collect();
        let names: Vec<&str> = names.into_iter().collect();
        let ids = self.store.stream_ids(&names)?;
        Ok(names
            .into_iter()
            .zip(ids)
            .filter_map(|(n, id)| Some((n.to_owned(), id?)))
            .collect())
    }

    /// [`Snapshot::known`], or every stream for `None`.
    fn known_or_all(&self, names: Option<&[&str]>) -> Result<Vec<(String, StreamId)>> {
        match names {
            Some(names) => self.known(names),
            None => self.all(),
        }
    }

    /// Every stream, in name order, with its id.
    fn all(&self) -> Result<Vec<(String, StreamId)>> {
        let mut all: Vec<(String, StreamId)> = self
            .store
            .streams()?
            .into_iter()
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
                match store.stream_range(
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

/// The pages of [`Snapshot::changes`]: the epochs `(after, through]` in
/// windows, each read in pages of at most `page` rows.
struct Feed {
    store: Arc<dyn Store>,
    through: Epoch,
    /// The windows read so far end here.
    after: Epoch,
    /// The epochs in the next window.
    width: u64,
    /// The last row read of the window being read.
    from: Option<FeedKey>,
    /// Rows the first read passes over.
    skip: u64,
    /// Rows still to return.
    left: u64,
    page: u64,
    /// Rows read so far from the window being read.
    taken: u64,
    /// The epoch of the last row read, and the ordinal of the next row in it.
    next: (Epoch, u64),
    /// Each stream's index in the dictionary.
    index: BTreeMap<StreamId, i32>,
}

/// A window of epochs widens by this when it holds few changes, and
/// narrows by it when it holds more than a page.
const FEED_GROWTH: u64 = 4;

impl Feed {
    fn read(&mut self) -> Result<Vec<Row>> {
        // The first window is the first epoch alone, which `skip` is in.
        let to = self.after.saturating_add(self.width).min(self.through);
        let want = self.page.min(self.left);
        let found = self.store.feed(
            self.after,
            to,
            self.from,
            std::mem::take(&mut self.skip),
            want,
        )?;
        let n = found.len() as u64;
        // The rows are ordered, so the first and last bound them.
        let inside = found
            .first()
            .is_none_or(|r| r.epoch > self.after && self.from.is_none_or(|f| r.key() > f))
            && found.last().is_none_or(|r| r.epoch <= to);
        if !inside || n > want {
            return Err(Error::Fault(
                "the store's feed returned rows outside the page asked for".into(),
            ));
        }
        self.left -= n.min(self.left);
        self.taken += n;
        if n == want {
            // There may be more in this window.
            self.from = found.last().map(|r| r.key()).or(self.from);
        } else {
            self.after = to;
            self.from = None;
            self.width = if self.taken < self.page / FEED_GROWTH {
                self.width.saturating_mul(FEED_GROWTH)
            } else if self.taken > self.page {
                (self.width / FEED_GROWTH).max(1)
            } else {
                self.width
            };
            self.taken = 0;
        }
        found
            .into_iter()
            .map(|r| {
                if r.epoch != self.next.0 {
                    self.next = (r.epoch, 0);
                }
                let ordinal = self.next.1;
                self.next.1 += 1;
                let stream = *self.index.get(&r.stream).ok_or_else(|| {
                    Error::Fault(format!(
                        "the feed names stream {}, which is unknown",
                        r.stream
                    ))
                })?;
                Ok(Row {
                    stream,
                    time: r.time,
                    value: r.value,
                    extra: Extra::Change {
                        since: r.since,
                        epoch: r.epoch,
                        ordinal,
                        weight: if r.began { 1 } else { -1 },
                    },
                })
            })
            .collect()
    }
}

impl Iterator for Feed {
    type Item = Result<Vec<Row>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.left == 0 || self.after >= self.through {
            return None;
        }
        let rows = self.read();
        if rows.is_err() {
            self.left = 0;
        }
        Some(rows)
    }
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

/// Why `id` is behind at the snapshot, if it is.
fn behind(
    plan: &Plan,
    records: &Records,
    owners: &BTreeMap<&str, &InstanceId>,
    id: &InstanceId,
) -> Option<Behind> {
    let record = records.get(id)?;
    let reason = match &record.error {
        Some(RecordError::Backfilling { .. }) => Reason::Backfilling,
        Some(error) => Reason::Error(error.clone()),
        None => match holders(plan, records, owners, id) {
            by if !by.is_empty() || !asynchronous(plan, id) => Reason::Held { by },
            _ => Reason::Refreshing,
        },
    };
    Some(Behind {
        reflects: record.reflects,
        reason,
    })
}

fn asynchronous(plan: &Plan, id: &InstanceId) -> bool {
    plan.templates[&id.template].freshness == Freshness::Asynchronous
}

/// The failed synchronous instances upstream of `id` that hold it, through
/// synchronous instances that are behind.
fn holders(
    plan: &Plan,
    records: &Records,
    owners: &BTreeMap<&str, &InstanceId>,
    id: &InstanceId,
) -> Vec<InstanceId> {
    let behind_upstream = |id: &InstanceId| -> Vec<InstanceId> {
        plan.bindings_of(id)
            .filter_map(|b| owners.get(b.stream.as_str()).copied())
            .filter(|s| !asynchronous(plan, s) && records.contains_key(*s))
            .cloned()
            .collect()
    };
    let mut found = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut stack = behind_upstream(id);
    while let Some(next) = stack.pop() {
        if !seen.insert(next.clone()) {
            continue;
        }
        if records[&next].error.is_some() {
            found.insert(next);
        } else {
            stack.extend(behind_upstream(&next));
        }
    }
    found.into_iter().collect()
}
