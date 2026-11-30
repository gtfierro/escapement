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

use crate::{Error, Lease, Leases, Result, Snapshot};
use arrow_array::builder::{Float64Builder, Int8Builder, StringBuilder, UInt64Builder};
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Int32Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use escapement_plan::{Freshness, InstanceId, Plan};
use escapement_series::batch::{
    Reading, edges_rows, extent_rows, feed_rows, readings_rows, versions_rows,
};
use escapement_series::{
    Edge, End, Epoch, FeedKey, Interval, IntervalSet, PlanHistory, RecordError, Records, Store,
    StreamId, StreamKind, Time, UNBOUNDED_END, UNBOUNDED_START, Value,
};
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

/// Which readings a read returns, by the kind of value they hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Values {
    /// Only the readings that are numbers.
    Number,
    /// Only the readings that are text.
    Text,
}

impl Values {
    /// Whether a read for these values returns `value`.
    pub fn keeps(self, value: &Value) -> bool {
        matches!(
            (self, value),
            (Self::Number, Value::Number(_)) | (Self::Text, Value::Text(_))
        )
    }

    /// Whether a read with the filter `values` returns `value`: with no
    /// filter, every value is returned.
    fn admit(values: Option<Self>, value: &Value) -> bool {
        values.is_none_or(|v| v.keeps(value))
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
        let lease = Leases::acquire(&self.leases, &*self.store, Some(self.epoch))?;
        self.readable()?;
        let streams = self.known(read.streams)?;
        let interval = read.range.interval();
        let pages = match read.limit {
            Some(limit) => {
                self.edges_pages(&streams, interval, limit, read.newest_first, read.values)
            }
            None => {
                Box::new(self.range_pages(&streams, interval, read.newest_first, read.values)?)
            }
        };
        Ok(self.batches(readings_schema(), &streams, pages, lease))
    }

    /// How much of each stream lies in the range, for the streams with a
    /// reading there, in name order. Every stream with none named. Names
    /// no stream has are left out, not refused: they have no readings.
    pub fn extent(&self, streams: Option<&[&str]>, range: Range) -> Result<Vec<Extent>> {
        let streams = self.known_or_all(streams)?;
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        let found = extent_rows(
            &self
                .store
                .extent(self.epoch, Some(&ids), range.interval())?,
        )?;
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
        escapement_series::check_read(self.epoch, published, retention)?;
        if epoch > self.epoch {
            return Err(Error::Refused(format!(
                "changes since epoch {epoch}, which is after the snapshot's {}",
                self.epoch
            )));
        }
        escapement_series::check_read(epoch, published, retention)?;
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
        escapement_series::check_versions(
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
            let found = versions_rows(&store.versions(epoch, Some(&[id]), interval, after)?)?;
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
        escapement_series::check_feed(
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
        escapement_series::check_read(self.epoch, store.published()?, store.retention()?)?;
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
    /// to a call as fit in a batch.
    ///
    /// The grouped call asks for `limit` readings of each stream. With a
    /// `values` filter some of them may be of the other kind, so a stream
    /// that filled its share and kept fewer than `limit` goes on alone from
    /// past the last reading the call returned, in [`EdgePages`]. Without a
    /// filter every reading is kept, and that never happens.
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
            for r in edges_rows(&store.edges(epoch, &requests)?, &requests)? {
                found[r.request as usize].push(r.reading);
            }
            let mut rows = Vec::new();
            for ((&(index, _), &request), readings) in group.iter().zip(&requests).zip(found) {
                let mut rest = EdgePages::new(
                    store.clone(),
                    epoch,
                    index,
                    request,
                    page_size as u64,
                    values,
                );
                rows.extend(rest.keep(readings, request.limit));
                for page in rest {
                    rows.extend(page?);
                }
            }
            Ok(rows)
        }))
    }

    /// With no limit: every reading. The extents of the streams plan the
    /// calls: streams together while their readings fit in a batch, and a
    /// larger streams are paged by the last time returned.
    ///
    /// The extents count readings of both kinds, so with a `values` filter
    /// they over-count what is kept. That only makes the calls smaller than
    /// a batch; the filter itself is applied to every row the store returns.
    fn range_pages(
        &self,
        streams: &[(String, StreamId)],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
    ) -> Result<impl Iterator<Item = Result<Vec<Row>>> + Send + use<>> {
        let (store, epoch) = (self.store.clone(), self.epoch);
        let batch_rows = self.batch_rows.max(1) as u64;
        let ids: Vec<StreamId> = streams.iter().map(|(_, id)| *id).collect();
        let found = if ids.is_empty() || interval.is_empty() {
            Vec::new()
        } else {
            extent_rows(&store.extent(epoch, Some(&ids), interval)?)?
        };
        let extents: BTreeMap<StreamId, (u64, Interval)> = found
            .into_iter()
            .map(|e| {
                let hull = Interval::new(e.first, e.last.saturating_add(1));
                (e.stream, (e.count, hull))
            })
            .collect();
        // Each call: (index, stream, interval) pieces in the order rows
        // are returned.
        enum Page {
            Range(Vec<(usize, StreamId, Interval)>),
            Stream(usize, Edge),
        }
        let mut calls = Vec::new();
        let mut call: Vec<(usize, StreamId, Interval)> = Vec::new();
        let mut held = 0;
        for (k, id) in ids.iter().enumerate() {
            let Some(&(count, hull)) = extents.get(id) else {
                continue;
            };
            if held > 0 && held + count > batch_rows {
                calls.push(Page::Range(std::mem::take(&mut call)));
                held = 0;
            }
            if count <= batch_rows {
                call.push((k, *id, hull));
                held += count;
                continue;
            }
            calls.push(Page::Stream(
                k,
                Edge {
                    stream: *id,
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
        Ok(calls.into_iter().flat_map(move |page| -> Pages {
            let call = match page {
                Page::Range(call) => call,
                Page::Stream(index, edge) => {
                    return Box::new(EdgePages::new(
                        store.clone(),
                        epoch,
                        index,
                        edge,
                        batch_rows,
                        values,
                    ));
                }
            };
            let store = store.clone();
            Box::new(std::iter::once_with(move || {
                let requests: Vec<(StreamId, Interval)> =
                    call.iter().map(|(_, s, i)| (*s, *i)).collect();
                let found = readings_rows(&store.range(epoch, &requests)?)?;
                let mut by_stream: BTreeMap<StreamId, Vec<Row>> = BTreeMap::new();
                let index: BTreeMap<StreamId, usize> =
                    call.iter().map(|(k, s, _)| (*s, *k)).collect();
                for r in found
                    .into_iter()
                    .filter(|r| Values::admit(values, &r.value))
                {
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
        }))
    }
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
        let batch = self.store.feed(
            self.after,
            to,
            self.from,
            std::mem::take(&mut self.skip),
            want,
        )?;
        let found = feed_rows(&batch)?;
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

/// One stream's first or last readings, read a page at a time by the time
/// of the last reading each call returned, keeping the readings `values`
/// admits. `edge.limit` counts the readings still to keep, and `edge.interval`
/// the times not yet read.
///
/// The store cannot filter by kind, so with a filter a call cannot know how
/// many of the readings it asks for it will keep. Its first call asks for
/// what is left to keep, and each later one for twice the last, up to a
/// page: a stream dense in the kind asked for is read about as far as the
/// limit, and one sparse in it costs a logarithmic number of calls before
/// each call reads a full page. Without a filter every reading is kept, so
/// each call asks for what is left, up to a page.
struct EdgePages {
    store: Arc<dyn Store>,
    epoch: Epoch,
    index: i32,
    edge: Edge,
    page: u64,
    values: Option<Values>,
    /// What the last call asked for.
    asked: u64,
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
            asked: 0,
        }
    }

    /// Takes the readings a call asking for `asked` returned, in the order
    /// read: moves the interval past the last of them, and keeps those
    /// `values` admits, up to the limit. A call that returned fewer than it
    /// asked for has read every reading left, which ends the stream.
    fn keep(&mut self, readings: Vec<Reading>, asked: u64) -> Vec<Row> {
        self.asked = asked;
        let read = readings.len() as u64;
        if let Some(last) = readings.last() {
            match self.edge.end {
                End::Newest => self.edge.interval.end = last.time,
                End::Oldest => self.edge.interval.start = last.time + 1,
            }
        }
        let kept: Vec<Row> = readings
            .into_iter()
            .filter(|r| Values::admit(self.values, &r.value))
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
        let ask = match self.values {
            None => self.edge.limit,
            Some(_) => self.edge.limit.max(self.asked.saturating_mul(2)),
        }
        .min(self.page);
        let page = Edge {
            limit: ask,
            ..self.edge
        };
        let found = self
            .store
            .edges(self.epoch, &[page])
            .and_then(|batch| edges_rows(&batch, &[page]));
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
