//! Readings read once for many instances, and served to each from memory.
//!
//! An instance brought to an epoch reads storage at the base twice for
//! each run in the common case: the inputs of its dirty windows
//! (`Work::read`) and its stored output over the bodies it replaces
//! (`view::apply`, inside `absorb`). DuckDB checks every row group's
//! statistics on every query, so at Eichler each of those cost about 16 ms
//! however few rows it returned, and an epoch that dirtied 300 cleaners
//! spent 2.8 s on 600 small queries.
//!
//! The scheduler instead works out, for the instances of one group, what
//! each will read ([`Wanted`]), reads all of it with one
//! [`Store::range`] call for the inputs and stored outputs together and
//! one [`Store::edges`] call for `Latest` roles, and has every instance of
//! the group read through one [`Prefetched`] store over the result.
//!
//! ```text
//!   instances of a group    Wanted          one query each      Prefetched
//!   ┌──────────────┐     inputs  ─────┐                     ┌───────────────┐
//!   │ cleaner/a    │──►  outputs ─────┼──► Store::range  ──► │ stream 7:     │
//!   │ cleaner/b    │──►  edges   ─────┘    Store::edges      │  covered set, │
//!   │ ...          │                                         │  rows by time │
//!   └──────────────┘                                         └───────────────┘
//!         │  each instance's own code, unchanged, asks Store::range ...  ▲
//!         └──────────────────────────────────────────────────────────────┘
//!                answered here when every interval asked is covered,
//!                otherwise passed to the store underneath
//! ```
//!
//! A `Prefetched` answers [`Store::range`] at its epoch, with no values
//! filter, when every interval asked lies in what it read; and
//! [`Store::edges`] when it read that very request. Anything else, and
//! every other call, goes to the store underneath. Readings at a published
//! epoch never change, so an answer from memory is the store's own: the
//! prediction in `Wanted` decides only how many queries an epoch issues,
//! never what an instance reads.

use crate::geometry::{Interval, IntervalSet};
use crate::plan::{Active, Plan};
use crate::series::{
    Catalog, Edge, EdgeRow, Entry, Epoch, EpochRecord, Extent, Module, PlanHistory, Publication,
    Reading, ReadingPages, Records, Request, RequestId, Result, Sequence, Store, StreamId, Streams,
    Values, Version, by_stream,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

/// What one instance's turn will read at the base, as far as it can be
/// told before the turn: requests in the shapes the instance itself makes,
/// so that its own reads find them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Wanted {
    /// The `Span` reads of its windows' inputs.
    pub inputs: Vec<(StreamId, Interval)>,
    /// The `Latest` reads of its windows' inputs.
    pub edges: Vec<Edge>,
    /// Its stored output over the bodies of its dirty windows.
    pub outputs: Vec<(StreamId, Interval)>,
}

impl Wanted {
    /// Adds `other`'s requests.
    pub fn extend(&mut self, other: &Wanted) {
        self.inputs.extend_from_slice(&other.inputs);
        self.edges.extend_from_slice(&other.edges);
        self.outputs.extend_from_slice(&other.outputs);
    }
}

/// The readings of one stream read so far.
#[derive(Default)]
struct Kept {
    /// The times read.
    covered: IntervalSet,
    /// Every reading in `covered`, by time.
    rows: Vec<Reading>,
}

impl Kept {
    fn covers(&self, interval: &Interval) -> bool {
        if interval.is_empty() {
            return true;
        }
        // Touching intervals are merged in a set, so one interval of it
        // holds all of `interval` or none does.
        let set = self.covered.intervals();
        let i = set.partition_point(|c| c.end <= interval.start);
        set.get(i)
            .is_some_and(|c| c.start <= interval.start && interval.end <= c.end)
    }

    /// The readings in `interval`, by time.
    fn slice(&self, interval: Interval) -> &[Reading] {
        let lo = self.rows.partition_point(|r| r.time < interval.start);
        let hi = lo + self.rows[lo..].partition_point(|r| r.time < interval.end);
        &self.rows[lo..hi]
    }
}

/// What a [`Prefetched`] holds.
#[derive(Default)]
struct Held {
    streams: BTreeMap<StreamId, Kept>,
    edges: HashMap<Edge, Vec<Reading>>,
}

/// A [`Store`] that answers the reads it was given at `epoch` from memory,
/// and passes everything else to the store underneath.
///
/// The instances of a group read through one `Prefetched` from many
/// threads. The scheduler reads into it, or clears it, only between the
/// parts of a group, when no instance is reading, so the lock is only
/// ever contended by readers.
pub(crate) struct Prefetched<'a> {
    inner: &'a dyn Store,
    epoch: Epoch,
    held: RwLock<Held>,
}

impl<'a> Prefetched<'a> {
    /// Nothing read yet, over `inner` at published epoch `epoch`.
    pub fn new(inner: &'a dyn Store, epoch: Epoch) -> Self {
        Self {
            inner,
            epoch,
            held: RwLock::default(),
        }
    }

    fn held(&self) -> std::sync::RwLockReadGuard<'_, Held> {
        self.held.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Forgets everything read, so that a group's next part holds only its
    /// own reads.
    pub fn clear(&self) {
        *self.held.write().unwrap_or_else(|e| e.into_inner()) = Held::default();
    }

    /// Reads `wanted` from the store underneath, adding it to what is held:
    /// one [`Store::range`] call for the inputs and outputs together, the
    /// times already held left out, and one [`Store::edges`] call for the
    /// edge requests not held yet. Each call reaches the store only when it
    /// has something to ask.
    pub fn read(&self, wanted: &Wanted) -> Result<()> {
        let mut held = self.held.write().unwrap_or_else(|e| e.into_inner());
        let mut asked: Vec<(StreamId, Interval)> = Vec::new();
        for (stream, set) in by_stream(wanted.inputs.iter().chain(&wanted.outputs).copied()) {
            let fresh = match held.streams.get(&stream) {
                Some(kept) => set.subtract(&kept.covered),
                None => set,
            };
            asked.extend(fresh.iter().map(|&i| (stream, i)));
        }
        if !asked.is_empty() {
            let found = self.inner.range(self.epoch, &asked, None)?;
            for (stream, set) in by_stream(asked.iter().copied()) {
                let kept = held.streams.entry(stream).or_default();
                kept.covered = kept.covered.union(&set);
            }
            // `found` is ordered by (stream, time), and a stream's new rows
            // lie in times it did not hold before.
            let mut start = 0;
            while start < found.len() {
                let stream = found[start].stream;
                let end = start + found[start..].partition_point(|r| r.stream == stream);
                let kept = held.streams.entry(stream).or_default();
                let sorted = kept.rows.is_empty();
                kept.rows.extend_from_slice(&found[start..end]);
                if !sorted {
                    kept.rows.sort_by_key(|r| r.time);
                }
                start = end;
            }
        }
        let mut edges: Vec<Edge> = Vec::new();
        for edge in &wanted.edges {
            if !held.edges.contains_key(edge) && !edges.contains(edge) {
                edges.push(*edge);
            }
        }
        if !edges.is_empty() {
            let found = self.inner.edges(self.epoch, &edges, None)?;
            let mut by_request: Vec<Vec<Reading>> = vec![Vec::new(); edges.len()];
            for row in found {
                by_request[row.request as usize].push(row.reading);
            }
            held.edges.extend(edges.into_iter().zip(by_request));
        }
        Ok(())
    }
}

impl Store for Prefetched<'_> {
    fn published(&self) -> Result<Epoch> {
        self.inner.published()
    }

    fn retention(&self) -> Result<Epoch> {
        self.inner.retention()
    }

    fn evaluated(&self) -> Result<Epoch> {
        self.inner.evaluated()
    }

    fn streams(&self) -> Result<Arc<Streams>> {
        self.inner.streams()
    }

    /// From memory when every interval asked is held, as the store would
    /// answer: by `(stream, time)`, each reading once however many
    /// requests cover it.
    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        if epoch == self.epoch && values.is_none() {
            let held = self.held();
            let holds = requests.iter().all(|(stream, interval)| {
                interval.is_empty()
                    || held
                        .streams
                        .get(stream)
                        .is_some_and(|kept| kept.covers(interval))
            });
            if holds {
                let mut out = Vec::new();
                for (stream, set) in by_stream(requests.iter().copied()) {
                    let kept = &held.streams[&stream];
                    for &interval in set.iter() {
                        out.extend_from_slice(kept.slice(interval));
                    }
                }
                return Ok(out);
            }
        }
        self.inner.range(epoch, requests, values)
    }

    fn stream_range(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
        page_rows: usize,
    ) -> Result<Option<ReadingPages>> {
        self.inner
            .stream_range(epoch, streams, interval, newest_first, values, page_rows)
    }

    /// From memory when every request is held exactly as it is asked.
    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>> {
        if epoch == self.epoch && values.is_none() {
            let held = self.held();
            if requests.iter().all(|e| held.edges.contains_key(e)) {
                let mut out = Vec::new();
                for (i, edge) in requests.iter().enumerate() {
                    out.extend(held.edges[edge].iter().map(|reading| EdgeRow {
                        request: i as u32,
                        reading: reading.clone(),
                    }));
                }
                return Ok(out);
            }
        }
        self.inner.edges(epoch, requests, values)
    }

    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        values: Option<Values>,
    ) -> Result<Vec<Extent>> {
        self.inner.extent(epoch, streams, interval, values)
    }

    /// The inner store's: a count reads no rows into the pass, so it is
    /// not charged to its budget as the default, made of `range`, would be.
    fn counts(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        width: i64,
    ) -> Result<Vec<crate::series::Count>> {
        self.inner.counts(epoch, streams, interval, width)
    }

    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        self.inner.changed(streams, after, through)
    }

    fn changed_since(
        &self,
        after: Epoch,
        through: Epoch,
    ) -> Result<BTreeMap<StreamId, (u64, IntervalSet)>> {
        self.inner.changed_since(after, through)
    }

    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<Vec<Version>> {
        self.inner.versions(through, streams, interval, after)
    }

    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        self.inner.publish(epoch, publication)
    }

    fn plan(&self, epoch: Epoch) -> Result<Plan> {
        self.inner.plan(epoch)
    }

    fn active(&self, epoch: Epoch) -> Result<Arc<Active>> {
        self.inner.active(epoch)
    }

    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory> {
        self.inner.plan_versions(through, after)
    }

    fn prune(&self, before: Epoch) -> Result<()> {
        self.inner.prune(before)
    }

    fn backup(&self, path: &std::path::Path) -> Result<Epoch> {
        self.inner.backup(path)
    }

    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        self.inner.maintenance(epoch)
    }

    fn recomputes(&self) -> bool {
        self.inner.recomputes()
    }

    fn pauses_templates(&self) -> bool {
        self.inner.pauses_templates()
    }

    fn pauses(&self, epoch: Epoch) -> Result<std::collections::BTreeMap<String, Epoch>> {
        self.inner.pauses(epoch)
    }

    fn forced(&self) -> Result<crate::series::Recomputations> {
        self.inner.forced()
    }

    fn recomputation(&self, sequence: Sequence) -> Result<crate::series::Recomputations> {
        self.inner.recomputation(sequence)
    }

    fn recomputation_named(&self, id: &crate::series::RequestId) -> Result<Option<Sequence>> {
        self.inner.recomputation_named(id)
    }

    fn accepted(&self) -> Result<Sequence> {
        self.inner.accepted()
    }

    fn applied(&self) -> Result<Sequence> {
        self.inner.applied()
    }

    fn identities(&self, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>> {
        self.inner.identities(ids)
    }

    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[Catalog],
        keep: u64,
    ) -> Result<Sequence> {
        self.inner.append(entries, modules, catalogs, keep)
    }

    fn acknowledge_group(&self, id: &RequestId, sequence: Sequence) -> Result<()> {
        self.inner.acknowledge_group(id, sequence)
    }

    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>> {
        self.inner.pending(after, limit)
    }

    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        self.inner.epochs(after, limit)
    }

    fn applied_at(&self, epoch: Epoch) -> Result<Sequence> {
        self.inner.applied_at(epoch)
    }

    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>> {
        self.inner.epochs_of(sequences)
    }

    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>> {
        self.inner.module(module, digest)
    }

    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        self.inner.catalog(digest)
    }
}
