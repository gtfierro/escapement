//! What a live pass reads: sources at its read point `H`, derived streams
//! at the published epoch `P`, and what changed after the cursor `G`.
//!
//! A pass brings every instance from the cursor `G` to a later source epoch
//! `H` (`docs/execution.md`, "Live passes"). The instance code reads
//! the epoch it builds through [`View::building`] at one epoch, the base of
//! its changes, and knows nothing of two read points. [`PassStore`] sits
//! underneath and splits every read at `H` by the kind of each stream:
//!
//! ```text
//!   instance code ── range / edges / extent at H ──► PassStore
//!                                                     │ sources: inner at H
//!                                                     │ derived: inner at P
//!                                                     ▼
//!                                                   the store
//! ```
//!
//! Derived streams change only in the evaluator's own commits, so `P`
//! holds the latest derived values however many source epochs publish
//! while the pass runs.
//!
//! [`PassStore::changed`] answers the dirty rule. From the cursor `G`, the
//! cut of an instance with no record, source streams come from the one
//! [`Store::changed_since`] query the pass makes, and derived streams
//! changed in nothing: every derived change after `G` was made by the pass
//! that committed `G`, whose readers saw it in that pass through its
//! overlay. From any other cut, a record's `reflects`, the store answers,
//! sources up to `H` and derived streams up to `P`.
//!
//! [`View::building`]: crate::series::view::View::building

use super::Budget;
use super::build::Sizes;
use crate::geometry::{Interval, IntervalSet};
use crate::plan::{Active, Comparison, InstanceId, Plan};
use crate::series::{
    Catalog, Edge, EdgeRow, Entry, Epoch, EpochRecord, Extent, Forced, Module, PlanHistory,
    Publication, Reading, ReadingPages, Recomputations, RecordChanges, Records, Request, RequestId,
    Result, Sequence, Store, StreamId, StreamKind, Streams, Values, Version,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// What a pass covers. A live pass: the source epochs after the cursor
/// `G` (`after`) through the read point `H` (`through`), with derived
/// streams read at the published epoch `P` (`derived`), and the retries
/// the driver noted in those epochs. A build pass (`build`): sources at
/// `G` itself, which it does not move, and derived streams at `P`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pass {
    /// The cursor `G` before the pass.
    pub after: Epoch,
    /// Lower bound for source change summaries. Pass-only epochs between
    /// G and this pinned boundary cannot have changed a source.
    pub(crate) source_after: Epoch,
    /// The read point `H`: the source epoch the pass brings every instance
    /// to, and the cursor once it commits.
    pub through: Epoch,
    /// The published epoch `P` the derived streams are read at, at or after
    /// `through`.
    pub derived: Epoch,
    /// Instances retried on request in `(after, through]`.
    pub retry: BTreeSet<InstanceId>,
    /// Whether a retry of every failed instance was requested then.
    pub retry_failed: bool,
    /// Whether it is a build pass.
    pub build: bool,
}

/// The note key that marks an epoch as a pass's commit.
pub(crate) const PASS_KEY: &str = "pass";

impl Pass {
    /// The next live pass on `store`: from its cursor to the latest source
    /// epoch published, reading derived streams at the published epoch;
    /// `None` when no source epoch was published after the cursor.
    ///
    /// A source epoch is any epoch but a pass's commit, which its note
    /// marks. The retries are those the epochs' notes name.
    pub fn next(store: &dyn Store) -> Result<Option<Pass>> {
        Self::next_within(store, u64::MAX)
    }

    /// [`Pass::next`], with the read point pulled back (section 4 of the
    /// design): the latest source epoch such that the keys the source
    /// epochs after the cursor wrote through it, as their notes count them
    /// (`keys`), come to at most `keys`. The first source epoch is always
    /// taken, however many keys it wrote, so that every pass moves the
    /// cursor; a bulk import's epochs then get a pass each, and the writes
    /// behind them the next.
    pub fn next_within(store: &dyn Store, keys: u64) -> Result<Option<Pass>> {
        let after = store.evaluated()?;
        let derived = store.published()?;
        let mut pass = Pass {
            after,
            source_after: after,
            through: after,
            derived,
            retry: BTreeSet::new(),
            retry_failed: false,
            build: false,
        };
        if derived <= after {
            return Ok(None);
        }
        let mut taken = 0u64;
        for record in store.epochs(after, usize::MAX)? {
            if record.epoch > derived {
                break;
            }
            let report = record.note.as_ref().map(|n| &n.report);
            if report.and_then(|r| r.get(PASS_KEY)).is_some() {
                continue;
            }
            let written = report
                .and_then(|r| r.get("keys"))
                .and_then(|k| k.as_u64())
                .unwrap_or(0);
            if pass.through > after && taken.saturating_add(written) > keys {
                break;
            }
            taken = taken.saturating_add(written);
            pass.through = record.epoch;
            if let Some(report) = report {
                if let Some(ids) = report.get("retry").and_then(|r| r.as_array()) {
                    for id in ids {
                        let pair = id.as_array().map(Vec::as_slice);
                        if let Some([t, k]) = pair
                            && let (Some(t), Some(k)) = (t.as_str(), k.as_str())
                        {
                            pass.retry.insert(InstanceId::new(t, k));
                        }
                    }
                }
                if report.get("retry_failed").and_then(|r| r.as_bool()) == Some(true) {
                    pass.retry_failed = true;
                }
            }
        }
        Ok((pass.through > after).then_some(pass))
    }

    /// A build pass on `store`: sources at its cursor, derived streams at
    /// its published epoch.
    pub fn build(store: &dyn Store) -> Result<Pass> {
        let after = store.evaluated()?;
        Ok(Pass {
            after,
            source_after: after,
            through: after,
            derived: store.published()?,
            retry: BTreeSet::new(),
            retry_failed: false,
            build: true,
        })
    }
}

/// What the evaluator keeps from one pass to the next (section 3 of the
/// design, "What a pass holds in memory"): every record, the plan at every
/// cut, and the plan comparisons.
///
/// The evaluator is the only writer of records but for one thing: an
/// activation ends the records of the instances it removes. So the records
/// are read from the store once, and from then on follow the passes this
/// memory commits ([`Memory::committed`]); they are read again only when
/// an epoch the memory has not seen activated a plan or committed a pass
/// of another memory's ([`Memory::sync`]). A pass then costs nothing per
/// record it does not visit.
///
/// The plans are kept by cut epoch. A store shares only its current plan
/// behind one `Arc`, so a record whose `reflects` is under an older plan
/// would otherwise load that plan again, under a new pointer, in every
/// pass, and miss the comparison kept for it. Here each cut's plan is
/// loaded once, cuts under the same plan share one `Arc`, and so its
/// comparison with the current plan is worked out once per activation.
#[derive(Default)]
pub struct Memory {
    /// The records as of `at`; `None` until the first pass reads them.
    records: Option<Records>,
    /// The epoch the records are as of.
    at: Epoch,
    /// How many records reflect each epoch.
    reflects: BTreeMap<Epoch, usize>,
    /// How many records with no error reflect each epoch: what a wait for
    /// builds waits on ([`Memory::oldest_building`]).
    building: BTreeMap<Epoch, usize>,
    /// How many records have no error.
    unfailed: usize,
    /// The plan at each cut a pass used.
    plans: BTreeMap<Epoch, Arc<Active>>,
    comparisons: Comparisons,
    /// What build passes size slices from.
    sizes: Sizes,
    /// The last build pass found no root, and no record has changed since:
    /// a build pass now would find none either.
    stuck: bool,
    /// Each instance's recomputation rows with work remaining, by the
    /// request's sequence (`crate::series::Forced`); `None` until first
    /// read. Read again when an epoch the memory has not seen applied a
    /// recompute request, and follows the passes it commits otherwise.
    forced: Option<Forcing>,
    /// The templates paused as of `at` ([`Store::pauses`]): read again with
    /// the records, and when an epoch the memory has not seen paused or
    /// resumed one.
    paused: BTreeSet<String>,
}

/// Recomputation rows with work remaining, by instance and request.
pub type Forcing = BTreeMap<InstanceId, BTreeMap<Sequence, Forced>>;

/// The note key of a source epoch that applied recompute requests.
pub(crate) const RECOMPUTE_KEY: &str = "recompute";

/// The note key of a source epoch that paused or resumed templates.
pub(crate) const PAUSE_KEY: &str = "pause";

impl Memory {
    /// Brings the records to `published`: unchanged when every epoch after
    /// the last one seen is a source epoch that activated no plan, read
    /// from the store otherwise.
    ///
    /// The recomputation rows are read again with the records, and when one
    /// of those epochs applied a recompute request, whose rows only the
    /// store holds until then.
    pub(crate) fn sync(&mut self, store: &dyn Store, published: Epoch) -> Result<()> {
        let mut forced = self.forced.is_none();
        let mut pauses = self.records.is_none();
        if self.records.is_some() && self.at < published {
            let mut stale = false;
            for record in store.epochs(self.at, usize::MAX)? {
                if record.epoch > published {
                    break;
                }
                let report = record.note.as_ref().map(|n| &n.report);
                forced |= report.is_some_and(|r| r.get(RECOMPUTE_KEY).is_some());
                pauses |= report.is_some_and(|r| r.get(PAUSE_KEY).is_some());
                let pass = report.is_some_and(|r| r.get(PASS_KEY).is_some());
                if record.activated || pass {
                    stale = true;
                    break;
                }
            }
            if !stale {
                self.at = published;
            }
        }
        if self.records.is_none() || self.at != published {
            self.load(store.maintenance(published)?, published);
            forced = true;
            pauses = true;
        }
        if pauses {
            // A resume lets a build pass find roots it could not before.
            self.paused = store.pauses(published)?.into_keys().collect();
            self.stuck = false;
        }
        if forced {
            let mut by_instance = Forcing::new();
            for ((seq, id), row) in store.forced()? {
                by_instance.entry(id).or_default().insert(seq, row);
            }
            self.forced = Some(by_instance);
            self.stuck = false;
        }
        Ok(())
    }

    /// The recomputation rows with work remaining, as of the last
    /// [`Memory::sync`] or commit.
    pub fn forcing(&self) -> &Forcing {
        static NONE: std::sync::OnceLock<Forcing> = std::sync::OnceLock::new();
        self.forced
            .as_ref()
            .unwrap_or_else(|| NONE.get_or_init(Forcing::new))
    }

    fn load(&mut self, records: Records, at: Epoch) {
        self.reflects.clear();
        self.building.clear();
        self.unfailed = 0;
        self.stuck = false;
        for r in records.values() {
            count(&mut self.reflects, r.reflects, true);
            if r.error.is_none() {
                count(&mut self.building, r.reflects, true);
                self.unfailed += 1;
            }
        }
        self.records = Some(records);
        self.at = at;
    }

    /// The templates paused as of the last [`Memory::sync`].
    pub fn paused(&self) -> &BTreeSet<String> {
        &self.paused
    }

    /// The records as of the last [`Memory::sync`] or commit.
    pub fn records(&self) -> &Records {
        static NONE: std::sync::OnceLock<Records> = std::sync::OnceLock::new();
        self.records
            .as_ref()
            .unwrap_or_else(|| NONE.get_or_init(Records::new))
    }

    /// How many records have no error: the instances held or building.
    pub fn unfailed(&self) -> usize {
        self.unfailed
    }

    /// Whether a build pass may find a root: a record has no error, and
    /// the last build pass found roots or a record changed since. Only as
    /// of the last pass or [`Memory::refresh`]: a new memory knows no
    /// record.
    pub fn may_build(&self) -> bool {
        (self.unfailed > 0 || !self.forcing().is_empty()) && !self.stuck
    }

    /// Brings the records to the store's published epoch, reading them
    /// only when an epoch since the last pass activated a plan or was
    /// another evaluator's pass. An engine that opens on records left by
    /// one that stopped mid-build learns of them here, before its first
    /// build pass.
    pub fn refresh(&mut self, store: &dyn Store) -> Result<()> {
        self.sync(store, store.published()?)
    }

    /// Takes a live pass's source changes after the cursor into what build
    /// passes size slices from.
    pub(crate) fn widen(&mut self, changed: &BTreeMap<StreamId, (u64, IntervalSet)>) {
        self.sizes.widen(changed);
    }

    /// Records that a build pass found nothing to do.
    pub fn stuck(&mut self) {
        self.stuck = true;
    }

    /// The records, and what build passes size slices from.
    pub(crate) fn sizing(&mut self) -> (&Records, &mut Sizes) {
        static NONE: std::sync::OnceLock<Records> = std::sync::OnceLock::new();
        let records = match &self.records {
            Some(r) => r,
            None => NONE.get_or_init(Records::new),
        };
        (records, &mut self.sizes)
    }

    /// The earliest epoch a record reflects, if any record does.
    pub fn oldest_reflects(&self) -> Option<Epoch> {
        self.reflects.keys().next().copied()
    }

    /// The earliest epoch a record with no error reflects, if any does: a
    /// building or held instance.
    ///
    /// A record's `reflects` is the cursor of the pass that gave it, and
    /// never moves while the record stays: so every build a source epoch
    /// `A` started, by an activation, a retry or work the budget sent to
    /// building, belongs to a record that reflects an epoch before `A`, and
    /// once the oldest such record is after `A`, every one is finished,
    /// failed or gone. Records the passes after `A` give reflect `A` or
    /// later, so they do not count. `Engine::snapshot_built` waits on this.
    pub fn oldest_building(&self) -> Option<Epoch> {
        self.building.keys().next().copied()
    }

    /// Takes the record changes `records` and the recomputation rows
    /// `forced` that a pass published as epoch `epoch`, after
    /// [`commit`](super::commit) dropped those of removed instances.
    pub fn committed(&mut self, records: &RecordChanges, forced: &Recomputations, epoch: Epoch) {
        if let Some(kept) = self.forced.as_mut() {
            for ((seq, id), row) in forced {
                let rows = kept.entry(id.clone()).or_default();
                match row.pending() {
                    true => rows.insert(*seq, row.clone()),
                    false => rows.remove(seq),
                };
                if rows.is_empty() {
                    kept.remove(id);
                }
            }
        }
        let Some(kept) = self.records.as_mut() else {
            return;
        };
        // A paused instance's record, which a live pass moves back as
        // writes arrive, gives a build pass nothing to do: only another's
        // change may.
        let unpaused = |id: &InstanceId| !self.paused.contains(&id.template);
        if records.keys().any(unpaused) || forced.keys().any(|(_, id)| unpaused(id)) {
            self.stuck = false;
        }
        for (id, change) in records {
            if change.is_none() {
                self.sizes.forget(id);
            }
            if let Some(old) = kept.remove(id) {
                count(&mut self.reflects, old.reflects, false);
                if old.error.is_none() {
                    count(&mut self.building, old.reflects, false);
                    self.unfailed -= 1;
                }
            }
            if let Some(new) = change {
                count(&mut self.reflects, new.reflects, true);
                if new.error.is_none() {
                    count(&mut self.building, new.reflects, true);
                    self.unfailed += 1;
                }
                kept.insert(id.clone(), new.clone());
            }
        }
        self.at = epoch;
    }

    /// The plan at `epoch`, loaded at most once while a record or a pass
    /// uses it. `now` is the plan at the read point: a cut under it needs
    /// no load of its own.
    pub(crate) fn plan(
        &mut self,
        store: &dyn Store,
        epoch: Epoch,
        now: &Arc<Active>,
    ) -> Result<Arc<Active>> {
        if let Some(plan) = self.plans.get(&epoch) {
            return Ok(Arc::clone(plan));
        }
        let mut plan = store.active(epoch)?;
        // A name can leave and re-enter an otherwise identical plan.
        // Interning those two activations would hide the change of ID.
        if !store.retires_outputs() && !Arc::ptr_eq(&plan, now) {
            // Another cut's plan, or the read point's, may be this one under
            // another pointer: a store keeps only its current plan shared.
            // Comparing plans costs far less than comparing them with the
            // current one in every pass.
            if **now == *plan {
                plan = Arc::clone(now);
            } else if let Some(same) = self.plans.values().find(|p| ***p == *plan) {
                plan = Arc::clone(same);
            }
        }
        self.plans.insert(epoch, Arc::clone(&plan));
        Ok(plan)
    }

    /// How the plan at each cut differs from `now`, the plan at the read
    /// point: the cursor `cursor` and every epoch a record reflects. Each
    /// pair of plans is compared once and kept while passes use it.
    pub(crate) fn comparisons(
        &mut self,
        store: &dyn Store,
        cursor: Epoch,
        through: Epoch,
        now: &Arc<Active>,
    ) -> Result<BTreeMap<Epoch, Arc<Comparison>>> {
        let cuts: BTreeSet<Epoch> = self
            .reflects
            .keys()
            .copied()
            .chain(std::iter::once(cursor))
            .collect();
        self.plans.retain(|epoch, _| cuts.contains(epoch));
        let mut out = BTreeMap::new();
        for cut in cuts {
            let then = self.plan(store, cut, now)?;
            out.insert(
                cut,
                self.comparisons.get(&then, now, || {
                    super::compare_at(store, cut, &then, through, now)
                })?,
            );
        }
        self.comparisons.sweep();
        Ok(out)
    }
}

/// Adds one to `epoch`'s count in `counts`, or takes one off it and drops
/// it at zero.
fn count(counts: &mut BTreeMap<Epoch, usize>, epoch: Epoch, add: bool) {
    if add {
        *counts.entry(epoch).or_default() += 1;
    } else if let Some(n) = counts.get_mut(&epoch) {
        *n -= 1;
        if *n == 0 {
            counts.remove(&epoch);
        }
    }
}

/// Plan comparisons, kept from one pass to the next.
///
/// A pass compares the plan at each cut, the cursor and every record's
/// `reflects`, with the plan at its read point. A pair of plans is known
/// by its two pointers ([`Memory::plan`] shares one `Arc` per plan): the
/// comparison is worked out once and reused by every pass that meets the
/// same pair, and a cut whose plan is the read point's own needs no
/// comparison at all. A pass keeps only the pairs it used.
#[derive(Default)]
struct Comparisons {
    kept: Vec<Kept>,
}

/// A comparison of `then` with `now`, and whether the current pass used it.
struct Kept {
    then: Arc<Active>,
    now: Arc<Active>,
    comparison: Arc<Comparison>,
    used: bool,
}

impl Comparisons {
    /// How `then` differs from `now`.
    fn get(
        &mut self,
        then: &Arc<Active>,
        now: &Arc<Active>,
        compare: impl FnOnce() -> Result<Comparison>,
    ) -> Result<Arc<Comparison>> {
        if let Some(k) = self
            .kept
            .iter_mut()
            .find(|k| Arc::ptr_eq(&k.then, then) && Arc::ptr_eq(&k.now, now))
        {
            k.used = true;
            return Ok(Arc::clone(&k.comparison));
        }
        let comparison = Arc::new(if Arc::ptr_eq(then, now) {
            super::unchanged_comparison(now)
        } else {
            compare()?
        });
        self.kept.push(Kept {
            then: Arc::clone(then),
            now: Arc::clone(now),
            comparison: Arc::clone(&comparison),
            used: true,
        });
        Ok(comparison)
    }

    /// Ends a pass: forgets every comparison it did not use, and marks the
    /// rest unused for the next.
    pub(crate) fn sweep(&mut self) {
        self.kept.retain(|k| k.used);
        for k in &mut self.kept {
            k.used = false;
        }
    }
}

/// A [`Store`] that answers reads at a pass's read point `H` with sources
/// at `H` and derived streams at `P`, and the dirty rule's
/// [`Store::changed`] from the pass's own query. Every row a range or edge
/// read returns is charged to the pass's [`Budget`]: whatever the instance
/// code reads, alone or for a group, it reads through here.
pub(crate) struct PassStore<'a> {
    inner: &'a dyn Store,
    budget: &'a Budget,
    /// The cursor `G`.
    after: Epoch,
    /// The read point `H`.
    through: Epoch,
    /// The published epoch `P`.
    derived: Epoch,
    /// Every stream, to tell sources from derived streams.
    streams: Arc<Streams>,
    /// Each source stream that changed in `(G, H]`, with the times.
    changed: BTreeMap<StreamId, IntervalSet>,
}

impl<'a> PassStore<'a> {
    /// `inner` read as `pass` reads it, with `streams` the store's streams
    /// and `changed` the source streams that changed in the pass; the
    /// rows read are charged to `budget`.
    pub fn new(
        inner: &'a dyn Store,
        pass: &Pass,
        streams: Arc<Streams>,
        changed: BTreeMap<StreamId, IntervalSet>,
        budget: &'a Budget,
    ) -> Self {
        Self {
            inner,
            budget,
            after: pass.after,
            through: pass.through,
            derived: pass.derived,
            streams,
            changed,
        }
    }

    /// [`Store::range`] at `H`, uncharged.
    fn range_at(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        if epoch != self.through {
            return self.inner.range(epoch, requests, values);
        }
        let (sources, derived) = self.split(requests, |r| r.0);
        if derived.is_empty() {
            return self.inner.range(self.through, requests, values);
        }
        let pick = |at: &[usize]| at.iter().map(|&i| requests[i]).collect::<Vec<_>>();
        let mut out = Vec::new();
        if !sources.is_empty() {
            out = self.inner.range(self.through, &pick(&sources), values)?;
        }
        out.extend(self.inner.range(self.derived, &pick(&derived), values)?);
        if !sources.is_empty() {
            out.sort_by_key(|r| (r.stream, r.time));
        }
        Ok(out)
    }

    /// [`Store::edges`] at `H`, uncharged.
    fn edges_at(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>> {
        if epoch != self.through {
            return self.inner.edges(epoch, requests, values);
        }
        let (sources, derived) = self.split(requests, |e| e.stream);
        if derived.is_empty() {
            return self.inner.edges(self.through, requests, values);
        }
        let mut out = Vec::new();
        for (at, epoch) in [(sources, self.through), (derived, self.derived)] {
            if at.is_empty() {
                continue;
            }
            let asked: Vec<Edge> = at.iter().map(|&i| requests[i]).collect();
            for mut row in self.inner.edges(epoch, &asked, values)? {
                row.request = at[row.request as usize] as u32;
                out.push(row);
            }
        }
        out.sort_by_key(|r| r.request);
        Ok(out)
    }

    fn derived(&self, stream: StreamId) -> bool {
        self.streams.kind(stream) == Some(StreamKind::Derived)
    }

    /// The positions of `streams` that are sources, then of those that are
    /// derived.
    fn split<T>(&self, items: &[T], stream: impl Fn(&T) -> StreamId) -> (Vec<usize>, Vec<usize>) {
        (0..items.len()).partition(|&i| !self.derived(stream(&items[i])))
    }
}

impl Store for PassStore<'_> {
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

    /// At `H`, sources at `H` and derived streams at `P`, in
    /// `(stream, time)` order as one read would give them. Charged.
    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        let found = self.range_at(epoch, requests, values)?;
        self.budget.charge(found.len() as u64);
        Ok(found)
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

    /// At `H`, sources at `H` and derived streams at `P`, each row with
    /// the position of its request in `requests`. Charged.
    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>> {
        let found = self.edges_at(epoch, requests, values)?;
        self.budget.charge(found.len() as u64);
        Ok(found)
    }

    /// At `H`, sources at `H` and derived streams at `P`. Every stream
    /// with none named.
    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        values: Option<Values>,
    ) -> Result<Vec<Extent>> {
        if epoch != self.through {
            return self.inner.extent(epoch, streams, interval, values);
        }
        let all: Vec<StreamId>;
        let streams = match streams {
            Some(s) => s,
            None => {
                all = self.streams.list().iter().map(|s| s.id).collect();
                &all
            }
        };
        let (sources, derived) = self.split(streams, |s| *s);
        let mut out = Vec::new();
        for (at, epoch) in [(sources, self.through), (derived, self.derived)] {
            if at.is_empty() {
                continue;
            }
            let asked: Vec<StreamId> = at.iter().map(|&i| streams[i]).collect();
            out.extend(self.inner.extent(epoch, Some(&asked), interval, values)?);
        }
        out.sort_by_key(|e| e.stream);
        Ok(out)
    }

    /// At `H`, sources at `H` and derived streams at `P`, in stream and
    /// bucket order.
    fn counts(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        width: i64,
    ) -> Result<Vec<crate::series::Count>> {
        if epoch != self.through {
            return self.inner.counts(epoch, streams, interval, width);
        }
        let (sources, derived) = self.split(streams, |s| *s);
        let mut out = Vec::new();
        for (at, epoch) in [(sources, self.through), (derived, self.derived)] {
            if at.is_empty() {
                continue;
            }
            let asked: Vec<StreamId> = at.iter().map(|&i| streams[i]).collect();
            out.extend(self.inner.counts(epoch, &asked, interval, width)?);
        }
        out.sort_by_key(|c| (c.stream, c.start));
        Ok(out)
    }

    /// From the cursor `G` through `H`: sources from the pass's query,
    /// derived streams nothing. From any other epoch through `H`: the
    /// store's, sources through `H` and derived streams through `P`.
    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        if through != self.through {
            return self.inner.changed(streams, after, through);
        }
        if after == self.after {
            return Ok(streams
                .iter()
                .map(|s| match self.derived(*s) {
                    true => IntervalSet::new(),
                    false => self.changed.get(s).cloned().unwrap_or_default(),
                })
                .collect());
        }
        let (sources, derived) = self.split(streams, |s| *s);
        let mut out = vec![IntervalSet::new(); streams.len()];
        for (at, through) in [(sources, self.through), (derived, self.derived)] {
            if at.is_empty() {
                continue;
            }
            let asked: Vec<StreamId> = at.iter().map(|&i| streams[i]).collect();
            for (i, set) in at.iter().zip(self.inner.changed(&asked, after, through)?) {
                out[*i] = set;
            }
        }
        Ok(out)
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
