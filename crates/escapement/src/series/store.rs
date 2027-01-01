//! The storage interface every backend implements.

use crate::geometry::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{Active, Plan};
use crate::series::batch::{EdgeRow, Extent, Reading, Version};
use crate::series::changes::Changes;
use crate::series::error::{Error, Result};
use crate::series::history::PlanHistory;
use crate::series::log::{
    Catalog, Entry, EpochNote, EpochRecord, Module, Request, RequestId, Sequence,
};
use crate::series::maintenance::{RecordChanges, Records};
use crate::series::recompute::Recomputations;
use crate::series::streams::Streams;
use crate::series::types::{Epoch, NewStream, StreamId, StreamInfo, StreamKind, Values};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Up to this many touched keys, [`Store::changed`] returns them exactly.
pub const CHANGED_POINTS: usize = 1024;

/// Which end of an interval an [`Edge`] request reads from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum End {
    /// The latest readings first.
    Newest,
    /// The earliest readings first.
    Oldest,
}

/// The first or last `limit` readings of a stream within an interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    /// The stream.
    pub stream: StreamId,
    /// The times searched.
    pub interval: Interval,
    /// The most readings returned.
    pub limit: u64,
    /// Which end to read from.
    pub end: End,
}

/// The last reading of a stream at or before `at`, no older than `max_age`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LatestRequest {
    /// The stream.
    pub stream: StreamId,
    /// The time looked back from.
    pub at: Time,
    /// The oldest a reading may be, `at - time`. `None` for no limit.
    pub max_age: Option<i64>,
    /// Strictly before `at`. Used for a role on the template's own ports.
    pub strict: bool,
}

impl LatestRequest {
    /// The latest reading of `stream` at or before `at`, of any age.
    pub const fn new(stream: StreamId, at: Time) -> Self {
        Self {
            stream,
            at,
            max_age: None,
            strict: false,
        }
    }

    /// The interval searched: `[at - max_age, at]`, or up to `at` excluded
    /// when strict.
    pub fn interval(&self) -> Interval {
        let at = self.at as i128;
        let clamp = |x: i128| x.clamp(UNBOUNDED_START as i128, UNBOUNDED_END as i128) as Time;
        let start = self
            .max_age
            .map_or(UNBOUNDED_START, |m| clamp(at - m as i128));
        let end = clamp(if self.strict { at } else { at + 1 });
        Interval::new(start, end)
    }

    /// The same question as an [`Edge`] request.
    pub fn edge(&self) -> Edge {
        Edge {
            stream: self.stream,
            interval: self.interval(),
            limit: 1,
            end: End::Newest,
        }
    }
}

/// What one epoch publishes.
#[derive(Clone, Copy, Debug)]
pub struct Publication<'a> {
    /// Streams to add.
    pub streams: &'a [NewStream],
    /// The readings that change.
    pub changes: &'a Changes,
    /// A plan to activate, whole. The store compares it with the plan active
    /// at the published epoch and stores the rows that differ. `None` keeps
    /// the active plan.
    pub plan: Option<&'a Plan>,
    /// The maintenance records the epoch sets and clears.
    pub records: &'a RecordChanges,
    /// The last request the epoch applies; it applies every pending one up
    /// to it. `None` applies none.
    pub through: Option<Sequence>,
    /// The cursor `G` the epoch commits: the epoch whose sources the
    /// derived values reflect, from the cursor before it up to the epoch.
    /// `None` keeps the cursor where it is.
    pub evaluated: Option<Epoch>,
    /// What the publisher notes in the epoch's record.
    pub note: Option<&'a EpochNote>,
    /// Source streams whose lifetimes end at this epoch. Their names leave
    /// the catalog and their readings stay readable only at earlier epochs,
    /// until maintenance reclaims them. No binding of the plan after the
    /// epoch may name one, and the publication may change none of their keys.
    pub retiring: &'a [StreamId],
    /// Recomputation rows the epoch writes, each replacing the row with
    /// its key: those a source epoch's recompute requests add, and those
    /// a pass's work changes ([`crate::series::Forced`]).
    pub forced: &'a Recomputations,
    /// Templates the epoch pauses (`true`) or whose pause it ends
    /// (`false`): pause and resume requests, and the pauses of templates
    /// an activation removes ([`Store::pauses`]).
    pub pausing: &'a PauseChanges,
}

/// What an epoch does to pauses: each template it pauses (`true`) or
/// resumes (`false`).
pub type PauseChanges = BTreeMap<String, bool>;

static NO_RECORDS: RecordChanges = BTreeMap::new();
static NO_FORCED: Recomputations = BTreeMap::new();
static NO_PAUSES: PauseChanges = BTreeMap::new();

impl<'a> Publication<'a> {
    /// Adds `streams` and publishes `changes`, keeping the active plan.
    pub const fn new(streams: &'a [NewStream], changes: &'a Changes) -> Self {
        Self {
            streams,
            changes,
            plan: None,
            records: &NO_RECORDS,
            through: None,
            evaluated: None,
            note: None,
            retiring: &[],
            forced: &NO_FORCED,
            pausing: &NO_PAUSES,
        }
    }

    /// The same publication, moving the cursor `G` to `evaluated`.
    pub const fn evaluating(self, evaluated: Epoch) -> Self {
        Self {
            evaluated: Some(evaluated),
            ..self
        }
    }

    /// The same publication, also activating `plan`.
    pub const fn activating(self, plan: &'a Plan) -> Self {
        Self {
            plan: Some(plan),
            ..self
        }
    }

    /// The same publication, also setting and clearing `records`.
    pub const fn recording(self, records: &'a RecordChanges) -> Self {
        Self { records, ..self }
    }

    /// The same publication, also applying the pending requests through
    /// `through`.
    pub const fn through(self, through: Sequence) -> Self {
        Self {
            through: Some(through),
            ..self
        }
    }

    /// The same publication, also noting `note` in the epoch's record.
    pub const fn noting(self, note: &'a EpochNote) -> Self {
        Self {
            note: Some(note),
            ..self
        }
    }

    /// The same publication, also ending the source streams `retiring`.
    pub const fn retiring(self, retiring: &'a [StreamId]) -> Self {
        Self { retiring, ..self }
    }

    /// The same publication, also writing the recomputation rows `forced`.
    pub const fn forcing(self, forced: &'a Recomputations) -> Self {
        Self { forced, ..self }
    }

    /// The same publication, also pausing and resuming `pausing`.
    pub const fn pausing(self, pausing: &'a PauseChanges) -> Self {
        Self { pausing, ..self }
    }
}

/// How many readings of a stream one bucket of time holds
/// ([`Store::counts`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Count {
    /// The stream.
    pub stream: StreamId,
    /// The bucket's first time, `k * width`, or the earliest time for the
    /// bucket that starts before it.
    pub start: Time,
    /// The readings in the bucket.
    pub rows: u64,
}

impl Count {
    /// The count of `rows` readings of `stream` in bucket `bucket` of
    /// `width`.
    pub fn new(stream: StreamId, bucket: i64, width: i64, rows: u64) -> Self {
        let start = (i128::from(bucket) * i128::from(width.max(1)))
            .clamp(i128::from(UNBOUNDED_START), i128::from(UNBOUNDED_END))
            as Time;
        Self {
            stream,
            start,
            rows,
        }
    }
}

/// A lazy sequence of reading pages read from storage.
pub type ReadingPages = Box<dyn Iterator<Item = Result<Vec<Reading>>> + Send>;

/// Published readings and their versions, in a database or in memory.
///
/// Every read is as of an epoch between the retention point and the
/// published epoch, and returns one record batch in the shape
/// [`batch`](crate::series::batch) describes. Reads never see an epoch partly.
///
/// One caller publishes; any number read at once.
pub trait Store: Send + Sync {
    /// Per-store replay timings, available only from instrumented backends.
    #[cfg(feature = "replay-profile")]
    fn profile(&self) -> Option<&crate::profile::Profile> {
        None
    }

    /// Directory stores supply a single physical maintenance writer.
    /// Stores without a separate settled representation need no worker.
    fn upkeep(&self) -> Option<&dyn crate::store::Upkeep> {
        None
    }

    /// The layout version the open store recorded, which opening checked:
    /// a store of another layout is refused, not read. None for a store
    /// without a persistent layout, such as a test's memory store.
    fn layout(&self) -> Option<i32> {
        None
    }

    /// Whether the store keeps stream lifetimes: an activation releases the
    /// names of outputs it removes, and a publication can end source streams
    /// ([`Publication::retiring`]). Admission projects the same rules across
    /// pending requests, and refuses a retirement on a store without them.
    fn retires_outputs(&self) -> bool {
        false
    }

    /// Whether the store keeps recomputations ([`Publication::forced`]).
    /// Admission refuses a recompute request on a store without them.
    fn recomputes(&self) -> bool {
        false
    }

    /// Every recomputation row with work remaining, however old: what the
    /// evaluator still owes. Empty for a store that keeps none.
    fn forced(&self) -> Result<Recomputations> {
        Ok(BTreeMap::new())
    }

    /// The recomputation rows of the request appended as `sequence`: none
    /// before an epoch applies it, and none once retention has passed the
    /// epoch that applied it and every row is finished.
    fn recomputation(&self, _sequence: Sequence) -> Result<Recomputations> {
        Ok(BTreeMap::new())
    }

    /// The sequence of the latest recompute request sent as `id` that
    /// still has rows, whether or not the log keeps its identity.
    fn recomputation_named(&self, _id: &RequestId) -> Result<Option<Sequence>> {
        Ok(None)
    }

    /// Whether the store keeps pauses ([`Publication::pausing`]).
    /// Admission refuses a pause or resume on a store without them.
    fn pauses_templates(&self) -> bool {
        false
    }

    /// The templates paused as of `epoch`, each with the epoch that paused
    /// it. Empty for a store that keeps none.
    fn pauses(&self, _epoch: Epoch) -> Result<BTreeMap<String, Epoch>> {
        Ok(BTreeMap::new())
    }

    /// Whether the store can hold instance activity bounds
    /// ([`crate::plan::Instance::active`]). Admission and preview refuse a
    /// bounded plan on a store that cannot, rather than let it run
    /// unbounded.
    fn holds_bounds(&self) -> bool {
        true
    }

    /// The latest published epoch. 0 for an empty store.
    fn published(&self) -> Result<Epoch>;

    /// Reads before this epoch are refused. 0 until the store is pruned.
    fn retention(&self) -> Result<Epoch>;

    /// The cursor `G`: the epoch whose sources the derived values at the
    /// published epoch reflect, 0 for an empty store. Never after the
    /// published epoch; a publication moves it forward or keeps it
    /// ([`Publication::evaluated`]).
    fn evaluated(&self) -> Result<Epoch>;

    /// Shared catalog. Use [`Streams::at`] to resolve names for a snapshot.
    fn streams(&self) -> Result<Arc<Streams>>;

    /// The readings of each stream in its intervals matching `values`, as of
    /// `epoch`, ordered by `(stream, time)`. A reading several requests cover
    /// appears once.
    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>>;

    /// The readings at the times in `touched`, as of `epoch`, and perhaps
    /// others of the same streams, in any order. A batch's effect depends on
    /// what each key it writes held before ([`view::apply`]).
    ///
    /// By default each stream's times are read as at most
    /// [`view::READ_INTERVALS`] intervals, the smallest gaps between them
    /// filled: a correction of ninety days of minutes is one read, not
    /// 129,600.
    ///
    /// [`view::apply`]: crate::series::view::apply
    /// [`view::READ_INTERVALS`]: crate::series::view::READ_INTERVALS
    fn touched(
        &self,
        epoch: Epoch,
        touched: &BTreeMap<StreamId, IntervalSet>,
    ) -> Result<Vec<Reading>> {
        let read: Vec<(StreamId, Interval)> = touched
            .iter()
            .flat_map(|(&stream, set)| {
                set.coalesce(crate::series::view::READ_INTERVALS)
                    .into_iter()
                    .map(move |interval| (stream, interval))
            })
            .collect();
        self.range(epoch, &read, None)
    }

    /// Streams every reading of `streams` in `interval` matching `values`, as
    /// of `epoch`, in the order `streams` lists them and by `time` (or `time`
    /// descending when `newest_first`), yielding pages of roughly `page_rows`
    /// rows.
    ///
    /// `streams` must hold distinct ids. Returns `Ok(None)` when the backend
    /// prefers paged [`Store::range`] / [`Store::edges`] calls instead of a
    /// single streaming scan.
    fn stream_range(
        &self,
        _epoch: Epoch,
        _streams: &[StreamId],
        _interval: Interval,
        _newest_first: bool,
        _values: Option<Values>,
        _page_rows: usize,
    ) -> Result<Option<ReadingPages>> {
        Ok(None)
    }

    /// Like [`Store::stream_range`], but the caller holds a lease preventing
    /// pruning past `epoch` until the iterator is dropped. A stalled worker
    /// may release its physical snapshot and resume from the same epoch.
    fn leased_stream_range(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
        page_rows: usize,
    ) -> Result<Option<ReadingPages>> {
        self.stream_range(epoch, streams, interval, newest_first, values, page_rows)
    }

    /// For each request, the first or last `limit` readings of its stream in
    /// its interval matching `values`, as of `epoch`, ordered by `request`
    /// then from the requested end. A request with no matching readings has
    /// no rows.
    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>>;

    /// For each stream with a reading in `interval` matching `values` as of
    /// `epoch`: the count, and the first and last time, ordered by `stream`.
    /// With no streams named, every stream.
    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        values: Option<Values>,
    ) -> Result<Vec<Extent>>;

    /// The readings of `streams` in `interval` as of `epoch`, counted in
    /// buckets of `width` nanoseconds: bucket `k` holds the times in
    /// `[k * width, (k + 1) * width)`. One [`Count`] for each stream and
    /// bucket with a reading, ordered by stream and bucket.
    ///
    /// A build pass sizes its slices from these: how many rows each
    /// stretch of time really holds, rather than a stream's average
    /// (`docs/execution.md`, "Build passes"). By default it counts what
    /// [`Store::range`] returns; the SQL stores count in one query, which
    /// costs what reading `interval`'s row groups costs, so callers keep
    /// `interval` short.
    fn counts(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        width: i64,
    ) -> Result<Vec<Count>> {
        let streams: BTreeSet<StreamId> = streams.iter().copied().collect();
        let requests: Vec<(StreamId, Interval)> = streams.iter().map(|s| (*s, interval)).collect();
        let mut counted: BTreeMap<(StreamId, i64), u64> = BTreeMap::new();
        for r in self.range(epoch, &requests, None)? {
            *counted
                .entry((r.stream, r.time.div_euclid(width.max(1))))
                .or_default() += 1;
        }
        Ok(counted
            .into_iter()
            .map(|((stream, bucket), rows)| Count::new(stream, bucket, width, rows))
            .collect())
    }

    /// For each stream, a set of times that holds every key whose value
    /// differs between epochs `after` and `through`. It holds exactly the
    /// keys that had a version begin or end in `(after, through]` when there
    /// are at most [`CHANGED_POINTS`] of them, and otherwise at most that
    /// many intervals covering them: [`changed_from_touched`].
    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>>;

    /// Every stream that changed in `(after, through]`, with one count
    /// per touched key and epoch. A replacement closes one version and
    /// opens another at the same epoch, so contributes one transition.
    /// A deletion and a later reinsertion contribute two.
    ///
    /// A stream with at most [`CHANGED_POINTS`] such transitions gets
    /// the exact times of its touched
    /// keys; a larger one gets at most that many intervals, the hulls of its
    /// touched keys in equal buckets between the first and the last
    /// ([`changed_buckets`]). Either way the set covers what
    /// [`Store::changed`] returns for the stream. Source and derived
    /// streams alike are returned. A metadata-only lifetime ending
    /// contributes no key transitions. Name-based callers separately
    /// invalidate names whose IDs changed between the two epochs.
    fn changed_since(
        &self,
        after: Epoch,
        through: Epoch,
    ) -> Result<BTreeMap<StreamId, (u64, IntervalSet)>>;

    /// Every version the snapshot at `through` can see, with keys in
    /// `interval`, ordered by `(stream, time, since)`. A version that ends
    /// after `through` is reported with no `until`. With `after`, only
    /// versions that began or ended in `(after, through]`.
    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<Vec<Version>>;

    /// Publishes `epoch`, which must be the published epoch plus one, in one
    /// transaction: adds the publication's streams, ends the published
    /// versions its changes list, begins their new ones, activates its
    /// plan, ends the records of the instances that plan removes, sets and
    /// clears its records, marks the requests it applies applied and
    /// deletes their payloads, and adds the epoch's [`EpochRecord`]. An
    /// epoch with no changes still publishes.
    ///
    /// Plan rows and records are written set-based: the ended rows' keys go
    /// to a temporary table, one `UPDATE ... FROM` ends them, and the count
    /// it reports must match, as for readings. Setting the record an
    /// instance has, or clearing one it does not have, writes no row.
    /// Refuses changes worked out against another snapshot, a plan
    /// [`check_plan`] refuses against the streams as they would be, records
    /// [`check_records`] refuses, and requests [`check_through`] refuses.
    ///
    /// [`check_records`]: crate::series::check_records
    /// [`check_through`]: crate::series::check_through
    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()>;

    /// The plan active at `epoch`: the empty plan at epoch 0. Any published
    /// epoch can be read, even before the retention point, because pruning
    /// removes no plan rows.
    fn plan(&self, epoch: Epoch) -> Result<Plan>;

    /// [`Store::plan`], shared rather than copied, with what is worked out
    /// from it kept between calls ([`Active`]). A store that keeps its
    /// active plan returns the same `Arc` for every epoch until another
    /// plan is activated; by default each call reads the plan again.
    fn active(&self, epoch: Epoch) -> Result<Arc<Active>> {
        Ok(Arc::new(Active::new(self.plan(epoch)?)))
    }

    /// Every row the plan tables have held that the snapshot at `through`
    /// can see, with its epochs; a row that ends after `through` has no
    /// `until`. With `after`, only the rows that began or ended in
    /// `(after, through]`. Each table sorted.
    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory>;

    /// Restrict plan history to one template. Stores may push the filter
    /// into their table scans before decoding definitions and annotations.
    fn template_versions(
        &self,
        name: &str,
        through: Epoch,
        after: Option<Epoch>,
    ) -> Result<PlanHistory> {
        let mut rows = self.plan_versions(through, after)?;
        rows.templates.retain(|r| r.row.id == name);
        rows.instances.retain(|r| r.row.template == name);
        rows.bindings.retain(|r| r.row.template == name);
        Ok(rows)
    }

    /// Deletes the versions that ended at or before `before`, and makes it
    /// the retention point. Current values are untouched, and so are the
    /// plan and the maintenance records. A point earlier than the present
    /// one changes nothing.
    fn prune(&self, before: Epoch) -> Result<()>;

    /// Copies the whole store, as of one published epoch, into a new store
    /// at `path`, and returns that epoch. The copy holds every table the
    /// store does, so it opens as a store that has published exactly that
    /// epoch, with the requests that were pending then still pending.
    /// Publication is not held up while the copy is made. Refuses a `path`
    /// that already exists, and a store that cannot copy itself: by default
    /// every store refuses.
    fn backup(&self, _path: &std::path::Path) -> Result<Epoch> {
        Err(Error::Invalid("the store cannot back itself up".into()))
    }

    /// The maintenance records as of `epoch`. Any published epoch can be
    /// read, even before the retention point, because pruning removes no
    /// records.
    fn maintenance(&self, epoch: Epoch) -> Result<Records>;

    // The log

    /// The last request appended, 0 for none.
    fn accepted(&self) -> Result<Sequence>;

    /// The last request a published epoch applied, 0 for none.
    fn applied(&self) -> Result<Sequence>;

    /// For each identity, the sequence of the request the store holds under
    /// it, and that request's digest.
    fn identities(&self, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>>;

    /// Appends `entries` in one transaction, numbered in order from the last
    /// accepted sequence plus one, with `modules` and `catalogs`. Uses each
    /// entry's encoded payload and digest. A module or catalog already held
    /// is kept as it is. Then forgets the identities of applied requests more
    /// than `keep` sequences before the last accepted one. Refuses what
    /// [`check_append`] refuses, and appends nothing then. Returns the last
    /// accepted sequence.
    ///
    /// [`check_append`]: crate::series::check_append
    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[Catalog],
        keep: u64,
    ) -> Result<Sequence>;

    /// Allows normal identity compaction after an application durably finalizes
    /// the grouped write at this sequence. Repeating an acknowledgment is safe.
    fn acknowledge_group(&self, _id: &RequestId, _sequence: Sequence) -> Result<()> {
        Err(Error::Invalid(
            "the store does not support grouped write acknowledgments".into(),
        ))
    }

    /// The requests after `after` that no epoch has applied, at most
    /// `limit`, in order.
    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>>;

    /// The records of the epochs after `after`, at most `limit`, in order.
    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>>;

    /// Like [Store::epochs], but the caller needs only the headers and
    /// permits the store to omit notes. A single wide pass can record
    /// thousands of instance reports that a cursor read never uses.
    fn epoch_headers(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        self.epochs(after, limit)
    }

    /// The last request that epoch `epoch` or an earlier one applied, 0 for
    /// none. Any published epoch can be read, even before the retention
    /// point, because pruning removes no epoch records.
    fn applied_at(&self, epoch: Epoch) -> Result<Sequence>;

    /// The epoch that applied each request, or `None` for one not applied.
    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>>;

    /// The version of `module` at `digest`, if the store holds it.
    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>>;

    /// The opaque catalog payload at `digest`, if the store holds it.
    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>>;
}

/// Refuses a read as of `epoch` that is not published, or is before the
/// retention point.
pub fn check_read(epoch: Epoch, published: Epoch, retention: Epoch) -> Result<()> {
    if epoch > published {
        return Err(Error::NotPublished { epoch, published });
    }
    if epoch < retention {
        return Err(Error::BeforeRetention { epoch, retention });
    }
    Ok(())
}

/// Refuses a question about the epochs `(after, through]` that the store
/// cannot answer: `through` not published or before the retention point, or
/// `after` after `through` or before the retention point.
pub fn check_span(after: Epoch, through: Epoch, published: Epoch, retention: Epoch) -> Result<()> {
    check_read(through, published, retention)?;
    if after > through {
        return Err(Error::Invalid(format!(
            "epoch {after} is after epoch {through}"
        )));
    }
    if after < retention {
        return Err(Error::BeforeRetention {
            epoch: after,
            retention,
        });
    }
    Ok(())
}

/// [`Store::versions`]' check: [`check_span`] with `after`, otherwise
/// [`check_read`].
pub fn check_versions(
    through: Epoch,
    after: Option<Epoch>,
    published: Epoch,
    retention: Epoch,
) -> Result<()> {
    match after {
        Some(a) => check_span(a, through, published, retention),
        None => check_read(through, published, retention),
    }
}

/// [`Store::prune`]'s check: refuses a point not yet published, and returns
/// whether the point moves, which it does only forward.
pub fn check_prune(before: Epoch, published: Epoch, retention: Epoch) -> Result<bool> {
    if before > published {
        return Err(Error::NotPublished {
            epoch: before,
            published,
        });
    }
    Ok(before > retention)
}

/// [`Store::plan_versions`]'s check: refuses `through` not yet published,
/// or `after` after it. Plan rows are never pruned.
pub fn check_plan_versions(through: Epoch, after: Option<Epoch>, published: Epoch) -> Result<()> {
    check_plan_read(through, published)?;
    match after {
        Some(a) if a > through => Err(Error::Invalid(format!(
            "plan versions after epoch {a}, which is after {through}"
        ))),
        _ => Ok(()),
    }
}

/// [`Store::plan`]'s check: refuses an epoch not yet published.
pub fn check_plan_read(epoch: Epoch, published: Epoch) -> Result<()> {
    if epoch > published {
        return Err(Error::NotPublished { epoch, published });
    }
    Ok(())
}

/// Refuses a publication of `epoch` onto a store at `published` whose
/// changes have another base, or whose new streams repeat an id or a name.
/// Whether a new stream's id or name is already in the store is the store's
/// to check.
pub fn check_publish(epoch: Epoch, published: Epoch, publication: &Publication) -> Result<()> {
    let (streams, changes) = (publication.streams, publication.changes);
    if epoch != published + 1 || changes.base() != published {
        return Err(Error::OutOfOrder {
            published,
            got: if epoch != published + 1 {
                epoch
            } else {
                changes.base() + 1
            },
        });
    }
    // Sets, not a scan of the streams before each: an activation adding
    // 270,000 instances adds 540,000 streams, and the scan took minutes.
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    for s in streams {
        if !ids.insert(s.id) || !names.insert(s.name.as_str()) {
            return Err(Error::StreamExists {
                id: s.id,
                name: s.name.clone(),
            });
        }
    }
    // A key written in the epoch that ends its stream would be visible at no
    // epoch at all. The driver gives a retirement an epoch of its own.
    if !publication.retiring.is_empty() {
        let changed = changes.streams();
        if let Some(id) = publication.retiring.iter().find(|id| changed.contains(id)) {
            return Err(Error::Invalid(format!(
                "epoch {epoch} both changes and retires stream {id}"
            )));
        }
    }
    Ok(())
}

/// The cursor `G` epoch `epoch` commits, given `before`, the cursor at the
/// epoch before it: `publication`'s, which must be from `before` to
/// `epoch`, or `before` when it sets none.
pub fn check_evaluated(epoch: Epoch, before: Epoch, publication: &Publication) -> Result<Epoch> {
    match publication.evaluated {
        None => Ok(before),
        Some(g) if before <= g && g <= epoch => Ok(g),
        Some(g) => Err(Error::Invalid(format!(
            "epoch {epoch} cannot move the evaluated cursor from {before} to {g}"
        ))),
    }
}

/// `requests` grouped by stream, each stream's intervals merged; empty
/// intervals are dropped.
pub fn by_stream(
    requests: impl IntoIterator<Item = (StreamId, Interval)>,
) -> BTreeMap<StreamId, IntervalSet> {
    let mut merged: BTreeMap<StreamId, IntervalSet> = BTreeMap::new();
    for (stream, interval) in requests {
        if !interval.is_empty() {
            merged.entry(stream).or_default().insert(interval);
        }
    }
    merged
}

/// The answer to [`Store::changed`] for one stream, from the times of the
/// keys that had a version begin or end: those times as points, coalesced to
/// [`CHANGED_POINTS`] intervals when there are more keys than that.
pub fn changed_from_touched(times: impl IntoIterator<Item = Time>) -> IntervalSet {
    let mut times: Vec<Time> = times.into_iter().collect();
    times.sort_unstable();
    times.dedup();
    let set: IntervalSet = times.iter().map(|&t| Interval::point(t)).collect();
    if times.len() > CHANGED_POINTS {
        set.coalesce(CHANGED_POINTS)
    } else {
        set
    }
}

/// The width of the buckets [`Store::changed_since`] groups a stream's
/// touched keys into, given how many versions were touched and the first
/// and last touched time: 1, for exact times, up to [`CHANGED_POINTS`]
/// versions, and otherwise the narrowest width that splits `[first, last]`
/// into at most [`CHANGED_POINTS`] buckets. Bucket `b` holds the times `t`
/// with `(t - first) / width == b`.
pub fn changed_width(versions: u64, first: Time, last: Time) -> i64 {
    if versions <= CHANGED_POINTS as u64 {
        return 1;
    }
    let span = last as i128 - first as i128 + 1;
    let buckets = CHANGED_POINTS as i128;
    ((span + buckets - 1) / buckets).max(1) as i64
}

/// [`Store::changed_since`]'s set for one stream, from the times of its
/// touched versions, one time for each: each bucket's hull, the buckets as
/// [`changed_width`] sets them. Every store answers with exactly this, so
/// the reference store can be compared with them.
pub fn changed_buckets(times: &[Time]) -> IntervalSet {
    let (Some(&first), Some(&last)) = (times.iter().min(), times.iter().max()) else {
        return IntervalSet::new();
    };
    let width = changed_width(times.len() as u64, first, last) as i128;
    let mut hulls: BTreeMap<i128, (Time, Time)> = BTreeMap::new();
    for &t in times {
        let hull = hulls
            .entry((t as i128 - first as i128) / width)
            .or_insert((t, t));
        *hull = (hull.0.min(t), hull.1.max(t));
    }
    hulls
        .into_values()
        .map(|(lo, hi)| Interval::new(lo, hi + 1))
        .collect()
}

/// Refuses a plan with activity bounds on a store that cannot hold them
/// ([`Store::holds_bounds`]): admission and preview, before the plan is
/// logged, and the store itself, before it is published.
pub fn check_bounds(store: &dyn Store, plan: &Plan) -> Result<()> {
    match plan.bounded() && !store.holds_bounds() {
        true => Err(Error::Invalid(
            "this store cannot hold instance activity bounds (active_from, active_until): \
             use a DuckDB store"
                .into(),
        )),
        false => Ok(()),
    }
}

/// Refuses a plan that is not valid, or that does not fit the streams:
/// every output must name a derived stream, and every bound stream must
/// exist and, if derived, be an output of the plan. `kind` gives the kind
/// of each named stream, as the store would hold them after the
/// publication's new streams, or `None` for a name it would not hold.
pub fn check_plan(plan: &Plan, kind: impl Fn(&str) -> Option<StreamKind>) -> Result<()> {
    plan.validate()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let outputs: BTreeSet<&str> = plan.outputs().map(|(stream, _, _)| stream).collect();
    for &stream in &outputs {
        match kind(stream) {
            Some(StreamKind::Derived) => {}
            Some(StreamKind::Source) => {
                return Err(Error::Invalid(format!(
                    "plan: output {stream:?} is a source stream"
                )));
            }
            None => {
                return Err(Error::Invalid(format!(
                    "plan: output {stream:?} does not exist"
                )));
            }
        }
    }
    for b in &plan.bindings {
        match kind(&b.stream) {
            Some(StreamKind::Source) => {}
            Some(StreamKind::Derived) if outputs.contains(b.stream.as_str()) => {}
            Some(StreamKind::Derived) => {
                return Err(Error::Invalid(format!(
                    "plan: {} binds {:?}, a derived stream no instance outputs",
                    b.instance, b.stream
                )));
            }
            None => {
                return Err(Error::Invalid(format!(
                    "plan: {} binds {:?}, which does not exist",
                    b.instance, b.stream
                )));
            }
        }
    }
    Ok(())
}

/// Number missing streams from `next`. Bound streams without an owner
/// become sources in name order. Derived outputs follow in template,
/// instance key and port order. Existing IDs never move.
///
/// Ask `known` only about names in the plan. Reject the allocation if
/// [`check_plan`] would refuse the plan with the new streams added.
pub fn plan_streams(
    plan: &Plan,
    known: impl Fn(&str) -> Option<StreamKind>,
    next: StreamId,
) -> Result<Vec<NewStream>> {
    let mut kinds: BTreeMap<&str, StreamKind> = BTreeMap::new();
    let mut wanted = BTreeMap::new();
    for (order, (stream, _, _)) in plan.outputs().enumerate() {
        wanted.insert(stream, (StreamKind::Derived, Some(order)));
    }
    for b in &plan.bindings {
        wanted
            .entry(b.stream.as_str())
            .or_insert((StreamKind::Source, None));
    }
    // Plan::outputs traverses the same ordered instance keys as the
    // build queue. Nearby IDs let DuckDB prune old native row groups
    // when a batch builds adjacent instances. Stable sort retains the
    // name order of the sources, which all have rank None.
    let mut wanted: Vec<_> = wanted.into_iter().collect();
    wanted.sort_by_key(|(_, (_, order))| *order);
    let mut id = next.0;
    let mut new = Vec::new();
    for (name, (kind, _)) in wanted {
        if let Some(exists) = known(name) {
            kinds.insert(name, exists);
            continue;
        }
        kinds.insert(name, kind);
        new.push(StreamInfo {
            id: StreamId(id),
            name: name.to_owned(),
            kind,
        });
        id = id
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("stream ids are exhausted".into()))?;
    }
    check_plan(plan, |name| kinds.get(name).copied())?;
    Ok(new)
}
