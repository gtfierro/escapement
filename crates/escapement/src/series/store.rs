//! The storage interface every backend implements.

use crate::geometry::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{InstanceId, Plan};
use crate::series::batch::Reading;
use crate::series::changes::Changes;
use crate::series::error::{Error, Result};
use crate::series::log::{
    Catalog, Entry, EpochNote, EpochRecord, Module, Request, RequestId, Sequence,
};
use crate::series::maintenance::{RecordChanges, Records, Staging};
use crate::series::memory::PlanHistory;
use crate::series::types::{Epoch, NewStream, StreamId, StreamInfo, StreamKind};
use arrow_array::RecordBatch;
use std::collections::{BTreeMap, BTreeSet};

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

/// A row's place in the change feed, [`Store::feed`]. The feed is ordered
/// by these fields in turn: by epoch, then stream, then time, and a version
/// ending before one beginning. Within an epoch a key has at most one of
/// each, so a key names one row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FeedKey {
    /// The epoch the version began or ended in.
    pub epoch: Epoch,
    /// The stream.
    pub stream: StreamId,
    /// The event time.
    pub time: Time,
    /// Whether the version began then, rather than ended.
    pub began: bool,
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
    /// The instances whose staged refreshes the epoch publishes. Their
    /// rows are already in `changes`; the store removes the staged
    /// refreshes.
    pub applied: &'a [InstanceId],
    /// The last request the epoch applies; it applies every pending one up
    /// to it. `None` applies none.
    pub through: Option<Sequence>,
    /// What the publisher notes in the epoch's record.
    pub note: Option<&'a EpochNote>,
}

static NO_RECORDS: RecordChanges = BTreeMap::new();

impl<'a> Publication<'a> {
    /// Adds `streams` and publishes `changes`, keeping the active plan.
    pub const fn new(streams: &'a [NewStream], changes: &'a Changes) -> Self {
        Self {
            streams,
            changes,
            plan: None,
            records: &NO_RECORDS,
            applied: &[],
            through: None,
            note: None,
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

    /// The same publication, also removing the staged refreshes of
    /// `applied`, whose rows `changes` holds.
    pub const fn applying(self, applied: &'a [InstanceId]) -> Self {
        Self { applied, ..self }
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
}

/// Published readings and their versions, in a database or in memory.
///
/// Every read is as of an epoch between the retention point and the
/// published epoch, and returns one record batch in the shape
/// [`batch`](crate::series::batch) describes. Reads never see an epoch partly.
///
/// One caller publishes; any number read at once.
pub trait Store: Send + Sync {
    /// The latest published epoch. 0 for an empty store.
    fn published(&self) -> Result<Epoch>;

    /// Reads before this epoch are refused. 0 until the store is pruned.
    fn retention(&self) -> Result<Epoch>;

    /// Every stream, ordered by id.
    fn streams(&self) -> Result<Vec<StreamInfo>>;

    /// The id of each named stream, or `None` for a name not in the store.
    fn stream_ids(&self, names: &[&str]) -> Result<Vec<Option<StreamId>>>;

    /// The readings of each stream in its intervals, as of `epoch`. A
    /// readings batch; a reading several requests cover appears once.
    fn range(&self, epoch: Epoch, requests: &[(StreamId, Interval)]) -> Result<RecordBatch>;

    /// For each request, the first or last `limit` readings of its stream in
    /// its interval, as of `epoch`. An edges batch; a request with no
    /// readings has no rows.
    fn edges(&self, epoch: Epoch, requests: &[Edge]) -> Result<RecordBatch>;

    /// For each stream with a reading in `interval` as of `epoch`: the
    /// count, and the first and last time. With no streams named, every
    /// stream. An extent batch.
    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> Result<RecordBatch>;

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

    /// Every version the snapshot at `through` can see, with keys in
    /// `interval`. A version that ends after `through` is reported with no
    /// `until`. With `after`, only versions that began or ended in
    /// `(after, through]`: the change feed. A versions batch.
    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<RecordBatch>;

    /// The change feed of the epochs `(after, through]`: a row for each
    /// version that began in them and one for each that ended in them, so
    /// that a version that did both has two. Ordered by [`FeedKey`]. With
    /// `from`, only the rows after it; then `skip` rows are passed over,
    /// and at most `limit` returned. A feed batch. Refuses what
    /// [`check_feed`] refuses.
    fn feed(
        &self,
        after: Epoch,
        through: Epoch,
        from: Option<FeedKey>,
        skip: u64,
        limit: u64,
    ) -> Result<RecordBatch>;

    /// Publishes `epoch`, which must be the published epoch plus one, in one
    /// transaction: adds the publication's streams, ends the published
    /// versions its changes list, begins their new ones, activates its
    /// plan, sets and clears its records, removes the staged refreshes it
    /// applies and those of every instance its plan removes, marks the
    /// requests it applies applied and deletes their payloads, and adds the
    /// epoch's [`EpochRecord`]. An epoch with no changes still publishes.
    /// Refuses changes worked out against another snapshot, a plan
    /// [`check_plan`] refuses against the streams as they would be, records
    /// [`check_records`] refuses, an applied refresh that is not staged, and
    /// requests [`check_through`] refuses.
    ///
    /// [`check_records`]: crate::series::check_records
    /// [`check_through`]: crate::series::check_through
    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()>;

    /// The plan active at `epoch`: the empty plan at epoch 0. Any published
    /// epoch can be read, even before the retention point, because pruning
    /// removes no plan rows.
    fn plan(&self, epoch: Epoch) -> Result<Plan>;

    /// Every row the plan tables have held that the snapshot at `through`
    /// can see, with its epochs; a row that ends after `through` has no
    /// `until`. With `after`, only the rows that began or ended in
    /// `(after, through]`: the plan's change feed. Each table sorted.
    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory>;

    /// Deletes the versions that ended at or before `before`, and makes it
    /// the retention point. Current values are untouched, and so are the
    /// plan, the records and staged refreshes. A point earlier than the
    /// present one changes nothing.
    fn prune(&self, before: Epoch) -> Result<()>;

    /// The maintenance records as of `epoch`. Any published epoch can be
    /// read, even before the retention point, because pruning removes no
    /// records.
    fn maintenance(&self, epoch: Epoch) -> Result<Records>;

    /// The progress of every staged refresh.
    fn staging(&self) -> Result<BTreeMap<InstanceId, Staging>>;

    /// The rows staged for `instance`, a readings batch: empty when it has
    /// no staged refresh.
    fn staged(&self, instance: &InstanceId) -> Result<RecordBatch>;

    /// Adds `rows` to the staged refresh of `instance`, replacing any staged
    /// row with the same key, and sets its progress to `staging`, in one
    /// transaction. Starts a staged refresh if there is none. Refuses what
    /// [`check_stage`] refuses against the plan active at the published
    /// epoch.
    ///
    /// [`check_stage`]: crate::series::check_stage
    fn stage(&self, instance: &InstanceId, staging: &Staging, rows: &[Reading]) -> Result<()>;

    /// Removes the staged refresh of `instance`, if it has one.
    fn discard(&self, instance: &InstanceId) -> Result<()>;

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
pub fn check_feed(after: Epoch, through: Epoch, published: Epoch, retention: Epoch) -> Result<()> {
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

/// [`Store::versions`]' check: [`check_feed`] with `after`, otherwise
/// [`check_read`].
pub fn check_versions(
    through: Epoch,
    after: Option<Epoch>,
    published: Epoch,
    retention: Epoch,
) -> Result<()> {
    match after {
        Some(a) => check_feed(a, through, published, retention),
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
    for (i, s) in streams.iter().enumerate() {
        if streams[..i]
            .iter()
            .any(|t| t.id == s.id || t.name == s.name)
        {
            return Err(Error::StreamExists {
                id: s.id,
                name: s.name.clone(),
            });
        }
    }
    Ok(())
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

/// The streams `plan` needs that `known` lacks, numbered from `next`: each
/// output as a derived stream, and each other bound stream as a source
/// stream, in name order. Refuses a plan that [`check_plan`] would refuse
/// with them added.
pub fn plan_streams(plan: &Plan, known: &[StreamInfo], next: StreamId) -> Result<Vec<NewStream>> {
    let mut kinds: BTreeMap<&str, StreamKind> =
        known.iter().map(|s| (s.name.as_str(), s.kind)).collect();
    let mut wanted: BTreeMap<&str, StreamKind> = BTreeMap::new();
    for (stream, _, _) in plan.outputs() {
        wanted.insert(stream, StreamKind::Derived);
    }
    for b in &plan.bindings {
        wanted.entry(&b.stream).or_insert(StreamKind::Source);
    }
    let mut id = next.0;
    let mut new = Vec::new();
    for (name, kind) in wanted {
        if kinds.contains_key(name) {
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
