//! The storage interface every backend implements.

use crate::changes::Changes;
use crate::error::{Error, Result};
use crate::types::{Epoch, NewStream, StreamId, StreamInfo};
use arrow_array::RecordBatch;
use escapement_geometry::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START};
use std::collections::BTreeMap;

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

/// Published readings and their versions, in a database or in memory.
///
/// Every read is as of an epoch between the retention point and the
/// published epoch, and returns one record batch in the shape
/// [`batch`](crate::batch) describes. Reads never see an epoch partly.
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

    /// Publishes `epoch`, which must be the published epoch plus one, in one
    /// transaction: adds `streams`, ends the published versions `changes`
    /// lists, and begins its new ones. An epoch with no changes still
    /// publishes. Refuses changes worked out against another snapshot.
    fn publish(&self, epoch: Epoch, streams: &[NewStream], changes: &Changes) -> Result<()>;

    /// Deletes the versions that ended at or before `before`, and makes it
    /// the retention point. Current values are untouched. A point earlier
    /// than the present one changes nothing.
    fn prune(&self, before: Epoch) -> Result<()>;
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

/// Refuses a publication of `epoch` with `changes` onto a store at
/// `published`, or one whose new streams repeat an id or a name. Whether a
/// new stream's id or name is already in the store is the store's to check.
pub fn check_publish(
    epoch: Epoch,
    published: Epoch,
    streams: &[NewStream],
    changes: &Changes,
) -> Result<()> {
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
