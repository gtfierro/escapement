//! Reads of the epoch being built: its [`Changes`] laid over the published
//! snapshot of any [`Store`].
//!
//! A window evaluated inside an epoch must see that epoch's changes. The
//! backends never see `Changes` on a read; these functions read the base
//! epoch from the store and lay the changes over the result.

use crate::geometry::{Interval, IntervalSet};
use crate::plan::Plan;
use crate::series::batch::{
    EdgeRow, Extent, Reading, edges_batch, edges_rows, extent_batch, extent_rows, readings_batch,
    readings_rows,
};
use crate::series::changes::{Changes, Op};
use crate::series::error::{Error, Result};
use crate::series::store::{Edge, End, LatestRequest, Publication, Store, by_stream, plan_streams};
use crate::series::types::{Epoch, Key, NewStream, StreamId, Value};
use arrow_array::RecordBatch;
use std::collections::{BTreeMap, BTreeSet};

/// A snapshot to read: a published epoch, or the epoch being built on top of
/// one.
#[derive(Clone, Copy, Debug)]
pub struct View<'a> {
    /// The published epoch read from the store.
    pub epoch: Epoch,
    /// The changes laid over it, whose base must be `epoch`.
    pub changes: Option<&'a Changes>,
}

impl<'a> View<'a> {
    /// A published epoch.
    pub const fn published(epoch: Epoch) -> Self {
        Self {
            epoch,
            changes: None,
        }
    }

    /// The epoch being built: `changes` over their base.
    pub fn building(changes: &'a Changes) -> Self {
        Self {
            epoch: changes.base(),
            changes: Some(changes),
        }
    }

    fn overlay(&self) -> Result<Option<&'a Changes>> {
        match self.changes {
            Some(c) if c.base() != self.epoch => Err(Error::Invalid(format!(
                "changes on top of epoch {} cannot be read over epoch {}",
                c.base(),
                self.epoch
            ))),
            Some(c) if c.is_empty() => Ok(None),
            other => Ok(other),
        }
    }
}

/// [`Store::range`] through a view.
pub fn range(
    store: &dyn Store,
    view: &View,
    requests: &[(StreamId, Interval)],
) -> Result<RecordBatch> {
    let stored = store.range(view.epoch, requests)?;
    let Some(changes) = view.overlay()? else {
        return Ok(stored);
    };
    if !requests
        .iter()
        .any(|&(s, i)| changes.range(s, i).next().is_some())
    {
        return Ok(stored);
    }
    let mut rows: BTreeMap<Key, Value> = readings_rows(&stored)?
        .into_iter()
        .map(|r| (r.key(), r.value))
        .collect();
    for &(stream, interval) in requests {
        for (key, change) in changes.range(stream, interval) {
            match &change.after {
                Some(v) => rows.insert(*key, v.clone()),
                None => rows.remove(key),
            };
        }
    }
    let rows: Vec<Reading> = rows.into_iter().map(|(k, v)| Reading::new(k, v)).collect();
    Ok(readings_batch(&rows))
}

/// [`Store::edges`] through a view.
pub fn edges(store: &dyn Store, view: &View, requests: &[Edge]) -> Result<RecordBatch> {
    let Some(changes) = view.overlay()?.filter(|c| {
        requests
            .iter()
            .any(|e| c.range(e.stream, e.interval).next().is_some())
    }) else {
        return store.edges(view.epoch, requests);
    };
    // The answer to a request is the first `limit` readings, from its end, of
    // the stored readings that the epoch does not alter, together with the
    // epoch's new values. Walk the changes from that end until `limit` new
    // values are seen. Every stored reading the epoch alters before that
    // point is discarded, so the store is asked for that many more.
    let mut puts: Vec<Vec<Reading>> = Vec::with_capacity(requests.len());
    let mut asked: Vec<Edge> = Vec::with_capacity(requests.len());
    for edge in requests {
        let in_range = changes.range(edge.stream, edge.interval);
        let walk: Box<dyn Iterator<Item = (&Key, &crate::series::Change)>> = match edge.end {
            End::Newest => Box::new(in_range.rev()),
            End::Oldest => Box::new(in_range),
        };
        let mut found = Vec::new();
        let mut discarded = 0u64;
        for (key, change) in walk {
            if found.len() as u64 >= edge.limit {
                break;
            }
            if change.before.is_some() {
                discarded += 1;
            }
            if let Some(value) = &change.after {
                found.push(Reading::new(*key, value.clone()));
            }
        }
        puts.push(found);
        asked.push(Edge {
            limit: edge.limit.saturating_add(discarded),
            ..*edge
        });
    }
    let stored = edges_rows(&store.edges(view.epoch, &asked)?, &asked)?;
    let mut by_request: Vec<Vec<Reading>> = vec![Vec::new(); requests.len()];
    for row in stored {
        if changes.get(&row.reading.key()).is_none() {
            by_request[row.request as usize].push(row.reading);
        }
    }
    let mut rows = Vec::new();
    for (i, (edge, (kept, new))) in requests
        .iter()
        .zip(by_request.into_iter().zip(puts))
        .enumerate()
    {
        let mut merged: Vec<Reading> = kept.into_iter().chain(new).collect();
        merged.sort_by_key(|r| r.time);
        if edge.end == End::Newest {
            merged.reverse();
        }
        merged.truncate(usize::try_from(edge.limit).unwrap_or(usize::MAX));
        rows.extend(merged.into_iter().map(|reading| EdgeRow {
            request: i as u32,
            reading,
        }));
    }
    Ok(edges_batch(&rows))
}

/// The latest reading for each request, through a view. An edges batch with
/// at most one row per request.
pub fn latest(store: &dyn Store, view: &View, requests: &[LatestRequest]) -> Result<RecordBatch> {
    let edges_asked: Vec<Edge> = requests.iter().map(LatestRequest::edge).collect();
    edges(store, view, &edges_asked)
}

/// [`Store::extent`] through a view.
pub fn extent(
    store: &dyn Store,
    view: &View,
    streams: Option<&[StreamId]>,
    interval: Interval,
) -> Result<RecordBatch> {
    let stored = store.extent(view.epoch, streams, interval)?;
    let Some(changes) = view.overlay()? else {
        return Ok(stored);
    };
    let mut extents: BTreeMap<StreamId, Extent> = extent_rows(&stored)?
        .into_iter()
        .map(|e| (e.stream, e))
        .collect();
    let wanted: Option<BTreeSet<StreamId>> = streams.map(|s| s.iter().copied().collect());
    let altered: Vec<StreamId> = changes
        .streams()
        .into_iter()
        .filter(|s| wanted.as_ref().is_none_or(|w| w.contains(s)))
        .filter(|s| changes.range(*s, interval).next().is_some())
        .collect();
    // For each altered stream: the new count, and its first and last
    // readings through the view.
    let mut asked = Vec::with_capacity(altered.len() * 2);
    for &stream in &altered {
        for end in [End::Oldest, End::Newest] {
            asked.push(Edge {
                stream,
                interval,
                limit: 1,
                end,
            });
        }
    }
    let ends = edges_rows(&edges(store, view, &asked)?, &asked)?;
    let mut first_last: BTreeMap<StreamId, (Option<i64>, Option<i64>)> = BTreeMap::new();
    for row in ends {
        let entry = first_last.entry(row.reading.stream).or_default();
        if asked[row.request as usize].end == End::Oldest {
            entry.0 = Some(row.reading.time);
        } else {
            entry.1 = Some(row.reading.time);
        }
    }
    for stream in altered {
        let stored_count = extents.get(&stream).map_or(0, |e| e.count);
        let (mut removed, mut added) = (0u64, 0u64);
        for (_, change) in changes.range(stream, interval) {
            removed += u64::from(change.before.is_some());
            added += u64::from(change.after.is_some());
        }
        let count = stored_count + added - removed;
        match first_last.get(&stream) {
            Some(&(Some(first), Some(last))) if count > 0 => {
                extents.insert(
                    stream,
                    Extent {
                        stream,
                        count,
                        first,
                        last,
                    },
                );
            }
            _ => {
                extents.remove(&stream);
            }
        }
    }
    let rows: Vec<Extent> = extents.into_values().collect();
    Ok(extent_batch(&rows))
}

/// The times of each stream whose readings differ between the view and
/// epoch `after`: [`Store::changed`] up to the view's epoch, and the
/// changes of the epoch being built.
pub fn changed(
    store: &dyn Store,
    view: &View,
    streams: &[StreamId],
    after: Epoch,
) -> Result<Vec<IntervalSet>> {
    // Nothing published changes after the view's own epoch.
    let mut sets = if after == view.epoch {
        vec![IntervalSet::new(); streams.len()]
    } else {
        store.changed(streams, after, view.epoch)?
    };
    if let Some(changes) = view.overlay()? {
        for (set, stream) in sets.iter_mut().zip(streams) {
            *set = set.union(&changes.changed(*stream));
        }
    }
    Ok(sets)
}

/// Applies `ops` to `changes`, reading the published readings they touch
/// from `store` at the changes' base epoch.
///
/// Each stream's touched intervals are read as at most [`READ_INTERVALS`]
/// intervals, the smallest gaps between them filled: a correction of ninety
/// days of minutes is one read, not 129,600. The readings in the gaps are
/// ignored.
pub fn apply(store: &dyn Store, changes: &mut Changes, ops: &[Op]) -> Result<()> {
    if ops.is_empty() {
        return Ok(());
    }
    let read: Vec<(StreamId, Interval)> = by_stream(Changes::touched(ops))
        .into_iter()
        .flat_map(|(stream, set)| {
            set.coalesce(READ_INTERVALS)
                .into_iter()
                .map(move |interval| (stream, interval))
        })
        .collect();
    let published = store.range(changes.base(), &read)?;
    changes.apply(ops, &published)
}

/// The most intervals of one stream [`apply`] reads.
pub const READ_INTERVALS: usize = 64;

/// Builds the next epoch from `ops` and publishes it, adding `streams`.
/// Returns the epoch published.
pub fn apply_and_publish(store: &dyn Store, streams: &[NewStream], ops: &[Op]) -> Result<Epoch> {
    let base = store.published()?;
    let mut changes = Changes::new(base);
    apply(store, &mut changes, ops)?;
    store.publish(base + 1, &Publication::new(streams, &changes))?;
    Ok(base + 1)
}

/// Publishes an epoch with no readings that activates `plan`, adding the
/// streams it needs ([`plan_streams`]) numbered after the highest id in the
/// store. Returns the epoch published.
pub fn activate(store: &dyn Store, plan: &Plan) -> Result<Epoch> {
    let base = store.published()?;
    let known = store.streams()?;
    let next = known.last().map_or(0, |s| s.id.0 + 1);
    let streams = plan_streams(plan, &known, StreamId(next))?;
    let changes = Changes::new(base);
    store.publish(
        base + 1,
        &Publication::new(&streams, &changes).activating(plan),
    )?;
    Ok(base + 1)
}
