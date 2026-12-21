//! Explicit recomputation: a request to evaluate selected instances again
//! over anchor ranges, whether or not anything they read changed
//! (`docs/freshness.md`, "Recomputation").
//!
//! A recomputation is one more reason for the existing passes to evaluate
//! windows; it adds no engine of its own. Work moves through it in three
//! steps:
//!
//! ```text
//!   admission   Engine::recompute: the ranges are valid, the instances are
//!               in the pending plan; one durable request, one receipt
//!   applying    the driver's source epoch writes one Forced row per
//!               instance (apply): the ranges merged and cut to the
//!               instance's active interval, or the reason it is skipped
//!   evaluating  build passes take the remaining anchors a slice at a
//!               time and evaluate them as live work on the built side;
//!               every pass that evaluates an anchor at or after the
//!               request takes it out of `remaining` in its own commit
//! ```
//!
//! What a request has done is read back from its rows and the records
//! ([`status`]). Previews count the same selection without writing
//! anything ([`preview`]).

use crate::geometry::{Anchors, Interval, IntervalSet, Window};
use crate::plan::{Active, InstanceId};
use crate::query::Reason;
use crate::series::{
    Epoch, Forced, Recomputations, RecordError, Records, Request, RequestId, Sequence, Store,
};
use crate::{Error, Result, Snapshot};
use std::collections::{BTreeMap, BTreeSet};

/// Why `ranges` cannot select anything, if they cannot: none at all, or a
/// range whose start is not before its end. Open ends are
/// [`UNBOUNDED_START`](crate::geometry::UNBOUNDED_START) and
/// [`UNBOUNDED_END`](crate::geometry::UNBOUNDED_END).
pub(crate) fn check_ranges(ranges: &[Interval]) -> std::result::Result<(), String> {
    if ranges.is_empty() {
        return Err("no ranges were given: leave ranges out to recompute all of history".into());
    }
    if let Some(r) = ranges.iter().find(|r| r.start >= r.end) {
        return Err(format!(
            "the range starting at {} and ending at {} is empty: a start must be before its end",
            r.start, r.end
        ));
    }
    Ok(())
}

/// The anchors `ranges` select: their union, overlapping and touching
/// ranges merged and gaps kept, or all of time for `None`.
pub(crate) fn selected(ranges: Option<&[Interval]>) -> IntervalSet {
    match ranges {
        None => Interval::ALL.into(),
        Some(ranges) => ranges.iter().copied().collect(),
    }
}

/// The rows the source epoch `applied` writes for the recompute request
/// appended as `sequence`, under `plan`, the plan in force then, and
/// `records`, the records then.
///
/// Each instance gets the selected anchors within its active interval. One
/// that has failed is skipped, its failure left in place; one the ranges
/// miss gets nothing, and the reason. Admission checked that every
/// instance is in the plan; one that is not by now is skipped too.
pub(crate) fn apply(
    plan: &Active,
    records: &Records,
    applied: Epoch,
    sequence: Sequence,
    request: &RequestId,
    instances: &BTreeSet<InstanceId>,
    ranges: Option<&[Interval]>,
) -> Recomputations {
    let selected = selected(ranges);
    let mut rows = Recomputations::new();
    for id in instances {
        let empty = Forced {
            request: request.clone(),
            applied,
            requested: IntervalSet::new(),
            remaining: IntervalSet::new(),
            superseded: IntervalSet::new(),
            evaluated: 0,
            reason: None,
            skipped: false,
        };
        let row = match plan.instances.get(id) {
            None => Forced {
                reason: Some("it is not an instance of the plan in force".into()),
                skipped: true,
                ..empty
            },
            Some(instance) => {
                let requested = selected.intersect(&instance.active.into());
                match records.get(id).and_then(|r| r.error.as_ref()) {
                    Some(RecordError::Failed { kind, message, .. }) => Forced {
                        requested,
                        reason: Some(format!(
                            "it has failed ({kind}: {message}): retry it, then recompute it"
                        )),
                        skipped: true,
                        ..empty
                    },
                    None if requested.is_empty() => Forced {
                        reason: Some("the ranges are outside its active interval".into()),
                        skipped: true,
                        ..empty
                    },
                    None => Forced {
                        remaining: requested.clone(),
                        requested,
                        ..empty
                    },
                }
            }
        };
        rows.insert((sequence, id.clone()), row);
    }
    rows
}

/// How far a recompute request has got ([`crate::Engine::recomputation`]),
/// as of the latest published epoch.
#[derive(Clone, Debug, PartialEq)]
pub struct Recomputation {
    /// The identity it was sent under.
    pub request: RequestId,
    /// Its receipt's sequence in the log.
    pub sequence: Sequence,
    /// The epoch that applied it, once one has.
    pub applied: Option<Epoch>,
    /// The epoch this was read at.
    pub epoch: Epoch,
    /// Where the request as a whole stands.
    pub state: RecomputationState,
    /// Each instance it names.
    pub instances: BTreeMap<InstanceId, InstanceRecomputation>,
}

/// Where a recompute request stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecomputationState {
    /// Admitted and durable, not applied yet.
    Admitted,
    /// Applied, and an instance still has requested windows to evaluate.
    Pending,
    /// Every requested window was evaluated and its result published,
    /// whether or not it changed; or superseded by a plan change, or its
    /// instance skipped. Downstream repairs may still be going on.
    Complete,
    /// Requested windows remain that cannot be evaluated until a retry: an
    /// instance's own failure holds them, or a failed instance it reads.
    /// Nothing else is left to do. Reported only once live passes have
    /// evaluated every applied request, so a retry still on its way is not
    /// read as a failure.
    Failed,
}

/// Where one instance of a recompute request stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstanceState {
    /// Requested windows remain, and the passes are getting to them.
    Pending,
    /// Every requested window was evaluated and published.
    Complete,
    /// A plan change took away requested windows before they were
    /// evaluated (`reason`); the rest, if any, were evaluated.
    Superseded,
    /// It had failed when the request was applied, or the ranges miss its
    /// active interval (`reason`): nothing was forced.
    Skipped,
    /// Requested windows remain that a failure holds back: its own
    /// (`error`), or a failed instance it reads (`held_by`), and live
    /// passes have evaluated every applied request since.
    Failed,
    /// Requested windows remain that a pause holds back: its own
    /// template's, or that of an instance it reads (`held_by`). They wait
    /// for the resume; the request stays [`RecomputationState::Pending`].
    Paused,
}

/// What a recompute request did to one instance. Every set is of anchor
/// times: a window anchored in one is in it.
#[derive(Clone, Debug, PartialEq)]
pub struct InstanceRecomputation {
    /// Where it stands.
    pub state: InstanceState,
    /// The anchors requested of it: the ranges, merged, within its active
    /// interval when the request was applied.
    pub requested: IntervalSet,
    /// Those evaluated, and published, at or after the request.
    pub completed: IntervalSet,
    /// Those still to evaluate.
    pub remaining: IntervalSet,
    /// Those a plan change took away first.
    pub superseded: IntervalSet,
    /// Why it was skipped or superseded, or why nothing was requested.
    pub reason: Option<String>,
    /// For a failed instance holding its own work back, its failure.
    pub error: Option<RecordError>,
    /// For a failed instance held by others, the failed instances
    /// upstream.
    pub held_by: Vec<InstanceId>,
    /// How many windows were evaluated for it, and at most how many
    /// remain.
    pub windows: Windows,
}

/// Window counts of an [`InstanceRecomputation`]: an exact count of the
/// work done, and an estimate of the work left. Requested, completed and
/// superseded work is reported by anchor ranges, which do not change.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Windows {
    /// How many windows were evaluated toward the request, counted as the
    /// passes ran them (the row's `evaluated`, [`Forced`]). Exact, and fixed once
    /// nothing remains: readings, corrections, deletions and plan changes
    /// after that leave it as it is.
    pub evaluated: u64,
    /// At most how many windows remain: the remaining anchors on the grid
    /// between the first and last driving readings, from stored extents at
    /// the epoch reported. An estimate, which readings written meanwhile
    /// change. Zero once nothing remains; `None` while work remains for
    /// instant anchors or an instance no longer in the plan.
    pub remaining: Option<u64>,
}

/// The recompute request appended as `sequence`, sent as `request`, as of
/// `snapshot`, the latest published epoch. `counted` adds window counts,
/// which read extents; a wait leaves them out.
///
/// Refused with [`Error::NotFound`] when the sequence is not a recompute
/// request: not accepted, or another kind.
pub(crate) fn status(
    snapshot: &Snapshot,
    store: &dyn Store,
    sequence: Sequence,
    counted: bool,
) -> Result<Recomputation> {
    let not_found = || Error::NotFound(format!("request {sequence} is not a recomputation"));
    // The rows, written by the epoch that applies the request; before
    // that, the request in the log. The driver may apply it between the
    // two reads, deleting its payload, so the rows are read again.
    let mut rows = store.recomputation(sequence)?;
    if rows.is_empty() {
        if let Some(admitted) = admitted(snapshot, store, sequence)? {
            return Ok(admitted);
        }
        rows = store.recomputation(sequence)?;
    }
    let applied = store.epochs_of(&[sequence])?[0];
    let Some(((_, _), first)) = rows.iter().next() else {
        // A finished request's rows go once retention passes the epoch that
        // applied it; any other applied request has rows from that epoch.
        let pruned = applied.is_some_and(|e| e < store.retention().unwrap_or(0));
        return match pruned {
            true => Err(Error::NotFound(format!(
                "request {sequence} finished, and retention has passed the epoch that \
                 applied it: what it did is no longer kept"
            ))),
            false => Err(not_found()),
        };
    };
    let request = first.request.clone();
    let applied = applied.unwrap_or(first.applied);
    let epoch = snapshot.epoch();
    let plan = store.active(epoch)?;
    let records = store.maintenance(epoch)?;
    // The evaluator reads a request's rows from the pass over the epoch
    // that applied it on; until then they wait as they were written. A
    // failure is final only once live passes have reached the last source
    // epoch: a retry applied after it is not evaluated yet, and the record
    // it clears still carries the error.
    let cursor = snapshot.evaluated()?;
    let latest = store.epochs_of(&[snapshot.applied()])?[0].unwrap_or(0);
    let settled = cursor >= applied.max(latest);
    let waiting: Vec<&InstanceId> = rows
        .iter()
        .filter(|(_, r)| r.pending())
        .map(|((_, id), _)| id)
        .collect();
    let behind = snapshot.behind_of(&plan, &records, Some(waiting))?;
    let paused = store.pauses(epoch)?;
    let mut reach = Reach::new(store, epoch, &plan, counted)?;
    let mut instances = BTreeMap::new();
    for ((_, id), row) in &rows {
        let completed = match row.skipped {
            true => IntervalSet::new(),
            false => row
                .requested
                .subtract(&row.remaining)
                .subtract(&row.superseded),
        };
        let (mut error, mut held_by) = (None, Vec::new());
        let state = if row.skipped {
            InstanceState::Skipped
        } else if row.pending() && paused.contains_key(&id.template) {
            InstanceState::Paused
        } else if row.pending() {
            match (settled, behind.get(id)) {
                (true, Some(b)) if !row.remaining.intersect(&from(b.frontier)).is_empty() => {
                    match &b.reason {
                        Reason::Error(e) => {
                            error = Some(e.clone());
                            InstanceState::Failed
                        }
                        Reason::Held { by }
                            if !by.is_empty()
                                && by
                                    .iter()
                                    .all(|h| records.get(h).is_some_and(|r| r.error.is_some())) =>
                        {
                            held_by = by.clone();
                            InstanceState::Failed
                        }
                        Reason::Held { by }
                            if by.iter().any(|h| paused.contains_key(&h.template)) =>
                        {
                            held_by = (by.iter())
                                .filter(|h| paused.contains_key(&h.template))
                                .cloned()
                                .collect();
                            InstanceState::Paused
                        }
                        _ => InstanceState::Pending,
                    }
                }
                _ => InstanceState::Pending,
            }
        } else if !row.superseded.is_empty() {
            InstanceState::Superseded
        } else {
            InstanceState::Complete
        };
        // Only the work left is estimated, from extents now; the work done
        // was counted as it ran.
        let remaining = match row.pending() {
            true => reach.count(id, [&row.remaining])?.map(|[n]| n),
            false => Some(0),
        };
        instances.insert(
            id.clone(),
            InstanceRecomputation {
                state,
                requested: row.requested.clone(),
                completed,
                remaining: row.remaining.clone(),
                superseded: row.superseded.clone(),
                reason: row.reason.clone(),
                error,
                held_by,
                windows: Windows {
                    evaluated: row.evaluated,
                    remaining,
                },
            },
        );
    }
    let states = || instances.values().map(|i| i.state);
    let state = if states().any(|s| matches!(s, InstanceState::Pending | InstanceState::Paused)) {
        RecomputationState::Pending
    } else if states().any(|s| s == InstanceState::Failed) {
        RecomputationState::Failed
    } else {
        RecomputationState::Complete
    };
    Ok(Recomputation {
        request,
        sequence,
        applied: Some(applied),
        epoch,
        state,
        instances,
    })
}

/// The recompute request appended as `sequence` while it is still in the
/// log, not applied: every instance pending over the ranges as sent.
/// `None` when the log does not hold it.
fn admitted(
    snapshot: &Snapshot,
    store: &dyn Store,
    sequence: Sequence,
) -> Result<Option<Recomputation>> {
    let pending = store.pending(sequence.saturating_sub(1), 1)?;
    let Some((
        seq,
        Request::Recompute {
            request,
            instances,
            ranges,
        },
    )) = pending.into_iter().next()
    else {
        return Ok(None);
    };
    if seq != sequence {
        return Ok(None);
    }
    let requested = selected(ranges.as_deref());
    let instances = instances
        .into_iter()
        .map(|id| {
            let row = InstanceRecomputation {
                state: InstanceState::Pending,
                requested: requested.clone(),
                completed: IntervalSet::new(),
                remaining: requested.clone(),
                superseded: IntervalSet::new(),
                reason: None,
                error: None,
                held_by: Vec::new(),
                windows: Windows::default(),
            };
            (id, row)
        })
        .collect();
    Ok(Some(Recomputation {
        request,
        sequence,
        applied: None,
        epoch: snapshot.epoch(),
        state: RecomputationState::Admitted,
        instances,
    }))
}

/// The anchors from `t` on.
fn from(t: crate::geometry::Time) -> IntervalSet {
    Interval::new(t, crate::geometry::UNBOUNDED_END).into()
}

/// Where each instance's windows can exist, on a grid, from the extents of
/// its driving streams, read once per instance as counts ask.
struct Reach<'a> {
    store: &'a dyn Store,
    epoch: Epoch,
    plan: &'a Active,
    streams: Option<std::sync::Arc<crate::series::Streams>>,
    found: BTreeMap<InstanceId, Option<(Window, IntervalSet)>>,
}

impl<'a> Reach<'a> {
    /// Counts at `epoch` under `plan`, or none at all unless `counted`.
    fn new(store: &'a dyn Store, epoch: Epoch, plan: &'a Active, counted: bool) -> Result<Self> {
        let streams = match counted {
            true => Some(store.streams()?.at(epoch)),
            false => None,
        };
        Ok(Self {
            store,
            epoch,
            plan,
            streams,
            found: BTreeMap::new(),
        })
    }

    /// At most how many windows of `id` are anchored in each of `sets`:
    /// grid anchors between the first and last readings of its driving
    /// streams, so gaps in the readings count too.
    fn count<const N: usize>(
        &mut self,
        id: &InstanceId,
        sets: [&IntervalSet; N],
    ) -> Result<Option<[u64; N]>> {
        let Some(streams) = &self.streams else {
            return Ok(None);
        };
        if !self.found.contains_key(id) {
            let reach = reach(self.store, self.epoch, self.plan, streams, id)?;
            self.found.insert(id.clone(), reach);
        }
        let Some((window, reached)) = &self.found[id] else {
            return Ok(None);
        };
        Ok(Some(
            sets.map(|set| anchors(window, &set.intersect(reached))),
        ))
    }
}

/// The grid window of `id` and the anchors its driving readings reach;
/// `None` for instant anchors or an instance not in `plan`.
fn reach(
    store: &dyn Store,
    epoch: Epoch,
    plan: &Active,
    streams: &crate::series::Streams,
    id: &InstanceId,
) -> Result<Option<(Window, IntervalSet)>> {
    let (Some(instance), Some(template)) =
        (plan.instances.get(id), plan.templates.get(&id.template))
    else {
        return Ok(None);
    };
    let window = template.window;
    if !matches!(window.anchors(), Anchors::Grid { .. }) {
        return Ok(None);
    }
    let mut reached = IntervalSet::new();
    for b in plan.bindings_of(id) {
        let role = template.roles[&b.role].role();
        let Some(stream) = streams.id(&b.stream).filter(|_| role.driving) else {
            continue;
        };
        for e in store.extent(epoch, Some(&[stream]), b.span, None)? {
            let readings = Interval::new(e.first, e.last.saturating_add(1));
            reached.insert(window.readers(&role, readings));
        }
    }
    Ok(Some((window, reached.intersect(&instance.active.into()))))
}

/// How many anchors of `window`'s grid lie in `set`.
pub(crate) fn anchors(window: &Window, set: &IntervalSet) -> u64 {
    set.iter()
        .map(|i| window.anchors_in(*i).map_or(0, |r| r.len()))
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{UNBOUNDED_END, UNBOUNDED_START};

    #[test]
    fn ranges_are_checked_then_merged_with_gaps_kept() {
        assert!(check_ranges(&[]).is_err());
        assert!(check_ranges(&[Interval::new(5, 5)]).is_err());
        assert!(check_ranges(&[Interval::new(6, 5)]).is_err());
        assert!(check_ranges(&[Interval::new(UNBOUNDED_START, UNBOUNDED_END)]).is_ok());
        let merged = selected(Some(&[
            Interval::new(20, 30),
            Interval::new(0, 10),
            Interval::new(10, 12),
            Interval::new(25, 40),
        ]));
        assert_eq!(
            merged.intervals(),
            &[Interval::new(0, 12), Interval::new(20, 40)]
        );
        assert_eq!(selected(None).intervals(), &[Interval::ALL]);
    }
}
