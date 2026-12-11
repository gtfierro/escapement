//! The epoch driver: takes pending requests in log order and publishes
//! their source epoch, with the requests it applies and its note. It
//! evaluates nothing and reads no plan for a write: the evaluator's next
//! pass brings the derived streams to the epoch (`crate::evaluator`).
//!
//! An epoch takes up to `epoch_requests` requests, and writes while their
//! rows come to at most an eighth of `pass_rows`, the most keys one live
//! pass reads (`compose`). An activation ends the epoch's requests, so
//! that the writes after it are checked against the plan it activates;
//! retries join, as names in the epoch's note. A fault
//! publishes nothing: the requests stay pending, and the driver tries
//! again after a pause that doubles up to `fault_backoff`, or sooner when
//! a request is accepted.
//!
//! With `history_epochs` set, each publication is followed by a prune that
//! keeps that many epochs, on this thread before the next epoch begins.

use crate::geometry::Interval;
use crate::plan::{InstanceId, Json, Plan};
use crate::series::{
    Changes, Epoch, EpochNote, NewStream, Op, Publication, Request, Sequence, StreamId, StreamInfo,
    StreamKind, view,
};
use crate::{Error, Result, Shared, State, now};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// Tells the evaluator the driver has stopped, however its thread ends, so
/// that a drain's evaluator stops once it has caught up.
struct Stopped<'a>(&'a Shared);

impl Drop for Stopped<'_> {
    fn drop(&mut self) {
        self.0.state().driving = false;
        self.0.changed.notify_all();
    }
}

/// The driver's thread.
pub(crate) fn run(shared: &Shared) {
    let _stopped = Stopped(shared);
    let mut pause = Duration::ZERO;
    // After a fault: when to try again, and what was accepted then.
    let mut fault: Option<(Instant, u64)> = None;
    loop {
        let pending_log = |s: &State| s.status.accepted > s.status.applied;
        // Draining tries a paused epoch once more, at once.
        let due = |s: &State| match fault {
            None => pending_log(s),
            Some((_, accepted)) => s.closing.is_some() || s.status.accepted > accepted,
        };
        let (state, _) =
            shared.wait_until(fault.map(|(at, _)| at), |s| s.closing.is_some() || due(s));
        match state.closing {
            Some(false) => return,
            Some(true) if !pending_log(&state) => return,
            _ => {}
        }
        drop(state);
        if step(shared).is_ok() {
            pause = Duration::ZERO;
            fault = None;
            continue;
        }
        // `step` recorded the fault, which a drain then returns.
        let state = shared.state();
        if state.closing.is_some() {
            return;
        }
        pause = (pause * 2)
            .max(Duration::from_millis(10))
            .min(shared.settings.fault_backoff);
        fault = Some((Instant::now() + pause, state.status.accepted));
    }
}

/// Publishes one source epoch: the epoch, or `None` with nothing
/// pending. A fault is recorded in the state, and returned.
pub(crate) fn step(shared: &Shared) -> Result<Option<Epoch>> {
    // One epoch publishes at a time: the evaluator commits under the same
    // lock, and callers of a manual engine may step at once.
    let _one = shared.stepping.lock().unwrap_or_else(|e| e.into_inner());
    let result = publish(shared);
    let mut state = shared.state();
    match &result {
        Ok(Some((epoch, through, catalog, backfilling))) => {
            state.status.published = *epoch;
            state.status.applied = *through;
            state.status.fault = None;
            // The evaluator wakes for it, and runs its live pass at once,
            // pausing a build pass in progress.
            state.last_source = *epoch;
            if let Some(backfilling) = backfilling {
                state.status.backfilling = backfilling.clone();
            }
            state.catalog.clone_from(catalog);
        }
        Ok(None) => state.status.fault = None,
        Err(e) => state.status.fault = Some(e.to_string()),
    }
    drop(state);
    // Retention follows publication before waking waiters so a caller
    // waiting on `snapshot_after` does not pin the pre-prune retention floor
    // across its lookup and prevent this epoch from pruning. Holding
    // `stepping` through it keeps the next epoch from starting until the
    // history the last one ended is gone.
    if matches!(result, Ok(Some(_))) {
        shared.retain();
    }
    shared.changed.notify_all();
    result.map(|r| r.map(|(epoch, ..)| epoch))
}

/// The requests one epoch applies, from those pending, in order: up to an
/// activation or a catalog, which ends the epoch, and while the keys the
/// writes name come to at most `keys`.
///
/// `keys` is the evaluator's read point unit (`repair::Settings::pass_keys`,
/// an eighth of `pass_rows`). A live pass reads whole source epochs, at
/// least one, so an epoch of more keys than that makes one live pass read
/// more than its share, and every write after it waits behind that pass
/// (on Eichler, 4.9 s behind epochs of 640,000 keys). The first request is
/// always taken, so a request larger than `keys` forms an epoch of its
/// own. A row is one key; a range delete counts as one, since how many
/// keys it removes is known only once it is applied (step 4's range-delete
/// rows bound it).
fn compose(pending: Vec<(Sequence, Request)>, keys: u64) -> Vec<(Sequence, Request)> {
    let mut taken = Vec::new();
    let mut named = 0u64;
    for (seq, request) in pending {
        let written = match &request {
            Request::Write { deletes, rows } => (deletes.len() + rows.len()) as u64,
            _ => 0,
        };
        if !taken.is_empty() && named.saturating_add(written) > keys {
            break;
        }
        named = named.saturating_add(written);
        match request {
            Request::Activate(_) | Request::Catalog { .. } => {
                taken.push((seq, request));
                break;
            }
            _ => taken.push((seq, request)),
        }
    }
    taken
}

/// What an epoch's publication leaves for the status: the epoch, the last
/// request it applied, the catalog revision, and how many instances have a
/// record with no error (`None` inside when there are none, and `None`
/// outside when the epoch activated no plan, which alone can end records).
type Published = (
    Epoch,
    Sequence,
    Option<String>,
    Option<Option<crate::Backfilling>>,
);

fn publish(shared: &Shared) -> Result<Option<Published>> {
    let store = &*shared.store;
    // Only `step` changes them, one at a time.
    let (base, applied, mut catalog) = {
        let state = shared.state();
        (
            state.status.published,
            state.status.applied,
            state.catalog.clone(),
        )
    };
    let taken = compose(
        store.pending(applied, shared.settings.epoch_requests)?,
        shared.settings.repair.pass_keys(),
    );
    let Some(&(through, _)) = taken.last() else {
        return Ok(None);
    };
    let known = store.streams()?;
    let mut ids: BTreeMap<&str, StreamId> = known.iter().map(|s| (s.name.as_str(), s.id)).collect();
    let mut next = known.iter().map(|s| s.id.0 + 1).max().unwrap_or(0);
    let mut streams: Vec<NewStream> = Vec::new();
    let mut ops: Vec<Op> = Vec::new();
    let mut plan: Option<&Plan> = None;
    let mut retry: BTreeSet<InstanceId> = BTreeSet::new();
    let mut retry_failed = false;
    for (_, request) in &taken {
        match request {
            Request::Write { deletes, rows } => {
                // A delete of a stream that does not exist deletes nothing.
                for (stream, interval) in deletes {
                    if let Some(&stream) = ids.get(stream.as_str()) {
                        let interval = *interval;
                        ops.push(Op::Delete { stream, interval });
                    }
                }
                for row in rows {
                    let id = match (ids.get(row.stream.as_str()), &row.value) {
                        (Some(&id), _) => id,
                        (None, None) => continue,
                        // A put creates its source stream.
                        (None, Some(_)) => {
                            let id = StreamId(next);
                            next += 1;
                            ids.insert(&row.stream, id);
                            streams.push(StreamInfo {
                                id,
                                name: row.stream.clone(),
                                kind: StreamKind::Source,
                            });
                            id
                        }
                    };
                    ops.push(match &row.value {
                        Some(value) => Op::Put {
                            stream: id,
                            time: row.time,
                            value: value.clone(),
                        },
                        None => Op::Delete {
                            stream: id,
                            interval: Interval::new(row.time, row.time + 1),
                        },
                    });
                }
            }
            Request::Activate(p) => plan = Some(p),
            Request::Catalog {
                revision,
                plan: new,
            } => {
                catalog = Some(revision.clone());
                plan = new.as_ref();
            }
            Request::Retry(instances) if instances.is_empty() => retry_failed = true,
            Request::Retry(instances) => retry.extend(instances.iter().cloned()),
        }
    }
    // A stream the epoch adds has nothing published to read.
    let mut changes = Changes::new(base);
    view::apply(store, &mut changes, &ops)?;
    let mut epoch = crate::repair::Epoch::new(changes)
        .adding(streams)
        .retrying(retry);
    if retry_failed {
        epoch = epoch.retrying_failed();
    }
    if let Some(plan) = plan {
        epoch = epoch.activating(plan);
    }
    let next_epoch = base + 1;
    let streams = crate::repair::sources(store, &epoch)?;
    let mut report = crate::repair::source_note(&epoch);
    if let Some(catalog) = &catalog {
        report.insert("catalog_revision".into(), Json::from(catalog.as_str()));
    }
    let note = EpochNote {
        committed: now(),
        report: Json::Object(report),
    };
    let mut publication = Publication::new(&streams, &epoch.changes)
        .through(through)
        .noting(&note);
    if let Some(plan) = plan {
        publication = publication.activating(plan);
    }
    store
        .publish(next_epoch, &publication)
        .map_err(Error::from)?;
    // An activation ends the records of the instances it removes.
    let backfilling = match plan {
        Some(_) => Some(crate::backfilling(
            (store.maintenance(next_epoch)?.values())
                .filter(|r| r.error.is_none())
                .count(),
        )),
        None => None,
    };
    Ok(Some((next_epoch, through, catalog, backfilling)))
}
