//! The epoch driver: takes pending requests in log order, has `repair`
//! build the epoch, and publishes it with the requests it applies and its
//! record.
//!
//! An epoch takes up to `epoch_requests` requests. A refresh goes alone;
//! an activation ends the epoch's requests, so that the writes after it
//! are checked against the plan it activates; retries join. A fault
//! publishes nothing: the requests stay pending, and the driver tries
//! again after a pause that doubles up to `fault_backoff`, or sooner when
//! a request is accepted.
//!
//! With `history_epochs` set, each publication is followed by a prune that
//! keeps that many epochs, on this thread before the next epoch begins.

use crate::geometry::Interval;
use crate::plan::{InstanceId, Json, Object, Plan};
use crate::repair::{Built, Status};
use crate::series::{
    Changes, Epoch, EpochNote, NewStream, Op, Request, Sequence, StreamId, StreamInfo, StreamKind,
    view,
};
use crate::{ActiveBuild, Backfilling, Error, Result, Shared, State, now};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Clears `state.active_build` if an epoch step exits early via error or panic.
struct ClearBuild<'a>(&'a Shared);

impl Drop for ClearBuild<'_> {
    fn drop(&mut self) {
        self.0.state().active_build = None;
    }
}

/// Maximum consecutive live write epochs before interleaving one chunked
/// backfill step under continuous ingestion.
const MAX_LIVE_STREAK: u32 = 4;

/// The driver's thread.
pub(crate) fn run(shared: &Shared) {
    let mut pause = Duration::ZERO;
    // After a fault: when to try again, and what was accepted then.
    let mut fault: Option<(Instant, u64)> = None;
    let mut live_streak: u32 = 0;
    loop {
        let pending_log = |s: &State| s.status.accepted > s.status.applied;
        let has_work = |s: &State| pending_log(s) || s.status.backfilling.is_some();
        // Draining tries a paused epoch once more, at once.
        let due = |s: &State| match fault {
            None => has_work(s),
            Some((_, accepted)) => s.closing.is_some() || s.status.accepted > accepted,
        };
        let (state, _) =
            shared.wait_until(fault.map(|(at, _)| at), |s| s.closing.is_some() || due(s));
        let draining = state.closing == Some(true);
        match state.closing {
            Some(false) => return,
            Some(true) if !pending_log(&state) => return,
            _ => {}
        }
        let prefer_backfill =
            !draining && state.status.backfilling.is_some() && live_streak >= MAX_LIVE_STREAK;
        drop(state);
        match step_with(shared, prefer_backfill) {
            Ok(Some((_, ran_backfill))) => {
                pause = Duration::ZERO;
                fault = None;
                live_streak = if ran_backfill {
                    0
                } else {
                    live_streak.saturating_add(1)
                };
                continue;
            }
            Ok(None) => {
                pause = Duration::ZERO;
                fault = None;
                live_streak = 0;
                continue;
            }
            Err(_) => {}
        }
        // `step_with` recorded the fault, which a drain then returns.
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

/// Builds and publishes one epoch: the epoch, or `None` with nothing
/// pending. A fault is recorded in the state, and returned.
pub(crate) fn step(shared: &Shared) -> Result<Option<Epoch>> {
    step_with(shared, false).map(|r| r.map(|(epoch, _)| epoch))
}

fn step_with(shared: &Shared, prefer_backfill: bool) -> Result<Option<(Epoch, bool)>> {
    // Callers of a manual engine may step at once: one epoch at a time.
    let _one = shared.stepping.lock().unwrap_or_else(|e| e.into_inner());
    let _clear = ClearBuild(shared);
    let result = build_and_publish(shared, prefer_backfill);
    let mut state = shared.state();
    state.active_build = None;
    let status = &mut state.status;
    match &result {
        Ok(Some((epoch, through, catalog, backfilling, _))) => {
            status.published = *epoch;
            status.applied = *through;
            status.fault = None;
            status.backfilling = backfilling.clone();
            state.catalog.clone_from(catalog);
        }
        Ok(None) => {
            status.fault = None;
            // If no pending requests and no backfill step had ready work,
            // clear `backfilling` so the driver thread cannot busy-spin.
            if status.accepted <= status.applied {
                status.backfilling = None;
            }
        }
        Err(e) => status.fault = Some(e.to_string()),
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
    result.map(|r| r.map(|(epoch, _, _, _, ran_backfill)| (epoch, ran_backfill)))
}

/// The requests one epoch applies, from those pending, in order.
fn compose(pending: Vec<(Sequence, Request)>) -> Vec<(Sequence, Request)> {
    let mut taken = Vec::new();
    for (seq, request) in pending {
        match request {
            Request::Refresh(_) => {
                if taken.is_empty() {
                    taken.push((seq, request));
                }
                break;
            }
            Request::Activate(_) | Request::Catalog { .. } => {
                taken.push((seq, request));
                break;
            }
            _ => taken.push((seq, request)),
        }
    }
    taken
}

type Published = (Epoch, Sequence, Option<String>, Option<Backfilling>, bool);

fn build_and_publish(shared: &Shared, prefer_backfill: bool) -> Result<Option<Published>> {
    let store = &*shared.store;
    // Only `step` changes them, one at a time.
    let (base, applied, mut catalog, prev_backfilling) = {
        let state = shared.state();
        (
            state.status.published,
            state.status.applied,
            state.catalog.clone(),
            state.status.backfilling.clone(),
        )
    };
    if prefer_backfill && prev_backfilling.is_some() {
        return backfill_and_publish(shared, base, applied, catalog);
    }
    let taken = compose(store.pending(applied, shared.settings.epoch_requests)?);
    let Some(&(through, _)) = taken.last() else {
        if prev_backfilling.is_some() {
            return backfill_and_publish(shared, base, applied, catalog);
        }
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
    let mut refresh = None;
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
            Request::Refresh(r) => refresh = Some(r.clone()),
        }
    }
    let epoch = match refresh {
        Some(r) => crate::repair::Epoch::refreshing(base, r),
        None => {
            // A stream the epoch adds has nothing published to read.
            let mut changes = Changes::new(base);
            view::apply(store, &mut changes, &ops)?;
            let mut e = crate::repair::Epoch::new(changes)
                .adding(streams)
                .retrying(retry);
            if retry_failed {
                e = e.retrying_failed();
            }
            if let Some(plan) = plan {
                e = e.activating(plan);
            }
            e
        }
    };
    let next_epoch = base + 1;
    let progress = Arc::new(crate::repair::Progress::default());
    let publishing = Arc::new(AtomicBool::new(false));
    shared.state().active_build = Some(ActiveBuild {
        epoch: next_epoch,
        publishing: Arc::clone(&publishing),
        progress: Arc::clone(&progress),
    });
    let built = crate::repair::build_with_progress(
        store,
        &*shared.executors.epochs,
        &shared.settings.repair,
        epoch,
        &progress,
    )?;
    let note = EpochNote {
        committed: now(),
        report: report(&built, catalog.as_deref()),
    };
    let publication = crate::repair::publication(&built, plan)
        .through(through)
        .noting(&note);
    publishing.store(true, Ordering::Release);
    store
        .publish(next_epoch, &publication)
        .map_err(Error::from)?;
    let backfilling = if !built.records.is_empty() || plan.is_some() {
        let count = crate::repair::backfilling_remaining(
            &*store.active(next_epoch)?,
            &store.maintenance(next_epoch)?,
        );
        (count > 0).then_some(Backfilling {
            instances_remaining: count,
        })
    } else {
        prev_backfilling
    };
    Ok(Some((next_epoch, through, catalog, backfilling, false)))
}

fn backfill_and_publish(
    shared: &Shared,
    base: Epoch,
    applied: Sequence,
    catalog: Option<String>,
) -> Result<Option<Published>> {
    let store = &*shared.store;
    let next_epoch = base + 1;
    let progress = Arc::new(crate::repair::Progress::default());
    let publishing = Arc::new(AtomicBool::new(false));
    shared.state().active_build = Some(ActiveBuild {
        epoch: next_epoch,
        publishing: Arc::clone(&publishing),
        progress: Arc::clone(&progress),
    });
    let built = crate::repair::build_with_progress(
        store,
        &*shared.executors.epochs,
        &shared.settings.repair,
        crate::repair::Epoch::backfilling(base),
        &progress,
    )?;
    if built.changes.is_empty() && built.records.is_empty() && built.report.instances.is_empty() {
        return Ok(None);
    }
    let note = EpochNote {
        committed: now(),
        report: report(&built, catalog.as_deref()),
    };
    let publication = crate::repair::publication(&built, None)
        .through(applied)
        .noting(&note);
    publishing.store(true, Ordering::Release);
    store
        .publish(next_epoch, &publication)
        .map_err(Error::from)?;
    let count = crate::repair::backfilling_remaining(
        &*store.active(next_epoch)?,
        &store.maintenance(next_epoch)?,
    );
    let backfilling = (count > 0).then_some(Backfilling {
        instances_remaining: count,
    });
    Ok(Some((next_epoch, applied, catalog, backfilling, true)))
}

fn status_name(status: Status) -> &'static str {
    match status {
        Status::Evaluated => "evaluated",
        Status::Current => "current",
        Status::Held => "held",
        Status::Failed => "failed",
        Status::Kept => "kept",
        Status::Skipped => "skipped",
        Status::Backfilling => "backfilling",
        Status::Applied => "applied",
        Status::Rejected => "rejected",
        Status::Removed => "removed",
    }
}

/// What each instance that was not current did, for the epoch's record.
fn report(built: &Built, catalog: Option<&str>) -> Json {
    let instances: Object = built
        .report
        .instances
        .iter()
        .filter(|(_, r)| r.status != Status::Current)
        .map(|(id, r)| {
            let mut o = Object::new();
            o.insert("status".into(), Json::from(status_name(r.status)));
            o.insert("evaluated".into(), Json::from(r.evaluated.len() as u64));
            o.insert("runs".into(), Json::from(r.runs));
            o.insert("input_rows".into(), Json::from(r.input_rows));
            o.insert("output_rows".into(), Json::from(r.output_rows));
            (id.to_string(), Json::Object(o))
        })
        .collect();
    let mut o = Object::new();
    o.insert("instances".into(), Json::Object(instances));
    if let Some(catalog) = catalog {
        o.insert("catalog_revision".into(), Json::from(catalog));
    }
    Json::Object(o)
}
