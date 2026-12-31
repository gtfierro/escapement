//! The epoch driver: takes pending requests in log order and publishes
//! their source epoch, with the requests it applies and its note. It
//! evaluates nothing and reads no plan for a write: the evaluator's next
//! pass brings the derived streams to the epoch (`crate::evaluator`).
//!
//! An epoch takes up to `epoch_requests` requests, as many as hold at most
//! `epoch_rows` rows, or one that holds more. An activation ends the epoch's
//! requests, so that the writes after it are checked against the
//! plan it activates; retries join, as names in the epoch's note. A
//! retirement takes an epoch of its own: the writes admitted before it
//! publish first, under the identity it ends, and a put after it creates a
//! new stream in a later epoch (`docs/model.md`, "Stream identity"). A fault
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
use crate::{Error, Result, Settings, Shared, State, now};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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
    // turn, and callers of a manual engine may step at once. An evaluator
    // commit waiting for the turn goes first (`Shared::stepping`), so a
    // run of pending requests does not hold every live pass back until
    // the log is empty.
    #[cfg(feature = "replay-profile")]
    let start = crate::profile::now();
    let _one = shared.stepping(false);
    #[cfg(feature = "replay-profile")]
    let acquired = crate::profile::now();
    let result = publish(shared);
    #[cfg(feature = "replay-profile")]
    if let (Ok(Some((epoch, ..))), Some(profile)) = (&result, shared.store.profile()) {
        profile.record(("driver_turn_wait", *epoch, start, acquired));
    }
    let mut state = shared.state();
    match &result {
        Ok(Some((epoch, through, catalog, backfilling))) => {
            state.status.published = *epoch;
            state.status.applied = *through;
            while state.waiting.front().is_some_and(|w| w.0 <= *through) {
                state.waiting.pop_front();
            }
            state.status.fault = None;
            // Wake the evaluator so it can run a live pass beside any
            // builds in progress.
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
    // across its lookup and prevent this epoch from pruning. Holding the
    // turn through it keeps the next epoch from starting until the
    // history the last one ended is gone.
    if matches!(result, Ok(Some(_))) {
        shared.retain();
    }
    shared.changed.notify_all();
    result.map(|r| r.map(|(epoch, ..)| epoch))
}

/// How many of the waiting requests, each a sequence and its rows, the next
/// epoch has room for: at least one, however many rows it holds.
///
/// Known before they are read, so that one read returns them. A queue can
/// hold gigabytes while a bulk load outruns publication.
///
/// The list can still hold a request already applied, one that was published
/// between its append and its entry here.
fn room(waiting: &VecDeque<(Sequence, usize)>, applied: Sequence, settings: &Settings) -> usize {
    let (mut taken, mut held) = (0, 0usize);
    let waiting = waiting.iter().skip_while(|(seq, _)| *seq <= applied);
    for (_, rows) in waiting.take(settings.epoch_requests) {
        held = held.saturating_add(*rows);
        if held > settings.epoch_rows {
            break;
        }
        taken += 1;
    }
    taken.max(1)
}

/// The requests one epoch applies, from those pending, in order.
///
/// A recompute request is applied under the plan in force before its
/// epoch, so that the rows it writes name the instances admission checked:
/// an activation after it waits for the next epoch.
fn compose(pending: Vec<(Sequence, Request)>) -> Vec<(Sequence, Request)> {
    let mut taken = Vec::new();
    for (seq, request) in pending {
        match request {
            Request::Activate(_) | Request::Catalog { .. }
                if taken
                    .iter()
                    .any(|(_, r)| matches!(r, Request::Recompute { .. })) =>
            {
                break;
            }
            Request::Activate(_) | Request::Catalog { .. } => {
                taken.push((seq, request));
                break;
            }
            Request::Retire(_) if !taken.is_empty() => break,
            Request::Retire(_) => {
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
    let (base, applied, mut catalog, room) = {
        let state = shared.state();
        (
            state.status.published,
            state.status.applied,
            state.catalog.clone(),
            room(&state.waiting, state.status.applied, &shared.settings),
        )
    };
    #[cfg(feature = "replay-profile")]
    let start = crate::profile::now();
    let taken = compose(store.pending(applied, room)?);
    let Some(&(through, _)) = taken.last() else {
        return Ok(None);
    };
    #[cfg(feature = "replay-profile")]
    let decoded = crate::profile::now();
    // Names are looked up, not listed: an epoch costs what its requests
    // name, however many streams the store holds. `created` holds the
    // streams the epoch's own puts create.
    let known = store.streams()?;
    let mut created: BTreeMap<&str, StreamId> = BTreeMap::new();
    let mut next = known.next().0;
    let id_of = |created: &BTreeMap<&str, StreamId>, name: &str| {
        created.get(name).copied().or_else(|| known.id(name))
    };
    let mut streams: Vec<NewStream> = Vec::new();
    let mut ops: Vec<Op> = Vec::new();
    let mut plan: Option<&Plan> = None;
    let mut retry: BTreeSet<InstanceId> = BTreeSet::new();
    let mut retry_failed = false;
    let mut retiring: Vec<StreamId> = Vec::new();
    let mut retired_names: Vec<&str> = Vec::new();
    let mut recomputes = Vec::new();
    // Each template's pause as the epoch leaves it: the last pause or
    // resume of it wins.
    let mut pausing = crate::series::PauseChanges::new();
    for (seq, request) in &taken {
        match request {
            Request::Write { deletes, rows } => {
                // A delete of a stream that does not exist deletes nothing.
                for (stream, interval) in deletes {
                    if let Some(stream) = id_of(&created, stream) {
                        let interval = *interval;
                        ops.push(Op::Delete { stream, interval });
                    }
                }
                for row in rows {
                    let id = match (id_of(&created, &row.stream), &row.value) {
                        (Some(id), _) => id,
                        (None, None) => continue,
                        // A put creates its source stream.
                        (None, Some(_)) => {
                            let id = StreamId(next);
                            next += 1;
                            created.insert(&row.stream, id);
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
            Request::Retire(streams) => {
                // Admission checked each identity against what the requests
                // before it settle, and nothing applied since can change it.
                // Check again rather than end some other lifetime.
                for (name, id) in streams {
                    if known.get(name) != Some((*id, StreamKind::Source)) {
                        return Err(Error::Fault(format!(
                            "request {through} retires source {name:?} as stream {id}, \
                             which is no longer that stream"
                        )));
                    }
                    retiring.push(*id);
                    retired_names.push(name);
                }
            }
            Request::Recompute {
                request,
                instances,
                ranges,
            } => recomputes.push((*seq, request, instances, ranges.as_deref())),
            Request::Pause(template) => {
                pausing.insert(template.clone(), true);
            }
            Request::Resume(template) => {
                pausing.insert(template.clone(), false);
            }
        }
    }
    // An activation that removes a paused template ends its pause, so a
    // template added later under the same name starts unpaused. One the
    // plan keeps stays paused, whatever the plan redefines or rebinds.
    if let Some(plan) = plan {
        let paused = match store.pauses_templates() {
            true => store.pauses(base)?,
            false => BTreeMap::new(),
        };
        let removed: Vec<String> = paused
            .keys()
            .chain(pausing.iter().filter(|(_, p)| **p).map(|(t, _)| t))
            .filter(|t| !plan.templates.contains_key(*t))
            .cloned()
            .collect();
        for t in removed {
            pausing.insert(t, false);
        }
    }
    // A stream the epoch adds has nothing published to read.
    let mut changes = Changes::new(base);
    #[cfg(feature = "replay-profile")]
    let resolved = crate::profile::now();
    view::apply(store, &mut changes, &ops)?;
    #[cfg(feature = "replay-profile")]
    let compared = crate::profile::now();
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
    if !retired_names.is_empty() {
        report.insert("retired".into(), Json::from(retired_names.clone()));
    }
    // Each recompute request's rows, resolved against the plan and records
    // in force before the epoch. The note names the requests, so that the
    // evaluator reads their rows ([`crate::repair::Memory`]).
    let mut forced = crate::series::Recomputations::new();
    if !recomputes.is_empty() {
        let active = store.active(base)?;
        let records = store.maintenance(base)?;
        for (seq, request, instances, ranges) in &recomputes {
            forced.extend(crate::recompute::apply(
                &active, &records, next_epoch, *seq, request, instances, *ranges,
            ));
        }
        let seqs: Vec<Sequence> = recomputes.iter().map(|(seq, ..)| *seq).collect();
        report.insert("recompute".into(), Json::from(seqs));
    }
    // The note tells the evaluator's memory that what may build changed
    // ([`crate::repair::Memory`]).
    if !pausing.is_empty() {
        report.insert(
            crate::repair::PAUSE_KEY.into(),
            Json::from(pausing.keys().cloned().collect::<Vec<_>>()),
        );
    }
    let note = EpochNote {
        committed: now(),
        report: Json::Object(report),
    };
    let mut publication = Publication::new(&streams, &epoch.changes)
        .through(through)
        .noting(&note)
        .retiring(&retiring)
        .forcing(&forced)
        .pausing(&pausing);
    if let Some(plan) = plan {
        publication = publication.activating(plan);
    }
    store
        .publish(next_epoch, &publication)
        .map_err(Error::from)?;
    // Committed: the passes see the pause from here on. A pass in flight
    // admits no new turn of a template paused now, and one resumed is
    // evaluated by the passes that follow.
    shared.pauses.apply(
        &pausing
            .iter()
            .map(|(t, paused)| (t.clone(), paused.then_some(next_epoch)))
            .collect(),
    );
    #[cfg(feature = "replay-profile")]
    if let Some(profile) = store.profile() {
        profile.record(("pending", next_epoch, start, decoded));
        profile.record(("resolve", next_epoch, decoded, resolved));
        profile.record(("apply", next_epoch, resolved, compared));
    }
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
