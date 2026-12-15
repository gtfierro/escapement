//! Coordinate the engine's change-log boundary with physical maintenance.
//! E advances only on the publication turn. Pass registration and sampling
//! the cut share the state lock. Once sampled, a cut stays safe because any
//! new evaluator pin starts at or beyond it. No state lock spans staging.
//! Physical work runs in FIFO order. A background cycle may give up its
//! turn after a committed step and resume behind the callers already queued.

use crate::series::StreamKind;
use crate::{Engine, Epoch, Error, Interval, Result, Shared, State, Store, repair::Pass};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Small writes wait at most one timer interval before a settlement is
/// due. A transaction already in progress still finishes first.
const BATCH: Duration = Duration::from_secs(1);

/// Never hold the queue lock during physical work. The ticket, rather
/// than the mutex, stays with the caller until it finishes. This keeps
/// maintenance waiters independent of publication and reader wakeups.
#[derive(Default)]
pub(super) struct Turns {
    queue: Mutex<Queue>,
    ready: Condvar,
}

#[derive(Default)]
struct Queue {
    serving: u64,
    next: u64,
}

/// The one active owner. Drop also passes the turn on error or unwind.
pub(super) struct Turn<'a>(&'a Turns);

impl Turns {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Take a ticket before waiting. Never enter with engine state held.
    fn acquire(&self) -> Turn<'_> {
        self.enqueue(self.lock());
        Turn(self)
    }

    /// The ticket test and sleep share the mutex with release. A wakeup
    /// before this thread sleeps is visible through the updated cursor.
    fn enqueue(&self, mut queue: MutexGuard<'_, Queue>) {
        let ticket = queue.next;
        queue.next = ticket.wrapping_add(1);
        while ticket != queue.serving {
            queue = self.ready.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn release(&self, queue: &mut Queue) {
        queue.serving = queue.serving.wrapping_add(1);
        if queue.serving != queue.next {
            // Only the next ticket may proceed. notify_one could wake a
            // later ticket and leave the next one asleep indefinitely.
            self.ready.notify_all();
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.release(&mut self.0.lock());
    }
}

impl Turn<'_> {
    /// Let each queued caller run once. Reserve the worker's next turn
    /// under the same lock so continuing arrivals cannot starve cleanup.
    #[cfg(not(feature = "replay-yield"))]
    fn handoff(&self) {
        let mut queue = self.0.lock();
        if queue.serving.wrapping_add(1) != queue.next {
            self.0.release(&mut queue);
            self.0.enqueue(queue);
        }
    }
}

/// An empty change log does not imply an empty source epoch has run.
/// On the common caught-up path Pass::next already ruled out any source.
pub(super) fn recover(
    store: &dyn Store,
    evaluated: Epoch,
    published: Epoch,
    last_source: Epoch,
) -> Result<Epoch> {
    if last_source <= evaluated {
        return Ok(published);
    }
    let mut eligible = evaluated;
    for record in store.epochs(evaluated, usize::MAX)? {
        if record
            .note
            .as_ref()
            .and_then(|n| n.report.get("pass"))
            .is_none()
        {
            break;
        }
        eligible = record.epoch;
    }
    Ok(eligible)
}

/// One per flight, even when several passes share an epoch.
pub(super) struct Pin<'a> {
    shared: &'a Shared,
    epoch: Epoch,
}

impl Drop for Pin<'_> {
    fn drop(&mut self) {
        let mut state = self.shared.state();
        let count = state
            .log_pins
            .get_mut(&self.epoch)
            .expect("registered pass");
        *count -= 1;
        if *count == 0 {
            state.log_pins.remove(&self.epoch);
        }
        drop(state);
        self.shared.changed.notify_all();
    }
}

/// The evaluator is the only writer of G. Between reading the epoch
/// notes and pinning, a driver publication cannot move E.
pub(super) fn pin<'a>(shared: &'a Shared, pass: &mut Pass) -> Result<Pin<'a>> {
    let mut state = shared.state();
    let epoch = state.status.eligible;
    *state.log_pins.entry(epoch).or_default() += 1;
    drop(state);
    let guard = Pin { shared, epoch };
    pass.source_after = epoch;
    if let Some(writer) = shared.store.upkeep() {
        writer.pinned(pass.build)?;
    }
    Ok(guard)
}

/// Reader leases protect historical rows independently of this boundary.
fn cut(state: &State) -> Epoch {
    state
        .log_pins
        .keys()
        .next()
        .copied()
        .unwrap_or(state.status.eligible)
}

/// Sample progress after each transaction. A retry after a crash or a
/// failed unlink begins from the catalog, even if this cache is stale.
fn advance(
    shared: &Shared,
    writer: &dyn crate::store::Upkeep,
    target: Epoch,
    flush: bool,
) -> Result<bool> {
    let progress = writer.maintain_once(target, flush).map_err(Error::from);
    // A cleanup error can follow a committed settlement. Report its new
    // boundary even on failure, preserving the original error on retry.
    let physical = match writer.physical() {
        Ok(physical) => physical,
        Err(error) => return progress.and(Err(error.into())),
    };
    let mut state = shared.state();
    state.status.settled = physical.settled;
    state.status.generation = physical.generation;
    state.status.sealed_files = physical.sealed_files;
    state.status.retired_files = physical.retired_files;
    state.status.upkeep = physical.upkeep;
    progress
}

/// Manual pruning and history_epochs promise synchronous progress. Settle
/// the requested prefix before taking the lease lock, then recheck the
/// retention constraints at commit. Return the turn for the caller to
/// hold through that commit. The age worker already owns the turn and
/// calls prune_settled directly.
pub(super) fn prepare_prune(shared: &Shared, before: Epoch) -> Result<Option<Turn<'_>>> {
    let Some(writer) = shared.store.upkeep() else {
        return Ok(None);
    };
    let goal = |state: &State| before.min(state.status.evaluated).min(cut(state));
    // Preserve the earlier replay's lock boundaries for comparison.
    #[cfg(feature = "replay-yield")]
    {
        let state = shared.state();
        if goal(&state) <= state.status.settled {
            return Ok(None);
        }
    }
    #[cfg(feature = "replay-profile")]
    let start = crate::profile::now();
    let turn = shared.upkeep.acquire();
    #[cfg(feature = "replay-profile")]
    let acquired = crate::profile::now();
    let target = goal(&shared.state());
    while shared.state().status.settled < target {
        if !advance(shared, writer, target, false)? {
            break;
        }
    }
    // The requested epoch can repeat. Join these intervals by time, not
    // by epoch alone, to distinguish waiting from doing the settlement.
    #[cfg(feature = "replay-profile")]
    if let Some(profile) = shared.store.profile() {
        let end = crate::profile::now();
        profile.record(("prune_wait", before, start, acquired));
        profile.record(("prune_settle", before, acquired, end));
    }
    Ok((!cfg!(feature = "replay-yield")).then_some(turn))
}

/// A flush or shutdown drain has one fixed target. Only an open engine's
/// background cycle can take a new target and only after cleanup has had
/// a step. An immediate stop leaves the rest for the next owner.
fn cycle(shared: &Shared, flush: bool) -> Result<()> {
    let writer = shared.store.upkeep().expect("maintenance backend");
    let turn = shared.upkeep.acquire();
    let (target, eligible, published) = {
        let state = shared.state();
        if flush && state.closing.is_some() {
            return Err(Error::Closed);
        }
        (cut(&state), state.status.eligible, state.status.published)
    };
    let result = (|| -> Result<()> {
        let mut checked_age = false;
        let (mut goal, mut refresh) = (target, Instant::now() + BATCH);
        #[cfg(feature = "replay-profile")]
        let mut turn = turn;
        #[cfg(all(feature = "replay-profile", not(feature = "replay-yield")))]
        let grace = match std::env::var("ESCAPEMENT_REPLAY_RECLAIM_GRACE_MS") {
            Err(std::env::VarError::NotPresent) => Duration::ZERO,
            Ok(value) if value == "25" => Duration::from_millis(25),
            Ok(value) if value == "50" => Duration::from_millis(50),
            _ => return Err(Error::Refused("unsupported replay cleanup grace".into())),
        };
        loop {
            let cleaning = {
                let state = shared.state();
                if state.closing == Some(false) {
                    return if flush { Err(Error::Closed) } else { Ok(()) };
                }
                state.status.settled >= goal
            };
            let progress = advance(shared, writer, goal, flush)?;
            if progress {
                if flush || shared.state().closing.is_some() {
                    continue;
                }
                // The physical transaction and its progress sample are
                // complete. No directory, state or lease lock spans a wait.
                #[cfg(not(feature = "replay-yield"))]
                turn.handoff();
                #[cfg(all(feature = "replay-profile", not(feature = "replay-yield")))]
                if cleaning && !grace.is_zero() {
                    // A source request can already be waiting on the driver
                    // when a native delete commits. Test yielding to just
                    // those requests, releasing the FIFO ticket first so
                    // manual maintenance can still make progress. Never
                    // follow fresh arrivals or wait past the fixed deadline.
                    let pending = {
                        let state = shared.state();
                        (state.status.pending() > 0).then_some(state.status.accepted)
                    };
                    if let Some(sequence) = pending {
                        drop(turn);
                        let start = crate::profile::now();
                        let (state, _) = shared.wait_until(Some(Instant::now() + grace), |s| {
                            s.closing.is_some() || s.status.applied >= sequence
                        });
                        drop(state);
                        if let Some(profile) = shared.store.profile() {
                            profile.record((
                                "reclaim_grace",
                                sequence,
                                start,
                                crate::profile::now(),
                            ));
                        }
                        turn = shared.upkeep.acquire();
                    }
                }
                #[cfg(feature = "replay-yield")]
                if cleaning {
                    drop(turn);
                    std::thread::sleep(Duration::from_millis(1));
                    turn = shared.upkeep.acquire();
                }
                if cleaning {
                    // Finish the current prefix and one cleanup step
                    // before revisiting E, even under continuous load.
                    // Pins can change while another caller has the turn.
                    let (rows, trigger) = writer.backlog();
                    if Instant::now() >= refresh
                        || (!cfg!(feature = "replay-yield") && rows >= trigger)
                    {
                        let state = shared.state();
                        if state.closing.is_none() {
                            goal = cut(&state);
                            refresh = Instant::now() + BATCH;
                        }
                    }
                }
                continue;
            }
            // Check age once per cycle. When R moves, drain the newly
            // eligible retirements before returning from this same flush.
            let retention = shared.state().status.retention;
            if !checked_age
                && let Some(before) = writer.expired()?
                && before > retention
                && shared.prune_settled(before)? > retention
            {
                checked_age = true;
                continue;
            }
            break;
        }
        Ok(())
    })();
    shared.state().status.upkeep_fault = result.as_ref().err().map(ToString::to_string);
    shared.changed.notify_all();
    result?;
    if flush && target < published {
        return Err(Error::Refused(format!(
            "flush reached {target}, eligible {eligible}, published {published}: evaluator work is outstanding"
        )));
    }
    Ok(())
}

/// Drain leftovers on an idle timer. Recheck seal age and deferred GC
/// even on a permanently idle store. Back off on failure independently
/// of the driver so a failed file write never stalls admission.
pub(super) fn run(shared: &Shared) {
    let writer = shared.store.upkeep().expect("maintenance backend");
    let mut pause = Duration::ZERO;
    let mut deadline = Instant::now();
    let mut batching = false;
    loop {
        let (mut state, ready) = shared.wait_until(Some(deadline), |s| {
            if s.closing.is_some() {
                return true;
            }
            let (rows, trigger) = writer.backlog();
            pause.is_zero()
                && (s.import_advanced
                    || (cut(s) > s.status.settled && (rows >= trigger || !batching)))
        });
        if state.closing.is_some() {
            drop(state);
            // Wait for both publishers to leave. Shutdown can still turn
            // a drain into an immediate stop while a pass finishes.
            let (state, _) =
                shared.wait_until(None, |s| s.closing == Some(false) || s.workers == 1);
            let drain = state.closing == Some(true);
            drop(state);
            if drain {
                let _ = cycle(shared, false);
            }
            return;
        }
        let (rows, trigger) = writer.backlog();
        // Consume only notifications observed under this lock. A second
        // release during the cycle remains visible for the next iteration.
        let released = std::mem::take(&mut state.import_advanced);
        drop(state);
        if ready && !released && rows < trigger {
            // The first eligible write starts a short timer. Later small
            // writes cannot postpone it, and a large batch wakes us early.
            batching = true;
            deadline = Instant::now() + BATCH;
            continue;
        }
        batching = false;
        if cycle(shared, false).is_err() {
            pause = (pause * 2).max(Duration::from_millis(50)).min(
                shared
                    .settings
                    .fault_backoff
                    .clamp(Duration::from_millis(50), Duration::from_secs(30)),
            );
            deadline = Instant::now() + pause;
        } else {
            pause = Duration::ZERO;
            deadline = Instant::now() + Duration::from_secs(30);
        }
    }
}

impl Engine {
    /// An import changes maintenance policy, never the publication path.
    /// The directory lock serializes it with a single physical step. Do
    /// not wait behind a full upkeep cycle while the loader is running.
    fn import_writer(&self) -> Result<&dyn crate::store::Upkeep> {
        if self.shared.state().closing.is_some() {
            return Err(Error::Closed);
        }
        self.shared
            .store
            .upkeep()
            .ok_or_else(|| Error::Refused("this store does not support import deferral".into()))
    }

    /// Before writing a bulk load, defer first seals overlapping its
    /// half-open time range for one stream kind. Existing sealed groups
    /// continue to use atomic replacements. One loader coordinates all
    /// streams of that kind. A second registration is refused.
    ///
    /// Closing or failing does not release a registration. On restart
    /// use [Self::pending_import] to resume the unfinished range.
    pub fn begin_import(&self, kind: StreamKind, interval: Interval) -> Result<()> {
        self.import_writer()?.begin_import(kind, interval)?;
        Ok(())
    }

    /// Report that all input strictly before `through` is complete. Wait
    /// for the covering receipts and their evaluation first. For unordered
    /// input report only the final boundary when the entire load succeeds.
    /// Passing the original exclusive end clears the registration.
    ///
    /// This schedules work without waiting for file creation. A span
    /// intersecting the remainder or any unsettled changes stays native.
    /// In manual mode call [Self::flush] to perform the work.
    pub fn advance_import(&self, kind: StreamKind, through: i64) -> Result<()> {
        self.import_writer()?.advance_import(kind, through)?;
        self.shared.state().import_advanced = true;
        self.shared.changed.notify_all();
        Ok(())
    }

    /// The remaining time range protected by a loader of this stream
    /// kind, or `None` if there is no unfinished registration.
    pub fn pending_import(&self, kind: StreamKind) -> Result<Option<Interval>> {
        Ok(self.import_writer()?.pending_import(kind)?)
    }

    /// Settle the currently eligible prefix and seal eligible native spans.
    /// Unfinished imports continue to defer first seals across a flush.
    /// Wait for write receipts before calling. A blocked evaluator boundary
    /// returns an error after draining whatever is safe. A reader may still
    /// hold old files, reported separately in Status::retired_files.
    pub fn flush(&self) -> Result<()> {
        if self.shared.store.upkeep().is_none() {
            return Err(Error::Refused(
                "this store does not support physical maintenance".into(),
            ));
        }
        cycle(&self.shared, true)
    }
}

/// Two callers queue while a worker owns the turn. The first caller
/// immediately requests another turn. It must go behind the worker.
#[cfg(all(test, not(feature = "replay-yield")))]
#[test]
fn queued_callers_run_once_before_the_worker_resumes() {
    let turns = Turns::default();
    let wait_for = |next| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while turns.lock().next != next {
            assert!(Instant::now() < deadline, "waiting for ticket {next}");
            std::thread::yield_now();
        }
    };
    let order = Mutex::new(Vec::new());
    std::thread::scope(|threads| {
        let worker = turns.acquire();
        worker.handoff();
        assert_eq!(turns.lock().next, 1);
        threads.spawn(|| {
            for label in ["prune", "again"] {
                let _turn = turns.acquire();
                order.lock().unwrap().push(label);
            }
        });
        wait_for(2);
        threads.spawn(|| {
            let _turn = turns.acquire();
            order.lock().unwrap().push("flush");
        });
        wait_for(3);
        worker.handoff();
        wait_for(5);
        order.lock().unwrap().push("worker");
    });
    assert_eq!(
        order.into_inner().unwrap(),
        ["prune", "flush", "worker", "again"]
    );
}
