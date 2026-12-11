//! The evaluator: brings the derived streams up to the source epochs the
//! driver publishes in live passes, and builds what records hold back in
//! build passes. Each pass commits as an epoch of its own; a live pass
//! moves the cursor `G`, a build pass moves frontiers.
//!
//! ```text
//!   driver     source epoch e ─► state.last_source = e ─► notify
//!   evaluator  wakes: last_source > G, or state.builds
//!              live first: Pass::next_within: G, H (the latest source
//!                          epoch the budget's keys allow), P
//!                          repair::live_on   (no lock: the driver goes on)
//!              otherwise, or after LIVE_STREAK live passes in a row
//!              that left records to build (state.live_streak):
//!                          Pass::build: G, P; repair::Build::plan, then
//!                          Build::run on a thread of its own, while
//!                          the evaluator runs and commits a live pass
//!                          for each source epoch, the build paused
//!              stepping turn: repair::commit ─► epoch C (G = H if live;
//!                          a build first reconciled with the live passes)
//!              state: published, evaluated, builds ─► retain ─► notify
//! ```
//!
//! A write does not wait for the build pass in progress (section 5 of
//! `docs/evaluator-design.md`, alternation). While a build pass runs, the
//! evaluator's thread waits for it to end or for a source epoch. For a
//! source epoch it pauses the build (`Progress::pause`: no further run of
//! the build goes to the executor, each run at most
//! `Settings::build_run_rows`), runs and commits the live pass, and lets
//! the build go on. The build then commits on top of the live passes:
//! `repair::reconcile` drops the turns of instances whose record, output,
//! read inputs or inputs' records a live pass changed, and the next build
//! pass makes those slices again; the build's note counts them
//! (`dropped`). A lease on the build's cursor keeps retention behind what
//! it reads. A manual engine runs passes one after another.
//!
//! A pass runs without the `stepping` turn, so writes keep publishing
//! while it evaluates; only the commit takes the turn, so that one epoch
//! publishes at a time. A commit waiting for the turn takes it before the
//! driver's next source epoch (`Shared::stepping`). Nothing of a pass is visible before its
//! commit: a crash, or a close without drain, loses at most the passes in
//! progress, and the next pass from the same cursor computes them again.
//!
//! A fault commits nothing. It is reported in `Status::evaluator_fault`,
//! and the evaluator tries again after a pause that doubles up to
//! `fault_backoff`. A drain waits for the driver to stop, then runs live
//! passes until `G` reaches the last source epoch, and no new build pass;
//! a fault ends it.

use crate::repair::{self, Pass};
use crate::series::Epoch;
use crate::{ActiveBuild, Result, Shared, State};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How many live passes in a row may leave records waiting to build before
/// a build pass is planned with a source epoch due (`run_pass`). Under a
/// steady stream of writes a source epoch is due whenever a live pass ends;
/// the build pass then runs live passes beside it as usual. A write that
/// comes due at that moment waits for the build's planning, so the streak
/// is long enough that writes in ones and twos never meet it: at Eichler's
/// 0.1 to 0.3 s live passes, a build is planned after about a second or two
/// of back-to-back live work.
pub(crate) const LIVE_STREAK: usize = 8;

/// Whether a source epoch after the cursor waits for a pass.
pub(crate) fn due(state: &State) -> bool {
    state.last_source > state.status.evaluated
}

/// Whether a live pass or a build pass waits.
pub(crate) fn waiting(state: &State) -> bool {
    due(state) || state.builds
}

/// Clears `state.active_build` however a pass ends.
struct ClearBuild<'a>(&'a Shared);

impl Drop for ClearBuild<'_> {
    fn drop(&mut self) {
        self.0.state().active_build = None;
    }
}

/// The evaluator's thread.
pub(crate) fn run(shared: &Shared) {
    let mut pause = Duration::ZERO;
    // After a fault: when to try again.
    let mut retry_at: Option<Instant> = None;
    loop {
        let waiting = retry_at;
        let (state, _) = shared.wait_until(waiting, |s| match s.closing {
            Some(false) => true,
            // A drain: catch up, then stop once the driver has.
            Some(true) => due(s) || !s.driving,
            None => waiting.is_none() && self::waiting(s),
        });
        match state.closing {
            Some(false) => return,
            Some(true) if !due(&state) => return,
            _ => {}
        }
        drop(state);
        match pass(shared) {
            Ok(_) => {
                pause = Duration::ZERO;
                retry_at = None;
            }
            Err(_) => {
                if shared.state().closing.is_some() {
                    return;
                }
                pause = (pause * 2)
                    .max(Duration::from_millis(10))
                    .min(shared.settings.fault_backoff);
                retry_at = Some(Instant::now() + pause);
            }
        }
    }
}

/// Runs and commits one pass: a live pass when a source epoch follows the
/// cursor, and otherwise a build pass when a record may build. The epoch
/// it published, or `None` when it had nothing to do, or a close without
/// drain came while it ran. A fault is recorded in the state, and
/// returned.
pub(crate) fn pass(shared: &Shared) -> Result<Option<Epoch>> {
    // One pass at a time; the records, plans and comparisons are kept
    // from one to the next. A build pass's live passes run under the same
    // lock, on this thread.
    let mut memory = shared.memory.lock().unwrap_or_else(|e| e.into_inner());
    let result = run_pass(shared, &mut memory);
    report(shared, &memory, &result);
    result.map(|r| r.map(|(epoch, ..)| epoch))
}

/// Puts what a pass did into the state, and wakes its waiters.
fn report(shared: &Shared, memory: &repair::Memory, result: &Result<Option<Committed>>) {
    let mut state = shared.state();
    match result {
        Ok(Some((epoch, evaluated))) => {
            state.status.published = state.status.published.max(*epoch);
            state.status.evaluated = *evaluated;
            state.status.evaluator_fault = None;
        }
        Ok(None) => state.status.evaluator_fault = None,
        Err(e) => state.status.evaluator_fault = Some(e.to_string()),
    }
    // A pass that ends at all has synced the memory with the store; one
    // that faulted may not have, and a memory that has read no record
    // knows of none to build, which a wait for builds would take for
    // every build finished.
    if result.is_ok() {
        state.builds = memory.may_build();
        state.oldest_building = memory.oldest_building();
    }
    drop(state);
    shared.changed.notify_all();
}

/// What a pass's commit leaves for the status: the epoch, and the cursor.
type Committed = (Epoch, Epoch);

fn run_pass(shared: &Shared, memory: &mut repair::Memory) -> Result<Option<Committed>> {
    let store = &*shared.store;
    let keys = shared.settings.repair.pass_keys();
    // Live passes go first, but not always. Under a steady stream of
    // writes a source epoch is due whenever a live pass ends, and a build
    // pass planned only when none is due was never planned: builds stopped
    // for as long as the writes went on. So in a background engine, after
    // `LIVE_STREAK` live passes in a row that left records to build, the
    // next turn is a build pass's. A drain plans no build pass, and a
    // manual engine runs its passes as it always has.
    let build_turn = {
        let state = shared.state();
        state.live_streak >= LIVE_STREAK && state.closing.is_none()
    };
    if !build_turn && let Some(pass) = Pass::next_within(store, keys)? {
        let committed = live(shared, memory, &pass)?;
        let mut state = shared.state();
        state.live_streak = match !shared.settings.manual && memory.may_build() {
            true => state.live_streak + 1,
            false => 0,
        };
        return Ok(committed);
    }
    shared.state().live_streak = 0;
    // An engine that opened on records left mid-build has a memory that
    // knows none until it reads them.
    memory.refresh(store)?;
    if memory.may_build() {
        return build(shared, memory, &Pass::build(store)?);
    }
    match Pass::next_within(store, keys)? {
        Some(pass) if build_turn => live(shared, memory, &pass),
        _ => Ok(None),
    }
}

/// Registers a pass's progress for `Status::evaluating`, unless a build pass
/// in progress has: a live pass run while a build is paused leaves the
/// build's. Cleared when the returned guard drops.
fn register<'a>(
    shared: &'a Shared,
    pass: &Pass,
    progress: &Arc<repair::Progress>,
    publishing: &Arc<AtomicBool>,
) -> Option<ClearBuild<'a>> {
    let mut state = shared.state();
    if state.active_build.is_some() {
        return None;
    }
    state.active_build = Some(ActiveBuild {
        kind: if pass.build { "build" } else { "live" },
        after: pass.after,
        through: pass.through,
        epoch: pass.derived + 1,
        publishing: Arc::clone(publishing),
        progress: Arc::clone(progress),
    });
    Some(ClearBuild(shared))
}

/// Runs and commits the live pass `pass`.
fn live(shared: &Shared, memory: &mut repair::Memory, pass: &Pass) -> Result<Option<Committed>> {
    let progress = Arc::new(repair::Progress::default());
    let publishing = Arc::new(AtomicBool::new(false));
    let _clear = register(shared, pass, &progress, &publishing);
    let evaluated = repair::live_on(
        &*shared.store,
        &*shared.executors.epochs,
        &shared.settings.repair,
        pass,
        memory,
        &repair::Clock::default(),
        Some(&progress),
    )?;
    commit(shared, memory, evaluated, &publishing, None)
}

/// Plans, runs and commits the build pass `pass`. In a background engine
/// the build runs on a thread of its own, and this thread runs a live pass
/// for each source epoch published meanwhile, with the build paused.
fn build(shared: &Shared, memory: &mut repair::Memory, pass: &Pass) -> Result<Option<Committed>> {
    let store = &*shared.store;
    let (executor, settings) = (&*shared.executors.epochs, &shared.settings.repair);
    let Some(build) = repair::Build::plan(store, executor, settings, pass, memory)? else {
        return Ok(None);
    };
    // The build reads sources at its cursor and derived streams at its
    // published epoch while live passes move the cursor and let retention
    // follow it. Pinned, so that no prune passes what the build reads or
    // what `reconcile` asks for after its cursor. Retention is at most the
    // cursor, and only this thread moves the cursor, so it has not passed
    // the pass's own since `Pass::build` read it.
    let _pinned = crate::leases::Leases::pin(&shared.leases, pass.after);
    let progress = Arc::new(repair::Progress::default());
    let publishing = Arc::new(AtomicBool::new(false));
    let _clear = register(shared, pass, &progress, &publishing);
    let clock = repair::Clock::default();
    if shared.settings.manual {
        let evaluated = build.run(store, executor, settings, &clock, Some(&progress))?;
        return commit(shared, memory, evaluated, &publishing, Some(&build));
    }
    let done = AtomicBool::new(false);
    let mut fault = None;
    let evaluated = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let evaluated = build.run(store, executor, settings, &clock, Some(&progress));
            // Set under the state's lock, so that the wait below cannot
            // miss it between its check and its sleep.
            let state = shared.state();
            done.store(true, Ordering::Release);
            drop(state);
            shared.changed.notify_all();
            evaluated
        });
        loop {
            let (state, _) = shared.wait_until(None, |s| {
                done.load(Ordering::Acquire)
                    || (fault.is_none() && s.closing != Some(false) && due(s))
            });
            drop(state);
            if done.load(Ordering::Acquire) {
                break;
            }
            // The build sends no run while the live pass runs: the
            // executor has at most its runs in flight ahead of the live
            // pass's.
            progress.pause();
            let result = match Pass::next_within(store, settings.pass_keys()) {
                Ok(Some(next)) => live(shared, memory, &next),
                Ok(None) => Ok(None),
                Err(e) => Err(e.into()),
            };
            progress.resume();
            report(shared, memory, &result);
            if let Err(e) = result {
                // Tried again after the evaluator's pause, once the build
                // has ended.
                fault = Some(e);
            }
        }
        running
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    })?;
    if let Some(e) = fault {
        return Err(e);
    }
    commit(shared, memory, evaluated, &publishing, Some(&build))
}

/// Commits `evaluated`; for a build pass planned as `build`, first
/// reconciled with the live passes that committed while it ran
/// (`repair::reconcile`). `None` when a close without drain came, or
/// nothing of a build is left.
fn commit(
    shared: &Shared,
    memory: &mut repair::Memory,
    mut evaluated: repair::Evaluated,
    publishing: &AtomicBool,
    build: Option<&repair::Build>,
) -> Result<Option<Committed>> {
    let store = &*shared.store;
    // The commit publishes between two of the driver's epochs, and the
    // prune after it runs before the next epoch begins, as the driver's
    // does. It goes before the driver's next epoch if that has not begun
    // (`Shared::stepping`): a live pass over one epoch of a bulk import
    // commits before the import's next epoch, not after its last.
    let _one = shared.stepping(true);
    if shared.state().closing == Some(false) {
        return Ok(None);
    }
    if let Some(build) = build
        && !repair::reconcile(store, &mut evaluated, build, memory.records())?
    {
        return Ok(None);
    }
    publishing.store(true, Ordering::Release);
    // The catalog in effect at the published epoch, which the driver sets
    // under the same lock, stays in effect at the pass's epoch.
    let mut extra = crate::plan::Object::new();
    if let Some(revision) = shared.state().catalog.clone() {
        extra.insert("catalog_revision".into(), revision.into());
    }
    let epoch = repair::commit_noting(store, &mut evaluated, extra)?;
    memory.committed(&evaluated.records, epoch);
    if evaluated.pass.build && evaluated.records.is_empty() {
        // A build pass always moves its first root's record; one that moved
        // none would find the same roots again.
        memory.stuck();
    }
    let through = evaluated.pass.through;
    {
        // The cursor and the oldest `reflects` move together, so that a
        // prune between them never passes history a record still needs.
        // So do the records' state a wait for builds reads
        // (`Engine::snapshot_built`): the cursor reaching a request with
        // the records of the pass before would end the wait before the
        // pass that gives the request's records had been seen.
        let mut state = shared.state();
        state.status.published = epoch;
        state.status.evaluated = through;
        state.status.backfilling = crate::backfilling(memory.unfailed());
        state.oldest_reflects = memory.oldest_reflects();
        state.oldest_building = memory.oldest_building();
        state.builds = memory.may_build();
    }
    shared.retain();
    Ok(Some((epoch, through)))
}
