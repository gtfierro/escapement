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
//!                          on the live workers
//!              otherwise, or after LIVE_STREAK live passes in a row
//!              that left records to build (state.live_streak):
//!                          builds: Pass::build: G, P; repair::Build::plan,
//!                          then Build::run on a thread of its own, on the
//!                          build workers; the next build pass planned
//!                          beside it (IN_FLIGHT), while the evaluator
//!                          runs and commits a live pass for each source
//!                          epoch, until no record may build
//!              stepping turn: repair::commit ─► epoch C (G = H if live;
//!                          a build first reconciled with the passes
//!                          committed since it was planned)
//!              state: published, evaluated, builds ─► retain ─► notify
//! ```
//!
//! A write does not wait for a build (`docs/execution.md`,
//! "Build passes"). Live and build passes run on
//! Python workers of their own (`Executors`), so while build passes run,
//! the evaluator's thread runs and commits a live pass for each source
//! epoch, and the builds go on beside it. A build then commits on top of
//! the passes committed since it was planned: `repair::reconcile` drops the
//! turns of instances whose record, output, read inputs or inputs' records
//! a live pass changed, and a later build pass makes those slices again;
//! the build's note counts them (`dropped`). A lease on each build's
//! cursor keeps retention behind what it reads. A manual engine runs
//! passes one after another.
//!
//! Two build passes are in flight at once: the next is planned while the
//! one before runs, from roots whose reach meets none of its
//! (`repair::Build::plan`), so the build workers do not wait for a pass's
//! last runs, its commit or the next one's planning. The two are
//! independent: each commits whenever it ends.
//!
//! A pass runs without the `stepping` turn, so writes keep publishing
//! while it evaluates; only the commit takes the turn, so that one epoch
//! publishes at a time. A commit waiting for the turn takes it before the
//! driver's next source epoch (`Shared::stepping`). Nothing of a pass is visible before its
//! commit: a crash, or a close without drain, loses at most the passes in
//! progress, and the next pass from the same cursor computes them again.
//!
//! A fault commits nothing; a panic in a build pass's thread is one
//! (`panicked`), so the flight still ends and the evaluator never waits on
//! a thread that is gone. It is reported in `Status::evaluator_fault`,
//! and the evaluator tries again after a pause that doubles up to
//! `fault_backoff`. A drain waits for the driver to stop, then runs live
//! passes until `G` reaches the last source epoch, and no new build pass;
//! a fault ends it.

use crate::repair::{self, Pass};
use crate::series::Epoch;
use crate::{ActiveBuild, Result, Shared, State};
use std::panic::AssertUnwindSafe;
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

/// Runs a live pass or starts build passes when records can build.
/// Returns the last epoch committed, if any, and reports faults to the
/// state.
pub(crate) fn pass(shared: &Shared) -> Result<Option<Epoch>> {
    // Only this thread plans and commits passes. The build threads use
    // the records, plans and comparisons saved at planning time.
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
    if memory.may_build() && shared.state().closing.is_none() {
        return build(shared, memory, &Pass::build(store)?);
    }
    match Pass::next_within(store, keys)? {
        Some(pass) if build_turn => live(shared, memory, &pass),
        _ => Ok(None),
    }
}

/// Registers a pass's progress for `Status::evaluating`, unless another
/// pass in progress has: a live pass run beside a build leaves the
/// build's, and the second build pass in flight takes the entry when the
/// first commits. Cleared when the returned guard drops.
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
    let mut planned = pass.clone();
    let pin = crate::upkeep::pin(shared, &mut planned)?;
    let pass = &planned;
    let progress = Arc::new(repair::Progress::default());
    let publishing = Arc::new(AtomicBool::new(false));
    let _clear = register(shared, pass, &progress, &publishing);
    // Released once the pass has committed, or has ended without.
    let admitted = shared.pauses.admitting();
    let evaluated = repair::live_on(
        &*shared.store,
        &*shared.executors.live,
        &shared.settings.repair,
        pass,
        memory,
        &repair::Clock::default(),
        Some(&progress),
        Some(&admitted),
    )?;
    commit(shared, memory, evaluated, &publishing, None, pin)
}

/// How many build passes the evaluator has in flight at once: one whose
/// runs the build workers are taking, and the next, planned while it runs,
/// whose runs take the places it frees as its last runs end.
///
/// One at a time, the build workers waited at every pass for its last
/// runs, its commit and the next pass's planning. On Eichler that was a
/// second or so a pass: little against a pass of the 75 `kwh-*` readers'
/// minutes, much against a pass of cleaners, a few seconds at two
/// workers and under one at eight. Two keep the workers busy across those
/// gaps; a third would only hold one more pass in memory.
const IN_FLIGHT: usize = 2;

/// A build pass in flight: planned, and running on a thread of its own.
struct Flight<'s, 'a> {
    build: Arc<repair::Build>,
    /// What the run returned, or the fault its panic became.
    running: std::thread::ScopedJoinHandle<'s, Result<repair::Evaluated>>,
    done: Arc<AtomicBool>,
    progress: Arc<repair::Progress>,
    publishing: Arc<AtomicBool>,
    /// Its entry in `Status::evaluating`, when it has one.
    clear: Option<ClearBuild<'a>>,
    /// Keeps retention behind what it reads.
    _pinned: Arc<crate::leases::Lease>,
    /// Independent of retention. Each flight can start at a different E.
    log: crate::upkeep::Pin<'a>,
    /// The templates its turns were admitted for: busy until it is dropped,
    /// after its commit.
    _admitted: Arc<crate::pause::Admitted>,
}

/// Plans, runs and commits build passes from `pass` on: one in a manual
/// engine, and in a background engine, as long as records may build and
/// nothing stops it, up to [`IN_FLIGHT`] at once, each running on a thread
/// of its own and planned beside those in flight (`repair::Build::plan`).
/// Meanwhile this thread runs and commits a live pass for each source
/// epoch published, on the live workers. The last epoch committed.
///
/// A close or a drain plans no more build passes and lets those in flight
/// end; a fault in a live pass does the same, and returns the fault
/// without committing them, as does a fault of a build pass, a panic
/// included, once the other in flight has ended.
fn build(shared: &Shared, memory: &mut repair::Memory, pass: &Pass) -> Result<Option<Committed>> {
    let store = &*shared.store;
    let (executor, settings) = (&*shared.executors.builds, &shared.settings.repair);
    // The places build runs take with the build workers, shared by every
    // build pass in flight.
    let gate = repair::Gate::new(executor.parallelism());
    let clock = repair::Clock::default();
    let mut planned = pass.clone();
    let first_pin = crate::upkeep::pin(shared, &mut planned)?;
    let pass = &planned;
    let Some(build) =
        repair::Build::plan(store, executor, settings, pass, memory, &Default::default())?
    else {
        return Ok(None);
    };
    if shared.state().closing.is_some() {
        return Ok(None);
    }
    if shared.settings.manual {
        let _pinned = crate::leases::Leases::pin(&shared.leases, pass.after);
        let progress = Arc::new(repair::Progress::default());
        let publishing = Arc::new(AtomicBool::new(false));
        let _clear = register(shared, pass, &progress, &publishing);
        let admitted = shared.pauses.admitting();
        let evaluated = build.run(
            store,
            executor,
            settings,
            &gate,
            &clock,
            Some(&progress),
            Some(&admitted),
        )?;
        return commit(
            shared,
            memory,
            evaluated,
            &publishing,
            Some(&build),
            first_pin,
        );
    }
    let mut fault: Option<crate::Error> = None;
    let mut last = None;
    std::thread::scope(|scope| -> Result<()> {
        let start = |build: repair::Build, log| {
            let pass = build.pass().clone();
            // The build reads sources at its cursor and derived streams at
            // its published epoch while live passes move the cursor and let
            // retention follow it. Pinned, so that no prune passes what the
            // build reads or what `reconcile` asks for after its cursor.
            // Retention is at most the cursor, and only this thread moves
            // the cursor, so it has not passed the pass's own since
            // `Pass::build` read it.
            let pinned = crate::leases::Leases::pin(&shared.leases, pass.after);
            let progress = Arc::new(repair::Progress::default());
            let publishing = Arc::new(AtomicBool::new(false));
            let clear = register(shared, &pass, &progress, &publishing);
            let build = Arc::new(build);
            let done = Arc::new(AtomicBool::new(false));
            // Held by the flight, so released once it has committed, or
            // has been dropped without.
            let admitted = Arc::new(shared.pauses.admitting());
            let running = {
                let (build, done, progress) =
                    (Arc::clone(&build), Arc::clone(&done), Arc::clone(&progress));
                let admitted = Arc::clone(&admitted);
                let (gate, clock) = (&gate, &clock);
                scope.spawn(move || {
                    // A panic in the run ends here as the flight's fault,
                    // so that `done` is set however the run ends: the
                    // wait below is for `done`, and a flight that never
                    // set it would hold the evaluator, and a close, for
                    // ever. Unwinding has dropped the run's guards, so its
                    // places with the build workers are free; what else
                    // it held goes with the flight, which commits nothing.
                    let run = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        build.run(
                            store,
                            executor,
                            settings,
                            gate,
                            clock,
                            Some(&progress),
                            Some(&admitted),
                        )
                    }));
                    let evaluated = match run {
                        Ok(evaluated) => evaluated.map_err(crate::Error::from),
                        Err(panic) => Err(panicked(panic)),
                    };
                    // Set under the state's lock, so that the wait below
                    // cannot miss it between its check and its sleep.
                    let state = shared.state();
                    done.store(true, Ordering::Release);
                    drop(state);
                    shared.changed.notify_all();
                    evaluated
                })
            };
            Flight {
                build,
                running,
                done,
                progress,
                publishing,
                clear,
                _pinned: pinned,
                log,
                _admitted: admitted,
            }
        };
        let mut flights = vec![start(build, first_pin)];
        // Whether planning beside the passes in flight found nothing to
        // take: tried again once one of them has committed.
        let mut blocked = false;
        let mut build_published = false;
        while !flights.is_empty() {
            let state = shared.state();
            // Give a due live pass a turn between build commits, even
            // when new builds finish as quickly as we can plan them.
            let live_turn = build_published && state.closing != Some(false) && due(&state);
            let more = !live_turn
                && flights.len() < IN_FLIGHT
                && !blocked
                && fault.is_none()
                && state.closing.is_none()
                && memory.may_build();
            drop(state);
            if more {
                let beside = flights
                    .iter()
                    .flat_map(|f| f.build.reach().iter().cloned())
                    .collect();
                let mut next = Pass::build(store)?;
                let pin = crate::upkeep::pin(shared, &mut next)?;
                match repair::Build::plan(store, executor, settings, &next, memory, &beside)? {
                    Some(build) if shared.state().closing.is_none() => {
                        flights.push(start(build, pin));
                    }
                    _ => blocked = true,
                }
                continue;
            }
            let (state, _) = shared.wait_until(None, |s| {
                flights.iter().any(|f| f.done.load(Ordering::Acquire))
                    || (fault.is_none() && s.closing != Some(false) && due(s))
            });
            drop(state);
            if (fault.is_some() || !live_turn)
                && let Some(k) = flights.iter().position(|f| f.done.load(Ordering::Acquire))
            {
                let flight = flights.swap_remove(k);
                // The flight caught its run's panic, so a join that fails
                // is a panic after it, in setting `done`; a fault all the
                // same.
                let evaluated = flight
                    .running
                    .join()
                    .unwrap_or_else(|panic| Err(panicked(panic)));
                let evaluated = match (evaluated, &fault) {
                    (Ok(evaluated), None) => evaluated,
                    (Err(e), None) => {
                        fault = Some(e);
                        continue;
                    }
                    (_, Some(_)) => continue,
                };
                let committed = commit(
                    shared,
                    memory,
                    evaluated,
                    &flight.publishing,
                    Some(&flight.build),
                    flight.log,
                );
                drop(flight.clear);
                let committed = match committed {
                    Ok(c) => c,
                    Err(e) => {
                        fault = Some(e);
                        continue;
                    }
                };
                report(shared, memory, &Ok(committed));
                last = committed.or(last);
                build_published |= committed.is_some();
                blocked = false;
                // The pass still in flight takes the entry in
                // `Status::evaluating` this one leaves.
                for f in flights.iter_mut().filter(|f| f.clear.is_none()) {
                    f.clear = register(shared, f.build.pass(), &f.progress, &f.publishing);
                }
                continue;
            }
            // The live pass's runs go to the live workers, so the builds
            // go on beside it.
            let result = match Pass::next_within(store, settings.pass_keys()) {
                Ok(Some(next)) => live(shared, memory, &next),
                Ok(None) => Ok(None),
                Err(e) => Err(e.into()),
            };
            report(shared, memory, &result);
            build_published = false;
            match result {
                Ok(committed) => last = committed.or(last),
                // Try again after the evaluator's pause, once the builds end.
                Err(e) => fault = Some(e),
            }
        }
        Ok(())
    })?;
    match fault {
        Some(e) => Err(e),
        None => Ok(last),
    }
}

/// The fault a build pass's panic becomes, with the panic's message:
/// reported in `Status::evaluator_fault`, and returned by a drain that
/// stops at it, as any fault of a build pass is.
fn panicked(panic: Box<dyn std::any::Any + Send>) -> crate::Error {
    let message = panic
        .downcast_ref::<&str>()
        .map(|m| m.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "with no message".into());
    crate::Error::Fault(format!("a build pass panicked: {message}"))
}

/// Commits `evaluated`; for a build pass planned as `build`, first
/// reconciled if a source epoch follows its cursor (`repair::reconcile`).
/// `None` when a close without drain came, or
/// nothing of a build is left.
fn commit(
    shared: &Shared,
    memory: &mut repair::Memory,
    mut evaluated: repair::Evaluated,
    publishing: &AtomicBool,
    build: Option<&repair::Build>,
    log: crate::upkeep::Pin<'_>,
) -> Result<Option<Committed>> {
    let store = &*shared.store;
    // The commit publishes between two of the driver's epochs, and the
    // prune after it runs before the next epoch begins, as the driver's
    // does. It goes before the driver's next epoch if that has not begun
    // (`Shared::stepping`): a live pass over one epoch of a bulk import
    // commits before the import's next epoch, not after its last.
    let _one = shared.stepping(true);
    let state = shared.state();
    if state.closing == Some(false) {
        return Ok(None);
    }
    let last_source = state.last_source;
    drop(state);
    // With no source epoch past the build's cursor, any intervening
    // commits are from builds planned with disjoint roots and readers.
    // Their changes cannot invalidate this pass. The stepping turn keeps
    // the driver from publishing a source epoch between this check and
    // the commit.
    // A concurrent activation may have ended records independently
    // of our pass. Refresh before applying its delta, or committed()
    // would advance the cache past those removals.
    if last_source > evaluated.pass.derived {
        memory.refresh(store)?;
    }
    if let Some(build) = build
        && last_source > build.pass().after
        && !repair::reconcile(
            store,
            &mut evaluated,
            build,
            memory.records(),
            memory.forcing(),
        )?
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
    memory.committed(&evaluated.records, &evaluated.forced, epoch);
    if evaluated.pass.build && evaluated.records.is_empty() && evaluated.forced.is_empty() {
        // A build pass always moves its first root's record or rows; one
        // that moved none would find the same roots again.
        memory.stuck();
    }
    // Reconciliation and publication are over. Release before exposing
    // the new cursor so a just-awakened flush cannot see a stale blocker.
    // Until then the old E still bounds any concurrent settlement.
    drop(log);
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
        // A snapshot waiter can observe this cursor before retain() and
        // report() finish. A successful retry must retire the previous
        // fault in the same critical section as its visible progress.
        state.status.evaluator_fault = None;
        // No source publication can slip past last_source while we own
        // the turn. A caught-up pass makes its own derived rows eligible.
        state.status.eligible = if through >= state.last_source {
            epoch
        } else {
            state.status.eligible.max(through)
        };
        state.status.backfilling = crate::backfilling(memory.unfailed());
        state.oldest_reflects = memory.oldest_reflects();
        state.oldest_building = memory.oldest_building();
        state.builds = memory.may_build();
    }
    shared.retain();
    Ok(Some((epoch, through)))
}
