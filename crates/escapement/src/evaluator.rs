//! The evaluator: brings the derived streams up to the source epochs the
//! driver publishes, one live pass at a time, and commits each pass as an
//! epoch of its own that moves the cursor `G`.
//!
//! ```text
//!   driver     source epoch e ─► state.last_source = e ─► notify
//!   evaluator  wakes: last_source > G
//!              Pass::next: G, H (latest source epoch), P (published)
//!              repair::live_on            (no lock: the driver goes on)
//!              stepping lock: repair::commit ─► epoch C, G = H
//!              state: published, evaluated ─► retain ─► notify
//! ```
//!
//! The pass runs without the driver's `stepping` lock, so writes keep
//! publishing while it evaluates; only the commit takes the lock, so that
//! one epoch publishes at a time. Nothing of a pass is visible before its
//! commit: a crash, or a close without drain, loses at most the pass in
//! progress, and the next pass from the same cursor computes it again.
//!
//! A fault commits nothing. It is reported in `Status::evaluator_fault`,
//! and the evaluator tries again after a pause that doubles up to
//! `fault_backoff`. A drain waits for the driver to stop, then runs passes
//! until `G` reaches the last source epoch; a fault ends it.

use crate::repair::{self, Pass};
use crate::series::Epoch;
use crate::{ActiveBuild, Result, Shared, State};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Whether a source epoch after the cursor waits for a pass.
pub(crate) fn due(state: &State) -> bool {
    state.last_source > state.status.evaluated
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
            None => waiting.is_none() && due(s),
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

/// Runs and commits one live pass: the epoch it published, or `None` when
/// no source epoch follows the cursor, or a close without drain came
/// while it ran. A fault is recorded in the state, and returned.
pub(crate) fn pass(shared: &Shared) -> Result<Option<Epoch>> {
    // One pass at a time; the comparisons are kept from one to the next.
    let mut comparisons = shared.comparisons.lock().unwrap_or_else(|e| e.into_inner());
    let result = run_pass(shared, &mut comparisons);
    let mut state = shared.state();
    match &result {
        Ok(Some((epoch, evaluated, backfilling))) => {
            state.status.published = *epoch;
            state.status.evaluated = *evaluated;
            state.status.evaluator_fault = None;
            if let Some(backfilling) = backfilling {
                state.status.backfilling = backfilling.clone();
            }
        }
        Ok(None) => state.status.evaluator_fault = None,
        Err(e) => state.status.evaluator_fault = Some(e.to_string()),
    }
    drop(state);
    shared.changed.notify_all();
    result.map(|r| r.map(|(epoch, ..)| epoch))
}

/// What a pass's commit leaves for the status: the epoch, the cursor, and
/// the count of records with no error when the pass changed a record.
type Committed = (Epoch, Epoch, Option<Option<crate::Backfilling>>);

fn run_pass(shared: &Shared, comparisons: &mut repair::Comparisons) -> Result<Option<Committed>> {
    let store = &*shared.store;
    let Some(pass) = Pass::next(store)? else {
        return Ok(None);
    };
    let progress = Arc::new(repair::Progress::default());
    let publishing = Arc::new(AtomicBool::new(false));
    let _clear = ClearBuild(shared);
    shared.state().active_build = Some(ActiveBuild {
        epoch: pass.derived + 1,
        publishing: Arc::clone(&publishing),
        progress: Arc::clone(&progress),
    });
    let mut evaluated = repair::live_on(
        store,
        &*shared.executors.epochs,
        &shared.settings.repair,
        &pass,
        comparisons,
        &repair::Clock::default(),
        Some(&progress),
    )?;
    // The commit publishes between two of the driver's epochs, and the
    // prune after it runs before the next epoch begins, as the driver's
    // does.
    let _one = shared.stepping.lock().unwrap_or_else(|e| e.into_inner());
    if shared.state().closing == Some(false) {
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
    let backfilling = match evaluated.records.is_empty() {
        true => None,
        false => Some(crate::backfilling(&store.maintenance(epoch)?)),
    };
    {
        let mut state = shared.state();
        state.status.published = epoch;
        state.status.evaluated = pass.through;
    }
    shared.retain();
    Ok(Some((epoch, pass.through, backfilling)))
}
