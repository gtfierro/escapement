//! The refresher: one thread, with an executor of its own, that refreshes
//! the asynchronous instance furthest behind and asks an epoch to apply
//! what it computed.
//!
//! It chooses among asynchronous instances whose record has no error: the
//! one whose output reflects the oldest epoch, ties in DAG order. It skips
//! an instance whose refresh was applied within `refresh_interval`, and
//! one a refresh found nothing to do for at the published epoch. The epoch
//! a refresh reads is pinned, so that pruning keeps it, until the refresh
//! is staged; the staged refresh's own pin keeps it after. On close, the
//! refresh stops at its next run and keeps what it staged, which the next
//! refresh of the instance at the same epoch resumes from.

use crate::{Error, Receipt, Result, Shared};
use escapement_exec::{Attempt, Executor, Run};
use escapement_plan::{Freshness, InstanceId};
use escapement_series::{Epoch, Request, RequestId};
use std::time::{Duration, Instant};

/// The source of the requests the refresher submits.
const SOURCE: &str = "refresher";

/// The least the refresher waits with nothing to do.
const IDLE: Duration = Duration::from_millis(50);

/// The refresher's thread.
pub(crate) fn run(shared: &Shared) {
    let idle = shared.settings.refresh_interval.max(IDLE);
    loop {
        let published = shared.state().status.published;
        // Wait for the epoch that applies the refresh; or, with nothing to
        // do, until an epoch publishes or an instance may have come due.
        let (deadline, applying) = match refresh_once(shared) {
            Ok(Some(receipt)) => (None, Some(receipt.sequence)),
            Ok(None) | Err(_) => (Some(Instant::now() + idle), None),
        };
        let (state, _) = shared.wait_until(deadline, |s| {
            s.closing.is_some()
                || match applying {
                    Some(seq) => s.status.applied >= seq,
                    None => s.status.published != published,
                }
        });
        if state.closing.is_some() {
            return;
        }
    }
}

/// The refresher's executor: the engine's, failing every run once the
/// engine closes, as one that cannot attempt it.
struct Stopping<'a> {
    shared: &'a Shared,
}

impl Executor for Stopping<'_> {
    fn evaluate(&self, run: &Run) -> escapement_exec::Result<Attempt> {
        if self.shared.state().closing.is_some() {
            return Err(escapement_exec::Error::Worker(
                "the engine is closing".into(),
            ));
        }
        self.shared.executors.refresh.evaluate(run)
    }
}

/// The asynchronous instances due for a refresh at `published`, most
/// behind first.
fn due(shared: &Shared, published: Epoch) -> Result<Vec<InstanceId>> {
    let store = &*shared.store;
    let plan = store.plan(published)?;
    let order = plan
        .validate()
        .map_err(|e| Error::Fault(format!("the published plan: {e}")))?
        .order()
        .to_vec();
    let records = store.maintenance(published)?;
    let state = shared.state();
    let mut due: Vec<(Epoch, usize, InstanceId)> = order
        .into_iter()
        .enumerate()
        .filter(|(_, id)| plan.templates[&id.template].freshness == Freshness::Asynchronous)
        .filter_map(|(n, id)| {
            let record = records.get(&id)?;
            if record.error.is_some()
                || state.idle.get(&id) == Some(&published)
                || state
                    .refreshed
                    .get(&id)
                    .is_some_and(|at| at.elapsed() < shared.settings.refresh_interval)
            {
                return None;
            }
            Some((record.reflects, n, id))
        })
        .collect();
    due.sort();
    Ok(due.into_iter().map(|(_, _, id)| id).collect())
}

/// Refreshes the asynchronous instance furthest behind and submits what
/// the refresh asks for: its receipt, or `None` when no instance is due.
pub(crate) fn refresh_once(shared: &Shared) -> Result<Option<Receipt>> {
    let store = &*shared.store;
    let executor = Stopping { shared };
    loop {
        let published = {
            let state = shared.state();
            if state.closing.is_some() {
                return Ok(None);
            }
            state.status.published
        };
        let Some(id) = due(shared, published)?.into_iter().next() else {
            return Ok(None);
        };
        {
            // Pinned under the state's lock, which pruning takes.
            let mut state = shared.state();
            if state.status.retention > published {
                continue;
            }
            state.status.refreshing = Some((id.clone(), published));
        }
        shared.changed.notify_all();
        let refreshed =
            escapement_repair::refresh(store, &executor, &shared.settings.repair, &id, published);
        let (request, accepted) = {
            let mut state = shared.state();
            state.status.refreshing = None;
            state.status.refresh_fault = refreshed.as_ref().err().map(ToString::to_string);
            let Some(request) = refreshed?.request else {
                state.idle.insert(id, published);
                continue;
            };
            state.refreshed.insert(id.clone(), Instant::now());
            (request, state.status.accepted)
        };
        shared.changed.notify_all();
        let identity = RequestId::new(SOURCE, format!("{id} at {published} after {accepted}"));
        return shared
            .submit(identity, Request::Refresh(request), Vec::new(), None)
            .map(Some);
    }
}
