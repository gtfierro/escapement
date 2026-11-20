use super::*;
use crate::store::cached;
pub(super) const REFRESH_SOURCE: &str = "escapement:refresh";

#[derive(Default)]
pub(super) struct Schedule {
    last_started: Option<(u64, Instant)>,
    clean_through: Option<(u64, u64)>,
}

pub(crate) enum RefreshEvent {
    Started(CachedRun),
    Ready,
}

impl Engine {
    pub(crate) fn supports_refresh(&self) -> Result<bool> {
        Ok(self.store()?.supports_sealing())
    }

    pub(crate) fn background_executor(&self) -> Option<Box<dyn Executor>> {
        self.executor.background()
    }

    /// Compute and admit one due cached refresh for a manually driven engine.
    /// The resulting request is published by a subsequent step.
    pub fn refresh_once(&self) -> Result<Option<Receipt>> {
        let executor = self.background_executor();
        self.advance_refresh(executor.as_deref(), |_| {})
    }

    pub(crate) fn advance_refresh(
        &self,
        executor: Option<&dyn Executor>,
        mut progress: impl FnMut(RefreshEvent),
    ) -> Result<Option<Receipt>> {
        let Ok(mut schedule) = self.refresh_schedule.try_lock() else {
            return Ok(None);
        };
        let (snapshot, staging, history) = {
            let store = self.store()?;
            if store.pending_refresh.is_some() || store.snapshot.cached.is_empty() {
                return Ok(None);
            }
            let Some(staging) = store.staging() else {
                return Ok(None);
            };
            (store.snapshot.clone(), staging, store.pin_history())
        };
        let id = if let Some(id) = cached::ready(staging.blocks_directory(), &snapshot)? {
            id
        } else {
            let plan = snapshot.plan.as_ref().expect("cached state has plan");
            let Some((index, (operator, settings))) = plan
                .operators
                .iter()
                .enumerate()
                .find_map(|(index, operator)| Some((index, (operator, operator.cached?))))
            else {
                return Ok(None);
            };
            let state = &snapshot.cached[&operator.id];
            if schedule.last_started.is_some_and(|(generation, last)| {
                generation == state.generation
                    && last.elapsed() < Duration::from_millis(settings.every_ms)
            }) {
                return Ok(None);
            }
            if let Some(published) = &state.published
                && published.generation == state.generation
            {
                let after = schedule
                    .clean_through
                    .filter(|(generation, _)| *generation == state.generation)
                    .map_or(published.input_epoch, |(_, epoch)| {
                        epoch.max(published.input_epoch)
                    });
                let mut dirty = false;
                for input in &operator.inputs {
                    if history.input_changed(input, after)? {
                        dirty = true;
                        break;
                    }
                }
                if !dirty {
                    schedule.clean_through = Some((state.generation, snapshot.epoch));
                    return Ok(None);
                }
            }
            let run = CachedRun {
                operator: operator.id.clone(),
                generation: state.generation,
                input_epoch: snapshot.epoch,
            };
            schedule.last_started = Some((run.generation, Instant::now()));
            progress(RefreshEvent::Started(run.clone()));
            let dedicated = executor.is_some();
            let executor = executor.unwrap_or(self.executor.as_ref());
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                cached::compute(&staging, &snapshot, index, run, executor, &self.limits)
            }))
            .unwrap_or_else(|_| Err(Error::Execution("cached refresh panicked".into())));
            match result {
                Ok(id) => {
                    progress(RefreshEvent::Ready);
                    id
                }
                Err(error) => {
                    // A shared executor may still be maintaining live epochs.
                    if dedicated {
                        executor.reset();
                    }
                    return Err(error);
                }
            }
        };
        let request = Request::ApplyRefresh { id: id.clone() };
        let payload = serde_json::to_string(&request)?;
        let hash = store::request_digest(payload.as_bytes());
        match self
            .admit(vec![Submission {
                source: REFRESH_SOURCE.into(),
                request_id: id,
                request,
                payload,
                hash,
            }])?
            .pop()
            .expect("one refresh admission")
        {
            Ok(receipt) => Ok(Some(receipt)),
            Err(Error::Capacity(_)) => Ok(None), // A ready manifest stays on disk.
            Err(error) => Err(error),
        }
    }
}
