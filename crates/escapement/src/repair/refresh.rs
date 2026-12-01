//! Asynchronous refresh: computing one apart from epochs, staged in the
//! store as it goes, and what an epoch that applies one installs.

use crate::exec::{Context, Executor};
use crate::geometry::{Interval, IntervalSet, UNBOUNDED_START};
use crate::plan::{Freshness, InstanceId, Plan};
use crate::repair::instance::{Applying, Shared, Stage, Work};
use crate::repair::{Error, InstanceReport, Limits, Number, Refresh, Result, Settings, Status};
use crate::series::batch::readings_rows;
use crate::series::{Changes, RecordError, Records, Store};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

/// What a refresh did, and what it asks an epoch to do.
#[derive(Clone, Debug, PartialEq)]
pub struct Refreshed {
    /// What happened: `Evaluated` when the refresh is staged whole,
    /// `Failed`, or why there was nothing to do: `Current`, `Kept` for a
    /// record with an error, `Held`, or `Removed`.
    pub report: InstanceReport,
    /// The request to submit, as [`crate::repair::Epoch::refresh`].
    pub request: Option<Refresh>,
}

/// Computes a refresh of asynchronous instance `instance` as of published
/// epoch `pinned`, from its record's cut, staging each run's output in the
/// store as it finishes. Resumes a staged refresh of the same instance,
/// pinned epoch and definition from its checkpoint, and discards any
/// other. Returns once every dirty window is staged, or the function has
/// failed, in which case what was staged is discarded.
/// A refresh whose pinned definition has since been replaced can stop
/// without submitting an epoch.
///
/// Nothing is done for an instance with no record, which is current, or
/// that is synchronous at `pinned`; one
/// whose record has an error, until an epoch finds it due for a retry; and
/// one that a synchronous instance it reads holds at `pinned`. The limits
/// do not apply: a refresh does not hold up epochs.
pub fn refresh(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    instance: &InstanceId,
    pinned: Number,
) -> Result<Refreshed> {
    let published = store.published()?;
    if pinned > published {
        return Err(Error::Invalid(format!(
            "a refresh pinned at epoch {pinned}, and the published epoch is {published}"
        )));
    }
    let nothing = |status| {
        Ok(Refreshed {
            report: InstanceReport::new(status),
            request: None,
        })
    };
    let plan = store.plan(pinned)?;
    let staged = store.staging()?.remove(instance);
    let Some(template) = plan
        .templates
        .get(&instance.template)
        .filter(|_| plan.instances.contains_key(instance))
    else {
        if staged.is_some() {
            store.discard(instance)?;
        }
        return nothing(Status::Removed);
    };
    if template.freshness != Freshness::Asynchronous {
        // Synchronous at `pinned`: an activation can change a template's
        // freshness.
        return nothing(Status::Current);
    }
    let records = store.maintenance(pinned)?;
    let Some(record) = records.get(instance) else {
        return nothing(Status::Current);
    };
    if record.error.is_some() {
        return nothing(Status::Kept);
    }
    if record.reflects > pinned {
        return Err(Error::Invalid(format!(
            "a refresh of {instance} pinned at epoch {pinned}, before the epoch it reflects, {}",
            record.reflects
        )));
    }
    let dag = plan
        .validate()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let held = dag.sources(instance).iter().any(|s| {
        plan.templates[&s.template].freshness == Freshness::Synchronous && records.contains_key(s)
    });
    if held {
        return nothing(Status::Held);
    }

    let definition = plan.digest(instance).unwrap_or_default();
    let replaced =
        |current| -> Result<bool> {
            Ok(current != pinned
                && store.plan(current)?.digest(instance).as_ref() != Some(&definition))
        };
    if replaced(published)? {
        return nothing(Status::Current);
    }
    let apply = Some(Refresh::Apply(instance.clone()));
    let stage = match staged {
        Some(s) if s.pinned == pinned && s.definition == definition => {
            if s.finished == IntervalSet::from(Interval::ALL) {
                return Ok(Refreshed {
                    report: InstanceReport::new(Status::Evaluated),
                    request: apply,
                });
            }
            let rows = readings_rows(&store.staged(instance)?)?;
            Stage {
                pinned,
                definition: definition.clone(),
                finished: s.finished.hull().map_or(UNBOUNDED_START, |h| h.end),
                region: s.region,
                resume: Some(rows),
            }
        }
        other => {
            if other.is_some() {
                store.discard(instance)?;
            }
            Stage {
                pinned,
                definition: definition.clone(),
                finished: UNBOUNDED_START,
                region: IntervalSet::new(),
                resume: None,
            }
        }
    };

    let mut plans: BTreeMap<Number, Plan> = BTreeMap::new();
    if record.reflects != pinned {
        plans.insert(record.reflects, store.plan(record.reflects)?);
    }
    plans.insert(pinned, plan.clone());
    let comparisons = plans
        .iter()
        .map(|(&e, p)| {
            let c = if e == pinned {
                crate::repair::unchanged_comparison(&plan)
            } else {
                crate::plan::compare(p, &plan)
            };
            (e, c)
        })
        .collect();
    let contexts: BTreeMap<String, OnceLock<Context>> =
        [(instance.template.clone(), OnceLock::new())].into();
    let ids = store
        .streams()?
        .into_iter()
        .map(|s| (s.name, s.id))
        .collect();
    let settings = Settings {
        limits: Limits::default(),
        ..*settings
    };
    let retry = BTreeSet::new();
    let clock = crate::repair::Clock::default();
    let outputs = plan.outputs().map(|(s, _, _)| s).collect();
    let shared = Shared {
        store,
        executor,
        settings: &settings,
        base: pinned,
        base_plan: &plan,
        plan: &plan,
        outputs: &outputs,
        dag: &dag,
        records: &records,
        retry: &retry,
        ids: &ids,
        contexts: &contexts,
        plans: &plans,
        comparisons: &comparisons,
        applying: None,
        clock: &clock,
    };
    let work = Work::new(
        &shared,
        instance,
        template,
        Changes::new(pinned),
        record.reflects,
        Some(record.definition.clone()),
    )?;
    let outcome = work.refresh(stage);
    if let Err(Error::Store(crate::series::Error::Invalid(_))) = &outcome
        && replaced(store.published()?)?
    {
        // Activation can replace the outputs while the refresh is staging rows.
        if store
            .staging()?
            .get(instance)
            .is_some_and(|s| s.pinned == pinned && s.definition == definition)
        {
            store.discard(instance)?;
        }
        return nothing(Status::Current);
    }
    let (report, error) = outcome?;
    let request = match error {
        None => apply,
        Some(error) => {
            store.discard(instance)?;
            Some(Refresh::Failed {
                instance: instance.clone(),
                pinned,
                error,
            })
        }
    };
    Ok(Refreshed { report, request })
}

/// What an epoch on top of `base` does with `refresh`, and the staged
/// refreshes it removes. A refresh that no longer applies, because the
/// instance was removed or redefined since it was pinned or is no longer
/// behind as it was, does nothing, and its staged output is discarded.
pub(crate) fn applying(
    store: &dyn Store,
    base: Number,
    plan: &Plan,
    records: &Records,
    refresh: &Refresh,
) -> Result<(Option<Applying>, Vec<InstanceId>)> {
    let id = refresh.instance();
    let asynchronous = plan.instances.contains_key(id)
        && plan.templates[&id.template].freshness == Freshness::Asynchronous;
    let behind = |pinned: Number| {
        records
            .get(id)
            .is_some_and(|r| r.error.is_none() && r.reflects <= pinned)
    };
    match refresh {
        Refresh::Apply(_) => {
            let Some(staging) = store.staging()?.remove(id) else {
                return Ok((None, Vec::new()));
            };
            let applied = vec![id.clone()];
            let current = asynchronous
                && plan.digest(id).as_ref() == Some(&staging.definition)
                && behind(staging.pinned);
            if !current {
                return Ok((None, applied));
            }
            if staging.finished != IntervalSet::from(Interval::ALL) {
                return Err(Error::Invalid(format!(
                    "the staged refresh of {id} is not complete"
                )));
            }
            let rows = readings_rows(&store.staged(id)?)?;
            Ok((
                Some(Applying::Rows {
                    id: id.clone(),
                    pinned: staging.pinned,
                    region: staging.region,
                    rows,
                }),
                applied,
            ))
        }
        Refresh::Failed { pinned, error, .. } => {
            if *pinned > base {
                return Err(Error::Invalid(format!(
                    "a refresh pinned at epoch {pinned}, after the base, {base}"
                )));
            }
            if !matches!(error, RecordError::Failed { .. }) {
                return Err(Error::Invalid(
                    "a failed refresh's error is a failure".into(),
                ));
            }
            let current = asynchronous
                && behind(*pinned)
                && store.plan(*pinned)?.digest(id) == plan.digest(id);
            Ok((
                current.then(|| Applying::Failed {
                    id: id.clone(),
                    pinned: *pinned,
                    error: error.clone(),
                }),
                Vec::new(),
            ))
        }
    }
}
