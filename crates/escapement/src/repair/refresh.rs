//! Asynchronous refresh: computing one apart from epochs into memory, and
//! what an epoch that applies a queued refresh installs.

use crate::exec::{Context, Executor};
use crate::plan::{Active, Freshness, InstanceId, Plan};
use crate::repair::instance::{Applying, Shared, Work};
use crate::repair::{Error, InstanceReport, Limits, Number, Refresh, Result, Settings, Status};
use crate::series::{Changes, RecordError, Records, Store};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

/// What a refresh did, and what it asks an epoch to do.
#[derive(Clone, Debug, PartialEq)]
pub struct Refreshed {
    /// What happened: `Evaluated` when the refresh finished, `Failed`, or
    /// why there was nothing to do: `Current`, `Kept` for a record with an
    /// error, `Held`, or `Removed`.
    pub report: InstanceReport,
    /// The request to submit, as [`crate::repair::Epoch::refresh`].
    pub request: Option<Refresh>,
}

/// Computes a refresh of asynchronous instance `instance` as of published
/// epoch `pinned`, from its record's cut, returning the completed replacement
/// or failure to enqueue through the log. A refresh whose pinned definition
/// has since been replaced stops without submitting an epoch.
///
/// Nothing is done for an instance with no record, which is current, or
/// that is synchronous at `pinned`; one whose record has an error, until an
/// epoch finds it due for a retry; and one that a synchronous instance it
/// reads holds at `pinned`. The limits do not apply: a refresh does not
/// hold up epochs.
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
    let plan = store.active(pinned)?;
    let Some(template) = plan
        .templates
        .get(&instance.template)
        .filter(|_| plan.instances.contains_key(instance))
    else {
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
        .dag()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let held = dag.sources(instance).iter().any(|s| {
        plan.templates[&s.template].freshness == Freshness::Synchronous && records.contains_key(s)
    });
    if held {
        return nothing(Status::Held);
    }

    let definition = plan.digest(instance).unwrap_or_default().to_owned();
    let replaced = |current| -> Result<bool> {
        Ok(current != pinned
            && store.active(current)?.digest(instance) != Some(definition.as_str()))
    };
    if replaced(published)? {
        return nothing(Status::Current);
    }

    let mut plans: BTreeMap<Number, Arc<Active>> = BTreeMap::new();
    if record.reflects != pinned {
        plans.insert(record.reflects, store.active(record.reflects)?);
    }
    plans.insert(pinned, Arc::clone(&plan));
    let comparisons = plans
        .iter()
        .map(|(&e, p)| {
            let c = if e == pinned {
                crate::repair::unchanged_comparison(&plan)
            } else {
                crate::plan::compare_active(p, &plan)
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
    let defer_backfill = BTreeSet::new();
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
        dag,
        records: &records,
        retry: &retry,
        ids: &ids,
        contexts: &contexts,
        plans: &plans,
        comparisons: &comparisons,
        applying: None,
        clock: &clock,
        progress: None,
        defer_backfill: &defer_backfill,
    };
    let work = Work::new(
        &shared,
        instance,
        template,
        Changes::new(pinned),
        record.reflects,
        Some(record.definition.clone()),
    )?;
    let (report, outcome) = work.refresh()?;
    if replaced(store.published()?)? {
        return nothing(Status::Current);
    }
    let request = match outcome {
        Ok((region, rows)) => Some(Refresh::Apply {
            instance: instance.clone(),
            pinned,
            definition,
            region,
            rows,
        }),
        Err(error) => Some(Refresh::Failed {
            instance: instance.clone(),
            pinned,
            error,
        }),
    };
    Ok(Refreshed { report, request })
}

/// What an epoch on top of `base` does with `refresh`. A refresh that no
/// longer applies, because the instance was removed or redefined since it
/// was pinned or is no longer behind as it was, does nothing.
pub(crate) fn applying(
    store: &dyn Store,
    base: Number,
    plan: &Plan,
    records: &Records,
    refresh: &Refresh,
) -> Result<Option<Applying>> {
    let id = refresh.instance();
    let asynchronous = plan.instances.contains_key(id)
        && plan.templates[&id.template].freshness == Freshness::Asynchronous;
    let behind = |pinned: Number| {
        records
            .get(id)
            .is_some_and(|r| r.error.is_none() && r.reflects <= pinned)
    };
    match refresh {
        Refresh::Apply {
            pinned,
            definition,
            region,
            rows,
            ..
        } => {
            if *pinned > base {
                return Err(Error::Invalid(format!(
                    "a refresh pinned at epoch {pinned}, after the base, {base}"
                )));
            }
            let current =
                asynchronous && plan.digest(id).as_ref() == Some(definition) && behind(*pinned);
            Ok(current.then(|| Applying::Rows {
                id: id.clone(),
                pinned: *pinned,
                region: region.clone(),
                rows: rows.clone(),
            }))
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
                && store.active(*pinned)?.digest(id) == plan.digest(id).as_deref();
            Ok(current.then(|| Applying::Failed {
                id: id.clone(),
                pinned: *pinned,
                error: error.clone(),
            }))
        }
    }
}
