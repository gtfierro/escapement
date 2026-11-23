//! Epochs for the Escapement engine.
//!
//! [`build`] turns one epoch's source changes, and a plan to activate,
//! into the whole epoch: every derived reading that changes and every
//! maintenance record. It works out which windows are dirty, reads their
//! rows through [`escapement_series::view`], hands runs to an executor,
//! compares what comes back with what is stored, and keeps the records that
//! say how far behind each instance is. It does not publish: [`publish`]
//! does, with what `build` returned.
//!
//! The design is `docs/plans/data-processing-model.md` in the Acquirium
//! repository, sections "Evaluation" and "Freshness and failure"; the build
//! plan is `docs/plans/escapement-repair-build-plan.md`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod anchors;
mod instance;
mod schedule;

#[cfg(feature = "testing")]
pub mod testing;

use escapement_exec::Executor;
use escapement_geometry::Time;
use escapement_plan::{InstanceId, Plan};
use escapement_series::view::{self, View};
use escapement_series::{
    Changes, NewStream, Op, Publication, RecordChanges, Store, StreamId, StreamKind, plan_streams,
};

/// A published epoch's number.
pub type Number = escapement_series::Epoch;
use std::collections::{BTreeMap, BTreeSet};

/// Limits on one instance's work in one epoch. Exceeding one fails the
/// instance, with nothing of its work published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Windows sent to the function.
    pub windows: u64,
    /// Input rows read for them.
    pub input_rows: u64,
    /// Output rows returned.
    pub output_rows: u64,
}

impl Default for Limits {
    /// No limits.
    fn default() -> Self {
        Self {
            windows: u64::MAX,
            input_rows: u64::MAX,
            output_rows: u64::MAX,
        }
    }
}

/// How epochs are built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Per instance per epoch.
    pub limits: Limits,
    /// Input rows per run, at most, unless one window reads more.
    pub row_budget: usize,
    /// Threads building runs, reading and comparing.
    pub threads: usize,
}

impl Default for Settings {
    /// No limits, runs of up to 100,000 rows, and a thread for each core.
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            row_budget: 100_000,
            threads: std::thread::available_parallelism().map_or(1, usize::from),
        }
    }
}

/// One epoch to build.
#[derive(Clone, Debug)]
pub struct Epoch<'a> {
    /// The source changes, on top of the published epoch.
    pub changes: Changes,
    /// A plan to activate with this epoch, whole.
    pub activate: Option<&'a Plan>,
    /// Failed instances to retry on request.
    pub retry: BTreeSet<InstanceId>,
    /// An instance whose staged refresh to apply. Not yet supported.
    pub refresh: Option<InstanceId>,
}

impl<'a> Epoch<'a> {
    /// An epoch of source changes alone.
    pub fn new(changes: Changes) -> Self {
        Self {
            changes,
            activate: None,
            retry: BTreeSet::new(),
            refresh: None,
        }
    }

    /// The same epoch, also activating `plan`.
    pub fn activating(self, plan: &'a Plan) -> Self {
        Self {
            activate: Some(plan),
            ..self
        }
    }

    /// The same epoch, also retrying `instances`.
    pub fn retrying(self, instances: impl IntoIterator<Item = InstanceId>) -> Self {
        Self {
            retry: instances.into_iter().collect(),
            ..self
        }
    }
}

/// What one instance did in an epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Status {
    /// Dirty, and brought to the epoch: evaluated, or only retracted.
    Evaluated,
    /// Not dirty: its output was already the epoch's.
    Current,
    /// A synchronous instance it reads has a record, so it waits.
    Held,
    /// Evaluated, and failed: its output is kept, with a record.
    Failed,
    /// Failed earlier, and not due for a retry: its record is kept.
    Kept,
    /// Asynchronous: refreshed apart from epochs.
    Skipped,
    /// Removed by the plan activated: its output is retracted.
    Removed,
}

/// What one instance did in an epoch, and how much work it took.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstanceReport {
    /// What happened.
    pub status: Status,
    /// The anchors evaluated, in order.
    pub evaluated: Vec<Time>,
    /// The runs sent to the executor, counting retries. This and the row
    /// counts are the work done, which depends on how the windows were
    /// divided into runs; the rest of a report does not.
    pub runs: u64,
    /// The input rows sent.
    pub input_rows: u64,
    /// The output rows returned.
    pub output_rows: u64,
}

impl InstanceReport {
    pub(crate) fn new(status: Status) -> Self {
        Self {
            status,
            evaluated: Vec::new(),
            runs: 0,
            input_rows: 0,
            output_rows: 0,
        }
    }
}

/// What an epoch did, by instance. Step 6 stores it as the epoch record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Every instance of the plan before or after the epoch.
    pub instances: BTreeMap<InstanceId, InstanceReport>,
}

/// What an epoch publishes, and what it did.
#[derive(Clone, Debug, PartialEq)]
pub struct Built {
    /// Streams the activated plan adds.
    pub streams: Vec<NewStream>,
    /// The source changes and every derived change.
    pub changes: Changes,
    /// The records the epoch sets and clears.
    pub records: RecordChanges,
    /// What each instance did.
    pub report: Report,
}

/// Why an epoch cannot be built. A function's failure is never one: it
/// becomes a record.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Storage refused or failed.
    #[error("storage: {0}")]
    Store(#[from] escapement_series::Error),
    /// The executor could not attempt a run.
    #[error("execution: {0}")]
    Exec(#[from] escapement_exec::Error),
    /// The epoch asked for something that cannot be done.
    #[error("invalid: {0}")]
    Invalid(String),
}

/// What this crate returns.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Builds the next epoch from `epoch`'s source changes, on top of the
/// published epoch, activating its plan if it has one.
pub fn build(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    epoch: Epoch,
) -> Result<Built> {
    let base = store.published()?;
    if epoch.changes.base() != base {
        return Err(Error::Invalid(format!(
            "the changes are on top of epoch {}, and the published epoch is {base}",
            epoch.changes.base()
        )));
    }
    if epoch.refresh.is_some() {
        return Err(Error::Invalid(
            "applying a staged refresh is not supported yet".into(),
        ));
    }
    let base_plan = store.plan(base)?;
    let records = store.maintenance(base)?;
    let plan = epoch.activate.unwrap_or(&base_plan);
    let dag = plan
        .validate()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let known = store.streams()?;
    let streams = match epoch.activate {
        Some(plan) => {
            let next = known.last().map_or(0, |s| s.id.0 + 1);
            plan_streams(plan, &known, StreamId(next))?
        }
        None => Vec::new(),
    };
    let kinds: BTreeMap<StreamId, StreamKind> = known
        .iter()
        .chain(&streams)
        .map(|s| (s.id, s.kind))
        .collect();
    for stream in epoch.changes.streams() {
        if kinds.get(&stream) != Some(&StreamKind::Source) {
            return Err(Error::Invalid(format!(
                "the epoch's changes write stream {}, which is not a source stream",
                stream.0
            )));
        }
    }
    let ids: BTreeMap<String, StreamId> = known
        .iter()
        .chain(&streams)
        .map(|s| (s.name.clone(), s.id))
        .collect();

    let mut changes = epoch.changes;
    let mut report = Report::default();
    let mut record_changes = RecordChanges::new();
    // Decision 2: a removed instance's output is retracted, and its record
    // cleared.
    let mut retract = Vec::new();
    for (id, instance) in &base_plan.instances {
        if plan.instances.contains_key(id) {
            continue;
        }
        for stream in instance.outputs.values() {
            if let Some(&stream) = ids.get(stream) {
                retract.push(Op::Delete {
                    stream,
                    interval: escapement_geometry::Interval::ALL,
                });
            }
        }
        if records.contains_key(id) {
            record_changes.insert(id.clone(), None);
        }
        report
            .instances
            .insert(id.clone(), InstanceReport::new(Status::Removed));
    }
    view::apply(store, &mut changes, &retract)?;

    // The plans at the cuts, and how the plan built differs from each.
    let mut plans: BTreeMap<Number, Plan> = BTreeMap::new();
    for reflects in records
        .values()
        .map(|r| r.reflects)
        .chain(std::iter::once(base))
    {
        if let std::collections::btree_map::Entry::Vacant(e) = plans.entry(reflects) {
            e.insert(if reflects == base {
                base_plan.clone()
            } else {
                store.plan(reflects)?
            });
        }
    }
    let comparisons = plans
        .iter()
        .map(|(e, p)| (*e, escapement_plan::compare(p, plan)))
        .collect();
    let contexts = plan
        .templates
        .keys()
        .map(|t| Ok((t.clone(), escapement_exec::Context::new(plan, t)?)))
        .collect::<Result<_>>()?;
    let shared = instance::Shared {
        store,
        executor,
        settings,
        base,
        base_plan: &base_plan,
        plan,
        dag: &dag,
        records: &records,
        retry: &epoch.retry,
        ids: &ids,
        contexts: &contexts,
        plans: &plans,
        comparisons: &comparisons,
    };
    let board = schedule::run(&shared, changes)?;
    for (id, change) in board.records {
        record_changes.insert(id, change);
    }
    report.instances.extend(board.report);
    Ok(Built {
        streams,
        changes: board.changes,
        records: record_changes,
        report,
    })
}

/// Publishes `built` as the next epoch, activating `plan`, which must be
/// the plan it was built with, if it was built activating one. Returns the
/// epoch published.
pub fn publish(store: &dyn Store, built: &Built, plan: Option<&Plan>) -> Result<Number> {
    let epoch = built.changes.base() + 1;
    let mut publication =
        Publication::new(&built.streams, &built.changes).recording(&built.records);
    if let Some(plan) = plan {
        publication = publication.activating(plan);
    }
    store.publish(epoch, &publication)?;
    Ok(epoch)
}

/// The view of the epoch being built that `changes` give.
pub(crate) fn building(changes: &Changes) -> View<'_> {
    View::building(changes)
}
