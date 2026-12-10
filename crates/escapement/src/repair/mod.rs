//! Epochs for the Escapement engine.
//!
//! [`build`] turns one epoch's source changes, and a plan to activate,
//! into the whole epoch: every derived reading that changes and every
//! maintenance record. It works out which windows are dirty, reads their
//! rows through [`crate::series::view`], hands runs to an executor,
//! compares what comes back with what is stored, and keeps the records that
//! say how far behind each instance is. It does not publish: [`publish`]
//! does, with what `build` returned.

mod anchors;
mod backfill;
mod instance;
mod prefetch;
mod preview;
mod refresh;
mod schedule;

pub(crate) use backfill::remaining as backfilling_remaining;
pub use preview::{InstancePreview, Preview, preview};
pub use refresh::{Refreshed, refresh};

use crate::exec::Executor;
use crate::geometry::Time;
use crate::plan::{Active, Class, Comparison, InstanceId, Plan, Rows as PlanRows};
use crate::series::view::{self, View};
use crate::series::{
    Changes, NewStream, Op, Publication, Record, RecordChanges, RecordError, Refresh, Store,
    StreamId, StreamKind, plan_streams,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// A published epoch's number.
pub type Number = crate::series::Epoch;
use std::collections::{BTreeMap, BTreeSet};

/// Atomic counters updated while an epoch is being built, so callers can
/// observe progress without blocking the driver.
#[derive(Debug, Default)]
pub(crate) struct Progress {
    instances_total: AtomicU64,
    instances_done: AtomicU64,
    windows_done: AtomicU64,
    output_rows: AtomicU64,
}

impl Progress {
    pub(crate) fn set_instances_total(&self, total: u64) {
        self.instances_total.store(total, Ordering::Release);
    }

    pub(crate) fn instance_done(&self, windows: u64, output_rows: u64) {
        self.instances_done.fetch_add(1, Ordering::Relaxed);
        self.windows_done.fetch_add(windows, Ordering::Relaxed);
        self.output_rows.fetch_add(output_rows, Ordering::Relaxed);
    }

    /// Snapshot `(instances_total, instances_done, windows_done, output_rows)`.
    pub(crate) fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.instances_total.load(Ordering::Acquire),
            self.instances_done.load(Ordering::Relaxed),
            self.windows_done.load(Ordering::Relaxed),
            self.output_rows.load(Ordering::Relaxed),
        )
    }
}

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
    /// Input rows per chunked backfill epoch. When smaller than `usize::MAX`,
    /// an activation whose new or redefined synchronous instances exceed this
    /// budget defers them into bounded `Backfilling` epochs instead of
    /// computing all history in memory at once.
    pub backfill_budget_rows: usize,
    /// The most stream time, in nanoseconds, that one shared read may
    /// cover. The dirty instances of one template at one depth of the DAG
    /// read storage together, one query for many, in parts of at most this
    /// much; an instance that alone reads more reads by itself. `0` reads
    /// every instance by itself. Sharing changes how many queries an epoch
    /// issues, never what it builds.
    pub read_span: u64,
}

/// The default [`Settings::read_span`]: 1,024 stream-hours. A live epoch
/// dirties a window or two of each instance it touches, so this holds
/// hundreds of instances' reads; a backfill or a long late write reads
/// alone, as every instance once did.
pub const READ_SPAN: u64 = 1024 * 3_600_000_000_000;

impl Default for Settings {
    /// No limits, runs of up to 100,000 rows, a thread for each core,
    /// inline single-epoch activations (`backfill_budget_rows = usize::MAX`),
    /// and shared reads of up to [`READ_SPAN`].
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            row_budget: 100_000,
            threads: std::thread::available_parallelism().map_or(1, usize::from),
            backfill_budget_rows: usize::MAX,
            read_span: READ_SPAN,
        }
    }
}

/// One epoch to build.
#[derive(Clone, Debug)]
pub struct Epoch<'a> {
    /// Source streams the epoch adds, which `changes` may write.
    pub streams: Vec<NewStream>,
    /// The source changes, on top of the published epoch.
    pub changes: Changes,
    /// A plan to activate with this epoch, whole.
    pub activate: Option<&'a Plan>,
    /// Failed instances to retry on request, and asynchronous instances
    /// whose refresh failed or was rejected, to refresh again.
    pub retry: BTreeSet<InstanceId>,
    /// Also retry every instance whose record has an error.
    pub retry_failed: bool,
    /// A refresh to apply, which [`refresh`] asked for. An epoch that
    /// applies one has no source changes and activates no plan.
    pub refresh: Option<Refresh>,
    /// Advance chunked background backfill by one bounded step. An epoch that
    /// backfills has no source changes and activates no plan.
    pub backfill: bool,
}

impl<'a> Epoch<'a> {
    /// An epoch of source changes alone.
    pub fn new(changes: Changes) -> Self {
        Self {
            streams: Vec::new(),
            changes,
            activate: None,
            retry: BTreeSet::new(),
            retry_failed: false,
            refresh: None,
            backfill: false,
        }
    }

    /// The same epoch, also activating `plan`.
    pub fn activating(self, plan: &'a Plan) -> Self {
        Self {
            activate: Some(plan),
            ..self
        }
    }

    /// The same epoch, also adding the source streams `streams`.
    pub fn adding(self, streams: Vec<NewStream>) -> Self {
        Self { streams, ..self }
    }

    /// The same epoch, also retrying `instances`.
    pub fn retrying(self, instances: impl IntoIterator<Item = InstanceId>) -> Self {
        Self {
            retry: instances.into_iter().collect(),
            ..self
        }
    }

    /// The same epoch, also retrying every instance whose record has an
    /// error.
    pub fn retrying_failed(self) -> Self {
        Self {
            retry_failed: true,
            ..self
        }
    }

    /// An epoch of its own that applies `refresh`.
    pub fn refreshing(base: Number, refresh: Refresh) -> Self {
        Self {
            refresh: Some(refresh),
            ..Self::new(Changes::new(base))
        }
    }

    /// An epoch of its own that advances chunked backfill by one bounded step.
    pub fn backfilling(base: Number) -> Self {
        Self {
            backfill: true,
            ..Self::new(Changes::new(base))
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
    /// Deferred into or advancing through chunked background backfill.
    Backfilling,
    /// Asynchronous: its refresh is installed.
    Applied,
    /// Asynchronous: a reader failed on its refresh, so the epoch publishes
    /// nothing but its record. The other reports say what the instances
    /// did, none of which is published.
    Rejected,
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
    Store(#[from] crate::series::Error),
    /// The executor could not attempt a run.
    #[error("execution: {0}")]
    Exec(#[from] crate::exec::Error),
    /// The epoch asked for something that cannot be done.
    #[error("invalid: {0}")]
    Invalid(String),
}

/// What this module returns.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Where an epoch's time went, summed over its threads, so the parts can
/// add up to more than the epoch took.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timings {
    /// Working out dirty windows: changes, existence, own-ports carry.
    pub dirty: std::time::Duration,
    /// Reading the rows of runs and building their input.
    pub reads: std::time::Duration,
    /// Evaluating runs.
    pub executor: std::time::Duration,
    /// Comparing results with storage.
    pub comparison: std::time::Duration,
}

/// The parts of [`Timings`].
#[derive(Clone, Copy)]
pub(crate) enum Part {
    Dirty,
    Reads,
    Executor,
    Comparison,
}

/// [`Timings`] as threads add to them, in nanoseconds.
#[derive(Default)]
pub(crate) struct Clock([std::sync::atomic::AtomicU64; 4]);

impl Clock {
    /// Runs `f`, adding the time it takes to `part`.
    pub fn time<T>(&self, part: Part, f: impl FnOnce() -> T) -> T {
        let started = std::time::Instant::now();
        let out = f();
        let nanos = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.0[part as usize].fetch_add(nanos, std::sync::atomic::Ordering::Relaxed);
        out
    }

    fn timings(&self) -> Timings {
        let get = |part: Part| {
            std::time::Duration::from_nanos(
                self.0[part as usize].load(std::sync::atomic::Ordering::Relaxed),
            )
        };
        Timings {
            dirty: get(Part::Dirty),
            reads: get(Part::Reads),
            executor: get(Part::Executor),
            comparison: get(Part::Comparison),
        }
    }
}

/// Builds the next epoch from `epoch`'s source changes, on top of the
/// published epoch, activating its plan if it has one.
pub fn build(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    epoch: Epoch,
) -> Result<Built> {
    build_on(store, executor, settings, epoch, &Clock::default(), None)
}

/// [`build`], updating `progress` as instances complete.
pub(crate) fn build_with_progress(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    epoch: Epoch,
    progress: &Progress,
) -> Result<Built> {
    build_on(
        store,
        executor,
        settings,
        epoch,
        &Clock::default(),
        Some(progress),
    )
}

/// [`build`], with where its time went.
pub fn build_timed(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    epoch: Epoch,
) -> Result<(Built, Timings)> {
    let clock = Clock::default();
    let built = build_on(store, executor, settings, epoch, &clock, None)?;
    Ok((built, clock.timings()))
}

fn build_on(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    epoch: Epoch,
    clock: &Clock,
    progress: Option<&Progress>,
) -> Result<Built> {
    let base = store.published()?;
    if epoch.changes.base() != base {
        return Err(Error::Invalid(format!(
            "the changes are on top of epoch {}, and the published epoch is {base}",
            epoch.changes.base()
        )));
    }
    if epoch.refresh.is_some()
        && (!epoch.changes.is_empty() || epoch.activate.is_some() || !epoch.streams.is_empty())
    {
        return Err(Error::Invalid(
            "an epoch that applies a refresh has no source changes and activates no plan".into(),
        ));
    }
    if epoch.backfill
        && (!epoch.changes.is_empty()
            || epoch.activate.is_some()
            || !epoch.streams.is_empty()
            || epoch.refresh.is_some())
    {
        return Err(Error::Invalid(
            "an epoch that backfills has no source changes, refresh, or plan activation".into(),
        ));
    }
    // Shared with the store and every epoch built on the same plan, never
    // copied: at 30,079 instances a copy and its freeing cost more than
    // the rest of an epoch that changes one reading.
    let base_plan = store.active(base)?;
    let records = store.maintenance(base)?;
    let mut retry = epoch.retry.clone();
    if epoch.retry_failed {
        retry.extend(
            records
                .iter()
                .filter(|(_, r)| {
                    matches!(
                        r.error,
                        Some(RecordError::Failed { .. } | RecordError::Rejected { .. })
                    )
                })
                .map(|(id, _)| id.clone()),
        );
    }
    let applying = match &epoch.refresh {
        Some(r) => refresh::applying(store, base, &base_plan, &records, r)?,
        None => None,
    };
    // A plan activated now is held for this epoch alone: the store keeps
    // its own once the activation is published.
    let activating = epoch.activate.map(|p| Arc::new(Active::new(p.clone())));
    let plan: &Active = activating.as_deref().unwrap_or(&base_plan);
    let dag = plan
        .dag()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let known = store.streams()?;
    for s in &epoch.streams {
        if s.kind != StreamKind::Source {
            return Err(Error::Invalid(format!(
                "an epoch adds stream {:?} as derived: only plans add derived streams",
                s.name
            )));
        }
        if known.iter().any(|k| k.id == s.id || k.name == s.name) {
            return Err(Error::Invalid(format!(
                "an epoch adds stream {:?} or its id {}, which exists",
                s.name, s.id
            )));
        }
    }
    let mut streams = epoch.streams.clone();
    if let Some(plan) = epoch.activate {
        let before: Vec<NewStream> = known.iter().chain(&streams).cloned().collect();
        let next = before.iter().map(|s| s.id.0 + 1).max().unwrap_or(0);
        streams.extend(plan_streams(plan, &before, StreamId(next))?);
    }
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
                    interval: crate::geometry::Interval::ALL,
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
    let mut plans: BTreeMap<Number, Arc<Active>> = BTreeMap::new();
    for reflects in records
        .values()
        .map(|r| r.reflects)
        .chain(applying.as_ref().map(|a| a.pinned()))
        .chain(std::iter::once(base))
    {
        if let std::collections::btree_map::Entry::Vacant(e) = plans.entry(reflects) {
            e.insert(if reflects == base {
                Arc::clone(&base_plan)
            } else {
                store.active(reflects)?
            });
        }
    }
    let comparisons: BTreeMap<Number, Comparison> = plans
        .iter()
        .map(|(&e, p)| {
            // Skip canonical JSON + SHA-256 self-comparison when no plan is
            // activated and the cut is the base plan itself.
            let c = if e == base && epoch.activate.is_none() {
                unchanged_comparison(plan)
            } else {
                crate::plan::compare_active(p, plan)
            };
            (e, c)
        })
        .collect();
    let outputs = plan.outputs().map(|(s, _, _)| s).collect();
    let defer_backfill = if epoch.activate.is_some() {
        backfill::should_defer(
            store,
            plan,
            &comparisons[&base],
            &records,
            &ids,
            &changes,
            settings.backfill_budget_rows,
        )?
    } else {
        BTreeSet::new()
    };
    let shared = instance::Shared {
        store,
        executor,
        settings,
        base,
        base_plan: &base_plan,
        plan,
        outputs: &outputs,
        dag,
        records: &records,
        retry: &retry,
        ids: &ids,
        plans: &plans,
        comparisons: &comparisons,
        applying: applying.as_ref(),
        clock,
        progress,
        defer_backfill: &defer_backfill,
    };
    if epoch.backfill {
        return backfill::step(&shared, changes);
    }
    // A refresh epoch has no source changes: a rejected one publishes none.
    let unchanged = Changes::new(changes.base());
    let board = schedule::run(&shared, changes)?;
    report.instances.extend(board.report);
    if let Some(instance::Applying::Rows { id, .. }) = &applying
        && let Some(rejected) = rejection(id, &records, &board.records, &board.after)
    {
        report
            .instances
            .get_mut(id)
            .expect("the refreshed instance's report")
            .status = Status::Rejected;
        return Ok(Built {
            streams,
            changes: unchanged,
            records: rejected,
            report,
        });
    }
    for (id, change) in board.records {
        record_changes.insert(id, change);
    }
    Ok(Built {
        streams,
        changes: board.changes,
        records: record_changes,
        report,
    })
}

/// When an instance that had no record at the base fails in an epoch that
/// installs `id`'s refresh, the refresh is rejected: the records that
/// epoch publishes instead. The instance keeps its cut. Its record names
/// the first instance that failed, unless what it reads has changed since
/// its refresh was pinned, which tries it again (`after` holds its record
/// as installed, which says so).
fn rejection(
    id: &InstanceId,
    records: &crate::series::Records,
    changed: &RecordChanges,
    after: &BTreeMap<InstanceId, Option<Record>>,
) -> Option<RecordChanges> {
    let (reader, message) = changed.iter().find_map(|(reader, record)| {
        let Some(Record {
            error: Some(RecordError::Failed { message, .. }),
            ..
        }) = record
        else {
            return None;
        };
        (!records.contains_key(reader)).then(|| (reader.clone(), message.clone()))
    })?;
    let before = records[id].clone();
    let behind_since = matches!(after.get(id), Some(Some(_)));
    let record = if behind_since {
        Record {
            frontier: None,
            error: None,
            ..before.clone()
        }
    } else {
        Record {
            frontier: None,
            error: Some(RecordError::Rejected { reader, message }),
            ..before.clone()
        }
    };
    let mut out = RecordChanges::new();
    if record != before {
        out.insert(id.clone(), Some(record));
    }
    Some(out)
}

/// Publishes `built` as the next epoch, activating `plan`, which must be
/// the plan it was built with, if it was built activating one. Returns the
/// epoch published.
pub fn publish(store: &dyn Store, built: &Built, plan: Option<&Plan>) -> Result<Number> {
    let epoch = built.changes.base() + 1;
    store.publish(epoch, &publication(built, plan))?;
    Ok(epoch)
}

/// What [`publish`] publishes, for a caller that adds to it: the requests
/// the epoch applies, and its record.
///
/// The epoch moves the cursor `G` to itself: an epoch evaluates every
/// instance on top of its own source changes, so the derived values it
/// publishes reflect its sources. The evaluator of step 3 moves `G` in its
/// own passes instead.
pub fn publication<'a>(built: &'a Built, plan: Option<&'a Plan>) -> Publication<'a> {
    let publication = Publication::new(&built.streams, &built.changes)
        .recording(&built.records)
        .evaluating(built.changes.base() + 1);
    match plan {
        Some(plan) => publication.activating(plan),
        None => publication,
    }
}

/// The view of the epoch being built that `changes` give.
pub(crate) fn building(changes: &Changes) -> View<'_> {
    View::building(changes)
}

/// The result of `crate::plan::compare(plan, plan)` for a validated `plan`,
/// built directly without serializing or hashing any rows.
pub(crate) fn unchanged_comparison(plan: &Plan) -> Comparison {
    Comparison {
        instances: plan
            .instances
            .keys()
            .map(|id| (id.clone(), Class::Unchanged))
            .collect(),
        ended: PlanRows::default(),
        added: PlanRows::default(),
    }
}
