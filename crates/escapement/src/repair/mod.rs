//! Source epochs, and the evaluator's live passes over them.
//!
//! Two kinds of epoch publish, one at a time:
//!
//! ```text
//!   driver     requests ─► sources / publish_sources ─► source epoch
//!                          (readings, streams, a plan, retries; G stays)
//!   evaluator  Pass::next ─► live ─► commit ─► pass epoch
//!              (G, H, P)     (overlay)  (derived changes, records, G = H)
//! ```
//!
//! A source epoch changes source readings, adds streams or activates a
//! plan, and evaluates nothing ([`sources`], [`publish_sources`]). The
//! evaluator then brings every instance from the cursor `G` to a later
//! source epoch `H` in a live pass ([`live`]): it works out which windows
//! are dirty, reads their rows through [`crate::series::view`] and
//! [`pass::PassStore`], hands runs to an executor, compares what comes back
//! with what is stored, and keeps the records that say how far behind each
//! instance is. [`commit`] publishes what the pass changed as an epoch of
//! its own that moves `G` to `H` (section 3 of `docs/evaluator-design.md`).
//!
//! A pass visits only the instances a change reaches: those bound to a
//! source stream that changed after `G`, those a plan activated after `G`
//! adds, redefines or rebinds, those a retry names, and the readers of an
//! instance whose turn changed its output or its record. Every other
//! instance is current at `H` already, or has a record that no change
//! reached and that nothing in the pass moves. The records, the plans at
//! their cuts and the comparisons are kept in a [`Memory`] from one pass
//! to the next, so nothing in a pass is done per record it does not visit.

mod anchors;
mod instance;
mod pass;
mod prefetch;
mod preview;
mod schedule;

pub use pass::{Memory, Pass};
pub use preview::{InstancePreview, Preview, preview};

use crate::exec::Executor;
use crate::geometry::Time;
use crate::plan::{Class, Comparison, InstanceId, Json, Object, Plan, Rows as PlanRows};
use crate::series::view::View;
use crate::series::{
    Changes, EpochNote, NewStream, Publication, RecordChanges, RecordError, Store, StreamId,
    StreamKind, plan_streams,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// A published epoch's number.
pub type Number = crate::series::Epoch;
use std::collections::{BTreeMap, BTreeSet};

/// Atomic counters updated while a pass runs, so callers can observe
/// progress without blocking the evaluator.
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

/// Limits on one instance's work in one pass. Exceeding one fails the
/// instance, with nothing of that pass's work published.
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

/// How passes are run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// Per instance per pass.
    pub limits: Limits,
    /// Input rows per run, at most, unless one window reads more.
    pub row_budget: usize,
    /// Threads building runs, reading and comparing.
    pub threads: usize,
    /// The most stream time, in nanoseconds, that one shared read may
    /// cover. The dirty instances of one template at one depth of the DAG
    /// read storage together, one query for many, in parts of at most this
    /// much; an instance that alone reads more reads by itself. `0` reads
    /// every instance by itself. Sharing changes how many queries a pass
    /// issues, never what it computes.
    pub read_span: u64,
}

/// The default [`Settings::read_span`]: 1,024 stream-hours. A live pass
/// dirties a window or two of each instance it touches, so this holds
/// hundreds of instances' reads; a new instance or a long late write reads
/// alone, as every instance once did.
pub const READ_SPAN: u64 = 1024 * 3_600_000_000_000;

impl Default for Settings {
    /// No limits, runs of up to 100,000 rows, a thread for each core, and
    /// shared reads of up to [`READ_SPAN`].
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            row_budget: 100_000,
            threads: std::thread::available_parallelism().map_or(1, usize::from),
            read_span: READ_SPAN,
        }
    }
}

/// One source epoch to publish: what the driver applies from its
/// requests. It evaluates nothing; the evaluator's next pass does.
#[derive(Clone, Debug)]
pub struct Epoch<'a> {
    /// Source streams the epoch adds, which `changes` may write.
    pub streams: Vec<NewStream>,
    /// The source changes, on top of the published epoch.
    pub changes: Changes,
    /// A plan to activate with this epoch, whole.
    pub activate: Option<&'a Plan>,
    /// Failed instances to retry on request.
    pub retry: BTreeSet<InstanceId>,
    /// Also retry every instance whose record has an error.
    pub retry_failed: bool,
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
}

/// What one instance did in a pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Status {
    /// Dirty, and brought to the read point: evaluated, or only retracted.
    Evaluated,
    /// Not dirty: its output was already the read point's.
    Current,
    /// An instance it reads has a record, so it waits.
    Held,
    /// Evaluated, and failed. A failure that names its windows keeps the
    /// windows before the run that failed, and the record's frontier is
    /// that run's first anchor; any other failure keeps nothing, and the
    /// frontier is its first dirty anchor.
    Failed,
    /// Failed earlier, and not due for a retry: its record is kept, and
    /// only its windows before the frontier are brought to the read point.
    Kept,
    /// Removed by a plan activated after the cursor. Its output stays
    /// stored and stops being readable (section 6 of the design).
    Removed,
}

/// What one instance did in a pass, and how much work it took.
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

/// What a pass did, by instance.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Every instance the pass visited, and every instance a plan activated
    /// after the cursor removed. An instance not here was current.
    pub instances: BTreeMap<InstanceId, InstanceReport>,
}

/// What a live pass computed, for [`commit`] to publish.
#[derive(Clone, Debug, PartialEq)]
pub struct Evaluated {
    /// The pass.
    pub pass: Pass,
    /// Every derived change, on top of the read point until [`commit`]
    /// moves them onto the epoch it publishes after.
    pub changes: Changes,
    /// The records the pass sets and clears.
    pub records: RecordChanges,
    /// The instances whose output or record the pass changed.
    pub changed: BTreeSet<InstanceId>,
    /// What each instance did.
    pub report: Report,
}

impl Evaluated {
    /// The pass epoch's note: `"pass": "live"`, the cursor before it
    /// (`after`), the read point (`through`), and what each instance whose
    /// output or record changed did. The note's `pass` key is what tells a
    /// pass epoch from a source epoch ([`Pass::next`]).
    pub fn note(&self) -> Json {
        let instances: Object = self
            .changed
            .iter()
            .filter_map(|id| Some((id, self.report.instances.get(id)?)))
            .map(|(id, r)| {
                let mut o = Object::new();
                o.insert("status".into(), Json::from(status_name(r.status)));
                o.insert("evaluated".into(), Json::from(r.evaluated.len() as u64));
                o.insert("runs".into(), Json::from(r.runs));
                o.insert("input_rows".into(), Json::from(r.input_rows));
                o.insert("output_rows".into(), Json::from(r.output_rows));
                (id.to_string(), Json::Object(o))
            })
            .collect();
        let mut o = Object::new();
        o.insert(pass::PASS_KEY.into(), Json::from("live"));
        o.insert("after".into(), Json::from(self.pass.after));
        o.insert("through".into(), Json::from(self.pass.through));
        o.insert("instances".into(), Json::Object(instances));
        Json::Object(o)
    }
}

/// A status's name in an epoch note.
pub fn status_name(status: Status) -> &'static str {
    match status {
        Status::Evaluated => "evaluated",
        Status::Current => "current",
        Status::Held => "held",
        Status::Failed => "failed",
        Status::Kept => "kept",
        Status::Removed => "removed",
    }
}

/// Why a pass or a source epoch cannot be made. A function's failure is
/// never one: it becomes a record.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Storage refused or failed.
    #[error("storage: {0}")]
    Store(#[from] crate::series::Error),
    /// The executor could not attempt a run.
    #[error("execution: {0}")]
    Exec(#[from] crate::exec::Error),
    /// The epoch or the pass asked for something that cannot be done.
    #[error("invalid: {0}")]
    Invalid(String),
}

/// What this module returns.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Where a pass's time went, summed over its threads, so the parts can
/// add up to more than the pass took.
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

/// The streams `epoch` adds once published: its own source streams,
/// checked, then the derived streams the plan it activates needs. Refuses
/// an epoch that is not on top of the published epoch, adds a stream that
/// exists or a derived one, or writes a stream that is not a source.
///
/// Reads the streams, never the plan: a write epoch costs the same however
/// large the plan is.
pub fn sources(store: &dyn Store, epoch: &Epoch) -> Result<Vec<NewStream>> {
    let base = store.published()?;
    if epoch.changes.base() != base {
        return Err(Error::Invalid(format!(
            "the changes are on top of epoch {}, and the published epoch is {base}",
            epoch.changes.base()
        )));
    }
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
    Ok(streams)
}

/// What a source epoch notes for the evaluator: the instances it retries
/// (`retry`, as `[template, key]` pairs) and whether it retries every
/// failed one (`retry_failed`). The next pass reads them ([`Pass::next`]).
pub fn source_note(epoch: &Epoch) -> Object {
    let mut o = Object::new();
    if !epoch.retry.is_empty() {
        let ids = epoch
            .retry
            .iter()
            .map(|id| Json::from(vec![id.template.clone(), id.key.clone()]))
            .collect();
        o.insert("retry".into(), Json::Array(ids));
    }
    if epoch.retry_failed {
        o.insert("retry_failed".into(), Json::from(true));
    }
    o
}

/// Publishes `epoch` as the next epoch, with its [`sources`] and its
/// [`source_note`], and returns it. It applies no request: the driver adds
/// those to its own publication. The cursor stays where it is.
pub fn publish_sources(store: &dyn Store, epoch: &Epoch) -> Result<Number> {
    let streams = sources(store, epoch)?;
    let note = EpochNote {
        committed: crate::now(),
        report: Json::Object(source_note(epoch)),
    };
    let mut publication = Publication::new(&streams, &epoch.changes).noting(&note);
    if let Some(plan) = epoch.activate {
        publication = publication.activating(plan);
    }
    let n = epoch.changes.base() + 1;
    store.publish(n, &publication)?;
    Ok(n)
}

/// Runs the live pass `pass` on `store`, with a fresh [`Memory`], which
/// reads the records from the store. Publishes nothing: [`commit`] does.
pub fn live(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
) -> Result<Evaluated> {
    let mut memory = Memory::default();
    live_on(
        store,
        executor,
        settings,
        pass,
        &mut memory,
        &Clock::default(),
        None,
    )
}

/// [`live`], with the records, plans and comparisons kept in `memory`, as
/// the evaluator runs its passes. After [`commit`], hand the pass's record
/// changes to [`Memory::committed`].
pub fn live_with(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
    memory: &mut Memory,
) -> Result<Evaluated> {
    live_on(
        store,
        executor,
        settings,
        pass,
        memory,
        &Clock::default(),
        None,
    )
}

/// [`live`], with where its time went.
pub fn live_timed(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
) -> Result<(Evaluated, Timings)> {
    let clock = Clock::default();
    let mut memory = Memory::default();
    let evaluated = live_on(store, executor, settings, pass, &mut memory, &clock, None)?;
    Ok((evaluated, clock.timings()))
}

/// [`live`], keeping the records, plans and plan comparisons in `memory`
/// from one pass to the next and updating `progress` as instances finish.
///
/// The pass reads the plan at the cursor `G` and at the read point `H`,
/// the records as `memory` holds them at the published epoch `P`, and one
/// [`Store::changed_since`] summary of what changed after `G`. It visits
/// the candidates of the module overview in dependency order
/// (`schedule::run`), every one reading through a [`pass::PassStore`].
/// Nothing in it is done per record that no change reaches: a pass that
/// changes one reading costs the same with 30,000 records as with none.
pub(crate) fn live_on(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
    memory: &mut Memory,
    clock: &Clock,
    progress: Option<&Progress>,
) -> Result<Evaluated> {
    let (cursor, through) = (pass.after, pass.through);
    // Shared with the store and every pass on the same plan, never copied:
    // at 30,079 instances a copy and its freeing cost more than the rest of
    // a pass that changes one reading.
    let plan = store.active(through)?;
    let dag = plan
        .dag()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    // An activation ends the records of the instances it removes, so the
    // records at `P` belong to instances the plan at `H` has, unless one
    // was removed and added again after `H`: such a record waits for the
    // next pass, since only instances of the plan at `H` take a turn.
    memory.sync(store, pass.derived)?;
    // How the plan at `H` differs from the plan at each cut: kept in
    // `memory` until the next activation.
    let comparisons = memory.comparisons(store, cursor, &plan)?;
    let base_plan = memory.plan(store, cursor, &plan)?;
    let records = memory.records();
    let known = store.streams()?;
    let ids: BTreeMap<String, StreamId> = known.iter().map(|s| (s.name.clone(), s.id)).collect();
    // Derived streams change only in passes; their changes after `G` reach
    // readers through the overlay of the pass that made them.
    let kinds: BTreeMap<StreamId, StreamKind> = known.iter().map(|s| (s.id, s.kind)).collect();
    let changed: BTreeMap<StreamId, crate::geometry::IntervalSet> = store
        .changed_since(cursor, through)?
        .into_iter()
        .filter(|(s, _)| kinds.get(s) == Some(&StreamKind::Source))
        .map(|(s, (_, times))| (s, times))
        .collect();

    let mut retry: BTreeSet<InstanceId> = pass
        .retry
        .iter()
        .filter(|id| plan.instances.contains_key(*id))
        .cloned()
        .collect();
    if pass.retry_failed {
        retry.extend(
            records
                .iter()
                .filter(|(id, r)| {
                    matches!(r.error, Some(RecordError::Failed { .. }))
                        && plan.instances.contains_key(*id)
                })
                .map(|(id, _)| id.clone()),
        );
    }

    // The candidates known before any turn: bound to a changed source
    // stream, changed by a plan, or retried. Readers of an instance whose
    // turn changes its output or its record join as the pass goes. An
    // instance with a record and none of these has nothing to do: its
    // built side is current at `G` and nothing it reads changed, and
    // whatever holds it has not moved.
    let names: BTreeMap<StreamId, &str> = known.iter().map(|s| (s.id, s.name.as_str())).collect();
    let mut candidates: BTreeSet<InstanceId> = BTreeSet::new();
    for stream in changed.keys() {
        if let Some(name) = names.get(stream) {
            candidates.extend(plan.bound(name).iter().map(|b| b.instance.clone()));
        }
    }
    let replanned = !Arc::ptr_eq(&base_plan, &plan);
    if replanned {
        candidates.extend(
            comparisons[&cursor]
                .instances
                .iter()
                .filter(|(id, class)| {
                    **class != Class::Unchanged && plan.instances.contains_key(*id)
                })
                .map(|(id, _)| id.clone()),
        );
    }
    candidates.extend(retry.iter().cloned());

    let mut report = Report::default();
    if replanned {
        for id in base_plan.instances.keys() {
            if !plan.instances.contains_key(id) {
                report
                    .instances
                    .insert(id.clone(), InstanceReport::new(Status::Removed));
            }
        }
    }
    let reads = pass::PassStore::new(store, pass, &known, changed);
    let shared = instance::Shared {
        store: &reads,
        executor,
        settings,
        base: through,
        cursor,
        base_plan: &base_plan,
        plan: &plan,
        dag,
        records,
        retry: &retry,
        ids: &ids,
        comparisons: &comparisons,
        clock,
        progress,
    };
    let board = schedule::run(&shared, Changes::new(through), candidates)?;
    report.instances.extend(board.report);
    Ok(Evaluated {
        pass: pass.clone(),
        changes: board.changes,
        records: board.records,
        changed: board.changed,
        report,
    })
}

/// Publishes `evaluated` as the next epoch, and returns it: its derived
/// changes and records, the cursor moved to the pass's read point, and its
/// [`Evaluated::note`]. The caller holds the driver's `stepping` lock, so
/// that no other epoch publishes between the steps below.
///
/// 1. A plan activated after the read point may have removed instances the
///    pass visited: their changes and record changes are dropped, since
///    their streams stop being readable and the store refuses a record for
///    an instance the plan lacks. Every other result stands: it is the
///    definition at the read point applied to its inputs there, which is
///    what the cursor claims.
/// 2. The changes move from the read point onto the published epoch.
///    Nothing but the evaluator writes a derived stream, so every value
///    they replace is still the one they read.
///
/// Refuses a pass whose cursor is no longer the store's: another pass has
/// committed since it began. `evaluated` is left as published.
pub fn commit(store: &dyn Store, evaluated: &mut Evaluated) -> Result<Number> {
    commit_noting(store, evaluated, Object::new())
}

/// [`commit`], with `extra` added to the epoch's note: the engine carries
/// the catalog revision of the epoch before into it, as every epoch's note
/// names the catalog in effect.
pub fn commit_noting(
    store: &dyn Store,
    evaluated: &mut Evaluated,
    extra: Object,
) -> Result<Number> {
    let published = store.published()?;
    let pass = &evaluated.pass;
    let cursor = store.evaluated()?;
    if cursor != pass.after {
        return Err(Error::Invalid(format!(
            "the pass began at cursor {}, and the cursor is now {cursor}",
            pass.after
        )));
    }
    let read = store.active(pass.through)?;
    let now = store.active(published)?;
    if !Arc::ptr_eq(&read, &now) {
        let removed: Vec<&InstanceId> = read
            .instances
            .keys()
            .filter(|id| !now.instances.contains_key(*id))
            .collect();
        if !removed.is_empty() {
            let ids: BTreeMap<String, StreamId> = store
                .streams()?
                .into_iter()
                .map(|s| (s.name, s.id))
                .collect();
            let dropped: BTreeSet<StreamId> = removed
                .iter()
                .flat_map(|id| read.instances[*id].outputs.values())
                .filter_map(|s| ids.get(s).copied())
                .collect();
            let kept = evaluated
                .changes
                .streams()
                .difference(&dropped)
                .copied()
                .collect();
            evaluated.changes = evaluated.changes.restrict(&kept);
            evaluated
                .records
                .retain(|id, _| now.instances.contains_key(id));
            evaluated
                .changed
                .retain(|id| now.instances.contains_key(id));
        }
    }
    evaluated.changes.rebase(published)?;
    let mut report = evaluated.note();
    if let Json::Object(o) = &mut report {
        o.extend(extra);
    }
    let note = EpochNote {
        committed: crate::now(),
        report,
    };
    let through = evaluated.pass.through;
    let publication = Publication::new(&[], &evaluated.changes)
        .recording(&evaluated.records)
        .evaluating(through)
        .noting(&note);
    store.publish(published + 1, &publication)?;
    Ok(published + 1)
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
