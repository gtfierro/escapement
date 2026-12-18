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
//! its own that moves `G` to `H` (`docs/execution.md`, "Live passes").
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
mod build;
mod instance;
mod pass;
mod prefetch;
mod preview;
mod schedule;

pub(crate) use pass::PAUSE_KEY;
pub use pass::{Forcing, Memory, Pass};
pub use preview::{
    Downstream, InstancePreview, Potential, Preview, RecomputeInstance, RecomputePreview, preview,
    preview_recompute,
};

use crate::exec::Executor;
use crate::geometry::IntervalSet;
use crate::geometry::{Interval, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{Active, Class, Comparison, InstanceId, Json, Object, Plan, Rows as PlanRows};
use crate::series::view::View;
use crate::series::{
    Changes, EpochNote, NewStream, Publication, Recomputations, RecordChanges, RecordError,
    Records, Store, StreamId, StreamKind, plan_streams,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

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
    /// The rows the pass has read, charged to its budget, as of the last
    /// instance done.
    rows: AtomicU64,
    /// The differences the pass holds to commit as of the last instance
    /// done: the rows it will write, which the budget does not bound.
    differences: AtomicU64,
}

/// The places build runs take with the build workers: at most one run per
/// worker, whichever build pass it belongs to. The evaluator keeps one for
/// the build passes it has in flight at once.
///
/// Build runs wait here rather than in the pool's queue. A build pass has
/// far more runs ready than workers, since every slice's runs are sent at
/// once ([`instance`]'s `runs_at_once`), and two passes run at once; a run
/// that waited in the pool past its `queue_wait` would fail its pass.
#[derive(Debug)]
pub struct Gate {
    most: usize,
    taken: Mutex<usize>,
    freed: Condvar,
}

/// A place a build run holds with the build workers ([`Gate::enter`]),
/// given back when dropped.
pub(crate) struct Entered<'a>(&'a Gate);

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        let mut taken = self.0.taken.lock().unwrap_or_else(|e| e.into_inner());
        *taken -= 1;
        self.0.freed.notify_one();
    }
}

impl Gate {
    /// A gate with `most` places, at least one: the build executor's
    /// [`Executor::parallelism`].
    pub fn new(most: usize) -> Self {
        Self {
            most: most.max(1),
            taken: Mutex::new(0),
            freed: Condvar::new(),
        }
    }

    /// Waits for a free place and takes it, until the returned guard drops.
    pub(crate) fn enter(&self) -> Entered<'_> {
        let mut taken = self.taken.lock().unwrap_or_else(|e| e.into_inner());
        while *taken >= self.most {
            taken = self.freed.wait(taken).unwrap_or_else(|e| e.into_inner());
        }
        *taken += 1;
        Entered(self)
    }
}

impl Progress {
    pub(crate) fn set_instances_total(&self, total: u64) {
        self.instances_total.store(total, Ordering::Release);
    }

    /// Counts an instance's turn as done, with the windows it evaluated,
    /// the output rows it produced, and, once it was, `charged`, the rows
    /// the pass had read, and `differences`, the differences it held.
    pub(crate) fn instance_done(
        &self,
        windows: u64,
        output_rows: u64,
        charged: u64,
        differences: u64,
    ) {
        self.instances_done.fetch_add(1, Ordering::Relaxed);
        self.windows_done.fetch_add(windows, Ordering::Relaxed);
        self.output_rows.fetch_add(output_rows, Ordering::Relaxed);
        self.rows.fetch_max(charged, Ordering::Relaxed);
        self.differences.fetch_max(differences, Ordering::Relaxed);
    }

    /// Snapshot `(instances_total, instances_done, windows_done,
    /// output_rows, rows, differences)`.
    pub(crate) fn snapshot(&self) -> (u64, u64, u64, u64, u64, u64) {
        (
            self.instances_total.load(Ordering::Acquire),
            self.instances_done.load(Ordering::Relaxed),
            self.windows_done.load(Ordering::Relaxed),
            self.output_rows.load(Ordering::Relaxed),
            self.rows.load(Ordering::Relaxed),
            self.differences.load(Ordering::Relaxed),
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
    /// Threads building runs, reading and comparing in a live pass.
    pub threads: usize,
    /// The same in a build pass, on a pool of their own: about twice the
    /// build workers, so that while every worker has a run, as many
    /// threads again read the next slices and take answers in.
    pub build_threads: usize,
    /// The most stream time, in nanoseconds, that one shared read may
    /// cover. The dirty instances of one template at one depth of the DAG
    /// read storage together, one query for many, in parts of at most this
    /// much; an instance that alone reads more reads by itself. `0` reads
    /// every instance by itself. Sharing changes how many queries a pass
    /// issues, never what it computes.
    pub read_span: u64,
    /// The pass budget (section 4 of the design): about how many rows one
    /// pass reads. A pass charges every row it reads at every level, inputs
    /// and the stored outputs it compares with ([`Budget`]). It is checked
    /// before each read part and before each instance's turn, so a pass
    /// passes it by at most one part, which [`Settings::read_span`]
    /// bounds. In a live pass an instance that reads alone, or whose reads
    /// span more than a sixteenth of `read_span`, counts what it would read
    /// first ([`Store::extent`]) and reads nothing if that does not fit.
    ///
    /// A live pass reads source epochs while their keys come to at most an
    /// eighth of it ([`Pass::next_within`]); an instance whose work does
    /// not fit what is left gets a frontier at its earliest dirty window
    /// instead, and builds. A build pass gives its roots' slices half of
    /// it, and the readers that follow them the rest.
    ///
    /// The differences a pass holds until its commit, the rows it will
    /// write, are reported ([`Evaluated::note`]) but not charged. Reads are
    /// what bound a pass's time and its input memory, and charging the
    /// differences after a turn's reads let a pass overrun the limit by a
    /// turn's writes anyway: on Eichler, live passes of a bulk import
    /// charged up to 942,000 rows of 500,000. Eichler's functions write at
    /// most about as many rows as they read, a cleaner's, so a pass holds
    /// about twice `pass_rows` in all; a function that wrote far more than
    /// it read would make a pass hold more.
    /// Two build passes can hold about twice the memory of one, since
    /// each has its own budget and keeps its own differences.
    pub pass_rows: usize,
    /// The width, in nanoseconds, of the buckets a build pass counts input
    /// rows in to size a slice, at least an anchor step: one day.
    pub build_bucket: i64,
}

/// The default [`Settings::build_bucket`]: one day.
pub const BUILD_BUCKET: i64 = 86_400_000_000_000;

impl Settings {
    /// The most input rows a build pass sends in one run: a sixty-fourth
    /// of [`Settings::pass_rows`] (7,812 by default), at least one, and at
    /// most [`Settings::row_budget`].
    ///
    /// Runs divide a slice among build workers. The row cap bounds how
    /// much input each message carries, and [`Settings::build_run_windows`]
    /// also divides work when each window reads only a few rows.
    pub fn build_run_rows(&self) -> usize {
        (self.pass_rows / 64).clamp(1, self.row_budget.max(1))
    }

    /// The most windows a build pass sends in one run: a thirty-second of
    /// [`Settings::build_run_rows`] (244 by default), at least one.
    ///
    /// On Eichler, cleaner and `kwh-*` windows each take about a
    /// millisecond of Python, even though a cleaner window reads many
    /// more rows. The window cap splits the long runs of sparse streams
    /// into enough pieces for the available workers.
    pub fn build_run_windows(&self) -> usize {
        (self.build_run_rows() / 32).max(1)
    }

    /// The most keys the source epochs one live pass reads may hold
    /// ([`Pass::next_within`]): an eighth of [`Settings::pass_rows`], at
    /// least one. A changed key costs several rows read, the rest of its
    /// windows and the stored output they compare with, so the divisor
    /// keeps the read point honest (section 4 of the design, pulling `H`
    /// back).
    pub fn pass_keys(&self) -> u64 {
        (self.pass_rows / 8).max(1) as u64
    }
}

/// What a pass has read, charged to its budget ([`Settings::pass_rows`]),
/// shared by every thread of the pass. Rows are charged as they are read,
/// by the pass's store (`pass::PassStore`); the differences the pass holds
/// are not. A turn that starts once the budget is spent does not read, and
/// its instance gets a frontier instead.
///
/// A live turn that counts its reads before making them (`Work::fit`)
/// reserves what it counted until its reads are charged. Turns start in
/// parallel, and without the reservation each saw the same rows left: on
/// Eichler, a bulk import onto 300 cleaner inputs had live passes charge
/// up to 1.2 million rows of a 500,000 budget, about one turn's 43,200
/// rows for each of the 16 threads.
#[derive(Debug)]
pub(crate) struct Budget {
    limit: u64,
    charged: AtomicU64,
    reserved: AtomicU64,
}

impl Budget {
    /// A budget of `limit` rows, nothing charged.
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            limit: limit.max(1),
            charged: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
        }
    }

    /// A budget that is never spent: for reads that size a pass rather
    /// than make it.
    pub(crate) fn unlimited() -> Self {
        Self::new(u64::MAX)
    }

    pub(crate) fn charge(&self, rows: u64) {
        self.charged.fetch_add(rows, Ordering::Relaxed);
    }

    /// The rows charged so far.
    pub(crate) fn charged(&self) -> u64 {
        self.charged.load(Ordering::Relaxed)
    }

    /// The rows left before the budget is spent: neither charged nor
    /// reserved.
    pub(crate) fn left(&self) -> u64 {
        let reserved = self.reserved.load(Ordering::Relaxed);
        self.limit
            .saturating_sub(self.charged())
            .saturating_sub(reserved)
    }

    /// Reserves `rows` if that many are left, for reads about to be made:
    /// whether it did. Released with [`Budget::release`] once the reads
    /// are charged.
    pub(crate) fn reserve(&self, rows: u64) -> bool {
        let mut reserved = self.reserved.load(Ordering::Relaxed);
        loop {
            let used = self.charged().saturating_add(reserved);
            if used.saturating_add(rows) > self.limit {
                return false;
            }
            match self.reserved.compare_exchange_weak(
                reserved,
                reserved + rows,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(now) => reserved = now,
            }
        }
    }

    /// Reserves `rows` whatever is left: for the least a turn reads.
    pub(crate) fn hold(&self, rows: u64) {
        self.reserved.fetch_add(rows, Ordering::Relaxed);
    }

    /// Lets go of `rows` reserved.
    pub(crate) fn release(&self, rows: u64) {
        self.reserved.fetch_sub(rows, Ordering::Relaxed);
    }

    /// Whether nothing is left.
    pub(crate) fn spent(&self) -> bool {
        self.left() == 0
    }
}

/// The default [`Settings::read_span`]: 1,024 stream-hours. A live pass
/// dirties a window or two of each instance it touches, so this holds
/// hundreds of instances' reads; a new instance or a long late write reads
/// alone, as every instance once did.
pub const READ_SPAN: u64 = 1024 * 3_600_000_000_000;

impl Default for Settings {
    /// No limits, runs of up to 100,000 rows, a thread for each core,
    /// shared reads of up to [`READ_SPAN`], passes of 500,000 rows and
    /// slices counted by the day.
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            row_budget: 100_000,
            threads: std::thread::available_parallelism().map_or(1, usize::from),
            build_threads: std::thread::available_parallelism().map_or(1, usize::from),
            read_span: READ_SPAN,
            pass_rows: 500_000,
            build_bucket: BUILD_BUCKET,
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
    /// An input's record caps it: its windows from its frontier on read
    /// the input's stale side, and wait for the input's build. The windows
    /// before get the live work.
    Held,
    /// It has a record and no failure, and its frontier is short of its
    /// cap: build passes bring its stale windows a slice at a time. A new
    /// or redefined instance starts here, with nothing built.
    Building,
    /// Evaluated, and failed. A failure that names its windows keeps the
    /// windows before the first it names, re-evaluated alone, and the
    /// record's frontier is that window's anchor (or the frontier it had,
    /// if earlier); any other failure keeps nothing, and the frontier is
    /// its first dirty anchor in a live pass, or stays where it was in a
    /// build pass.
    Failed,
    /// Failed earlier, and not due for a retry: its record is kept, and
    /// only its windows before the frontier are brought to the read point.
    Kept,
    /// Its template is paused (`docs/freshness.md`, "Pausing"): nothing
    /// was evaluated. In a live pass its frontier moved back to its first
    /// dirty window, as when the budget is spent; in a build pass it took
    /// no slice.
    Paused,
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
    /// For a build pass, the instances whose turns [`reconcile`] dropped
    /// because live passes changed what they read or wrote; empty for a
    /// live pass.
    pub dropped: BTreeSet<InstanceId>,
    /// The rows the pass charged to its budget ([`Settings::pass_rows`]):
    /// those it read, at every level. The differences it holds, which the
    /// budget does not bound, are in [`Evaluated::changes`].
    pub rows: Charged,
    /// The recomputation rows the pass writes: those a plan change
    /// supersedes, and those whose anchors it evaluated, each with those
    /// anchors taken out of what remains ([`crate::series::Forced`]).
    pub forced: Recomputations,
    /// The anchors each instance's turn brought to the read point. A
    /// build pass claims them on the built side ([`reconcile`]).
    pub(crate) done: BTreeMap<InstanceId, IntervalSet>,
}

/// The rows a pass charged to its budget ([`Evaluated::rows`]). How many
/// depends on how the pass shared its reads and cut its runs, which the
/// laws make invisible, so two passes are equal whatever they charged:
/// every `Charged` equals every other.
#[derive(Clone, Copy, Debug, Default)]
pub struct Charged(pub u64);

impl PartialEq for Charged {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Evaluated {
    /// The pass epoch's note: `"pass": "live"` or `"build"`, the cursor
    /// before it (`after`), the read point (`through`, the cursor itself
    /// in a build pass), what each instance whose output or record changed
    /// did, the rows it read, charged to its budget (`rows`), the
    /// differences it writes (`differences`), and for a build pass
    /// how many instance turns [`reconcile`] dropped (`dropped`). The
    /// note's `pass` key is what tells a pass epoch from a source epoch
    /// ([`Pass::next`]).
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
        let kind = match self.pass.build {
            true => "build",
            false => "live",
        };
        o.insert(pass::PASS_KEY.into(), Json::from(kind));
        o.insert("after".into(), Json::from(self.pass.after));
        o.insert("through".into(), Json::from(self.pass.through));
        o.insert("instances".into(), Json::Object(instances));
        o.insert("rows".into(), Json::from(self.rows.0));
        o.insert("differences".into(), Json::from(self.changes.len() as u64));
        if self.pass.build {
            o.insert("dropped".into(), Json::from(self.dropped.len() as u64));
        }
        Json::Object(o)
    }
}

/// A status's name in an epoch note.
pub fn status_name(status: Status) -> &'static str {
    match status {
        Status::Evaluated => "evaluated",
        Status::Current => "current",
        Status::Held => "held",
        Status::Building => "building",
        Status::Failed => "failed",
        Status::Kept => "kept",
        Status::Paused => "paused",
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
/// Reads the plan only to activate one, and looks up only the streams the
/// epoch adds and writes: a write epoch costs the same however large the
/// plan is and however many streams the store holds.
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
        if known.id(&s.name).is_some() || known.kind(s.id).is_some() {
            return Err(Error::Invalid(format!(
                "an epoch adds stream {:?} or its id {}, which exists",
                s.name, s.id
            )));
        }
    }
    let mut streams = epoch.streams.clone();
    if let Some(plan) = epoch.activate {
        // The epoch's own source streams come first, and the plan's are
        // numbered after them.
        let own: BTreeMap<&str, StreamKind> = epoch
            .streams
            .iter()
            .map(|s| (s.name.as_str(), s.kind))
            .collect();
        let next = epoch
            .streams
            .iter()
            .map(|s| s.id.0.saturating_add(1))
            .fold(known.next().0, u32::max);
        let kind = |name: &str| {
            own.get(name)
                .copied()
                .or_else(|| known.get(name).map(|(_, kind)| kind))
        };
        streams.extend(plan_streams(plan, kind, StreamId(next))?);
    }
    // The streams the epoch adds, which the store does not hold yet.
    let adding: BTreeMap<StreamId, StreamKind> = streams.iter().map(|s| (s.id, s.kind)).collect();
    for stream in epoch.changes.streams() {
        let kind = adding.get(&stream).copied().or_else(|| known.kind(stream));
        if kind != Some(StreamKind::Source) {
            return Err(Error::Invalid(format!(
                "the epoch's changes write stream {}, which is not a source stream",
                stream.0
            )));
        }
    }
    Ok(streams)
}

/// What a source epoch notes for the evaluator: how many keys it writes
/// (`keys`), which pull a live pass's read point back
/// ([`Pass::next_within`]), the instances it retries (`retry`, as
/// `[template, key]` pairs) and whether it retries every failed one
/// (`retry_failed`). The next pass reads them ([`Pass::next`]).
pub fn source_note(epoch: &Epoch) -> Object {
    let mut o = Object::new();
    o.insert("keys".into(), Json::from(epoch.changes.len() as u64));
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
    let evaluated = live_on(
        store,
        executor,
        settings,
        pass,
        &mut memory,
        &clock,
        None,
        None,
    )?;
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
#[allow(clippy::too_many_arguments)]
pub(crate) fn live_on(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
    memory: &mut Memory,
    clock: &Clock,
    progress: Option<&Progress>,
    admitted: Option<&crate::pause::Admitted>,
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
    // Digested here, in parallel, rather than on the first turn that asks
    // (`Active::digests`).
    plan.digests();
    // How the plan at `H` differs from the plan at each cut: kept in
    // `memory` until the next activation.
    let comparisons = memory.comparisons(store, cursor, pass.through, &plan)?;
    let base_plan = memory.plan(store, cursor, &plan)?;
    // Looked up, never listed: a pass touches the streams its changes and
    // candidates name, however many the store holds.
    let known = store.streams()?.at(through);
    // Derived streams change only in passes; their changes after `G` reach
    // readers through the overlay of the pass that made them.
    let summary: BTreeMap<StreamId, (u64, crate::geometry::IntervalSet)> = store
        .changed_since(pass.source_after, through)?
        .into_iter()
        .filter(|(s, _)| known.kind(*s) == Some(StreamKind::Source))
        .collect();
    // Build passes size slices from the extents of source streams, kept
    // from one pass to the next and widened by every change.
    memory.widen(&summary);
    let records = memory.records();
    let changed: BTreeMap<StreamId, crate::geometry::IntervalSet> = summary
        .into_iter()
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
    let mut candidates: BTreeSet<InstanceId> = BTreeSet::new();
    for stream in changed.keys() {
        if let Some(name) = known.name(*stream) {
            candidates.extend(plan.bound(&name).iter().map(|b| b.instance.clone()));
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
    let budget = Budget::new(settings.pass_rows as u64);
    let reads = pass::PassStore::new(store, pass, Arc::clone(&known), changed, &budget);
    let none = BTreeMap::new();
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
        streams: &known,
        comparisons: &comparisons,
        slices: None,
        forced: &none,
        chunks: &none,
        clock,
        progress,
        budget: &budget,
        gate: None,
        paused: instance::Paused {
            planned: memory.paused(),
            admitted,
        },
    };
    let board = schedule::run(&shared, Changes::new(through), candidates)?;
    report.instances.extend(board.report);
    // Recomputation rows: what the plan at the read point supersedes, then
    // the anchors this pass evaluated at `H`, which count toward every
    // request applied by then.
    let mut forced = match replanned {
        true => superseded(store, memory, cursor, through, &plan, &comparisons[&cursor])?,
        false => Recomputations::new(),
    };
    forced.extend(evaluated_rows(
        memory.forcing(),
        &forced,
        &board.done,
        &report.instances,
        through,
    ));
    Ok(Evaluated {
        pass: pass.clone(),
        changes: board.changes,
        records: board.records,
        changed: board.changed,
        report,
        dropped: BTreeSet::new(),
        rows: Charged(budget.charged()),
        forced,
        done: board.done,
    })
}

/// The recomputation rows in `memory` that the plan at the read point
/// `through`, `plan`, supersedes, with what they lose taken out of what
/// remains (`docs/freshness.md`, "Recomputation"): every anchor of an
/// instance removed, redefined or replaced by a new one under its name,
/// and the anchors of a rebound one that left its active interval. A
/// widened interval, or other bindings, leave a row as it is: the work
/// goes on under the plan in force.
///
/// A row is compared from the plan when it was applied, or from the plan
/// at the cursor `G`, `at_cursor`, for one applied at or before it, whose
/// earlier changes earlier passes saw. Only passes over an activation call
/// this, so a pass that only writes costs nothing per row.
fn superseded(
    store: &dyn Store,
    memory: &mut Memory,
    cursor: Number,
    through: Number,
    plan: &Arc<Active>,
    at_cursor: &Comparison,
) -> Result<Recomputations> {
    let later: BTreeSet<Number> = memory
        .forcing()
        .values()
        .flat_map(|rows| rows.values().map(|r| r.applied))
        .filter(|&e| e > cursor && e <= through)
        .collect();
    let mut since: BTreeMap<Number, Comparison> = BTreeMap::new();
    for e in later {
        let then = memory.plan(store, e, plan)?;
        since.insert(e, compare_at(store, e, &then, through, plan)?);
    }
    let everything: IntervalSet = Interval::ALL.into();
    let mut out = Recomputations::new();
    for (id, rows) in memory.forcing() {
        for (seq, row) in rows.iter().filter(|(_, r)| r.applied <= through) {
            let comparison = match row.applied <= cursor {
                true => at_cursor,
                false => &since[&row.applied],
            };
            let lost = match (plan.instances.get(id), comparison.instances.get(id)) {
                (None, _) | (_, Some(Class::Removed)) => {
                    Some((everything.clone(), "it was removed from the plan"))
                }
                (_, Some(Class::New)) => Some((
                    everything.clone(),
                    "a new instance under the same name replaced it",
                )),
                (_, Some(Class::Redefined)) => Some((
                    everything.clone(),
                    "it was redefined, and its rebuild evaluates every window",
                )),
                (Some(instance), Some(Class::Rebound)) => Some((
                    everything.subtract(&instance.active.into()),
                    "it is outside the instance's active interval now",
                )),
                _ => None,
            };
            if let Some((lost, reason)) = lost {
                let mut row = row.clone();
                if row.supersede(&lost, reason) {
                    out.insert((*seq, id.clone()), row);
                }
            }
        }
    }
    Ok(out)
}

/// The rows of `forcing`, as `written` leaves them, whose remaining
/// anchors the pass's turns brought to the read point `read`, as `done`
/// gives them, with those anchors taken out and the windows `reports` say
/// they evaluated there counted. A row applied after `read` is left as it
/// is: an evaluation of older inputs does not count toward a newer
/// request.
fn evaluated_rows(
    forcing: &pass::Forcing,
    written: &Recomputations,
    done: &BTreeMap<InstanceId, IntervalSet>,
    reports: &BTreeMap<InstanceId, InstanceReport>,
    read: Number,
) -> Recomputations {
    let mut out = Recomputations::new();
    for (id, done) in done {
        let Some(rows) = forcing.get(id) else {
            continue;
        };
        let ran = reports.get(id).map_or(&[][..], |r| r.evaluated.as_slice());
        for (seq, row) in rows {
            let key = (*seq, id.clone());
            let mut row = written.get(&key).unwrap_or(row).clone();
            if row.evaluated(done, ran, read) {
                out.insert(key, row);
            }
        }
    }
    out
}

/// Runs the build pass `pass` ([`Pass::build`]) on `store`, with the
/// records and what sizes slices kept in `memory`: `None` when no
/// instance has a frontier short of its cap. Publishes nothing:
/// [`commit`] does, and [`Memory::committed`] takes its record changes.
///
/// The pass reads sources at the cursor `G` and derived streams at the
/// published epoch, chooses roots and sizes their slices
/// (`build::Planner`), and visits them and their readers in dependency
/// order (`schedule::run`): each root's turn evaluates its slice and moves
/// its frontier to the slice's end, and each reader whose cap that moves
/// follows it as far as it can in the same pass (section 5 of the design).
pub fn build_with(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
    memory: &mut Memory,
) -> Result<Option<Evaluated>> {
    build_on(
        store,
        executor,
        settings,
        pass,
        memory,
        &Clock::default(),
        None,
    )
}

/// [`build_with`], updating `progress` as instances finish.
pub(crate) fn build_on(
    store: &dyn Store,
    executor: &dyn Executor,
    settings: &Settings,
    pass: &Pass,
    memory: &mut Memory,
    clock: &Clock,
    progress: Option<&Progress>,
) -> Result<Option<Evaluated>> {
    let gate = Gate::new(executor.parallelism());
    match Build::plan(store, executor, settings, pass, memory, &BTreeSet::new())? {
        Some(build) => build
            .run(store, executor, settings, &gate, clock, progress, None)
            .map(Some),
        None => Ok(None),
    }
}

/// A build pass planned, holding what it reads of the evaluator's
/// [`Memory`]: the records and plans as they were when it was planned, and
/// its roots' slices. It borrows nothing of the memory, so that the
/// evaluator can run and commit live passes while it runs; [`reconcile`]
/// then drops what those passes made stale before it commits.
///
/// What it computes depends only on the store at its cursor and its
/// published epoch, which no later epoch changes: running it before, after
/// or while live passes commit gives the same [`Evaluated`].
pub struct Build {
    pass: Pass,
    /// Every instance its turns may visit: its roots, and every instance
    /// that reads one, at any depth.
    reach: BTreeSet<InstanceId>,
    plan: Arc<Active>,
    base_plan: Arc<Active>,
    comparisons: BTreeMap<Number, Arc<Comparison>>,
    records: Records,
    known: Arc<crate::series::Streams>,
    slices: BTreeMap<InstanceId, instance::Slice>,
    /// The forced anchors each root chosen for them evaluates on its built
    /// side.
    chunks: BTreeMap<InstanceId, IntervalSet>,
    /// The anchors each instance's recomputation rows force, of the rows
    /// applied at or before the cursor: what an evaluation here counts
    /// toward.
    forced: BTreeMap<InstanceId, IntervalSet>,
    /// Those rows, as they were when the pass was planned, for the
    /// instances it may visit. [`reconcile`] drops the turn of an instance
    /// whose rows a live pass changed meanwhile.
    rows: pass::Forcing,
    /// The templates paused when it was planned. Its turns of them
    /// evaluate nothing, and neither do those of templates paused while
    /// it runs; one resumed meanwhile waits for the next pass.
    paused: BTreeSet<String>,
}

impl Build {
    /// Syncs `memory` to the published epoch, finds the roots and sizes
    /// their slices (`build::Planner`). `None` when no record can build,
    /// and the memory is then marked stuck; or when every root reaches an
    /// instance in `beside`, and the memory is left as it is.
    ///
    /// `beside` holds what the build passes still in flight may visit
    /// ([`Build::reach`]), so that this one is planned while they run: it
    /// takes no root whose reach meets theirs. Each pass visits
    /// independent instances and can commit in either order.
    pub fn plan(
        store: &dyn Store,
        executor: &dyn Executor,
        settings: &Settings,
        pass: &Pass,
        memory: &mut Memory,
        beside: &BTreeSet<InstanceId>,
    ) -> Result<Option<Build>> {
        let cursor = pass.after;
        let plan = store.active(cursor)?;
        memory.sync(store, pass.derived)?;
        // Digested here, in parallel, rather than on the first turn that
        // asks (`Active::digests`).
        plan.digests();
        let comparisons = memory.comparisons(store, cursor, pass.through, &plan)?;
        let base_plan = memory.plan(store, cursor, &plan)?;
        let known = store.streams()?.at(cursor);
        // Sizing reads counts and extents, no rows: nothing to charge.
        let unlimited = Budget::unlimited();
        let reads =
            pass::PassStore::new(store, pass, Arc::clone(&known), BTreeMap::new(), &unlimited);
        // Rows applied after the cursor wait for a pass that reads their
        // epoch: an evaluation of older inputs does not count toward them.
        let mut rows = pass::Forcing::new();
        for (id, all) in memory.forcing() {
            let eligible: BTreeMap<_, _> = all
                .iter()
                .filter(|(_, r)| r.applied <= cursor)
                .map(|(seq, r)| (*seq, r.clone()))
                .collect();
            if !eligible.is_empty() {
                rows.insert(id.clone(), eligible);
            }
        }
        let forced: BTreeMap<InstanceId, IntervalSet> = rows
            .iter()
            .map(|(id, rows)| {
                let union = rows
                    .values()
                    .fold(IntervalSet::new(), |u, r| u.union(&r.remaining));
                (id.clone(), union)
            })
            .collect();
        let paused = memory.paused().clone();
        let (records, sizes) = memory.sizing();
        let mut roots = build::roots(records, &plan, &forced)?;
        // A paused instance is never a root: its stale windows, and the
        // anchors its recomputations force, wait for it to be resumed.
        roots.retain(|r| !paused.contains(&r.id.template));
        if roots.is_empty() {
            memory.stuck();
            return Ok(None);
        }
        let dag = plan
            .dag()
            .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
        if !beside.is_empty() {
            // A root whose readers meet the other pass is upstream of
            // one of that pass's instances. Walk those upstream edges
            // once, even when many roots share downstream instances.
            let blocked = build::reachable(beside, |id| dag.sources(id));
            roots.retain(|r| !blocked.contains(&r.id));
            if roots.is_empty() {
                return Ok(None);
            }
        }
        let planner = build::Planner {
            store: &reads,
            epoch: cursor,
            plan: &plan,
            streams: &known,
            settings,
            parallelism: executor.parallelism(),
        };
        let (slices, chunks) = planner.plan(&roots, sizes)?;
        let reach: BTreeSet<InstanceId> =
            build::reachable(slices.keys().chain(chunks.keys()), |id| dag.readers(id))
                .into_iter()
                .cloned()
                .collect();
        rows.retain(|id, _| reach.contains(id));
        Ok(Some(Build {
            pass: pass.clone(),
            reach,
            plan,
            base_plan,
            comparisons,
            records: memory.records().clone(),
            known,
            slices,
            chunks,
            forced,
            rows,
            paused,
        }))
    }

    /// The pass it was planned as.
    pub fn pass(&self) -> &Pass {
        &self.pass
    }

    /// Every instance its turns may visit: its roots, and every instance
    /// that reads one, at any depth. What a build pass planned beside it
    /// keeps clear of ([`Build::plan`]).
    pub fn reach(&self) -> &BTreeSet<InstanceId> {
        &self.reach
    }

    /// Runs the pass ([`Build::run`]) with no progress to report, its runs
    /// as many at once as `executor` takes. Publishes nothing:
    /// [`reconcile`] it with any pass committed since it was planned, then
    /// [`commit`] it.
    pub fn evaluate(
        &self,
        store: &dyn Store,
        executor: &dyn Executor,
        settings: &Settings,
    ) -> Result<Evaluated> {
        let gate = Gate::new(executor.parallelism());
        self.run(
            store,
            executor,
            settings,
            &gate,
            &Clock::default(),
            None,
            None,
        )
    }

    /// Visits the chosen roots and the readers their new frontiers let move,
    /// in dependency order (`schedule::run`), each turn a slice, each run
    /// taking a place at `gate`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run(
        &self,
        store: &dyn Store,
        executor: &dyn Executor,
        settings: &Settings,
        gate: &Gate,
        clock: &Clock,
        progress: Option<&Progress>,
        admitted: Option<&crate::pause::Admitted>,
    ) -> Result<Evaluated> {
        let cursor = self.pass.after;
        let dag = self
            .plan
            .dag()
            .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
        let budget = Budget::new(settings.pass_rows as u64);
        let reads = pass::PassStore::new(
            store,
            &self.pass,
            Arc::clone(&self.known),
            BTreeMap::new(),
            &budget,
        );
        let candidates: BTreeSet<InstanceId> = self
            .slices
            .keys()
            .chain(self.chunks.keys())
            .cloned()
            .collect();
        let retry = BTreeSet::new();
        let shared = instance::Shared {
            store: &reads,
            executor,
            settings,
            base: cursor,
            cursor,
            base_plan: &self.base_plan,
            plan: &self.plan,
            dag,
            records: &self.records,
            retry: &retry,
            streams: &self.known,
            comparisons: &self.comparisons,
            slices: Some(&self.slices),
            forced: &self.forced,
            chunks: &self.chunks,
            clock,
            progress,
            budget: &budget,
            gate: Some(gate),
            paused: instance::Paused {
                planned: &self.paused,
                admitted,
            },
        };
        let board = schedule::run(&shared, Changes::new(cursor), candidates)?;
        let forced = evaluated_rows(
            &self.rows,
            &Recomputations::new(),
            &board.done,
            &board.report,
            cursor,
        );
        Ok(Evaluated {
            pass: self.pass.clone(),
            changes: board.changes,
            records: board.records,
            changed: board.changed,
            report: Report {
                instances: board.report,
            },
            dropped: BTreeSet::new(),
            rows: Charged(budget.charged()),
            forced,
            done: board.done,
        })
    }
}

/// Makes `evaluated`, a build pass planned as `build`, committable after
/// the live passes that committed while it ran: what they made stale is
/// dropped, and the pass is moved onto the cursor they left. Returns
/// whether anything is left to commit. `records` are the records now, as
/// the evaluator's memory has them. The caller holds the engine's
/// `stepping` turn, so that nothing publishes between this and the commit.
///
/// The build read sources at its cursor `G0` and derived streams at its
/// published epoch `P0`; the live passes moved the cursor to `G1`. An
/// instance's turn stands if nothing it read or wrote changed under it:
///
/// - its record is the one the build started from: a live pass that
///   evaluated it, failed it, retried it or held it changed the record;
/// - no stream it outputs changed after `P0`;
/// - within what the windows from its old frontier to its new one read,
///   no derived stream it reads changed after `P0`, and no source it reads
///   changed after `G0` up to `G1`. The live passes evaluated those source
///   epochs against the old frontier, so not on the side the build moves
///   it over; source epochs after `G1` the next live pass evaluates
///   against the new frontier, as after any build pass;
/// - no input it reads that the build also visited was dropped;
/// - the record of every instance it reads is the one the build started
///   from. Its cap, and so how far its turn may move its frontier, comes
///   from those records: a live pass that gave an input a frontier, by a
///   failure, a carry or the budget, may have changed no output at all,
///   and only the input's record says that the reader's new frontier is
///   now past its cap;
/// - its recomputation rows, those applied by the build's cursor, are the
///   ones the build started from: a live pass that evaluated its forced
///   anchors, or a plan that superseded them, changed them.
///
/// A turn on the built side ([`Evaluated::done`]: a recomputation's
/// forced anchors, or windows reading what one changed) claims the
/// windows it evaluated, as a slice claims those its frontier passes.
///
/// Every other instance's changes and record change are dropped, and the
/// instance is added to [`Evaluated::dropped`]; its record stays as the
/// live passes left it, and a later build pass makes the slice again. A
/// plan activated after `P0` drops the whole pass. Builds are usually far
/// behind the newest readings that writes touch, so little is dropped.
/// `false` only when something was dropped and nothing is left; a build
/// that moved nothing commits, so that the evaluator marks the memory
/// stuck.
pub fn reconcile(
    store: &dyn Store,
    evaluated: &mut Evaluated,
    build: &Build,
    records: &Records,
    forcing: &pass::Forcing,
) -> Result<bool> {
    let published = store.published()?;
    let cursor = store.evaluated()?;
    let pass = &evaluated.pass;
    if published == pass.derived && cursor == pass.after && !store.retires_outputs() {
        return Ok(true);
    }
    let now = store.active(published)?;
    if !Arc::ptr_eq(&now, &build.plan)
        && (*now != *build.plan
            || compare_at(store, pass.through, &build.plan, published, &now)?
                .instances
                .values()
                .any(|c| *c != Class::Unchanged))
    {
        let all: BTreeSet<InstanceId> = evaluated
            .changed
            .iter()
            .chain(evaluated.records.keys())
            .cloned()
            .collect();
        evaluated.dropped = all;
        return Ok(false);
    }
    let known = &*build.known;
    let mut changed = store.changed_since(pass.derived, published)?;
    changed.retain(|s, _| known.kind(*s) == Some(StreamKind::Derived));
    if cursor > pass.source_after {
        let sources = store.changed_since(pass.source_after, cursor)?;
        changed.extend(
            sources
                .into_iter()
                .filter(|(s, _)| known.kind(*s) == Some(StreamKind::Source)),
        );
    }
    // An instance whose forced anchors evaluated to the stored values
    // changed neither output nor record, and is checked all the same: its
    // turn counts toward its rows.
    let touched: BTreeSet<InstanceId> = evaluated
        .changed
        .iter()
        .chain(evaluated.records.keys())
        .chain(evaluated.done.keys())
        .cloned()
        .collect();
    let read = build.pass.after;
    let rows_now = |id: &InstanceId| -> BTreeMap<crate::series::Sequence, &crate::series::Forced> {
        forcing
            .get(id)
            .into_iter()
            .flatten()
            .filter(|(_, r)| r.applied <= read)
            .map(|(seq, r)| (*seq, r))
            .collect()
    };
    let rows_then = |id: &InstanceId| -> BTreeMap<crate::series::Sequence, &crate::series::Forced> {
        build
            .rows
            .get(id)
            .into_iter()
            .flatten()
            .map(|(seq, r)| (*seq, r))
            .collect()
    };
    let dag = build
        .plan
        .dag()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let mut dropped: BTreeSet<InstanceId> = BTreeSet::new();
    for id in &touched {
        let instance = &build.plan.instances[id];
        let held = dag
            .sources(id)
            .iter()
            .any(|input| records.get(input) != build.records.get(input));
        let from = build.records.get(id).map_or(UNBOUNDED_END, |r| r.frontier);
        let to = match evaluated.records.get(id) {
            Some(Some(r)) => r.frontier,
            Some(None) => UNBOUNDED_END,
            None => from,
        };
        let mut claims: IntervalSet = Interval::new(from, to.max(from)).into();
        if let Some(done) = evaluated.done.get(id) {
            claims = claims.union(done);
        }
        let stale = records.get(id) != build.records.get(id)
            || held
            || rows_now(id) != rows_then(id)
            || instance
                .outputs
                .values()
                .filter_map(|s| known.id(s))
                .any(|s| changed.contains_key(&s))
            || read_since(&build.plan, id, &claims, known, &changed);
        if stale {
            dropped.insert(id.clone());
        }
    }
    // A reader that took its turn after a dropped input read the input's
    // dropped output: dropped too, and its readers after it.
    loop {
        let outputs: BTreeSet<&str> = dropped
            .iter()
            .flat_map(|id| build.plan.instances[id].outputs.values())
            .map(String::as_str)
            .collect();
        let more: Vec<InstanceId> = touched
            .iter()
            .filter(|id| !dropped.contains(*id))
            .filter(|id| {
                build
                    .plan
                    .bindings_of(id)
                    .any(|b| outputs.contains(b.stream.as_str()))
            })
            .cloned()
            .collect();
        if more.is_empty() {
            break;
        }
        dropped.extend(more);
    }
    if !dropped.is_empty() {
        let owned: BTreeSet<StreamId> = dropped
            .iter()
            .flat_map(|id| build.plan.instances[id].outputs.values())
            .filter_map(|s| known.id(s))
            .collect();
        let kept: BTreeSet<StreamId> = evaluated
            .changes
            .streams()
            .difference(&owned)
            .copied()
            .collect();
        evaluated.changes = evaluated.changes.restrict(&kept);
        evaluated.records.retain(|id, _| !dropped.contains(id));
        evaluated.changed.retain(|id| !dropped.contains(id));
        evaluated.forced.retain(|(_, id), _| !dropped.contains(id));
        evaluated.done.retain(|id, _| !dropped.contains(id));
        for id in &dropped {
            evaluated.report.instances.remove(id);
        }
    }
    evaluated.dropped = dropped;
    // The pass now stands on the cursor the live passes left.
    evaluated.pass.after = cursor;
    evaluated.pass.through = cursor;
    Ok(evaluated.dropped.is_empty()
        || !evaluated.records.is_empty()
        || !evaluated.changed.is_empty()
        || !evaluated.forced.is_empty())
}

/// Whether a stream `id` reads changed, in `changed`, within what the
/// windows anchored in `claims` read: the anchors its turn claims as
/// built, from its old frontier to its new one and those it evaluated
/// before its frontier, whether it evaluated a window there or found that
/// none could exist.
fn read_since(
    plan: &Active,
    id: &InstanceId,
    claims: &IntervalSet,
    known: &crate::series::Streams,
    changed: &BTreeMap<StreamId, (u64, crate::geometry::IntervalSet)>,
) -> bool {
    let template = &plan.templates[&id.template];
    let window = &template.window;
    plan.bindings_of(id).any(|b| {
        let Some((_, set)) = known.id(&b.stream).and_then(|s| changed.get(&s)) else {
            return false;
        };
        let role = template.roles[&b.role].role();
        claims.iter().any(|claim| {
            let start = match claim.start > UNBOUNDED_START {
                true => window.reads(&role, claim.start).start,
                false => UNBOUNDED_START,
            };
            let end = match claim.end < UNBOUNDED_END {
                true => window.reads(&role, claim.end).end,
                false => UNBOUNDED_END,
            };
            set.meets(&Interval::new(start, end).intersect(&b.span))
        })
    })
}

/// Plan text alone cannot distinguish two lifetimes of the same output.
/// Rebuild both a new owner and any reader whose binding changed identity.
/// The pass caches this comparison across all turns sharing a pair of plans.
pub(crate) fn compare_at(
    store: &dyn Store,
    from: Number,
    then: &Active,
    through: Number,
    now: &Active,
) -> crate::series::Result<Comparison> {
    let mut comparison = crate::plan::compare_active(then, now);
    if store.retires_outputs() && from < through {
        let catalog = store.streams()?;
        let before = catalog.at(from);
        let after = catalog.at(through);
        for (name, _, _) in then.outputs() {
            if before.id(name) == after.id(name) {
                continue;
            }
            for binding in now.bound(name) {
                if let Some(class) = comparison.instances.get_mut(&binding.instance)
                    && *class != Class::New
                {
                    *class = Class::Redefined;
                }
            }
        }
        for (name, id, _) in now.outputs() {
            if comparison.instances[id] != Class::New && before.id(name) != after.id(name) {
                comparison.instances.insert(id.clone(), Class::Redefined);
            }
        }
    }
    Ok(comparison)
}

/// Publishes `evaluated` as the next epoch, and returns it: its derived
/// changes and records, the cursor moved to the pass's read point, and its
/// [`Evaluated::note`]. The caller holds the engine's `stepping` turn, so
/// that no other epoch publishes between the steps below.
///
/// 1. Drop results for removed instances. On stores that retire output
///    IDs, also discard results from superseded definitions and lifetimes.
///    The activation pass will rebuild those instances from the start.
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
        let comparison = compare_at(store, pass.through, &read, published, &now)?;
        let removed: BTreeSet<_> = comparison
            .instances
            .iter()
            .filter(|(_, class)| {
                **class == Class::Removed
                    || (store.retires_outputs() && **class == Class::Redefined)
            })
            .map(|(id, _)| id.clone())
            .collect();
        if !removed.is_empty() {
            // The worker wrote IDs from its read point. The same name
            // may now resolve to a new output or even a source.
            let known = store.streams()?.at(pass.through);
            let dropped: BTreeSet<StreamId> = removed
                .iter()
                .flat_map(|id| read.instances[id].outputs.values())
                .filter_map(|s| known.id(s))
                .collect();
            let kept = evaluated
                .changes
                .streams()
                .difference(&dropped)
                .copied()
                .collect();
            evaluated.changes = evaluated.changes.restrict(&kept);
            evaluated.records.retain(|id, _| !removed.contains(id));
            evaluated.changed.retain(|id| !removed.contains(id));
            // What they evaluated is not published, so it counts toward
            // no request; the next pass supersedes their rows.
            evaluated.forced.retain(|(_, id), _| !removed.contains(id));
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
        .noting(&note)
        .forcing(&evaluated.forced);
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
        activity: BTreeMap::new(),
    }
}
