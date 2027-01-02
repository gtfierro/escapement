//! The Escapement engine: the service that takes requests from writers,
//! publishes them in epochs, and answers reads.
//!
//! - **Admission** ([`Engine::write`], [`Engine::activate`],
//!   [`Engine::retry`], [`Engine::recompute`]) checks a request against everything that could make
//!   it fail later and appends it to the log. A [`Receipt`] means it is
//!   durable and will be applied. Concurrent callers share admission
//!   transactions.
//! - **The epoch driver**, one thread, takes pending requests in order
//!   and publishes their source epoch with the requests it applies, in one
//!   transaction. It evaluates nothing.
//! - **The evaluator**, one thread, brings the derived streams up to the
//!   source epochs in live passes, and commits each as an epoch of its own
//!   that moves the cursor `G` ([`Status::evaluated`]). Epochs publish one
//!   at a time: a pass commits under the lock the driver publishes under.
//! - **Snapshots** are epoch numbers. A reader takes one and reads as of
//!   it, so readers never wait for an epoch. [`Engine::snapshot_after`]
//!   waits for the derived values to reflect a request.
//! - **Retention**, with `history_epochs` set, follows publication: each
//!   time an epoch publishes, the history older than the last
//!   `history_epochs` epochs is pruned, short of any epoch a snapshot, a
//!   stale instance or the cursor still needs.
//! - **Closing** first closes admission, so a request is either admitted
//!   before the close (and drained by it, if it drains) or refused with
//!   [`Error::Closed`]. It then waits, up to an optional timeout, for the
//!   threads to stop; a close that runs out of time leaves them stopping,
//!   and a later close waits on them again.

#![deny(unsafe_code)]
#![warn(missing_docs)]

pub mod exec;
pub mod geometry;
pub mod plan;
#[cfg(feature = "replay-profile")]
pub mod profile;
pub mod repair;
pub mod series;
pub mod store;

mod admission;
mod driver;
mod error;
mod evaluator;
mod leases;
pub mod pause;
mod query;
mod recompute;
mod upkeep;

pub use crate::exec::Settings as PythonSettings;
pub use crate::geometry::Interval;
pub use crate::pause::{PauseState, PauseStatus};
pub use crate::plan::{InstanceId, Plan};
pub use crate::repair::{Downstream, InstancePreview, Potential, Preview};
pub use crate::series::Error as StoreError;
pub use crate::series::{
    Epoch, EpochRecord, Module, RecordError, RequestId, Row, Sequence, Value, plan_from_text,
    plan_json,
};
pub use crate::store::Options as StoreOptions;
pub use arrow_schema as schema;
pub use error::{Error, Result};
pub use query::{
    Batches, Behind, Description, Extent, PlanRows, Range, Read, Reason, Values, readings_schema,
    versions_schema,
};
pub use recompute::{
    InstanceRecomputation, InstanceState, Recomputation, RecomputationState, Windows,
};

use crate::exec::{Executor, Held, Pool, Source, Sourced};
use crate::plan::sha256_hex;
use crate::series::{Catalog, Request, Store};
use leases::{Lease, Leases};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Maximum mutations in one atomic grouped write, subject to inbox byte limits.
pub const MAX_GROUP_ROWS: usize = 100_000;

/// How the engine runs.
#[derive(Clone, Debug)]
pub struct Settings {
    /// How the evaluator runs its passes.
    pub repair: crate::repair::Settings,
    /// The most requests one epoch applies.
    pub epoch_requests: usize,
    /// The most rows and range deletes one epoch applies. A request that
    /// holds more is applied alone.
    pub epoch_rows: usize,
    /// The most requests pending at once. A full inbox refuses new ones.
    pub max_pending: u64,
    /// The most bytes of a write or retry request's encoding, before
    /// compression.
    pub max_request_bytes: usize,
    /// The most rows and range deletes in one write.
    pub max_request_rows: usize,
    /// The most requests admitted in one transaction.
    pub admission_requests: usize,
    /// The most bytes of requests admitted in one transaction. A larger
    /// request is admitted alone.
    pub admission_bytes: usize,
    /// Identities are kept for at least this many of the most recent
    /// requests. An older identity is accepted again as a new request.
    pub identities: u64,
    /// After a fault, the driver tries the epoch again, and the evaluator
    /// its pass, after a pause that doubles up to this.
    pub fault_backoff: Duration,
    /// The most rows in one batch a read returns.
    pub batch_rows: usize,
    /// Keep the last this many published epochs readable, and prune the
    /// history before them as each epoch publishes. Never prunes an epoch a
    /// pinned snapshot, an open read or a stale instance still needs; retention catches up at the next epoch once they let go.
    /// `None` keeps every epoch until [`Engine::prune`] is called. At
    /// least 1.
    pub history_epochs: Option<u64>,
    /// No threads: the caller drives epochs and passes with
    /// [`Engine::step`] and [`Engine::evaluate`].
    pub manual: bool,
}

impl Default for Settings {
    /// The current engine's defaults, where it has one.
    fn default() -> Self {
        Self {
            repair: crate::repair::Settings::default(),
            epoch_requests: 128,
            epoch_rows: 1_000_000,
            max_pending: 10_000,
            max_request_bytes: 4 << 20,
            max_request_rows: 10_000,
            admission_requests: 128,
            admission_bytes: 16 << 20,
            identities: 100_000,
            fault_backoff: Duration::from_secs(30),
            batch_rows: 65_536,
            history_epochs: None,
            manual: false,
        }
    }
}

/// What runs functions: one executor for live passes and one for build
/// passes.
///
/// Builds have workers of their own, so that a live pass never waits for a
/// build's runs and a build can use more workers than live work needs. A
/// live pass evaluates a write's few windows; a build evaluates every
/// window of the instances it builds, hours of Python for a
/// large plan. With one pool for both, a live pass
/// waited behind a build run on every worker, which bounded how long a
/// build run could be, and a build could use no more workers than live
/// work was given.
#[derive(Clone)]
pub struct Executors {
    /// Runs the evaluator's live passes.
    pub live: Arc<dyn Executor>,
    /// Runs its build passes. Its [`Executor::parallelism`] is how many
    /// runs a build pass keeps in flight.
    pub builds: Arc<dyn Executor>,
    /// Whether the executors load the modules plans name from the store,
    /// so that an activation must bring the bytes the store lacks.
    pub loads_modules: bool,
}

impl Executors {
    /// One executor for live and build passes alike, which loads no
    /// modules: the reference executor, for tests.
    pub fn shared(executor: Arc<dyn Executor>) -> Self {
        Self {
            live: Arc::clone(&executor),
            builds: executor,
            loads_modules: false,
        }
    }

    /// Two Python pools that load each module version from the bytes
    /// `store` keeps, never from its file: `live` for live passes, and one
    /// of `build_workers` workers, with `live`'s other settings, for build
    /// passes. A pool starts its workers as runs need them, so the build
    /// pool holds no process until a build pass runs. Refuses zero
    /// `build_workers`.
    pub fn python(
        store: Arc<dyn Store>,
        mut live: crate::exec::Settings,
        build_workers: usize,
    ) -> Result<Self> {
        live.source = Some(Sourced(Arc::new(StoreSource(store))));
        let builds = crate::exec::Settings {
            workers: build_workers,
            ..live.clone()
        };
        Ok(Self {
            live: Arc::new(Pool::new(live)?),
            builds: Arc::new(Pool::new(builds)?),
            loads_modules: true,
        })
    }
}

/// Module versions, from the store.
struct StoreSource(Arc<dyn Store>);

impl Source for StoreSource {
    fn version(&self, module: &str, digest: &str) -> std::result::Result<Option<Held>, String> {
        let found = self.0.module(module, digest).map_err(|e| e.to_string())?;
        Ok(found.map(|m| Held {
            file: m.file.into(),
            package: m.package,
            bytes: m.bytes,
        }))
    }
}

/// A request's place in the log: proof that it is durable and will be
/// applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Receipt {
    /// Its sequence in the log.
    pub sequence: Sequence,
}

/// How many instances are behind with no error of their own: each has a
/// maintenance record with no error, and so waits for its inputs or its
/// build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backfilling {
    /// The instances with a record and no error.
    pub instances_remaining: u64,
}

/// [`Backfilling`] for `unfailed` records with no error: `None` for none.
pub(crate) fn backfilling(unfailed: usize) -> Option<Backfilling> {
    (unfailed > 0).then_some(Backfilling {
        instances_remaining: unfailed as u64,
    })
}

/// The evaluator's pass in progress, as [`Status::evaluating`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evaluating {
    /// `"live"` for a pass that moves the cursor, `"build"` for one that
    /// moves frontiers at a fixed cursor.
    pub kind: String,
    /// The cursor `G` the pass started from.
    pub after: Epoch,
    /// The read point `H`: the cursor once a live pass commits. A build
    /// pass's is its `G`.
    pub through: Epoch,
    /// The epoch the pass will commit as, unless others publish first: the
    /// epoch after the one published when it began. A build pass commits
    /// after the live passes that run beside it.
    pub epoch: Epoch,
    /// `"evaluating"` while evaluating instances, `"publishing"` while
    /// committing the pass to storage.
    pub phase: String,
    /// The instances the pass has found to visit so far.
    pub instances_total: u64,
    /// Instances finished so far.
    pub instances_done: u64,
    /// Windows evaluated so far.
    pub windows_done: u64,
    /// Output rows produced so far.
    pub output_rows: u64,
    /// Rows the pass has read, as of the last instance finished: what its
    /// budget (`repair::Settings::pass_rows`) bounds.
    pub rows: u64,
    /// Differences the pass holds to commit, as of the last instance
    /// finished: the rows it will write. Not charged to the budget, so a
    /// pass may hold about as many as it reads, up to twice `pass_rows`
    /// in all.
    pub differences: u64,
}

/// Live atomic state for the pass in progress, held in [`State`] and
/// snapshotted lock-free from [`Engine::status`].
#[derive(Debug)]
pub(crate) struct ActiveBuild {
    pub kind: &'static str,
    pub after: Epoch,
    pub through: Epoch,
    pub epoch: Epoch,
    pub publishing: Arc<AtomicBool>,
    pub progress: Arc<crate::repair::Progress>,
}

impl ActiveBuild {
    pub(crate) fn snapshot(&self) -> Evaluating {
        let (instances_total, instances_done, windows_done, output_rows, rows, differences) =
            self.progress.snapshot();
        let phase = if self.publishing.load(Ordering::Acquire) {
            "publishing"
        } else {
            "evaluating"
        };
        Evaluating {
            kind: self.kind.to_owned(),
            after: self.after,
            through: self.through,
            epoch: self.epoch,
            phase: phase.to_owned(),
            instances_total,
            instances_done,
            windows_done,
            output_rows,
            rows,
            differences,
        }
    }
}

/// What the engine is doing.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Status {
    /// The latest published epoch.
    pub published: Epoch,
    /// The earliest epoch that can be read.
    pub retention: Epoch,
    /// The last request accepted.
    pub accepted: Sequence,
    /// The last request a published epoch applied.
    pub applied: Sequence,
    /// The cursor `G`: the source epoch the derived values reflect. Every
    /// instance with no record is current at it.
    pub evaluated: Epoch,
    /// No unprocessed source publication at or before this boundary.
    pub eligible: Epoch,
    /// Oldest change-log lower bound held by a live or build pass.
    pub oldest_evaluator_pin: Option<Epoch>,
    /// Number of live and build passes protecting change summaries.
    pub evaluator_pins: usize,
    /// Complete epochs materialized into native or sealed spans.
    pub settled: Epoch,
    /// Revision of the physical layout.
    pub generation: u64,
    /// The layout version of the open store, as it records it and opening
    /// checked; None for a store without one, such as a test's memory store.
    pub layout: Option<i32>,
    /// Changes still in the log, including any ineligible suffix.
    pub change_log: u64,
    /// Immutable files in the current manifest.
    pub sealed_files: u64,
    /// Files waiting for a reader to finish or for an unlink retry.
    pub retired_files: u64,
    /// Per-open settlement and file publication counters.
    pub upkeep: store::UpkeepStats,
    /// Most recent maintenance error, cleared on a successful retry.
    pub upkeep_fault: Option<String>,
    /// The admission transactions committed since the engine opened.
    /// Concurrent callers share them.
    pub admissions: u64,
    /// Why the driver is paused, if it is: the last epoch's fault.
    pub fault: Option<String>,
    /// Why the evaluator is paused, if it is: the last pass's fault.
    pub evaluator_fault: Option<String>,
    /// Why the last prune `history_epochs` asked for failed, if it did. The
    /// retention point stays where it was, and the next epoch tries again.
    pub prune_fault: Option<String>,
    /// The evaluator's pass in progress, if any. While a build pass runs,
    /// the build pass: the live passes that run beside it are not shown.
    pub evaluating: Option<Evaluating>,
    /// How many instances have a record with no error, when any do: the
    /// instances building or held.
    pub backfilling: Option<Backfilling>,
}

impl Status {
    /// Requests accepted and not yet applied.
    pub fn pending(&self) -> u64 {
        self.accepted - self.applied
    }
}

/// A published epoch to read as of. Holds a retention lease on its epoch
/// until it and its clones are dropped.
#[derive(Clone)]
pub struct Snapshot {
    epoch: Epoch,
    applied: Sequence,
    store: Arc<dyn Store>,
    batch_rows: usize,
    leases: Arc<Mutex<Leases>>,
    lease: Arc<Lease>,
}

impl Snapshot {
    /// The epoch every read on the snapshot is as of.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// The last request the snapshot's epoch or an earlier one applied, 0
    /// for none: the snapshot reflects it and every request before it.
    pub fn applied(&self) -> Sequence {
        self.applied
    }

    /// The cursor `G` as of the snapshot's epoch: the source epoch its
    /// derived values reflect. A derived stream whose instance has no
    /// record holds its function applied to the sources as of this epoch.
    pub fn evaluated(&self) -> Result<Epoch> {
        if self.epoch == 0 {
            return Ok(0);
        }
        let record = self.store.epoch_headers(self.epoch - 1, 1)?.pop();
        Ok(record.map_or(0, |r| r.evaluated))
    }

    /// The plan active at the snapshot's epoch.
    pub fn plan(&self) -> Result<Plan> {
        Ok(self.store.plan(self.epoch)?)
    }

    /// The SHA-256 digest of the application catalog active at this epoch, if any.
    pub fn catalog_revision(&self) -> Result<Option<String>> {
        catalog_revision(&*self.store, self.epoch)
    }

    /// The opaque application catalog payload active at this epoch, if any.
    pub fn catalog(&self) -> Result<Option<Vec<u8>>> {
        let Some(revision) = catalog_revision(&*self.store, self.epoch)? else {
            return Ok(None);
        };
        let bytes = self.store.catalog(&revision)?.ok_or_else(|| {
            Error::Fault(format!(
                "catalog payload for revision {revision} is missing"
            ))
        })?;
        Ok(Some(bytes))
    }
}

/// What every thread shares.
pub(crate) struct Shared {
    pub store: Arc<dyn Store>,
    pub executors: Executors,
    pub settings: Settings,
    pub admission: admission::Admission,
    pub state: Mutex<State>,
    /// Notified when an epoch publishes, a request is appended, or the
    /// engine closes.
    pub changed: Condvar,
    /// Held while a pass runs: the records, plans and comparisons passes
    /// keep from one to the next.
    pub memory: Mutex<crate::repair::Memory>,
    /// Serializes physical steps with explicit flushes and pruning.
    upkeep: upkeep::Turns,
    leases: Arc<Mutex<Leases>>,
    /// The paused templates, and the passes in flight busy with each
    /// ([`pause`]): updated by the driver once an epoch that pauses or
    /// resumes one commits, and consulted by every turn.
    pub pauses: Arc<pause::Pauses>,
}

/// What the threads report and wait on.
#[derive(Debug, Default)]
pub(crate) struct State {
    pub status: Status,
    /// Every request accepted and not yet applied, in order, with the rows
    /// and range deletes it holds. Moves with `accepted` and `applied`.
    pub waiting: std::collections::VecDeque<(Sequence, usize)>,
    /// Registered under the same lock as E and cut selection.
    log_pins: std::collections::BTreeMap<Epoch, usize>,
    /// A loader advanced its boundary. Revisit seals even if S is caught up.
    import_advanced: bool,
    /// `Some(drain)` once the engine closes. A later close without drain
    /// turns a drain into a stop; nothing turns a stop back into a drain.
    pub closing: Option<bool>,
    /// The engine's threads still running. Each takes one off as it
    /// returns, whatever made it return.
    pub workers: usize,
    /// The engine is closing, no thread is running, and a manual engine's
    /// drain has finished: nothing will apply another request.
    pub closed: bool,
    /// Catalog revision from the last successful publication.
    pub catalog: Option<String>,
    /// Live progress handle for the pass in progress, if any.
    pub active_build: Option<ActiveBuild>,
    /// The last source epoch the driver published: the evaluator has a
    /// pass to run while it is after the cursor.
    pub last_source: Epoch,
    /// The driver's thread is running.
    pub driving: bool,
    /// The earliest epoch a maintenance record reflects, as the evaluator
    /// last committed them: retention keeps the history after it.
    pub oldest_reflects: Option<Epoch>,
    /// A build pass may have work: some record has no error, and the last
    /// build pass found a root or a record changed since.
    pub builds: bool,
    /// The earliest epoch a record with no error reflects, as the
    /// evaluator last committed them: a build started by a request applied
    /// at epoch `A` is finished once this is `A` or later, or nothing
    /// builds ([`Engine::snapshot_built`]). Moves with the cursor and
    /// `builds`, under one lock.
    pub oldest_building: Option<Epoch>,
    /// An epoch is publishing: the driver's whole step, or a pass's
    /// commit, holds the turn ([`Shared::stepping`]).
    pub stepping: bool,
    /// Evaluator commits waiting for the turn. The driver does not take
    /// the turn while one waits.
    pub committing: usize,
    /// Live passes in a row that left records to build. At
    /// `evaluator::LIVE_STREAK` the next pass is a build pass, even with a
    /// source epoch due (`evaluator::run_pass`).
    pub live_streak: usize,
}

/// The turn to publish an epoch, held until dropped
/// ([`Shared::stepping`]).
pub(crate) struct Stepping<'a>(&'a Shared);

impl Drop for Stepping<'_> {
    fn drop(&mut self) {
        self.0.state().stepping = false;
        self.0.changed.notify_all();
    }
}

impl Shared {
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the turn to publish an epoch, waiting while another holds it:
    /// one epoch publishes at a time. `commit` is an evaluator commit's
    /// request, and the driver's otherwise.
    ///
    /// The turn is fair to the evaluator. A plain mutex was not: the driver
    /// takes its next source epoch as soon as it lets the last one go, so
    /// while requests were pending no pass committed, and on Eichler a bulk
    /// import of 62 source epochs published them all, 35 s, before the
    /// first live pass over them could commit. Here an evaluator commit
    /// that is waiting when the turn is given back goes before the driver's
    /// next epoch, which waits for every commit waiting when it asks. The
    /// evaluator has one commit in hand at a time, and runs a pass between
    /// two of them, so the driver waits for at most one commit an epoch.
    /// A commit that starts waiting after the driver has taken the turn
    /// goes after that one epoch.
    ///
    /// The flags live in the state, under its lock, so that asking and
    /// taking are one step: no epoch can start between a commit's request
    /// and the driver's check of it.
    pub(crate) fn stepping(&self, commit: bool) -> Stepping<'_> {
        let mut state = self.state();
        if commit {
            state.committing += 1;
        }
        while state.stepping || (!commit && state.committing > 0) {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        if commit {
            state.committing -= 1;
        }
        state.stepping = true;
        Stepping(self)
    }

    /// Waits until `done` holds of the state, or `deadline` passes: the
    /// state, and whether `done` holds.
    pub fn wait_until(
        &self,
        deadline: Option<Instant>,
        mut done: impl FnMut(&State) -> bool,
    ) -> (MutexGuard<'_, State>, bool) {
        let mut state = self.state();
        loop {
            if done(&state) {
                return (state, true);
            }
            state = match deadline {
                None => self.changed.wait(state).unwrap_or_else(|e| e.into_inner()),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return (state, false);
                    }
                    self.changed
                        .wait_timeout(state, left)
                        .unwrap_or_else(|e| e.into_inner())
                        .0
                }
            };
        }
    }

    /// Deletes the versions that ended at or before `before`, or at or
    /// before an earlier epoch the engine still needs: the cursor `G`, whose
    /// changes since the next pass reads, the epoch a maintenance record
    /// reflects, or an epoch a reader has leased. Returns the retention
    /// point once committed.
    pub(crate) fn prune(&self, before: Epoch) -> Result<Epoch> {
        // Keep the turn until the floor commits. Otherwise a background
        // step could take the directory while we hold state and leases.
        let _turn = upkeep::prepare_prune(self, before)?;
        self.prune_settled(before)
    }

    /// Final admission check after settlement, including any leases that
    /// arrived during physical work. A pinned build can hold S below G.
    fn prune_settled(&self, before: Epoch) -> Result<Epoch> {
        let store = &*self.store;
        // Hold state and the lease registry through the commit so no
        // reader can pin earlier history once chosen for pruning.
        let mut state = self.state();
        #[cfg(feature = "replay-profile")]
        let acquired = crate::profile::now();
        let oldest = state.oldest_reflects;
        let status = &mut state.status;
        let mut point = before.min(status.published).min(status.evaluated);
        if store.upkeep().is_some() {
            point = point.min(status.settled);
        }
        // Kept by the evaluator with the cursor, rather than read: loading
        // 30,000 records in every epoch's prune would cost more than the
        // epoch.
        if let Some(oldest) = oldest {
            point = point.min(oldest);
        }
        let leases = Leases::lock(&self.leases);
        if let Some(oldest) = leases.oldest() {
            point = point.min(oldest);
        }
        let retention = status.retention.max(point);
        store.prune(retention)?;
        status.retention = retention;
        #[cfg(feature = "replay-profile")]
        if let Some(profile) = store.profile() {
            profile.record(("prune_state", before, acquired, crate::profile::now()));
        }
        Ok(retention)
    }

    /// Prunes to keep the last `history_epochs` published epochs, if that is
    /// set. The driver and the evaluator call it after each publication and
    /// [`Engine::open`] once, so retention follows the epochs without a
    /// thread of its own. A
    /// failure is reported in [`Status::prune_fault`] and leaves retention
    /// where it was: keeping history longer is always safe, and the next
    /// epoch tries again.
    pub(crate) fn retain(&self) {
        let Some(kept) = self.settings.history_epochs else {
            return;
        };
        let (published, retention) = {
            let status = &self.state().status;
            (status.published, status.retention)
        };
        let before = published.saturating_add(1).saturating_sub(kept);
        // Nothing to move: skip the queries a prune makes to find what is
        // still needed.
        if before <= retention {
            return;
        }
        let result = self.prune(before);
        self.state().status.prune_fault = result.err().map(|e| e.to_string());
    }
}

/// Held by each worker thread while it runs. Dropped as the thread
/// returns, or unwinds from a panic, so that a close never waits on a
/// thread that is gone.
struct Running(Arc<Shared>);

impl Drop for Running {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.workers -= 1;
        // The last thread to stop of a closing engine closes it, so that
        // waiters see it even when no close is waiting any more.
        if state.workers == 0 && state.closing.is_some() {
            state.closed = true;
        }
        drop(state);
        self.0.changed.notify_all();
    }
}

fn catalog_revision(store: &dyn Store, epoch: Epoch) -> Result<Option<String>> {
    if epoch == 0 {
        return Ok(None);
    }
    let record = store.epochs(epoch - 1, 1)?.pop();
    Ok(record.and_then(|record| {
        record.note.and_then(|note| {
            note.report
                .get("catalog_revision")?
                .as_str()
                .map(str::to_owned)
        })
    }))
}

/// The engine, open on one store.
pub struct Engine {
    shared: Arc<Shared>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Engine {
    /// Replay measurements for this store, if its backend collects them.
    #[cfg(feature = "replay-profile")]
    pub fn profile(&self) -> Option<&profile::Profile> {
        self.shared.store.profile()
    }

    /// Opens a DuckDB directory or PostgreSQL database with two Python pools
    /// ([`Executors::python`]): `python` for live passes, and one of
    /// `build_workers` workers, otherwise the same, for build passes.
    pub fn open_python(
        target: &str,
        options: &StoreOptions,
        python: PythonSettings,
        build_workers: usize,
        settings: Settings,
    ) -> Result<Self> {
        let store = Arc::from(crate::store::open(target, options)?);
        let executors = Executors::python(Arc::clone(&store), python, build_workers)?;
        Self::open(store, executors, settings)
    }

    /// Opens the engine on `store`, and starts the driver and the evaluator
    /// unless `settings.manual`. The evaluator starts from the stored
    /// cursor: a pass a crash interrupted is run again.
    pub fn open(store: Arc<dyn Store>, executors: Executors, settings: Settings) -> Result<Self> {
        if settings.epoch_requests == 0
            || settings.epoch_rows == 0
            || settings.admission_requests == 0
        {
            return Err(Error::Refused(
                "epochs and admissions need room for at least one request".into(),
            ));
        }
        if settings.history_epochs == Some(0) {
            return Err(Error::Refused(
                "history_epochs must keep at least the published epoch".into(),
            ));
        }
        let published = store.published()?;
        let evaluated = store.evaluated()?;
        let last_source = crate::repair::Pass::next(&*store)?.map_or(evaluated, |p| p.through);
        let eligible = upkeep::recover(&*store, evaluated, published, last_source)?;
        let physical = store
            .upkeep()
            .map(|u| u.physical())
            .transpose()?
            .unwrap_or_default();
        if physical.settled > eligible {
            return Err(Error::Fault(
                "settlement passed an unevaluated source epoch".into(),
            ));
        }
        let records = store.maintenance(published)?;
        let (admission, waiting) = admission::Admission::open(&*store)?;
        let state = State {
            waiting,
            catalog: catalog_revision(&*store, published)?,
            status: Status {
                published,
                retention: store.retention()?,
                accepted: store.accepted()?,
                applied: store.applied()?,
                evaluated,
                eligible,
                settled: physical.settled,
                generation: physical.generation,
                layout: store.layout(),
                sealed_files: physical.sealed_files,
                retired_files: physical.retired_files,
                upkeep: physical.upkeep,
                backfilling: backfilling(records.values().filter(|r| r.error.is_none()).count()),
                ..Status::default()
            },
            last_source,
            oldest_reflects: records.values().map(|r| r.reflects).min(),
            oldest_building: (records.values())
                .filter(|r| r.error.is_none())
                .map(|r| r.reflects)
                .min(),
            // A crash mid-build resumes at the stored frontiers: the first
            // build pass finds the roots again from the records, and the
            // recomputation work left from the rows that keep it.
            builds: records.values().any(|r| r.error.is_none()) || !store.forced()?.is_empty(),
            driving: !settings.manual,
            ..State::default()
        };
        // Loaded before any thread starts, so that no pass evaluates a
        // template a committed epoch paused.
        let pauses = Arc::new(pause::Pauses::new(store.pauses(published)?));
        let shared = Arc::new(Shared {
            store,
            executors,
            settings,
            admission,
            state: Mutex::new(state),
            changed: Condvar::new(),
            memory: Mutex::default(),
            upkeep: upkeep::Turns::default(),
            leases: Arc::default(),
            pauses,
        });
        // A store opened with less history kept than it holds is pruned at
        // once, not at the next epoch.
        shared.retain();
        let mut engine = Self {
            shared,
            threads: Mutex::new(Vec::new()),
        };
        if !engine.shared.settings.manual {
            let threads = engine.threads.get_mut().expect("new engine");
            /// A thread's entry point.
            type Run = fn(&Shared);
            let mut runs: Vec<(&str, Run)> = vec![
                ("escapement-epochs", driver::run),
                ("escapement-evaluator", evaluator::run),
            ];
            if engine.shared.store.upkeep().is_some() {
                runs.push(("escapement-upkeep", upkeep::run));
            }
            for (name, run) in runs {
                // Counted before it starts, so a close that follows at once
                // waits for it.
                engine.shared.state().workers += 1;
                let running = Running(engine.shared.clone());
                let thread = std::thread::Builder::new()
                    .name(name.into())
                    .spawn(move || run(&running.0))
                    .map_err(|e| Error::Fault(format!("could not start {name}: {e}")))?;
                threads.push(thread);
            }
        }
        Ok(engine)
    }

    /// Admits a write: the range deletes first, then the rows in order.
    pub fn write(
        &self,
        id: RequestId,
        deletes: Vec<(String, crate::geometry::Interval)>,
        rows: Vec<Row>,
    ) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Write { deletes, rows }, Vec::new(), None)
    }

    /// Admits a bounded batch as one request. Its identity is kept until acknowledged.
    pub fn write_group(&self, id: RequestId, rows: Vec<Row>) -> Result<Receipt> {
        if rows.is_empty() || rows.len() > MAX_GROUP_ROWS {
            return Err(Error::Refused(format!(
                "a grouped write needs 1 to {MAX_GROUP_ROWS} rows"
            )));
        }
        let entry = crate::series::Entry::grouped_write(id, Vec::new(), rows)
            .map_err(|error| Error::Refused(error.to_string()))?;
        self.shared.submit_entry(entry, Vec::new(), None)
    }

    /// Releases extended retry protection after the caller durably finalizes a group.
    pub fn acknowledge_group(&self, id: RequestId, receipt: Receipt) -> Result<()> {
        Ok(self.shared.store.acknowledge_group(&id, receipt.sequence)?)
    }

    /// Admits an activation of `plan`, with the bytes of the modules it
    /// names that the store does not hold.
    pub fn activate(&self, id: RequestId, plan: Plan, modules: Vec<Module>) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Activate(plan), modules, None)
    }

    /// Publishes an opaque application catalog payload at an epoch boundary,
    /// optionally beside a new plan. The catalog is content-addressed by its
    /// SHA-256 digest and stored durably in the engine's store.
    pub fn publish_catalog(
        &self,
        id: RequestId,
        catalog: Vec<u8>,
        plan: Option<Plan>,
        modules: Vec<Module>,
    ) -> Result<Receipt> {
        if catalog.is_empty() {
            return Err(Error::Refused("a catalog must not be empty".into()));
        }
        let digest = sha256_hex(&catalog);
        self.shared.submit(
            id,
            Request::Catalog {
                revision: digest.clone(),
                plan,
            },
            modules,
            Some(Catalog {
                digest,
                bytes: catalog,
            }),
        )
    }

    /// Names and digests of the plan's module versions absent from storage.
    pub fn missing_modules(&self, plan: &Plan) -> Result<Vec<(String, String)>> {
        let mut missing = Vec::new();
        for (module, digest) in admission::named(plan) {
            if self.shared.store.module(module, digest)?.is_none() {
                missing.push((module.to_owned(), digest.to_owned()));
            }
        }
        Ok(missing)
    }

    /// Admits a retirement of source streams, each named with the stream
    /// ID it had when the caller looked ([`query::Description::id`]).
    ///
    /// Once applied, the streams leave the catalog: current reads find no
    /// stream and no readings under those names, and a later put creates a
    /// new, empty stream with a new ID. Snapshots of earlier epochs still
    /// resolve the old IDs and their readings until retention moves past
    /// the retirement, after which maintenance reclaims their storage.
    /// Retirement reads and rewrites no readings itself.
    ///
    /// Requests admitted before it apply first, in their own epochs; the
    /// retirement takes an epoch of its own. Admission refuses it, and
    /// nothing changes, if a name is a derived stream (naming its instance),
    /// is bound by the plan in force after the requests admitted before it,
    /// or no longer has the ID given: already retired, never published, or
    /// a later stream that reused the name. A resent request returns its
    /// first receipt while its identity is kept; after that the ID check
    /// refuses it. Stores without stream lifetimes (PostgreSQL) refuse it.
    pub fn retire(
        &self,
        id: RequestId,
        streams: BTreeMap<String, crate::series::StreamId>,
    ) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Retire(streams), Vec::new(), None)
    }

    /// Admits a retry of failed instances, or of every one when empty.
    pub fn retry(&self, id: RequestId, instances: BTreeSet<InstanceId>) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Retry(instances), Vec::new(), None)
    }

    /// Admits a pause of `template`'s instances (`docs/freshness.md`,
    /// "Pausing"). Once an epoch applies it, no pass starts an evaluation
    /// of them, and the build passes take none of them as roots; the passes
    /// already evaluating one finish and publish, and then the template is
    /// [`PauseState::Paused`] ([`Engine::wait_paused`]).
    ///
    /// Writes go on being accepted. A paused instance's frontier moves back
    /// over the windows they dirty, as it does when a pass's budget is
    /// spent, and its readers are held behind it; nothing is evaluated,
    /// and no activity bound or stored output is touched. Recomputations
    /// of it, failures and retries keep their work for the passes after
    /// the resume.
    ///
    /// The pause is kept in the store, so a reopened engine restores it
    /// before its first pass. Redefinitions, rebinds and new instances
    /// keep it; an activation that removes the template ends it, and a
    /// template added again under the name starts unpaused. Pausing a
    /// paused template changes nothing. Refused, with nothing admitted,
    /// for a template not in the plan in force after the requests admitted
    /// before it, and on a store that keeps no pauses (PostgreSQL).
    pub fn pause(&self, id: RequestId, template: &str) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Pause(template.to_owned()), Vec::new(), None)
    }

    /// Admits the end of `template`'s pause. The passes after the epoch that
    /// applies it evaluate the template again: build passes bring its
    /// frontier, and its readers', through the writes made while it was
    /// paused. Returns once admitted, without waiting for that work.
    /// Resuming a template that is not paused changes nothing; refused as
    /// [`Engine::pause`] is.
    pub fn resume(&self, id: RequestId, template: &str) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Resume(template.to_owned()), Vec::new(), None)
    }

    /// Each paused template, with the epoch that paused it and whether the
    /// passes that were evaluating it when it was paused have published
    /// ([`PauseState`]). Only pauses applied by a committed epoch appear: a
    /// pause admitted and not yet applied does not.
    pub fn pauses(&self) -> BTreeMap<String, PauseStatus> {
        self.shared.pauses.status()
    }

    /// Waits, up to `timeout`, until `template`'s pause has taken full
    /// effect: no pass is evaluating it or holding unpublished output of
    /// it. Returns its status then. A timeout returns [`Error::Timeout`]
    /// and changes nothing. [`Error::NotFound`] when the template is not
    /// paused, or was resumed while waiting: wait for the pause's epoch
    /// first ([`Engine::snapshot_applied`]).
    pub fn wait_paused(&self, template: &str, timeout: Duration) -> Result<PauseStatus> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Refused("timeout is too large".into()))?;
        match self.shared.pauses.wait(template, deadline) {
            Some(s) if s.state == PauseState::Paused => Ok(s),
            Some(_) => Err(Error::Timeout),
            None => Err(Error::NotFound(format!("{template:?} is not paused"))),
        }
    }

    /// Admits a recomputation: `instances` evaluated again over the anchor
    /// ranges `ranges`, or over all of history for `None`, whether or not
    /// anything they read changed (`docs/freshness.md`, "Recomputation").
    ///
    /// Each range is half-open, `[start, end)`, with open ends as
    /// [`geometry::UNBOUNDED_START`] and [`geometry::UNBOUNDED_END`]. They
    /// are merged where they overlap or touch, and gaps are kept. Every
    /// window anchored in them and in an instance's active interval is
    /// evaluated with the installed definition, its full input context and
    /// its previous state, and the results are published like any other:
    /// only values that differ change, and only those propagate.
    ///
    /// Refused, with nothing admitted, for no ranges, a range whose start is
    /// not before its end, an instance not in the plan in force after the
    /// requests admitted before it, a store that keeps no recomputations
    /// (PostgreSQL), and a request for a single instance that has failed:
    /// retry that instead. Among several instances a failed one is skipped
    /// when the request is applied, and its failure stays. Resending the
    /// same request returns its first receipt; the same ID with other
    /// contents is refused. [`Engine::recomputation`] follows it.
    pub fn recompute(
        &self,
        id: RequestId,
        instances: BTreeSet<InstanceId>,
        ranges: Option<Vec<geometry::Interval>>,
    ) -> Result<Receipt> {
        if let Some(ranges) = &ranges {
            recompute::check_ranges(ranges).map_err(Error::Refused)?;
        }
        let store = &*self.shared.store;
        let resent = store.identities(std::slice::from_ref(&id))?[0].is_some();
        if let (false, [only]) = (resent, Vec::from_iter(&instances).as_slice()) {
            let published = self.shared.state().status.published;
            if let Some(series::RecordError::Failed { kind, message, .. }) = store
                .maintenance(published)?
                .get(*only)
                .and_then(|r| r.error.as_ref())
            {
                return Err(Error::Refused(format!(
                    "{only} has failed ({kind}: {message}): retry it, which resumes its \
                     work, rather than recompute it"
                )));
            }
        }
        let request = Request::Recompute {
            request: id.clone(),
            instances,
            ranges,
        };
        self.shared.submit(id, request, Vec::new(), None)
    }

    /// How far the recompute request sent as `id` has got, as of the
    /// latest published epoch, with window counts: by its identity while
    /// the log keeps it, then by the rows it left, which are kept while
    /// work remains and until retention passes a finished request.
    /// [`Error::NotFound`] when neither names it, or `id` is not a
    /// recomputation.
    pub fn recomputation(&self, id: &RequestId) -> Result<Recomputation> {
        recompute::status(
            &self.snapshot(),
            &*self.shared.store,
            self.sequence_of(id)?,
            true,
        )
    }

    /// [`Engine::recomputation`] by the request's receipt.
    pub fn recomputation_of(&self, receipt: Receipt) -> Result<Recomputation> {
        recompute::status(
            &self.snapshot(),
            &*self.shared.store,
            receipt.sequence,
            true,
        )
    }

    /// Waits, up to `timeout`, until the recompute request sent as `id`
    /// has finished: [`RecomputationState::Complete`], or
    /// [`RecomputationState::Failed`] once nothing but failed work is
    /// left. Returns its status then. Waiting changes nothing: a timeout
    /// returns [`Error::Timeout`] and the work goes on, and a later call
    /// waits again. Only the requested windows are waited for; downstream
    /// repairs they start, and unrelated builds, may still be going on.
    pub fn wait_recomputation(&self, id: &RequestId, timeout: Duration) -> Result<Recomputation> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Refused("timeout is too large".into()))?;
        let sequence = self.sequence_of(id)?;
        let store = &*self.shared.store;
        loop {
            let seen = self.shared.state().status.published;
            let now = recompute::status(&self.snapshot(), store, sequence, false)?;
            if matches!(
                now.state,
                RecomputationState::Complete | RecomputationState::Failed
            ) {
                return recompute::status(&self.snapshot(), store, sequence, true);
            }
            let (state, _) = self.shared.wait_until(Some(deadline), |s| {
                s.status.published > seen || s.closed || s.closing == Some(false)
            });
            if state.closed || state.closing == Some(false) {
                return Err(Error::Closed);
            }
            if state.status.published <= seen {
                return Err(Error::Timeout);
            }
        }
    }

    /// The sequence of the recompute request sent as `id`: from the log
    /// while it keeps the identity, else from the rows the request left.
    fn sequence_of(&self, id: &RequestId) -> Result<Sequence> {
        let store = &*self.shared.store;
        if let Some((sequence, _)) = store.identities(std::slice::from_ref(id))?[0] {
            return Ok(sequence);
        }
        store.recomputation_named(id)?.ok_or_else(|| {
            Error::NotFound(format!(
                "no recompute request {:?} from {:?} is known: never sent, or finished and \
                 pruned",
                id.id, id.source
            ))
        })
    }

    /// The latest published epoch, pinned against pruning until dropped.
    pub fn snapshot(&self) -> Snapshot {
        // Holding state while pinning prevents prune from advancing past this epoch.
        let state = self.shared.state();
        let (published, applied) = (state.status.published, state.status.applied);
        let lease = Leases::pin(&self.shared.leases, published);
        self.snapshot_of(published, applied, lease)
    }

    /// Epoch `epoch`, pinned against pruning until dropped; refused if it is
    /// not published or is before the retention point.
    pub fn snapshot_at(&self, epoch: Epoch) -> Result<Snapshot> {
        let lease = {
            let state = self.shared.state();
            crate::series::check_read(epoch, state.status.published, state.status.retention)?;
            Leases::pin(&self.shared.leases, epoch)
        };
        let applied = self.shared.store.applied_at(epoch)?;
        Ok(self.snapshot_of(epoch, applied, lease))
    }

    /// The first epoch whose derived values reflect `receipt`'s request,
    /// waiting up to `timeout` for it, pinned against pruning until
    /// dropped: the evaluator's epoch that moved the cursor `G` to the epoch
    /// that applied the request, or past it. Every instance with no record
    /// reflects the request there. [`Engine::snapshot_applied`] gives the
    /// applying epoch instead, without waiting for the evaluator.
    pub fn snapshot_after(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Refused("timeout is too large".into()))?;
        let applying = self.applying(receipt, deadline)?;
        let (state, _) = self.shared.wait_until(Some(deadline), |s| {
            s.status.evaluated >= applying || s.closed || s.closing == Some(false)
        });
        if state.status.evaluated < applying {
            if state.closed || state.closing == Some(false) {
                return Err(Error::Closed);
            }
            return Err(Error::Timeout);
        }
        // Hold the applying epoch across the lookup, so pruning cannot
        // overtake the epoch we are about to pin, which is no earlier. Not
        // the current retention point: the evaluator moves the cursor before
        // it prunes, so that prune can run during the lookup. Held back to
        // the old point, it would leave the history until another epoch
        // publishes.
        let floor = state.status.retention.max(applying);
        let hold = Leases::pin(&self.shared.leases, floor);
        let published = state.status.published;
        drop(state);
        // The cursor only moves forward, so the epochs from the applying one
        // on reach it at the pass that committed it.
        let mut after = applying - 1;
        let epoch = 'found: loop {
            let records = self.shared.store.epochs(after, 64)?;
            for r in &records {
                if r.evaluated >= applying {
                    break 'found r.epoch;
                }
            }
            match records.last() {
                Some(r) if r.epoch < published => after = r.epoch,
                _ => break published,
            }
        };
        let snapshot = self.snapshot_at(epoch)?;
        drop(hold);
        Ok(snapshot)
    }

    /// A snapshot once the builds `receipt`'s request started are over,
    /// waiting up to `timeout`, pinned against pruning until dropped: the
    /// latest published epoch then.
    ///
    /// [`Engine::snapshot_after`] waits for the cursor `G`, which every
    /// instance with no record reflects. An instance the request gave a
    /// record is not there yet: one an activation added or redefined, one
    /// a retry lifted, one whose work did not fit a pass's budget, and the
    /// readers held behind them. This waits, after `G` reaches the
    /// request, until every such instance is built through, failed,
    /// paused, or held behind a failed or paused instance, so that
    /// `describe` at the snapshot gives a `behind` only for failures,
    /// pauses and what they hold. A pause ends the wait like a failure: no
    /// build pass plans a paused template's work.
    ///
    /// It cannot tell one request's builds from another's: it waits for
    /// every build in progress when `G` reached the request, those of
    /// earlier requests included, but for none that a later request
    /// starts. A record keeps the cursor of the pass that gave it as its
    /// `reflects`, so the builds waited for are those of records that
    /// reflect an epoch before the request's, and the wait ends once the
    /// evaluator's oldest such record is gone, or no build pass can find
    /// anything to do (every record left has failed or is paused, or is
    /// held behind one that has or is). Refused with [`Error::Closed`] once a close begins,
    /// since a drain does not wait for builds.
    pub fn snapshot_built(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Refused("timeout is too large".into()))?;
        let applying = self.applying(receipt, deadline)?;
        let built = |s: &State| {
            s.status.evaluated >= applying
                && (!s.builds || s.oldest_building.is_none_or(|r| r >= applying))
        };
        let (state, done) = self.shared.wait_until(Some(deadline), |s| {
            built(s) || s.closed || s.closing.is_some()
        });
        if !(done && built(&state)) {
            if state.closed || state.closing.is_some() {
                return Err(Error::Closed);
            }
            return Err(Error::Timeout);
        }
        // Pinned under the state's lock, so that no prune passes the epoch
        // before the lease holds it.
        let (published, applied) = (state.status.published, state.status.applied);
        let lease = Leases::pin(&self.shared.leases, published);
        drop(state);
        Ok(self.snapshot_of(published, applied, lease))
    }

    /// The first epoch that applies `receipt`'s request, waiting up to
    /// `timeout` for it, pinned against pruning until dropped. Its source
    /// streams hold the request; its derived streams may not reflect it yet.
    pub fn snapshot_applied(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Refused("timeout is too large".into()))?;
        let state = self.shared.state();
        // Hold the earliest epoch that can have applied the request, so
        // pruning cannot overtake the epoch we are about to pin. A request
        // still waiting takes an epoch after the published one. Holding the
        // current retention point through that wait would stop the prunes of
        // the epochs that end it.
        let floor = if state.status.applied < receipt.sequence {
            state.status.published + 1
        } else {
            state.status.retention
        };
        let hold = Leases::pin(&self.shared.leases, floor);
        drop(state);
        let epoch = self.applying(receipt, deadline)?;
        let snapshot = self.snapshot_at(epoch)?;
        drop(hold);
        Ok(snapshot)
    }

    /// The epoch that applied `receipt`'s request, once one has, waiting
    /// until `deadline`.
    fn applying(&self, receipt: Receipt, deadline: Instant) -> Result<Epoch> {
        let seq = receipt.sequence;
        if seq == 0 || seq > self.shared.state().status.accepted {
            return Err(Error::NotFound(format!(
                "request {seq} has not been accepted"
            )));
        }
        let (state, _) = self.shared.wait_until(Some(deadline), |s| {
            s.status.applied >= seq || s.closed || s.closing == Some(false)
        });
        if state.status.applied < seq {
            if state.closed || state.closing == Some(false) {
                return Err(Error::Closed);
            }
            return Err(Error::Timeout);
        }
        // No lease: the lookup reads the epoch records, which a prune never
        // removes. One held here would hold retention while the live pass
        // over the request commits, and that pass's prune would then leave
        // retention behind until the next epoch publishes. A caller that
        // pins the epoch found holds its own lease across the lookup.
        drop(state);
        let epoch = self.shared.store.epochs_of(&[seq])?[0]
            .ok_or_else(|| Error::Fault(format!("request {seq} has no epoch")))?;
        Ok(epoch)
    }

    fn snapshot_of(&self, epoch: Epoch, applied: Sequence, lease: Arc<Lease>) -> Snapshot {
        Snapshot {
            epoch,
            applied,
            store: self.shared.store.clone(),
            batch_rows: self.shared.settings.batch_rows,
            leases: Arc::clone(&self.shared.leases),
            lease,
        }
    }

    /// What recomputing `instances` over `ranges` (all of history for
    /// `None`) would do, on the latest published epoch, counted without
    /// evaluating or writing anything (`docs/freshness.md`,
    /// "Recomputation"). Ranges admission would refuse, and instances not
    /// in the plan, are refused.
    pub fn preview_recompute(
        &self,
        instances: &BTreeSet<InstanceId>,
        ranges: Option<&[geometry::Interval]>,
    ) -> Result<repair::RecomputePreview> {
        if let Some(ranges) = ranges {
            recompute::check_ranges(ranges).map_err(Error::Refused)?;
        }
        if instances.is_empty() {
            return Err(Error::Refused("a recomputation names no instance".into()));
        }
        repair::preview_recompute(
            &*self.shared.store,
            &self.shared.settings.repair.limits,
            instances,
            ranges,
        )
        .map_err(|e| match e {
            repair::Error::Invalid(why) => Error::Refused(why),
            e => e.into(),
        })
    }

    /// What activating `plan` now would do to each instance, counted
    /// without evaluating anything (decision 11). A plan admission would
    /// refuse is refused.
    pub fn preview(&self, plan: &Plan) -> Result<Preview> {
        let store = &*self.shared.store;
        crate::series::check_bounds(store, plan).map_err(|e| Error::Refused(e.to_string()))?;
        let known = store.streams()?;
        crate::series::plan_streams(
            plan,
            |name| known.get(name).map(|(_, kind)| kind),
            crate::series::StreamId(0),
        )
        .map_err(|e| Error::Refused(e.to_string()))?;
        Ok(crate::repair::preview(
            store,
            &self.shared.settings.repair.limits,
            plan,
        )?)
    }

    /// What the engine is doing.
    pub fn status(&self) -> Status {
        let state = self.shared.state();
        let mut status = state.status.clone();
        status.evaluating = state.active_build.as_ref().map(ActiveBuild::snapshot);
        status.oldest_evaluator_pin = state.log_pins.keys().next().copied();
        status.evaluator_pins = state.log_pins.values().sum();
        if let Some(writer) = self.shared.store.upkeep() {
            status.change_log = writer.backlog().0;
        }
        status
    }

    /// The records of the epochs after `after`, at most `limit`.
    pub fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        Ok(self.shared.store.epochs(after, limit)?)
    }

    /// The epoch that applied each receipt's request, if one has.
    pub fn epochs_of(&self, receipts: &[Receipt]) -> Result<Vec<Option<Epoch>>> {
        let sequences: Vec<Sequence> = receipts.iter().map(|r| r.sequence).collect();
        Ok(self.shared.store.epochs_of(&sequences)?)
    }

    /// Deletes the versions that ended at or before `before`, or at or
    /// before an earlier epoch the engine still needs: the epoch a
    /// maintenance record reflects, or an epoch a reader has leased. Returns the retention point once committed. With
    /// `history_epochs` set the driver does this after every epoch.
    pub fn prune(&self, before: Epoch) -> Result<Epoch> {
        self.shared.prune(before)
    }

    /// Copies the store into a new DuckDB directory at `path` and returns the
    /// epoch the copy holds: one published epoch, whole, with the requests
    /// pending then still pending. Opening an engine on the copy resumes
    /// at that epoch. The driver keeps publishing while the copy is made,
    /// and epochs published meanwhile are not in it.
    ///
    /// Refuses a `path` that already exists. A PostgreSQL store refuses
    /// every backup: use `pg_dump` on its schema instead.
    pub fn backup(&self, path: &std::path::Path) -> Result<Epoch> {
        Ok(self.shared.store.backup(path)?)
    }

    /// Publishes one source epoch from the pending requests, then runs
    /// live passes until the cursor reaches the last source epoch, and
    /// build passes until nothing builds, on the caller's thread: the last
    /// epoch either published, or `None` when nothing was pending and no
    /// pass was due. For an engine opened with `manual`. A pass's fault is
    /// returned once the source epoch has published.
    pub fn step(&self) -> Result<Option<Epoch>> {
        self.manual()?;
        let epoch = driver::step(&self.shared)?;
        Ok(self.catch_up()?.or(epoch))
    }

    /// Runs and commits one pass on the caller's thread, a live pass when
    /// a source epoch follows the cursor and a build pass otherwise: the
    /// epoch it published, or `None` when there was nothing to do. For an
    /// engine opened with `manual`.
    pub fn evaluate(&self) -> Result<Option<Epoch>> {
        self.manual()?;
        evaluator::pass(&self.shared)
    }

    /// Runs live passes until the cursor reaches the last source epoch,
    /// and build passes until no record builds: the last epoch a pass
    /// committed, if one did.
    fn catch_up(&self) -> Result<Option<Epoch>> {
        let mut last = None;
        while evaluator::waiting(&self.shared.state()) {
            match evaluator::pass(&self.shared)? {
                Some(epoch) => last = Some(epoch),
                None => break,
            }
        }
        Ok(last)
    }

    fn manual(&self) -> Result<()> {
        if !self.shared.settings.manual {
            return Err(Error::Refused(
                "the engine's threads build epochs: it was not opened manual".into(),
            ));
        }
        // A closing engine's epochs are its close's to build.
        if self.shared.state().closing.is_some() {
            return Err(Error::Closed);
        }
        Ok(())
    }

    /// Stops the engine and lets go of it: with `drain`, once every
    /// pending request is applied and the derived values reflect it, and
    /// otherwise after the epoch being published, giving up the
    /// evaluator's pass in progress, which the next open computes again.
    /// Requests not applied stay pending. Waits as long as stopping takes,
    /// so the store is free once it returns, unless a snapshot still holds
    /// it.
    pub fn close(self, drain: bool) -> Result<()> {
        self.shutdown(drain, None).map(drop)
    }

    /// Stops the engine through a shared handle, as [`Self::close`] does,
    /// waiting at most `timeout`. Snapshots keep their own store handles
    /// and stay readable.
    ///
    /// Admission closes first, under the lock an admission transaction
    /// holds: a request committed before it is in the log the drain
    /// applies, and every request after it is refused with
    /// [`Error::Closed`]. Callers need no ordering of their own.
    ///
    /// Returns whether the engine stopped within `timeout`; `None` waits
    /// as long as it takes. A close that runs out of time leaves the
    /// threads stopping, which a later close waits on again. A later close
    /// without `drain` turns a drain into a stop after the epoch being
    /// published. Once closed, a close returns `Ok(true)` at once. A drain that
    /// stopped at a fault returns it as [`Error::Fault`].
    pub fn shutdown(&self, drain: bool, timeout: Option<Duration>) -> Result<bool> {
        let deadline = timeout
            .map(|timeout| {
                Instant::now()
                    .checked_add(timeout)
                    .ok_or_else(|| Error::Refused("timeout is too large".into()))
            })
            .transpose()?;
        if self.shared.state().closed {
            return Ok(true);
        }
        self.shared.stop_admitting(drain);
        self.shared.changed.notify_all();
        // A manual engine has no driver: its drain runs here, an epoch at
        // a time, so that the deadline, and a close that gives up the
        // drain, are checked between epochs.
        if self.shared.settings.manual {
            while self.shared.state().closing == Some(true) {
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    return Ok(false);
                }
                // A fault ends the drain; `step` recorded it for the
                // return below.
                match driver::step(&self.shared) {
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => break,
                }
            }
            // Then the passes that bring the derived values up to every
            // applied request; a fault ends them too.
            if self.shared.state().closing == Some(true) {
                let _ = self.catch_up();
            }
        }
        let (mut state, stopped) = self.shared.wait_until(deadline, |s| s.workers == 0);
        if !stopped {
            return Ok(false);
        }
        state.closed = true;
        let fault = state
            .status
            .fault
            .clone()
            .or(state.status.evaluator_fault.clone())
            .or(state.status.upkeep_fault.clone());
        let drained = state.closing == Some(true);
        drop(state);
        self.shared.changed.notify_all();
        // Every thread has returned, so these joins do not wait.
        for thread in self
            .threads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
        {
            let _ = thread.join();
        }
        match fault {
            Some(fault) if drain && drained => Err(Error::Fault(fault)),
            _ => Ok(true),
        }
    }
}

impl Drop for Engine {
    /// An engine never closed stops as `shutdown(false, None)` does, and
    /// waits, so that its store is free when the drop returns. After a
    /// shutdown that ran out of time, its threads finish in the background:
    /// the caller has already chosen not to wait for them.
    fn drop(&mut self) {
        if self.shared.state().closing.is_none() {
            let _ = self.shutdown(false, None);
        }
    }
}

/// The caller's clock, in nanoseconds since 1970.
pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}
