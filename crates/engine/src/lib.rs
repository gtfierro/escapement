//! The Escapement engine: the service that takes requests from writers,
//! publishes them in epochs, keeps asynchronous instances refreshed, and
//! answers reads.
//!
//! - **Admission** ([`Engine::write`], [`Engine::activate`],
//!   [`Engine::retry`]) checks a request against everything that could make
//!   it fail later and appends it to the log. A [`Receipt`] means it is
//!   durable and will be applied. Concurrent callers share admission
//!   transactions.
//! - **The epoch driver**, one thread, takes pending requests in order,
//!   has `repair` build the epoch, and publishes it with the requests it
//!   applies and its record, in one transaction.
//! - **The refresher**, one thread with its own executor, refreshes the
//!   asynchronous instance furthest behind and asks an epoch to apply it.
//! - **Snapshots** are epoch numbers. A reader takes one and reads as of
//!   it, so readers never wait for an epoch.
//! - **Retention**, with `history_epochs` set, follows publication: each
//!   time the driver publishes an epoch it prunes the history older than
//!   the last `history_epochs` epochs, short of any epoch a snapshot, a
//!   refresh or a stale instance still needs.
//! - **Closing** first closes admission, so a request is either admitted
//!   before the close (and drained by it, if it drains) or refused with
//!   [`Error::Closed`]. It then waits, up to an optional timeout, for the
//!   threads to stop; a close that runs out of time leaves them stopping,
//!   and a later close waits on them again.
//!
//! The design is `docs/plans/data-processing-model.md` in the Acquirium
//! repository, sections "The log and epochs", "Threads" and "Queries", and
//! the build plan is `docs/plans/escapement-engine-build-plan.md`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod admission;
mod driver;
mod error;
mod leases;
mod query;
mod refresher;

pub use arrow_schema as schema;
pub use error::{Error, Result};
pub use escapement_exec::Settings as PythonSettings;
pub use escapement_plan::{InstanceId, Plan};
pub use escapement_repair::{InstancePreview, Preview};
pub use escapement_series::Error as StoreError;
pub use escapement_series::{
    Epoch, EpochRecord, Interval, Module, RecordError, RequestId, Row, Sequence, Value,
    plan_from_text, plan_json,
};
pub use escapement_store::Options as StoreOptions;
pub use query::{
    Batches, Behind, Description, Extent, PlanRows, Range, Read, Reason, Values, changes_schema,
    readings_schema, versions_schema,
};

use escapement_exec::{Executor, Held, Pool, Source, Sourced};
use escapement_series::{Request, Store};
use leases::{Lease, Leases};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Maximum mutations in one atomic grouped write, subject to inbox byte limits.
pub const MAX_GROUP_ROWS: usize = 100_000;

/// How the engine runs.
#[derive(Clone, Debug)]
pub struct Settings {
    /// How `repair` builds epochs and refreshes.
    pub repair: escapement_repair::Settings,
    /// The most requests one epoch applies.
    pub epoch_requests: usize,
    /// The most requests pending at once. A full inbox refuses new ones.
    pub max_pending: u64,
    /// The most bytes of one request's encoding.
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
    /// A refresh of an instance starts no sooner than this after the last
    /// one of it was applied.
    pub refresh_interval: Duration,
    /// After a fault, the driver tries the epoch again after a pause that
    /// doubles up to this.
    pub fault_backoff: Duration,
    /// The most rows in one batch a read returns.
    pub batch_rows: usize,
    /// Keep the last this many published epochs readable, and prune the
    /// history before them as each epoch publishes. Never prunes an epoch a
    /// pinned snapshot, an open read, a refresh or a stale instance still
    /// needs; retention catches up at the next epoch once they let go.
    /// `None` keeps every epoch until [`Engine::prune`] is called. At
    /// least 1.
    pub history_epochs: Option<u64>,
    /// No threads: the caller drives epochs and refreshes with
    /// [`Engine::step`] and [`Engine::refresh_once`].
    pub manual: bool,
}

impl Default for Settings {
    /// The current engine's defaults, where it has one.
    fn default() -> Self {
        Self {
            repair: escapement_repair::Settings::default(),
            epoch_requests: 128,
            max_pending: 10_000,
            max_request_bytes: 4 << 20,
            max_request_rows: 10_000,
            admission_requests: 128,
            admission_bytes: 16 << 20,
            identities: 100_000,
            refresh_interval: Duration::from_secs(1),
            fault_backoff: Duration::from_secs(30),
            batch_rows: 65_536,
            history_epochs: None,
            manual: false,
        }
    }
}

/// What runs functions: one executor for epochs and one for the
/// refresher, so that refreshes never take workers from epochs.
#[derive(Clone)]
pub struct Executors {
    /// Runs epochs.
    pub epochs: Arc<dyn Executor>,
    /// Runs refreshes.
    pub refresh: Arc<dyn Executor>,
    /// Whether the executors load the modules plans name from the store,
    /// so that an activation must bring the bytes the store lacks.
    pub loads_modules: bool,
}

impl Executors {
    /// One executor for both, which loads no modules: the reference
    /// executor, for tests.
    pub fn shared(executor: Arc<dyn Executor>) -> Self {
        Self {
            epochs: executor.clone(),
            refresh: executor,
            loads_modules: false,
        }
    }

    /// Two Python pools, one for epochs and one for the refresher, that
    /// load each module version from the bytes `store` keeps, never from
    /// its file.
    pub fn python(
        store: Arc<dyn Store>,
        mut epochs: escapement_exec::Settings,
        mut refresh: escapement_exec::Settings,
    ) -> Result<Self> {
        let source = Sourced(Arc::new(StoreSource(store)));
        epochs.source = Some(source.clone());
        refresh.source = Some(source);
        Ok(Self {
            epochs: Arc::new(Pool::new(epochs)?),
            refresh: Arc::new(Pool::new(refresh)?),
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
    /// The admission transactions committed since the engine opened.
    /// Concurrent callers share them.
    pub admissions: u64,
    /// Why the driver is paused, if it is: the last epoch's fault.
    pub fault: Option<String>,
    /// The instance being refreshed, and the epoch it reads.
    pub refreshing: Option<(InstanceId, Epoch)>,
    /// The refresher's last fault, if its last refresh had one.
    pub refresh_fault: Option<String>,
    /// Why the last prune `history_epochs` asked for failed, if it did. The
    /// retention point stays where it was, and the next epoch tries again.
    pub prune_fault: Option<String>,
}

impl Status {
    /// Requests accepted and not yet applied.
    pub fn pending(&self) -> u64 {
        self.accepted - self.applied
    }
}

/// A published epoch to read as of.
#[derive(Clone)]
pub struct Snapshot {
    epoch: Epoch,
    applied: Sequence,
    store: Arc<dyn Store>,
    batch_rows: usize,
    leases: Arc<Mutex<Leases>>,
    lease: Option<Arc<Lease>>,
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

    /// The plan active at the snapshot's epoch.
    pub fn plan(&self) -> Result<Plan> {
        Ok(self.store.plan(self.epoch)?)
    }

    /// The application's opaque catalog revision active at this epoch.
    pub fn catalog_revision(&self) -> Result<Option<String>> {
        catalog_revision(&*self.store, self.epoch)
    }

    /// Holds the epoch against pruning until this handle and its clones go away.
    pub fn pin(mut self) -> Result<Self> {
        if self.lease.is_none() {
            self.lease = Some(Leases::acquire(
                &self.leases,
                &*self.store,
                Some(self.epoch),
            )?);
        }
        Ok(self)
    }
}

/// What every thread shares.
pub(crate) struct Shared {
    pub store: Arc<dyn Store>,
    pub executors: Executors,
    pub settings: Settings,
    pub admission: admission::Admission,
    pub state: Mutex<State>,
    /// Notified when an epoch publishes, a request is appended, a refresh
    /// starts or ends, or the engine closes.
    pub changed: Condvar,
    /// Held while an epoch is built.
    pub stepping: Mutex<()>,
    leases: Arc<Mutex<Leases>>,
}

/// What the threads report and wait on.
#[derive(Debug, Default)]
pub(crate) struct State {
    pub status: Status,
    /// `Some(drain)` once the engine closes. A later close without drain
    /// turns a drain into a stop; nothing turns a stop back into a drain.
    pub closing: Option<bool>,
    /// The driver and refresher threads still running. Each takes one off
    /// as it returns, whatever made it return.
    pub workers: usize,
    /// The engine is closing, no thread is running, and a manual engine's
    /// drain has finished: nothing will apply another request.
    pub closed: bool,
    /// Catalog revision from the last successful publication.
    pub catalog: Option<String>,
    /// When each instance's last refresh was applied.
    pub refreshed: BTreeMap<InstanceId, Instant>,
    /// Instances a refresh found nothing to do for, and the epoch it read.
    pub idle: BTreeMap<InstanceId, Epoch>,
}

impl Shared {
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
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
    /// before an earlier epoch the engine still needs: one a refresh reads
    /// or a staged refresh waits on, the epoch a record reflects, or an
    /// epoch a reader has leased. Returns the retention point once
    /// committed.
    pub(crate) fn prune(&self, before: Epoch) -> Result<Epoch> {
        let store = &*self.store;
        // Hold state and the lease registry through the commit so neither
        // a refresh nor a reader can pin earlier history once chosen for pruning.
        let mut state = self.state();
        let status = &mut state.status;
        let mut point = before.min(status.published);
        if let Some((_, pinned)) = &status.refreshing {
            point = point.min(*pinned);
        }
        for staging in store.staging()?.values() {
            point = point.min(staging.pinned);
        }
        for record in store.maintenance(status.published)?.values() {
            point = point.min(record.reflects);
        }
        let leases = Leases::lock(&self.leases);
        if let Some(oldest) = leases.oldest() {
            point = point.min(oldest);
        }
        let retention = status.retention.max(point);
        store.prune(retention)?;
        status.retention = retention;
        Ok(retention)
    }

    /// Prunes to keep the last `history_epochs` published epochs, if that is
    /// set. The driver calls it after each publication and [`Engine::open`]
    /// once, so retention follows the epochs without a thread of its own. A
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
    /// Opens a DuckDB file or PostgreSQL database with two Python pools.
    pub fn open_python(
        target: &str,
        options: &StoreOptions,
        epochs: PythonSettings,
        refresh: PythonSettings,
        settings: Settings,
    ) -> Result<Self> {
        let store = Arc::from(escapement_store::open(target, options)?);
        let executors = Executors::python(Arc::clone(&store), epochs, refresh)?;
        Self::open(store, executors, settings)
    }

    /// Opens the engine on `store`, and starts the driver and the
    /// refresher unless `settings.manual`.
    pub fn open(store: Arc<dyn Store>, executors: Executors, settings: Settings) -> Result<Self> {
        if settings.epoch_requests == 0 || settings.admission_requests == 0 {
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
        let state = State {
            catalog: catalog_revision(&*store, published)?,
            status: Status {
                published,
                retention: store.retention()?,
                accepted: store.accepted()?,
                applied: store.applied()?,
                ..Status::default()
            },
            ..State::default()
        };
        let admission = admission::Admission::open(&*store)?;
        let shared = Arc::new(Shared {
            store,
            executors,
            settings,
            admission,
            state: Mutex::new(state),
            changed: Condvar::new(),
            stepping: Mutex::new(()),
            leases: Arc::default(),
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
            for (name, run) in [
                ("escapement-epochs", driver::run as fn(&Shared)),
                ("escapement-refresher", refresher::run as fn(&Shared)),
            ] {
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
        deletes: Vec<(String, escapement_geometry::Interval)>,
        rows: Vec<Row>,
    ) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Write { deletes, rows }, Vec::new())
    }

    /// Admits a write and publishes it with the catalog revision interpreting it.
    pub fn write_catalog(
        &self,
        id: RequestId,
        deletes: Vec<(String, Interval)>,
        rows: Vec<Row>,
        revision: String,
    ) -> Result<Receipt> {
        if revision.is_empty() {
            return Err(Error::Refused(
                "a catalog revision must not be empty".into(),
            ));
        }
        self.shared.submit(
            id,
            Request::WriteCatalog {
                deletes,
                rows,
                revision,
            },
            Vec::new(),
        )
    }

    /// Admits a bounded batch as one request. Its identity is kept until acknowledged.
    pub fn write_group(&self, id: RequestId, rows: Vec<Row>) -> Result<Receipt> {
        if rows.is_empty() || rows.len() > MAX_GROUP_ROWS {
            return Err(Error::Refused(format!(
                "a grouped write needs 1 to {MAX_GROUP_ROWS} rows"
            )));
        }
        let entry = escapement_series::Entry::grouped_write(id, Vec::new(), rows)
            .map_err(|error| Error::Refused(error.to_string()))?;
        self.shared.submit_entry(entry, Vec::new())
    }

    /// Releases extended retry protection after the caller durably finalizes a group.
    pub fn acknowledge_group(&self, id: RequestId, receipt: Receipt) -> Result<()> {
        Ok(self.shared.store.acknowledge_group(&id, receipt.sequence)?)
    }

    /// Admits an activation of `plan`, with the bytes of the modules it
    /// names that the store does not hold.
    pub fn activate(&self, id: RequestId, plan: Plan, modules: Vec<Module>) -> Result<Receipt> {
        self.shared.submit(id, Request::Activate(plan), modules)
    }

    /// Publishes a catalog revision at an epoch boundary, with an optional new plan.
    pub fn publish_catalog(
        &self,
        id: RequestId,
        revision: String,
        plan: Option<Plan>,
        modules: Vec<Module>,
    ) -> Result<Receipt> {
        if revision.is_empty() {
            return Err(Error::Refused(
                "a catalog revision must not be empty".into(),
            ));
        }
        self.shared
            .submit(id, Request::Catalog { revision, plan }, modules)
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

    /// Admits a retry of failed instances, or of every one when empty.
    pub fn retry(&self, id: RequestId, instances: BTreeSet<InstanceId>) -> Result<Receipt> {
        self.shared
            .submit(id, Request::Retry(instances), Vec::new())
    }

    /// The latest published epoch.
    pub fn snapshot(&self) -> Snapshot {
        // Read together: the driver sets both at once.
        let (published, applied) = {
            let status = &self.shared.state().status;
            (status.published, status.applied)
        };
        self.snapshot_of(published, applied)
    }

    /// A snapshot with a retention lease. Without an epoch, pins the latest one.
    pub fn pinned_snapshot(&self, epoch: Option<Epoch>) -> Result<Snapshot> {
        if let Some(epoch) = epoch {
            return self.snapshot_at(epoch)?.pin();
        }
        // Holding state until the lease is registered prevents prune from
        // advancing beyond the epoch chosen here.
        let state = self.shared.state();
        self.snapshot_of(state.status.published, state.status.applied)
            .pin()
    }

    /// Epoch `epoch`, refused if it is not published or is before the
    /// retention point.
    pub fn snapshot_at(&self, epoch: Epoch) -> Result<Snapshot> {
        let (published, retention) = {
            let status = &self.shared.state().status;
            (status.published, status.retention)
        };
        escapement_series::check_read(epoch, published, retention)?;
        let applied = self.shared.store.applied_at(epoch)?;
        Ok(self.snapshot_of(epoch, applied))
    }

    /// The first epoch that applies `receipt`'s request, waiting up to
    /// `timeout` for it.
    pub fn snapshot_after(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot> {
        let seq = receipt.sequence;
        if seq == 0 || seq > self.shared.state().status.accepted {
            return Err(Error::NotFound(format!(
                "request {seq} has not been accepted"
            )));
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::Refused("timeout is too large".into()))?;
        let (state, _) = self.shared.wait_until(Some(deadline), |s| {
            s.status.applied >= seq || s.closed || s.closing == Some(false)
        });
        if state.status.applied < seq {
            if state.closed || state.closing == Some(false) {
                return Err(Error::Closed);
            }
            return Err(Error::Timeout);
        }
        drop(state);
        let epoch = self.shared.store.epochs_of(&[receipt.sequence])?[0]
            .ok_or_else(|| Error::Fault(format!("request {} has no epoch", receipt.sequence)))?;
        let applied = self.shared.store.applied_at(epoch)?;
        Ok(self.snapshot_of(epoch, applied))
    }

    fn snapshot_of(&self, epoch: Epoch, applied: Sequence) -> Snapshot {
        Snapshot {
            epoch,
            applied,
            store: self.shared.store.clone(),
            batch_rows: self.shared.settings.batch_rows,
            leases: Arc::clone(&self.shared.leases),
            lease: None,
        }
    }

    /// What activating `plan` now would do to each instance, counted
    /// without evaluating anything (decision 11). A plan admission would
    /// refuse is refused.
    pub fn preview(&self, plan: &Plan) -> Result<Preview> {
        let store = &*self.shared.store;
        escapement_series::plan_streams(plan, &store.streams()?, escapement_series::StreamId(0))
            .map_err(|e| Error::Refused(e.to_string()))?;
        Ok(escapement_repair::preview(
            store,
            &self.shared.settings.repair.limits,
            plan,
        )?)
    }

    /// What the engine is doing.
    pub fn status(&self) -> Status {
        self.shared.state().status.clone()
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
    /// before an earlier epoch the engine still needs: one a refresh reads
    /// or a staged refresh waits on, the epoch a record reflects, or an
    /// epoch a reader has leased. Returns the retention point once committed.
    /// With `history_epochs` set the driver does this after every epoch.
    pub fn prune(&self, before: Epoch) -> Result<Epoch> {
        self.shared.prune(before)
    }

    /// Builds and publishes one epoch from the pending requests, on the
    /// caller's thread: the epoch published, or `None` with nothing
    /// pending. For an engine opened with `manual`.
    pub fn step(&self) -> Result<Option<Epoch>> {
        self.manual()?;
        driver::step(&self.shared)
    }

    /// Refreshes the asynchronous instance furthest behind, on the
    /// caller's thread, and submits what the refresh asks an epoch to do:
    /// its receipt, or `None` with nothing to refresh. For an engine opened
    /// with `manual`.
    pub fn refresh_once(&self) -> Result<Option<Receipt>> {
        self.manual()?;
        refresher::refresh_once(&self.shared)
    }

    fn manual(&self) -> Result<()> {
        if !self.shared.settings.manual {
            return Err(Error::Refused(
                "the engine's threads build epochs and refreshes: it was not opened manual".into(),
            ));
        }
        // A closing engine's epochs are its close's to build.
        if self.shared.state().closing.is_some() {
            return Err(Error::Closed);
        }
        Ok(())
    }

    /// Stops the engine and lets go of it: with `drain`, once every
    /// pending request is applied, and otherwise after the epoch being
    /// built. A refresh stops at its next run, and resumes from what it
    /// staged when the store is next opened. Requests not applied stay
    /// pending. Waits as long as stopping takes, so the store is free once
    /// it returns, unless a snapshot still holds it.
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
    /// built. Once closed, a close returns `Ok(true)` at once. A drain that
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
        }
        let (mut state, stopped) = self.shared.wait_until(deadline, |s| s.workers == 0);
        if !stopped {
            return Ok(false);
        }
        state.closed = true;
        let fault = state.status.fault.clone();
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
