use crate::{
    scheduler::{self, Delta, EpochProgress, EvaluationContext},
    store::{self, Store, Submission},
    *,
};
mod cached;
pub(crate) use cached::RefreshEvent;
use duckdb::arrow::record_batch::RecordBatch;
use serde::Serialize;
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    path::Path,
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub struct SealPolicy {
    /// Estimated bytes of unsealed versions, changed keys, and applied requests.
    pub max_bytes: usize,
    /// Maximum age of the oldest unsealed material publication.
    pub max_age: Duration,
}

impl Default for SealPolicy {
    fn default() -> Self {
        Self {
            max_bytes: 512 * 1024 * 1024,
            max_age: Duration::from_secs(6 * 60 * 60),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct SealStatus {
    pub sealed_through: u64,
    pub unsealed_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct Limits {
    /// Retain failed operators' outputs and block only their downstream DAG.
    /// False keeps the original all-or-nothing evaluation policy.
    pub isolate_failures: bool,
    pub workers: usize,
    pub epoch_requests: usize,
    pub max_pending_requests: usize,
    /// Retry identities kept for deduplication: at least this many of the most
    /// recent requests. An older request ID is accepted again as a new request.
    pub retry_window: usize,
    pub max_request_bytes: usize,
    /// Most requests, and bytes of request JSON, admitted in one transaction.
    /// A larger request is admitted alone.
    pub admission_requests: usize,
    pub admission_bytes: usize,
    pub max_mutations: usize,
    pub max_input_rows: usize,
    pub max_output_rows: usize,
    pub max_groups_per_operator: usize,
    /// Stage full activations of independent pointwise or fixed operators
    /// on file-backed DuckDB stores.
    pub stage_rebuilds: bool,
    /// Record wall-clock phases of one independent operator's epoch work.
    pub profile_operator: Option<String>,
    /// Automatic sealing while a Processor drives a file-backed DuckDB store.
    pub seal_policy: Option<SealPolicy>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            isolate_failures: true,
            workers: 4,
            epoch_requests: 128,
            max_pending_requests: 10_000,
            retry_window: 100_000,
            max_request_bytes: 4 * 1024 * 1024,
            admission_requests: 128,
            admission_bytes: 16 * 1024 * 1024,
            max_mutations: 10_000,
            max_input_rows: 1_000_000,
            max_output_rows: 1_000_000,
            max_groups_per_operator: 100_000,
            stage_rebuilds: false,
            profile_operator: None,
            seal_policy: Some(SealPolicy::default()),
        }
    }
}

/// Requests waiting for admission, and results not yet collected. One caller
/// at a time is the committer: it takes the store lock, then admits what
/// waits, in order, in as few transactions as it can.
#[derive(Default)]
struct Admissions {
    waiting: VecDeque<(u64, Submission)>,
    done: HashMap<u64, Result<Receipt>>,
    next_ticket: u64,
    committing: bool,
}

/// One writer process. Thread-safe ingestion/querying may run while step computes.
/// Snapshots own immutable partitions and remain valid after subsequent epochs.
pub struct Engine {
    store: Mutex<Store>,
    admissions: Mutex<Admissions>,
    admitted: Condvar,
    epoch: Mutex<()>,
    seal: Mutex<()>,
    refresh_schedule: Mutex<cached::Schedule>,
    execution_pool: rayon::ThreadPool,
    progress: EpochProgress,
    executor: Arc<dyn Executor>,
    limits: Limits,
    pub(crate) driver_active: AtomicBool,
    /// The last epoch attempt failed. A repair is often a plan activation
    /// accepted behind the failure, so the next attempt runs through it.
    failed: AtomicBool,
    retry_operators: AtomicBool,
}

impl Engine {
    pub fn open(
        path: impl AsRef<Path>,
        limits: Limits,
        executor: Arc<dyn Executor>,
    ) -> Result<Self> {
        if limits.workers == 0
            || limits.epoch_requests == 0
            || limits.max_pending_requests == 0
            || limits.admission_requests == 0
        {
            return Err(invalid(
                "workers, epoch size, inbox capacity and admission size must be positive",
            ));
        }
        // Every pending request must stay deduplicated until it is applied.
        if limits.retry_window < limits.max_pending_requests {
            return Err(invalid("retry window must cover the pending-request limit"));
        }
        if limits
            .seal_policy
            .is_some_and(|seal| seal.max_bytes == 0 || seal.max_age.is_zero())
        {
            return Err(invalid("automatic seal thresholds must be positive"));
        }
        let execution_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(limits.workers)
            .thread_name(|index| format!("escapement-execution-{index}"))
            .build()
            .map_err(|error| Error::Execution(error.to_string()))?;
        Ok(Self {
            store: Mutex::new(Store::open(path.as_ref())?),
            admissions: Mutex::default(),
            admitted: Condvar::new(),
            epoch: Mutex::new(()),
            seal: Mutex::new(()),
            refresh_schedule: Mutex::default(),
            execution_pool,
            progress: EpochProgress::default(),
            executor,
            limits,
            driver_active: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            retry_operators: AtomicBool::new(false),
        })
    }

    fn store(&self) -> Result<MutexGuard<'_, Store>> {
        self.store.lock().map_err(|_| Error::Poisoned)
    }

    pub(crate) fn auto_seal_policy(&self) -> Result<Option<SealPolicy>> {
        let supported = self.store()?.supports_sealing();
        Ok(self.limits.seal_policy.filter(|_| supported))
    }

    pub(crate) fn seal_due(&self, policy: SealPolicy) -> Result<bool> {
        Ok(self.store()?.seal_due(policy))
    }

    /// Retry identity is (source, request_id); conflict policy is last accepted write.
    /// Derived stream names remain reserved even after their operator is removed.
    /// Durable on return. Concurrent calls share admission transactions.
    pub fn submit(&self, source: &str, request_id: &str, request: Request) -> Result<Receipt> {
        let submission = self.prepare(source, request_id, request)?;
        let [result] = self
            .admit(vec![submission])?
            .try_into()
            .expect("one result");
        result
    }

    /// `submit` for each request, in order, from one source, in as few
    /// transactions as limits allow. Each result is the one `submit` would
    /// give: a rejected request does not prevent the others.
    pub fn submit_many(
        &self,
        source: &str,
        requests: Vec<(String, Request)>,
    ) -> Vec<Result<Receipt>> {
        let mut results: Vec<Option<Result<Receipt>>> = Vec::with_capacity(requests.len());
        let mut submissions = Vec::with_capacity(requests.len());
        let mut positions = Vec::with_capacity(requests.len());
        for (request_id, request) in requests {
            match self.prepare(source, &request_id, request) {
                Ok(submission) => {
                    positions.push(results.len());
                    submissions.push(submission);
                    results.push(None);
                }
                Err(error) => results.push(Some(Err(error))),
            }
        }
        if !submissions.is_empty() {
            let admitted = self.admit(submissions).unwrap_or_else(|error| {
                let message = error.to_string();
                (0..positions.len())
                    .map(|_| Err(Error::Storage(message.clone())))
                    .collect()
            });
            for (position, result) in positions.into_iter().zip(admitted) {
                results[position] = Some(result);
            }
        }
        results
            .into_iter()
            .map(|result| result.expect("every request has a result"))
            .collect()
    }

    /// Validates and normalizes a request, then serializes and hashes it, all
    /// before taking any lock.
    fn prepare(&self, source: &str, request_id: &str, mut request: Request) -> Result<Submission> {
        if source.is_empty() || request_id.is_empty() {
            return Err(invalid("request identity must be nonempty"));
        }
        if source == cached::REFRESH_SOURCE {
            return Err(invalid("request source is reserved for cached refresh"));
        }
        match &mut request {
            Request::Mutations { mutations } => {
                if mutations.len() > self.limits.max_mutations {
                    // Too large to ever be accepted, so not a capacity error to retry.
                    return Err(invalid("request has more mutations than max_mutations"));
                }
                let mut keys = BTreeSet::new();
                for mutation in mutations {
                    if mutation.stream().is_empty()
                        || mutation.key().is_some_and(|key| !keys.insert(key.clone()))
                    {
                        return Err(invalid("mutation keys must be nonempty and unique"));
                    }
                    if let Mutation::DeleteRange {
                        start: Some(start),
                        end: Some(end),
                        ..
                    } = mutation
                        && start > end
                    {
                        return Err(invalid("delete range start must not exceed end"));
                    }
                    if let Mutation::Put { data, .. } = mutation
                        && !data.value.is_finite()
                    {
                        return Err(invalid("source value must be finite"));
                    }
                }
            }
            Request::Activate { plan } => normalize_plan(plan)?,
            Request::ApplyRefresh { .. } => return Err(invalid("refresh requests are internal")),
        }
        let payload = serde_json::to_string(&request)?;
        let hash = store::request_digest(payload.as_bytes());
        Ok(Submission {
            source: source.to_owned(),
            request_id: request_id.to_owned(),
            request,
            payload,
            hash,
        })
    }

    fn queue(&self) -> Result<MutexGuard<'_, Admissions>> {
        self.admissions.lock().map_err(|_| Error::Poisoned)
    }

    /// Queues `submissions` together and waits for their results. Whoever
    /// finds no committer becomes it and admits for everyone waiting, so
    /// requests that arrive while a transaction or an epoch holds the store
    /// share the next transaction. Sequences follow queue order.
    fn admit(&self, submissions: Vec<Submission>) -> Result<Vec<Result<Receipt>>> {
        let mut queue = self.queue()?;
        let first = queue.next_ticket;
        queue.next_ticket += submissions.len() as u64;
        let last = queue.next_ticket - 1;
        queue.waiting.extend((first..).zip(submissions));
        loop {
            // Batches are drained from the front and settled whole, so the
            // last ticket settles last.
            if queue.done.contains_key(&last) {
                return Ok((first..=last)
                    .map(|ticket| queue.done.remove(&ticket).expect("settled in order"))
                    .collect());
            }
            if queue.committing {
                queue = self.admitted.wait(queue).map_err(|_| Error::Poisoned)?;
                continue;
            }
            queue.committing = true;
            drop(queue);
            // The store first, so that whatever arrives while waiting for it
            // joins this batch. Nothing takes the store while holding the queue.
            let store = self.store();
            let mut handoff = Handoff {
                engine: self,
                tickets: Vec::new(),
                results: Vec::new(),
            };
            let batch = {
                let mut queue = self.queue()?;
                let mut bytes = 0;
                let mut batch = Vec::new();
                while let Some((_, next)) = queue.waiting.front()
                    && (batch.is_empty()
                        || batch.len() < self.limits.admission_requests
                            && bytes + next.payload.len() <= self.limits.admission_bytes)
                {
                    let (ticket, submission) = queue.waiting.pop_front().expect("nonempty");
                    bytes += submission.payload.len();
                    handoff.tickets.push(ticket);
                    batch.push(submission);
                }
                batch
            };
            if let Ok(mut store) = store {
                handoff.results = store.submit_batch(&batch, &self.limits);
            }
            drop(handoff);
            queue = self.queue()?;
        }
    }

    /// A diagnostic seam for testing a failed admission: the next admission
    /// transaction fails as if its commit had.
    #[doc(hidden)]
    pub fn fail_next_admission(&self) -> Result<()> {
        self.store()?.fail_next_admission = true;
        Ok(())
    }

    /// What activating `plan` would do, without accepting it or running any
    /// function. Fails as `submit` would for an invalid plan, a changed
    /// definition under an existing version, or conflicting stream ownership.
    pub fn preview(&self, mut plan: Plan) -> Result<PlanPreview> {
        normalize_plan(&mut plan)?;
        let snapshot = {
            let mut store = self.store()?;
            store.check_activation(&plan)?;
            store.snapshot.clone()
        };
        scheduler::preview(&snapshot, plan, &self.limits)
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        Ok(self.store()?.snapshot.clone())
    }

    /// The immutable plan active at a published epoch, including epoch zero.
    pub fn plan_at(&self, epoch: u64) -> Result<Option<Arc<Plan>>> {
        let store = self.store()?;
        if epoch > store.snapshot.epoch {
            return Err(invalid("epoch has not been published"));
        }
        Ok(store.plan_at(epoch)?.map(|(plan, _)| plan))
    }

    /// Process-local diagnostic counters; not durable execution state.
    pub fn python_worker_stats(&self) -> Option<PythonWorkerStats> {
        self.executor.python_worker_stats()
    }

    /// Durable admission/publication frontiers, read under the same store lock.
    pub fn status(&self) -> Result<EngineStatus> {
        self.status_with_seal().map(|(engine, _)| engine)
    }

    pub(crate) fn status_with_seal(&self) -> Result<(EngineStatus, Option<SealStatus>)> {
        let store = self.store()?;
        let next = store.next_seq;
        let status = EngineStatus {
            epoch: store.snapshot.epoch,
            accepted: next - 1,
            applied: store.snapshot.applied,
            pending_requests: next - 1 - store.snapshot.applied,
            oldest_pending_ms: store.oldest_pending_ms(),
            active_epoch: self
                .progress
                .snapshot()
                .filter(|epoch| epoch.epoch > store.snapshot.epoch),
            failures: store.snapshot.failures.clone(),
            cached: store.snapshot.cached.clone(),
            admission_commits: store.admission_commits,
            admitted_requests: store.admitted_requests,
        };
        Ok((status, store.seal_status()))
    }

    pub(crate) fn retry_operators(&self) {
        self.retry_operators.store(true, Ordering::SeqCst);
    }

    /// Waits for the running driver to publish the receipt. It does not run work.
    pub fn read_after(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot> {
        let start = Instant::now();
        loop {
            let snapshot = self.snapshot()?;
            if snapshot.applied >= receipt.sequence {
                return Ok(snapshot);
            }
            if start.elapsed() >= timeout {
                return Err(Error::Pending(receipt.sequence));
            }
            thread::sleep(Duration::from_millis(5).min(timeout.saturating_sub(start.elapsed())));
        }
    }

    pub fn step(&self) -> Result<Option<EpochReport>> {
        self.step_at_commit(|| Ok(()))
    }

    /// Checkpoints a published epoch to local Parquet blocks. Live epochs
    /// and admissions can run while the files are written.
    pub fn seal(&self) -> Result<u64> {
        self.seal_at_commit(|| Ok(()))
    }

    #[doc(hidden)]
    pub fn seal_at_commit(&self, before_commit: impl FnOnce() -> Result<()>) -> Result<u64> {
        let _seal = self.seal.try_lock().map_err(|_| Error::Busy)?;
        let (epoch, plan) = {
            let store = self.store()?;
            (store.snapshot.epoch, store.plan_seal()?)
        };
        let Some(plan) = plan else {
            return Ok(epoch);
        };
        let mut seal = plan.prepare()?;
        let retired = self.store()?.install_seal(&mut seal, before_commit)?;
        seal.remove_retired(retired);
        Ok(epoch)
    }

    /// A diagnostic seam for testing crash recovery at the transaction boundary.
    /// Called under the store lock after staged rows/frontier/outbox have been
    /// written, before COMMIT. Returning Err rolls back. Never reenter the engine.
    #[doc(hidden)]
    pub fn step_at_commit(
        &self,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<Option<EpochReport>> {
        let started = Instant::now();
        let _epoch = self.epoch.try_lock().map_err(|_| Error::Busy)?;
        let result = self.run_epoch(started, before_commit);
        self.failed.store(result.is_err(), Ordering::SeqCst);
        result
    }

    fn run_epoch(
        &self,
        started: Instant,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<Option<EpochReport>> {
        let (old, requests, staging) = {
            let store = self.store()?;
            let failed = self.failed.load(Ordering::SeqCst);
            (
                store.snapshot.clone(),
                store.prefix(self.limits.epoch_requests, failed)?,
                store.staging(),
            )
        };
        let retry = self.retry_operators.swap(false, Ordering::SeqCst);
        if requests.is_empty() && !(retry && !old.failures.is_empty()) {
            return Ok(None);
        }
        let prepare_ms = started.elapsed().as_secs_f64() * 1000.0;
        let compute_started = Instant::now();
        let request_count = requests.len();
        let mut source_mutations = 0;
        let mut request_bytes = 0usize;
        let mut candidate = old.clone();
        candidate.epoch = old
            .epoch
            .checked_add(1)
            .ok_or_else(|| invalid("epoch overflow"))?;
        let _progress = self.progress.begin(candidate.epoch, started);
        let mut activated = false;
        let mut refresh = None;
        let mut delta = Delta::new();
        // Apply the exact accepted prefix in order. Multiple plan activations in
        // one epoch resolve to its final plan; intermediate states stay invisible.
        for store::LoggedRequest {
            sequence,
            request,
            bytes,
        } in requests
        {
            candidate.applied = sequence;
            request_bytes = request_bytes.saturating_add(bytes);
            match request {
                Request::Mutations { mutations } => {
                    source_mutations += mutations.len();
                    scheduler::apply_source(&old, &mut candidate, &mut delta, sequence, mutations)?;
                }
                Request::Activate { plan } => {
                    candidate.set_plan(Arc::new(plan))?;
                    activated = true;
                }
                Request::ApplyRefresh { id } => refresh = Some(id),
            }
        }
        if activated {
            store::cached::activate(&old, &mut candidate);
        }
        let rebuild = staging.as_ref().filter(|_| {
            self.limits.stage_rebuilds
                && activated
                && refresh.is_none()
                && candidate
                    .plan
                    .as_ref()
                    .is_some_and(|plan| scheduler::rebuild::eligible(&old, plan))
        });
        if rebuild.is_none()
            && activated
            && let Some(plan) = &candidate.plan
        {
            // Redefined and removed operators lose their outputs, which also
            // handles changed ports and bucket geometry without stale keys.
            for stream in scheduler::cleared_streams(old.plan.as_deref(), plan) {
                if let Some(rows) = candidate.streams.remove(&stream) {
                    delta
                        .entry(stream)
                        .or_default()
                        .extend(rows.keys().collect::<Result<Vec<_>>>()?);
                }
            }
        }
        let refreshed = if let Some(id) = &refresh {
            let staging = staging
                .as_ref()
                .ok_or_else(|| invalid("cached refresh needs file-backed DuckDB"))?;
            store::cached::apply(staging, id, &mut candidate, &mut delta)?
        } else {
            false
        };
        // A refresh and its synchronous consequences must publish together.
        // On failure the same ready manifest remains in the accepted prefix.
        let atomic_limits;
        let limits = if refreshed && self.limits.isolate_failures {
            atomic_limits = Limits {
                isolate_failures: false,
                ..self.limits.clone()
            };
            &atomic_limits
        } else {
            &self.limits
        };
        let context = EvaluationContext {
            executor: self.executor.as_ref(),
            limits,
            progress: &self.progress,
        };
        let result = if let Some(staging) = rebuild {
            scheduler::rebuild::evaluate(&old, candidate, delta, context, staging)
        } else {
            scheduler::evaluate(&old, candidate, delta, context, &self.execution_pool, retry)
        };
        let mut evaluated = match result {
            Ok(evaluated) => evaluated,
            Err(error) => {
                self.executor.reset();
                return Err(error);
            }
        };
        let changes = scheduler::changes(&old, &evaluated.snapshot, &evaluated.delta)?;
        evaluated.snapshot.publish_versions(&old, &changes)?;
        for block in &evaluated.staged {
            block.install(&mut evaluated.snapshot);
        }
        let mut report = EpochReport {
            epoch: evaluated.snapshot.epoch,
            applied: evaluated.snapshot.applied,
            changes: changes.len()
                + evaluated
                    .staged
                    .iter()
                    .map(|block| block.changes)
                    .sum::<usize>(),
            peak_workers: evaluated.peak_workers,
            requests: request_count,
            source_mutations,
            operator_ms: std::mem::take(&mut evaluated.operator_ms),
            operator_timings: std::mem::take(&mut evaluated.operator_timings),
            operator_input_rows: std::mem::take(&mut evaluated.operator_input_rows),
            executions: evaluated.executions.clone(),
            timings: EpochTimings {
                prepare_ms,
                compute_ms: compute_started.elapsed().as_secs_f64() * 1000.0,
                ..EpochTimings::default()
            },
        };
        let publish_started = Instant::now();
        let publication =
            self.store()?
                .publish(evaluated, &changes, activated, request_bytes, before_commit);
        if let Err(error) = publication {
            self.executor.reset();
            return Err(error);
        }
        if let Some(id) = refresh {
            // An interruption here leaves a run that recovery can reclaim.
            let _ = staging
                .expect("applied refresh has staging")
                .remove_refresh(&id);
        }
        report.timings.publish_ms = publish_started.elapsed().as_secs_f64() * 1000.0;
        report.timings.total_ms = started.elapsed().as_secs_f64() * 1000.0;
        Ok(Some(report))
    }

    /// Recomputes why `key` held its value after `epoch` was published (default:
    /// the latest), from the plan active then and the change feed. A derived
    /// reading yields the exact input rows and inputs its operator's
    /// function saw for that group; explain derived inputs at the same epoch to
    /// walk further upstream. Returns None when the key had no reading.
    pub fn explain(&self, key: &Key, epoch: Option<u64>) -> Result<Option<Explanation>> {
        let store = self.store()?;
        let latest = store.snapshot.epoch;
        let epoch = epoch.unwrap_or(latest);
        if epoch > latest {
            return Err(invalid("epoch has not been published"));
        }
        let mut inputs = store.snapshot.clone();
        inputs.epoch = epoch;
        let Some(reading) = inputs.get(key)? else {
            return Ok(None);
        };
        let plan = store.plan_at(epoch)?;
        let owner = plan
            .as_ref()
            .and_then(|(_, compiled)| compiled.owners.get(&key.stream).copied());
        let (Some((mut plan, mut compiled)), Some(mut index)) = (plan, owner) else {
            return Ok(Some(Explanation {
                epoch,
                stale_since_epoch: None,
                reading,
                derivation: None,
            }));
        };
        let op = &plan.operators[index];
        if let Some(failure) = store.failures_at(epoch)?.get(&op.id) {
            let since = failure.since_epoch;
            drop(store);
            // Stale values must not acquire provenance from newer inputs or a
            // newly activated function that has never produced them.
            let mut explanation = self.explain(key, Some(since - 1))?;
            if let Some(explanation) = &mut explanation {
                explanation.epoch = epoch;
                explanation.stale_since_epoch = Some(since);
            }
            return Ok(explanation);
        }
        if op.cached.is_some() {
            // The version's revision identifies the refresh that originally
            // materialized it, including across a later equal-value refresh.
            let metadata = store.cached_at(reading.revision)?;
            let input_epoch = metadata
                .get(&op.id)
                .and_then(|state| state.published.as_ref())
                .ok_or_else(|| invalid("cached version has no refresh publication"))?
                .input_epoch;
            let (input_plan, input_compiled) = store
                .plan_at(input_epoch)?
                .ok_or_else(|| invalid("cached refresh has no input plan"))?;
            index = *input_compiled
                .index
                .get(&op.id)
                .ok_or_else(|| invalid("cached refresh has no input operator"))?;
            inputs.epoch = input_epoch;
            (plan, compiled) = (input_plan, input_compiled);
        }
        let op = &plan.operators[index];
        let Some(group) = op.window.anchor(key.time)? else {
            return Err(invalid("reading is not on its operator's grid"));
        };
        let declared = &compiled.inputs[index];
        drop(store);
        let rows =
            scheduler::group_inputs(&inputs, declared, op, group, self.limits.max_input_rows)?;
        let mut previous = None;
        if op.function.is_sequential()
            && let Some(at) = scheduler::previous_anchor(&inputs, op, group)?
        {
            previous = Some(scheduler::previous_at(
                &inputs,
                &inputs,
                declared,
                op,
                at,
                self.limits.max_input_rows,
            )?);
        }
        Ok(Some(Explanation {
            epoch,
            stale_since_epoch: None,
            reading,
            derivation: Some(Derivation {
                plan_id: plan.id.clone(),
                operator: op.id.clone(),
                version: op.version.clone(),
                group,
                rows,
                inputs: scheduler::inputs_in_group(op, declared, group),
                previous,
            }),
        }))
    }

    /// Feed cursor is exclusive; (0,0) includes all published epochs (which start at 1).
    pub fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>> {
        let history = self.store()?.pin_history();
        history.changes(epoch, ordinal, limit)
    }

    /// Half-open event time ranges with material changes to `stream` after
    /// `after` and through `through`. Ranges include deletions and any
    /// intervening changes that have since been reversed.
    pub fn changed_ranges(&self, stream: &str, after: u64, through: u64) -> Result<Vec<Range>> {
        let history = self.store()?.pin_history();
        let times = history.changed_times(stream, after, through)?;
        let mut ranges: Vec<Range> = Vec::new();
        for time in times {
            if let Some(last) = ranges.last_mut()
                && last.end == Some(time)
            {
                last.end = time.checked_add(1);
            } else {
                ranges.push(Range {
                    start: Some(time),
                    end: time.checked_add(1),
                    ..Range::default()
                });
            }
        }
        Ok(ranges)
    }
    /// Provenance of epochs published after `epoch`, oldest first. To mirror
    /// it elsewhere, store the last epoch written in the same transaction as
    /// the records; after a crash, resume from it and rewrite the same records.
    pub fn epochs(&self, epoch: u64, limit: usize) -> Result<Vec<EpochRecord>> {
        self.store()?.epochs(epoch, limit)
    }

    /// The epoch that published each request sequence, such as a receipt's;
    /// None for one not yet published. Sequence 0 is the empty epoch 0.
    pub fn epochs_of(&self, sequences: &[u64]) -> Result<Vec<Option<u64>>> {
        self.store()?.epochs_of(sequences)
    }

    /// A stream's readings in `range` as published by `epoch`, defaulting to
    /// the latest publication.
    pub fn query(&self, stream: &str, range: Range, epoch: Option<u64>) -> Result<Vec<Reading>> {
        self.pin_read(epoch)?.query(
            stream,
            range.start,
            range.end,
            range.limit,
            range.descending,
        )
    }

    /// `query` as one Arrow batch; see `Snapshot::query_batch`.
    pub fn query_batch(
        &self,
        stream: &str,
        range: Range,
        epoch: Option<u64>,
    ) -> Result<RecordBatch> {
        self.pin_read(epoch)?.query_batch(
            stream,
            range.start,
            range.end,
            range.limit,
            range.descending,
        )
    }

    /// Every version of a stream's readings in `range`: each value with the
    /// epochs it was current for, so corrections and deletions stay visible.
    /// Ordered by key, then oldest version first.
    pub fn versions(&self, stream: &str, range: Range) -> Result<Vec<Version>> {
        range.validate()?;
        self.snapshot()?.versions(stream, range).collect()
    }

    fn pin_read(&self, epoch: Option<u64>) -> Result<Snapshot> {
        let mut snapshot = self.snapshot()?;
        if let Some(epoch) = epoch {
            if epoch > snapshot.epoch {
                return Err(invalid("epoch has not been published"));
            }
            snapshot.epoch = epoch;
        }
        Ok(snapshot)
    }
}

/// Settles a committer's batch and gives up the role, also when it panics or
/// the store is poisoned, so that no caller waits forever. Requests without a
/// result fail as Poisoned.
struct Handoff<'a> {
    engine: &'a Engine,
    tickets: Vec<u64>,
    results: Vec<Result<Receipt>>,
}

impl Drop for Handoff<'_> {
    fn drop(&mut self) {
        let mut queue = self
            .engine
            .admissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut results = std::mem::take(&mut self.results).into_iter();
        for ticket in self.tickets.drain(..) {
            let result = results.next().unwrap_or(Err(Error::Poisoned));
            queue.done.insert(ticket, result);
        }
        queue.committing = false;
        self.engine.admitted.notify_all();
    }
}

/// Input order is not meaningful; a canonical order keeps the plan's digest stable.
fn normalize_plan(plan: &mut Plan) -> Result<()> {
    for op in &mut plan.operators {
        op.inputs.sort();
        op.inputs.dedup();
    }
    validate_plan(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn installing_a_prepared_seal_keeps_newer_publications() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cut.duckdb");
        let open = || Engine::open(&path, Limits::default(), Arc::new(NativeExecutor)).unwrap();
        let engine = open();
        let key = Key::new("sensor", 0);
        let write = |id, number| {
            engine
                .submit(
                    "sensor",
                    id,
                    Request::Mutations {
                        mutations: vec![Mutation::Put {
                            key: key.clone(),
                            data: Value::new(number),
                        }],
                    },
                )
                .unwrap();
            engine.step().unwrap();
        };
        write("first", 1.0);
        let plan = engine.store().unwrap().plan_seal().unwrap().unwrap();
        write("second", 2.0);
        let mut seal = plan.prepare().unwrap();
        write("third", 3.0);
        let feed = engine.changes(0, 0, usize::MAX).unwrap();
        let retired = engine
            .store()
            .unwrap()
            .install_seal(&mut seal, || Ok(()))
            .unwrap();
        seal.remove_retired(retired);
        drop(engine);

        let engine = open();
        assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
        assert_eq!(
            engine.snapshot().unwrap().get(&key).unwrap().unwrap().data,
            Value::new(3.0)
        );
        assert_eq!(engine.seal().unwrap(), 3);
    }

    #[test]
    fn installing_a_prepared_seal_keeps_a_newer_staged_day() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cut.duckdb");
        let open = || {
            Engine::open(
                &path,
                Limits {
                    stage_rebuilds: true,
                    ..Limits::default()
                },
                Arc::new(NativeExecutor),
            )
            .unwrap()
        };
        let engine = open();
        let write = |id, number| {
            engine
                .submit(
                    "source",
                    id,
                    Request::Mutations {
                        mutations: vec![Mutation::Put {
                            key: Key::new("sensor", 0),
                            data: Value::new(number),
                        }],
                    },
                )
                .unwrap()
        };
        let activate = |id: &str| {
            engine
                .submit(
                    "admin",
                    id,
                    Request::Activate {
                        plan: Plan {
                            id: id.into(),
                            operators: vec![Operator {
                                id: "sum".into(),
                                version: id.into(),
                                inputs: vec![Input::new("sensor", "input")],
                                outputs: BTreeMap::from([("out".into(), "derived".into())]),
                                function: Function::Sum { port: "out".into() },
                                window: Window::Pointwise,
                                parameters: BTreeMap::new(),
                                cached: None,
                                as_of: BTreeMap::new(),
                            }],
                        },
                    },
                )
                .unwrap();
            engine.step().unwrap();
        };
        write("first", 1.0);
        activate("first");
        let pinned = engine.snapshot().unwrap();
        let mut seal = engine
            .store()
            .unwrap()
            .plan_seal()
            .unwrap()
            .unwrap()
            .prepare()
            .unwrap();
        write("second", 2.0);
        activate("second");
        let feed = engine.changes(0, 0, usize::MAX).unwrap();
        let retired = engine
            .store()
            .unwrap()
            .install_seal(&mut seal, || Ok(()))
            .unwrap();
        seal.remove_retired(retired);
        assert_eq!(
            pinned.get(&Key::new("derived", 0)).unwrap().unwrap().data,
            Value::new(1.0)
        );
        assert_eq!(
            engine
                .snapshot()
                .unwrap()
                .get(&Key::new("derived", 0))
                .unwrap()
                .unwrap()
                .data,
            Value::new(2.0)
        );
        assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
        drop(engine);
        let engine = open();
        assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
        assert_eq!(engine.seal().unwrap(), 2);
        assert_eq!(engine.changes(0, 0, usize::MAX).unwrap(), feed);
    }
}
