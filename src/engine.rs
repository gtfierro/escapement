use crate::{plan::compile, scheduler, store::Store, *};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, Mutex, MutexGuard, atomic::AtomicBool},
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
pub struct Limits {
    pub workers: usize,
    pub epoch_requests: usize,
    pub max_pending_requests: usize,
    pub max_request_bytes: usize,
    pub max_mutations: usize,
    pub max_input_rows: usize,
    pub max_output_rows: usize,
    pub max_groups_per_operator: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            workers: 4,
            epoch_requests: 128,
            max_pending_requests: 10_000,
            max_request_bytes: 4 * 1024 * 1024,
            max_mutations: 10_000,
            max_input_rows: 1_000_000,
            max_output_rows: 1_000_000,
            max_groups_per_operator: 100_000,
        }
    }
}

/// One writer process. Thread-safe ingestion/querying may run while step computes.
/// Snapshots own immutable partitions and remain valid after subsequent epochs.
pub struct Engine {
    store: Mutex<Store>,
    epoch: Mutex<()>,
    executor: Arc<dyn Executor>,
    limits: Limits,
    pub(crate) driver_active: AtomicBool,
}

impl Engine {
    pub fn open(
        path: impl AsRef<Path>,
        limits: Limits,
        executor: Arc<dyn Executor>,
    ) -> Result<Self> {
        if limits.workers == 0 || limits.epoch_requests == 0 || limits.max_pending_requests == 0 {
            return Err(invalid(
                "workers, epoch size and inbox capacity must be positive",
            ));
        }
        Ok(Self {
            store: Mutex::new(Store::open(path.as_ref())?),
            epoch: Mutex::new(()),
            executor,
            limits,
            driver_active: AtomicBool::new(false),
        })
    }

    fn store(&self) -> Result<MutexGuard<'_, Store>> {
        self.store.lock().map_err(|_| Error::Poisoned)
    }

    /// Retry identity is (source, request_id); conflict policy is last accepted write.
    /// Derived stream names remain reserved even after their operator is removed.
    pub fn submit(&self, source: &str, request_id: &str, mut request: Request) -> Result<Receipt> {
        if source.is_empty() || request_id.is_empty() {
            return Err(invalid("request identity must be nonempty"));
        }
        match &mut request {
            Request::Mutations { mutations } => {
                if mutations.len() > self.limits.max_mutations {
                    return Err(Error::Capacity("mutations per request".into()));
                }
                let mut keys = BTreeSet::new();
                for mutation in mutations {
                    if mutation.key().stream.is_empty() || !keys.insert(mutation.key().clone()) {
                        return Err(invalid("mutation keys must be nonempty and unique"));
                    }
                    if let Mutation::Put { data, .. } = mutation
                        && !data.value.is_finite()
                    {
                        return Err(invalid("source value must be finite"));
                    }
                }
            }
            Request::Activate { plan } => {
                plan.graph.memberships.sort();
                plan.graph.memberships.dedup();
                validate_plan(plan)?;
            }
        }
        self.store()?
            .submit(source, request_id, &request, &self.limits)
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        Ok(self.store()?.snapshot.clone())
    }

    /// Durable admission/publication frontiers, read under the same store lock.
    pub fn status(&self) -> Result<EngineStatus> {
        let store = self.store()?;
        let next: u64 = store
            .db
            .query_row("SELECT next_seq FROM state", [], |r| r.get(0))?;
        Ok(EngineStatus {
            epoch: store.snapshot.epoch,
            accepted: next - 1,
            applied: store.snapshot.applied,
            pending_requests: next - 1 - store.snapshot.applied,
        })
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
        let (old, requests) = {
            let store = self.store()?;
            (
                store.snapshot.clone(),
                store.prefix(self.limits.epoch_requests)?,
            )
        };
        if requests.is_empty() {
            return Ok(None);
        }
        let prepare_ms = started.elapsed().as_secs_f64() * 1000.0;
        let compute_started = Instant::now();
        let request_count = requests.len();
        let mut source_mutations = 0;
        let mut candidate = old.clone();
        candidate.epoch = old
            .epoch
            .checked_add(1)
            .ok_or_else(|| invalid("epoch overflow"))?;
        let mut rebuild = false;
        let mut source_keys = BTreeSet::new();
        // Apply the exact accepted prefix in order. Multiple plan activations in
        // one epoch resolve to its final plan; intermediate states stay invisible.
        for (sequence, request) in requests {
            candidate.applied = sequence;
            match request {
                Request::Mutations { mutations } => {
                    source_mutations += mutations.len();
                    for mutation in mutations {
                        source_keys.insert(mutation.key().clone());
                        match mutation {
                            Mutation::Put { key, data } => {
                                if candidate.get(&key).is_none_or(|old| old.data != data) {
                                    candidate.put(Reading {
                                        key,
                                        data,
                                        revision: sequence,
                                    });
                                }
                            }
                            Mutation::Delete { key } => candidate.delete(&key),
                        }
                    }
                }
                Request::Activate { plan } => {
                    candidate.plan = Some(plan);
                    rebuild = true;
                }
            }
        }
        if rebuild {
            // Clear old and new ownership domains. This also handles removed
            // operators/ports and changes to bucket geometry without stale keys.
            let mut outputs = BTreeSet::new();
            for plan in old.plan.iter().chain(candidate.plan.iter()) {
                outputs.extend(compile(plan)?.owners.into_keys());
            }
            for stream in outputs {
                candidate.streams.remove(&stream);
            }
        }
        let mut evaluated =
            scheduler::evaluate(&old, candidate, &self.executor, rebuild, &self.limits)?;
        // Several accepted writes can cancel within one epoch. A semantic no-op
        // retains its last material revision, both in the cache and on disk.
        for key in source_keys {
            let Some(previous) = old.get(&key) else {
                continue;
            };
            if evaluated
                .snapshot
                .get(&previous.key)
                .is_some_and(|row| row.data == previous.data && row.revision != previous.revision)
            {
                evaluated.snapshot.put(previous.clone());
            }
        }
        let changes = scheduler::diff(&old, &evaluated.snapshot);
        let mut report = EpochReport {
            epoch: evaluated.snapshot.epoch,
            applied: evaluated.snapshot.applied,
            changes: changes.len(),
            evaluated_groups: evaluated
                .lineage
                .iter()
                .map(|l| (l.operator.clone(), l.groups.len()))
                .collect(),
            peak_workers: evaluated.peak_workers,
            requests: request_count,
            source_mutations,
            operator_ms: evaluated.operator_ms,
            timings: EpochTimings {
                prepare_ms,
                compute_ms: compute_started.elapsed().as_secs_f64() * 1000.0,
                ..EpochTimings::default()
            },
        };
        let publish_started = Instant::now();
        self.store()?.publish(
            evaluated.snapshot,
            &changes,
            &evaluated.lineage,
            rebuild,
            before_commit,
        )?;
        report.timings.publish_ms = publish_started.elapsed().as_secs_f64() * 1000.0;
        report.timings.total_ms = started.elapsed().as_secs_f64() * 1000.0;
        Ok(Some(report))
    }

    /// Feed cursor is exclusive; (0,0) includes all published epochs (which start at 1).
    pub fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>> {
        self.store()?.changes(epoch, ordinal, limit)
    }
    pub fn lineage(&self, epoch: u64) -> Result<Vec<Lineage>> {
        self.store()?.lineage(epoch)
    }
    /// Write these stable records idempotently to a graph, then acknowledge its ID.
    /// Generated provenance never feeds selectors implicitly.
    pub fn provenance(&self, limit: usize) -> Result<Vec<ProvenanceRecord>> {
        self.store()?.provenance(limit)
    }
    pub fn ack_provenance(&self, id: u64) -> Result<()> {
        self.store()?.ack_provenance(id)
    }
}
