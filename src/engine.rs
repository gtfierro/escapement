use crate::{plan::compile, scheduler, store::Store, *};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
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
        let report = EpochReport {
            epoch: evaluated.snapshot.epoch,
            applied: evaluated.snapshot.applied,
            changes: changes.len(),
            evaluated_groups: evaluated
                .lineage
                .iter()
                .map(|l| (l.operator.clone(), l.groups.len()))
                .collect(),
            peak_workers: evaluated.peak_workers,
        };
        self.store()?.publish(
            evaluated.snapshot,
            &changes,
            &evaluated.lineage,
            rebuild,
            before_commit,
        )?;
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
