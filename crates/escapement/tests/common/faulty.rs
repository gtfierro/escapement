//! A store that fails calls when told to, for the cases that need a
//! storage fault: a failed admission, a failed publication, a failed read
//! during evaluation.

use escapement::geometry::{Interval, IntervalSet};
use escapement::plan::Plan;
use escapement::series::{
    Edge, EdgeRow, Entry, Epoch, EpochRecord, Error, Extent, Module, PlanHistory, Publication,
    Reading, Records, Request, RequestId, Result, Sequence, Store, StreamId, Streams, Version,
};
use escapement::store::{Hooks, Upkeep};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// `inner`, but a call named in `failing` fails, as many times as it says.
pub struct Faulty {
    pub inner: Arc<dyn Store>,
    failing: Mutex<BTreeMap<&'static str, usize>>,
    /// How many times each call was made.
    calls: Mutex<BTreeMap<&'static str, usize>>,
    publisher: Option<Box<Publish>>,
    upkeep_hooks: Option<Hooks>,
}

type Publish = dyn Fn(Epoch, &Publication) -> Result<()> + Send + Sync;

impl Faulty {
    /// Leave physical maintenance disabled for the ordinary fault fixtures.
    fn wrapping(inner: Arc<dyn Store>) -> Self {
        Self {
            inner,
            failing: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(BTreeMap::new()),
            publisher: None,
            upkeep_hooks: None,
        }
    }

    /// Forward calls unless a failure is armed.
    pub fn new(inner: Arc<dyn Store>) -> Arc<Self> {
        Arc::new(Self::wrapping(inner))
    }

    /// Preserve the directory writer and expose the retention boundaries
    /// reached by the engine while it holds the lease registry.
    pub fn with_upkeep(inner: Arc<dyn Store>, hooks: Hooks) -> Arc<Self> {
        Arc::new(Self {
            upkeep_hooks: Some(hooks),
            ..Self::wrapping(inner)
        })
    }

    /// Replace the publication call so a test can interrupt a commit.
    pub fn with_publisher(
        inner: Arc<dyn Store>,
        publish: impl Fn(Epoch, &Publication) -> Result<()> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            publisher: Some(Box::new(publish)),
            ..Self::wrapping(inner)
        })
    }

    /// Fails the next `times` calls of `call`: `usize::MAX` until healed.
    pub fn fail(&self, call: &'static str, times: usize) {
        self.failing.lock().unwrap().insert(call, times);
    }

    /// Fails no call.
    pub fn heal(&self) {
        self.failing.lock().unwrap().clear();
    }

    /// How many times `call` was made since the last [`Faulty::recount`].
    pub fn calls(&self, call: &'static str) -> usize {
        self.calls.lock().unwrap().get(call).copied().unwrap_or(0)
    }

    /// Counts calls from zero.
    pub fn recount(&self) {
        self.calls.lock().unwrap().clear();
    }

    fn check(&self, call: &'static str) -> Result<()> {
        *self.calls.lock().unwrap().entry(call).or_default() += 1;
        let mut failing = self.failing.lock().unwrap();
        match failing.get_mut(call) {
            Some(n) if *n > 0 => {
                *n = n.saturating_sub(usize::from(*n != usize::MAX));
                Err(Error::backend(format!("{call} failed, as the test asked")))
            }
            _ => Ok(()),
        }
    }
}

impl Store for Faulty {
    fn upkeep(&self) -> Option<&dyn Upkeep> {
        self.upkeep_hooks.as_ref()?;
        self.inner.upkeep()
    }

    fn retires_outputs(&self) -> bool {
        self.inner.retires_outputs()
    }

    fn published(&self) -> Result<Epoch> {
        self.inner.published()
    }
    fn retention(&self) -> Result<Epoch> {
        let floor = self.inner.retention()?;
        if let Some(hooks) = &self.upkeep_hooks {
            // Leases::acquire has sampled the floor but has yet to pin it.
            hooks.at("lease.admit").map_err(Error::backend)?;
        }
        Ok(floor)
    }

    fn evaluated(&self) -> Result<Epoch> {
        self.check("evaluated")?;
        self.inner.evaluated()
    }
    fn streams(&self) -> Result<Arc<Streams>> {
        self.inner.streams()
    }
    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<escapement::series::Values>,
    ) -> Result<Vec<Reading>> {
        self.check("range")?;
        self.inner.range(epoch, requests, values)
    }
    fn stream_range(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        newest_first: bool,
        values: Option<escapement::series::Values>,
        page_rows: usize,
    ) -> Result<Option<escapement::series::ReadingPages>> {
        self.check("range")?;
        self.inner
            .stream_range(epoch, streams, interval, newest_first, values, page_rows)
    }
    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<escapement::series::Values>,
    ) -> Result<Vec<EdgeRow>> {
        self.check("edges")?;
        self.inner.edges(epoch, requests, values)
    }
    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        values: Option<escapement::series::Values>,
    ) -> Result<Vec<Extent>> {
        self.check("extent")?;
        self.inner.extent(epoch, streams, interval, values)
    }
    fn counts(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        width: i64,
    ) -> Result<Vec<escapement::series::Count>> {
        self.check("counts")?;
        self.inner.counts(epoch, streams, interval, width)
    }
    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        self.check("changed")?;
        self.inner.changed(streams, after, through)
    }
    fn changed_since(
        &self,
        after: Epoch,
        through: Epoch,
    ) -> Result<std::collections::BTreeMap<StreamId, (u64, IntervalSet)>> {
        self.check("changed_since")?;
        self.inner.changed_since(after, through)
    }
    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<Vec<Version>> {
        self.inner.versions(through, streams, interval, after)
    }
    fn backup(&self, path: &std::path::Path) -> Result<Epoch> {
        self.check("backup")?;
        self.inner.backup(path)
    }
    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        self.check("publish")?;
        match &self.publisher {
            Some(publish) => publish(epoch, publication),
            None => self.inner.publish(epoch, publication),
        }
    }
    fn plan(&self, epoch: Epoch) -> Result<Plan> {
        self.check("plan")?;
        self.inner.plan(epoch)
    }
    fn active(&self, epoch: Epoch) -> Result<Arc<escapement::plan::Active>> {
        self.check("active")?;
        self.inner.active(epoch)
    }
    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory> {
        self.inner.plan_versions(through, after)
    }
    fn prune(&self, before: Epoch) -> Result<()> {
        self.check("prune")?;
        if let Some(hooks) = &self.upkeep_hooks {
            // Shared::prune_settled has chosen the floor but has yet to commit it.
            hooks.at("prune.commit").map_err(Error::backend)?;
        }
        self.inner.prune(before)
    }
    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        self.check("maintenance")?;
        self.inner.maintenance(epoch)
    }

    fn recomputes(&self) -> bool {
        self.inner.recomputes()
    }

    fn pauses_templates(&self) -> bool {
        self.inner.pauses_templates()
    }

    fn pauses(&self, epoch: Epoch) -> Result<std::collections::BTreeMap<String, Epoch>> {
        self.inner.pauses(epoch)
    }

    fn forced(&self) -> Result<escapement::series::Recomputations> {
        self.inner.forced()
    }

    fn recomputation(&self, sequence: Sequence) -> Result<escapement::series::Recomputations> {
        self.inner.recomputation(sequence)
    }

    fn recomputation_named(&self, id: &escapement::series::RequestId) -> Result<Option<Sequence>> {
        self.inner.recomputation_named(id)
    }
    fn accepted(&self) -> Result<Sequence> {
        self.inner.accepted()
    }
    fn applied(&self) -> Result<Sequence> {
        self.inner.applied()
    }
    fn identities(&self, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>> {
        self.inner.identities(ids)
    }
    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[escapement::series::Catalog],
        keep: u64,
    ) -> Result<Sequence> {
        self.check("append")?;
        let last = self.inner.append(entries, modules, catalogs, keep)?;
        // Committed, but the caller hears of a failure.
        self.check("append_reply")?;
        Ok(last)
    }
    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>> {
        self.inner.pending(after, limit)
    }
    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        if let Some(hooks) = &self.upkeep_hooks {
            // Engine::snapshot_after holds its lease and looks for its epoch.
            hooks.at("epochs.lookup").map_err(Error::backend)?;
        }
        self.inner.epochs(after, limit)
    }
    fn applied_at(&self, epoch: Epoch) -> Result<Sequence> {
        self.inner.applied_at(epoch)
    }
    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>> {
        if let Some(hooks) = &self.upkeep_hooks {
            // Engine::snapshot_applied holds its lease and looks for its epoch.
            hooks.at("epochs_of.lookup").map_err(Error::backend)?;
        }
        self.inner.epochs_of(sequences)
    }
    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>> {
        self.inner.module(module, digest)
    }
    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        self.inner.catalog(digest)
    }
}
