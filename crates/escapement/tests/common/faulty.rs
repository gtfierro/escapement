//! A store that fails calls when told to, for the cases that need a
//! storage fault: a failed admission, a failed publication, a failed read
//! during evaluation.

use escapement::series::plan::{InstanceId, Plan};
use escapement::series::{
    Edge, Entry, Epoch, EpochRecord, Error, FeedKey, Interval, IntervalSet, Module, PlanHistory,
    Publication, Reading, RecordBatch, Records, Request, RequestId, Result, Sequence, Staging,
    Store, StreamId, StreamInfo,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// `inner`, but a call named in `failing` fails, as many times as it says.
pub struct Faulty {
    pub inner: Arc<dyn Store>,
    failing: Mutex<BTreeMap<&'static str, usize>>,
    publisher: Option<Box<Publish>>,
}

type Publish = dyn Fn(Epoch, &Publication) -> Result<()> + Send + Sync;

impl Faulty {
    pub fn new(inner: Arc<dyn Store>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            failing: Mutex::new(BTreeMap::new()),
            publisher: None,
        })
    }

    pub fn with_publisher(
        inner: Arc<dyn Store>,
        publish: impl Fn(Epoch, &Publication) -> Result<()> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            failing: Mutex::new(BTreeMap::new()),
            publisher: Some(Box::new(publish)),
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

    /// The failures of `call` still to come.
    pub fn left(&self, call: &'static str) -> usize {
        self.failing.lock().unwrap().get(call).copied().unwrap_or(0)
    }

    fn check(&self, call: &'static str) -> Result<()> {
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
    fn published(&self) -> Result<Epoch> {
        self.inner.published()
    }
    fn retention(&self) -> Result<Epoch> {
        self.inner.retention()
    }
    fn streams(&self) -> Result<Vec<StreamInfo>> {
        self.inner.streams()
    }
    fn stream_ids(&self, names: &[&str]) -> Result<Vec<Option<StreamId>>> {
        self.inner.stream_ids(names)
    }
    fn range(&self, epoch: Epoch, requests: &[(StreamId, Interval)]) -> Result<RecordBatch> {
        self.check("range")?;
        self.inner.range(epoch, requests)
    }
    fn edges(&self, epoch: Epoch, requests: &[Edge]) -> Result<RecordBatch> {
        self.check("edges")?;
        self.inner.edges(epoch, requests)
    }
    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> Result<RecordBatch> {
        self.check("extent")?;
        self.inner.extent(epoch, streams, interval)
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
    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<RecordBatch> {
        self.inner.versions(through, streams, interval, after)
    }
    fn feed(
        &self,
        after: Epoch,
        through: Epoch,
        from: Option<FeedKey>,
        skip: u64,
        limit: u64,
    ) -> Result<RecordBatch> {
        self.check("feed")?;
        self.inner.feed(after, through, from, skip, limit)
    }
    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        self.check("publish")?;
        match &self.publisher {
            Some(publish) => publish(epoch, publication),
            None => self.inner.publish(epoch, publication),
        }
    }
    fn plan(&self, epoch: Epoch) -> Result<Plan> {
        self.inner.plan(epoch)
    }
    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory> {
        self.inner.plan_versions(through, after)
    }
    fn prune(&self, before: Epoch) -> Result<()> {
        self.check("prune")?;
        self.inner.prune(before)
    }
    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        self.inner.maintenance(epoch)
    }
    fn staging(&self) -> Result<BTreeMap<InstanceId, Staging>> {
        self.inner.staging()
    }
    fn staged(&self, instance: &InstanceId) -> Result<RecordBatch> {
        self.inner.staged(instance)
    }
    fn stage(&self, instance: &InstanceId, staging: &Staging, rows: &[Reading]) -> Result<()> {
        self.check("stage")?;
        self.inner.stage(instance, staging, rows)
    }
    fn discard(&self, instance: &InstanceId) -> Result<()> {
        self.inner.discard(instance)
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
        self.inner.append(entries, modules, catalogs, keep)
    }
    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>> {
        self.inner.pending(after, limit)
    }
    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        self.inner.epochs(after, limit)
    }
    fn applied_at(&self, epoch: Epoch) -> Result<Sequence> {
        self.inner.applied_at(epoch)
    }
    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>> {
        self.inner.epochs_of(sequences)
    }
    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>> {
        self.inner.module(module, digest)
    }
    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        self.inner.catalog(digest)
    }
}
