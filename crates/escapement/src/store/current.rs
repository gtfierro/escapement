//! The active plan and the streams, kept in memory between publications.
//!
//! Only a publication changes either, and one store has one publisher, so
//! the store answers [`Store::active`](crate::series::Store::active),
//! [`Store::plan`](crate::series::Store::plan) and
//! [`Store::streams`](crate::series::Store::streams) from here, and
//! reads the tables only after a publication that changed them.
//!
//! The plan is kept as one [`Active`] behind `Arc`: every epoch built on it
//! shares it, with the digests and graph worked out from it, rather than
//! copying it.
//!
//! A plan read for epoch `e` holds at every later epoch until a plan is
//! activated. `activated` is the latest epoch that could have activated
//! one: the published epoch at opening, then each activation published
//! since. A plan read for an epoch before it is not kept, so a read that
//! raced an activation cannot leave the plan it replaced behind. The
//! streams carry a generation for the same purpose.

use crate::plan::{Active, Plan};
use crate::series::{Epoch, Publication, Result, StreamId, StreamInfo, StreamKind};
use crate::store::lock;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub(crate) struct Current {
    plan: Mutex<Plans>,
    streams: Mutex<Streams>,
}

struct Plans {
    activated: Epoch,
    /// The plan, and the first epoch it is known to hold at.
    kept: Option<(Epoch, Arc<Active>)>,
}

#[derive(Default)]
struct Streams {
    generation: u64,
    kept: Option<CachedStreams>,
}

struct CachedStreams {
    list: Vec<StreamInfo>,
    by_name: HashMap<String, (StreamId, StreamKind)>,
}

impl CachedStreams {
    fn new(list: Vec<StreamInfo>) -> Self {
        let by_name = list
            .iter()
            .map(|s| (s.name.clone(), (s.id, s.kind)))
            .collect();
        Self { list, by_name }
    }
}

impl Current {
    /// Nothing kept, for a store opened at `published`.
    pub(crate) fn new(published: Epoch) -> Self {
        Self {
            plan: Mutex::new(Plans {
                activated: published,
                kept: None,
            }),
            streams: Mutex::default(),
        }
    }

    /// The plan active at `epoch`, which the caller has checked is
    /// published; `load` reads it from the tables when it is not kept.
    /// Shared, not copied: the caller gets the store's own `Arc`.
    pub(crate) fn plan(
        &self,
        epoch: Epoch,
        load: impl FnOnce() -> Result<Plan>,
    ) -> Result<Arc<Active>> {
        if let Some((from, plan)) = &lock(&self.plan).kept
            && epoch >= *from
        {
            return Ok(Arc::clone(plan));
        }
        let plan = Arc::new(Active::new(load()?));
        let mut plans = lock(&self.plan);
        if epoch >= plans.activated {
            plans.kept = Some((epoch, Arc::clone(&plan)));
        }
        Ok(plan)
    }

    /// Every stream; `load` reads them from the tables when they are not
    /// kept.
    pub(crate) fn streams(
        &self,
        load: impl FnOnce() -> Result<Vec<StreamInfo>>,
    ) -> Result<Vec<StreamInfo>> {
        self.with_streams(load, |cached| cached.list.clone())
    }

    /// The stream id for each name in `names`, answered from the in-memory
    /// stream cache when warm.
    pub(crate) fn stream_ids(
        &self,
        names: &[&str],
        load: impl FnOnce() -> Result<Vec<StreamInfo>>,
    ) -> Result<Vec<Option<StreamId>>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        self.with_streams(load, |cached| {
            names
                .iter()
                .map(|name| cached.by_name.get(*name).map(|(id, _)| *id))
                .collect()
        })
    }

    /// The id and kind of each name in `names`, as [`Current::stream_ids`]
    /// answers ids.
    pub(crate) fn stream_kinds(
        &self,
        names: &[&str],
        load: impl FnOnce() -> Result<Vec<StreamInfo>>,
    ) -> Result<Vec<Option<(StreamId, StreamKind)>>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        self.with_streams(load, |cached| {
            names
                .iter()
                .map(|name| cached.by_name.get(*name).copied())
                .collect()
        })
    }

    fn with_streams<T>(
        &self,
        load: impl FnOnce() -> Result<Vec<StreamInfo>>,
        read: impl FnOnce(&CachedStreams) -> T,
    ) -> Result<T> {
        let generation = {
            let streams = lock(&self.streams);
            if let Some(kept) = &streams.kept {
                return Ok(read(kept));
            }
            streams.generation
        };
        let loaded = CachedStreams::new(load()?);
        let answer = read(&loaded);
        let mut streams = lock(&self.streams);
        if streams.generation == generation {
            streams.kept = Some(loaded);
        }
        Ok(answer)
    }

    /// Forgets what `publication`, just committed as `epoch`, changed.
    /// Called before the store reports `epoch` published, so that no read
    /// at `epoch` finds the plan it replaced.
    pub(crate) fn published(&self, epoch: Epoch, publication: &Publication) {
        if publication.plan.is_some() {
            let mut plans = lock(&self.plan);
            plans.activated = epoch;
            plans.kept = None;
        }
        if !publication.streams.is_empty() {
            let mut streams = lock(&self.streams);
            streams.generation += 1;
            streams.kept = None;
        }
    }
}
