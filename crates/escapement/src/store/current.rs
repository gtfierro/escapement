//! The active plan and the streams, kept in memory between publications.
//!
//! Only a publication changes either, and one store has one publisher, so
//! the store answers [`Store::active`](crate::series::Store::active),
//! [`Store::plan`](crate::series::Store::plan) and
//! [`Store::streams`](crate::series::Store::streams) from here.
//!
//! The plan is kept as one [`Active`] behind `Arc`: every epoch built on it
//! shares it, with the digests and graph worked out from it, rather than
//! copying it. The tables are read again only after an activation.
//!
//! The current plan holds from the last activation through the published
//! epoch. Opening a store reads that activation from the epoch log so a
//! build can reuse the plan at its cursor even if later builds published
//! many more epochs. A lookup before the last activation reads the plan
//! tables without changing the cache.
//!
//! The streams are read from the tables once, on first use, and kept as
//! one shared index. Each committed publication installs its additions
//! and endings before the store announces its new epoch.

use crate::plan::{Active, Plan};
use crate::series::{Epoch, Publication, Result, StreamId, Streams};
use crate::store::lock;
use std::sync::{Arc, Mutex};

pub(crate) struct Current {
    plan: Mutex<Plans>,
    /// `None` until first read.
    streams: Mutex<Option<Arc<Streams>>>,
}

struct Plans {
    activated: Epoch,
    kept: Option<Arc<Active>>,
}

impl Current {
    /// Nothing kept. `activated` is the last plan activation, or zero
    /// when the store has only the empty plan.
    pub(crate) fn new(activated: Epoch) -> Self {
        Self {
            plan: Mutex::new(Plans {
                activated,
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
        {
            let plans = lock(&self.plan);
            if epoch >= plans.activated
                && let Some(plan) = &plans.kept
            {
                return Ok(Arc::clone(plan));
            }
        }
        let plan = Arc::new(Active::new(load()?));
        let mut plans = lock(&self.plan);
        if epoch >= plans.activated {
            // Recheck after loading so a reader that raced an activation
            // cannot put the old plan back in the cache.
            return Ok(Arc::clone(plans.kept.get_or_insert(plan)));
        }
        Ok(plan)
    }

    /// Called after the catalog transaction removes expired lifetimes.
    pub(crate) fn forget(&self, expired: &[StreamId]) {
        if let Some(streams) = &*lock(&self.streams) {
            streams.forget(expired);
        }
    }

    /// The store's streams, shared; `load` reads them from the tables the
    /// first time.
    pub(crate) fn streams(&self, load: impl FnOnce() -> Result<Streams>) -> Result<Arc<Streams>> {
        // Held across the first load, so that a publication committing
        // meanwhile waits in `published` and then adds its streams to what
        // the load found. The load may already have seen them;
        // `Streams::publish` skips those.
        let mut kept = lock(&self.streams);
        if let Some(streams) = &*kept {
            return Ok(Arc::clone(streams));
        }
        let streams = Arc::new(load()?);
        *kept = Some(Arc::clone(&streams));
        Ok(streams)
    }

    /// Takes in what `publication`, just committed as `epoch`, changed.
    /// Called before the store reports `epoch` published, so that no read
    /// at `epoch` finds the plan it replaced or misses a stream it added.
    pub(crate) fn published(
        &self,
        epoch: Epoch,
        publication: &Publication,
        ended: Option<&[StreamId]>,
    ) {
        if publication.plan.is_some() {
            let mut plans = lock(&self.plan);
            plans.activated = epoch;
            plans.kept = None;
        }
        // Not loaded yet: the first load reads them from the tables.
        if let Some(streams) = &*lock(&self.streams) {
            // A backend without persisted lifetimes loads all names
            // from epoch zero on reopen. Give its additions the same
            // visibility while it stays open.
            match ended {
                Some(ids) => streams.publish(epoch, publication.streams, ids),
                None => streams.add(publication.streams),
            }
        }
    }
}
