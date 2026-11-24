//! The active plan and the streams, kept in memory between publications.
//!
//! Only a publication changes either, and one store has one publisher, so
//! the store answers [`Store::plan`](escapement_series::Store::plan) and
//! [`Store::streams`](escapement_series::Store::streams) from here, and
//! reads the tables only after a publication that changed them.
//!
//! A plan read for epoch `e` holds at every later epoch until a plan is
//! activated. `activated` is the latest epoch that could have activated
//! one: the published epoch at opening, then each activation published
//! since. A plan read for an epoch before it is not kept, so a read that
//! raced an activation cannot leave the plan it replaced behind. The
//! streams carry a generation for the same purpose.

use crate::lock;
use escapement_series::plan::Plan;
use escapement_series::{Epoch, Publication, Result, StreamInfo};
use std::sync::Mutex;

pub(crate) struct Current {
    plan: Mutex<Plans>,
    streams: Mutex<Streams>,
}

struct Plans {
    activated: Epoch,
    /// The plan, and the first epoch it is known to hold at.
    kept: Option<(Epoch, Plan)>,
}

#[derive(Default)]
struct Streams {
    generation: u64,
    kept: Option<Vec<StreamInfo>>,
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
    pub(crate) fn plan(&self, epoch: Epoch, load: impl FnOnce() -> Result<Plan>) -> Result<Plan> {
        if let Some((from, plan)) = &lock(&self.plan).kept
            && epoch >= *from
        {
            return Ok(plan.clone());
        }
        let plan = load()?;
        let mut plans = lock(&self.plan);
        if epoch >= plans.activated {
            plans.kept = Some((epoch, plan.clone()));
        }
        Ok(plan)
    }

    /// Every stream; `load` reads them from the tables when they are not
    /// kept.
    pub(crate) fn streams(
        &self,
        load: impl FnOnce() -> Result<Vec<StreamInfo>>,
    ) -> Result<Vec<StreamInfo>> {
        let generation = {
            let streams = lock(&self.streams);
            if let Some(kept) = &streams.kept {
                return Ok(kept.clone());
            }
            streams.generation
        };
        let loaded = load()?;
        let mut streams = lock(&self.streams);
        if streams.generation == generation {
            streams.kept = Some(loaded.clone());
        }
        Ok(loaded)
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
