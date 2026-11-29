//! Retention promises held by snapshots and Arrow readers. The registry
//! outlives the engine's workers when an open reader still needs the store.

use crate::{Epoch, Result, StoreError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Default)]
pub(crate) struct Leases {
    pub(crate) retention: Epoch,
    epochs: BTreeMap<Epoch, usize>,
}

impl Leases {
    pub(crate) fn new(retention: Epoch) -> Self {
        Self {
            retention,
            ..Self::default()
        }
    }

    pub(crate) fn lock(leases: &Mutex<Self>) -> MutexGuard<'_, Self> {
        leases.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn acquire(leases: &Arc<Mutex<Self>>, epoch: Option<Epoch>) -> Result<Arc<Lease>> {
        let mut registry = Self::lock(leases);
        let epoch = epoch.unwrap_or(registry.retention);
        if epoch < registry.retention {
            return Err(StoreError::BeforeRetention {
                epoch,
                retention: registry.retention,
            }
            .into());
        }
        *registry.epochs.entry(epoch).or_default() += 1;
        Ok(Arc::new(Lease {
            epoch,
            registry: Arc::clone(leases),
        }))
    }

    pub(crate) fn oldest(&self) -> Option<Epoch> {
        self.epochs.keys().next().copied()
    }
}

pub(crate) struct Lease {
    epoch: Epoch,
    registry: Arc<Mutex<Leases>>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut registry = Leases::lock(&self.registry);
        let count = registry
            .epochs
            .get_mut(&self.epoch)
            .expect("a registered lease");
        *count -= 1;
        if *count == 0 {
            registry.epochs.remove(&self.epoch);
        }
    }
}
