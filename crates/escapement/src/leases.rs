//! Retention promises held by snapshots and Arrow readers. The registry
//! outlives the engine's workers when an open reader still needs the store.

use crate::{Epoch, Result, Store, StoreError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Default)]
pub(crate) struct Leases {
    epochs: BTreeMap<Epoch, usize>,
}

impl Leases {
    pub(crate) fn lock(leases: &Mutex<Self>) -> MutexGuard<'_, Self> {
        leases.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Registers a lease on `epoch` that the caller has already verified
    /// against retention while holding `Shared::state`.
    pub(crate) fn pin(leases: &Arc<Mutex<Self>>, epoch: Epoch) -> Arc<Lease> {
        let mut registry = Self::lock(leases);
        *registry.epochs.entry(epoch).or_default() += 1;
        Arc::new(Lease {
            epoch,
            registry: Arc::clone(leases),
        })
    }

    /// Registers a lease against the store's committed retention point.
    /// Without an epoch, holds all history the store still has.
    pub(crate) fn acquire(
        leases: &Arc<Mutex<Self>>,
        store: &dyn Store,
        epoch: Option<Epoch>,
    ) -> Result<Arc<Lease>> {
        let mut registry = Self::lock(leases);
        let retention = store.retention()?;
        let epoch = epoch.unwrap_or(retention);
        if epoch < retention {
            return Err(StoreError::BeforeRetention { epoch, retention }.into());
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
