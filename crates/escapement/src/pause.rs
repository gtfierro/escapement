//! Paused templates (`docs/freshness.md`, "Pausing"): which templates the
//! evaluator must not evaluate, and which passes in flight still might.
//!
//! A pause is a request in the log ([`crate::series::Request::Pause`]),
//! applied by a source epoch that writes it to the store's `pauses` table.
//! The store is what survives a restart; this registry is what the passes
//! consult while the engine runs. The driver updates it once the epoch
//! that applied a pause or resume has committed, and the engine loads it
//! from the store before the evaluator starts, so no pass runs before a
//! pause a committed epoch holds.
//!
//! Every turn of a pass asks the registry first ([`Admitted::admit`]). A
//! paused template's turns are refused, so a pass in flight starts no new
//! evaluation for it from the moment the pause applies. The registry counts,
//! per template, the passes that admitted one of its turns and have not yet
//! committed or ended: while any remain, the pause is `Pausing`; once none
//! does, nothing of the template is evaluating or waiting to publish, and
//! it is `Paused`.
//!
//! ```text
//!   driver     applies Pause(t) ─► commits epoch E ─► Pauses::apply
//!   pass       turn of t/k ─► Admitted::admit(t) ─► refused once paused
//!   pass ends  commit or drop ─► Admitted dropped ─► busy[t] -= 1 ─► notify
//!   status     paused and busy[t] == 0 ─► Paused, else Pausing
//! ```

use crate::series::Epoch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

/// Whether a pause has taken full effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PauseState {
    /// Paused, while a pass that admitted one of its turns before the pause
    /// applied has yet to commit or end.
    Pausing,
    /// Paused, and nothing of the template evaluating or unpublished.
    Paused,
}

/// A paused template: since when, and whether the pause has taken effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PauseStatus {
    /// The epoch that applied the pause.
    pub since: Epoch,
    /// [`PauseState::Pausing`] or [`PauseState::Paused`].
    pub state: PauseState,
}

#[derive(Default)]
struct Registry {
    /// Each paused template, with the epoch that applied its pause.
    paused: BTreeMap<String, Epoch>,
    /// For each template, the passes in flight that admitted a turn of it.
    busy: BTreeMap<String, usize>,
}

/// The paused templates, and the passes in flight that may still evaluate
/// a template, shared by the driver, the evaluator and the engine.
#[derive(Default)]
pub struct Pauses {
    registry: Mutex<Registry>,
    changed: Condvar,
}

impl Pauses {
    /// A registry of the templates `paused`, each with the epoch that
    /// applied its pause, as the store holds them at opening.
    pub fn new(paused: BTreeMap<String, Epoch>) -> Self {
        Self {
            registry: Mutex::new(Registry {
                paused,
                busy: BTreeMap::new(),
            }),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the pauses an epoch committed: `Some(epoch)` pauses a
    /// template from that epoch, `None` ends its pause.
    pub fn apply(&self, changes: &BTreeMap<String, Option<Epoch>>) {
        if changes.is_empty() {
            return;
        }
        let mut registry = self.lock();
        for (template, since) in changes {
            match since {
                Some(epoch) => {
                    registry.paused.entry(template.clone()).or_insert(*epoch);
                }
                None => {
                    registry.paused.remove(template);
                }
            }
        }
        drop(registry);
        self.changed.notify_all();
    }

    /// Whether `template` is paused.
    pub fn is_paused(&self, template: &str) -> bool {
        self.lock().paused.contains_key(template)
    }

    /// The paused templates.
    pub fn paused(&self) -> BTreeSet<String> {
        self.lock().paused.keys().cloned().collect()
    }

    /// Each paused template's status.
    pub fn status(&self) -> BTreeMap<String, PauseStatus> {
        let registry = self.lock();
        registry
            .paused
            .iter()
            .map(|(t, since)| (t.clone(), status(&registry, t, *since)))
            .collect()
    }

    /// Waits until `template` is [`PauseState::Paused`] or no longer
    /// paused, or until `deadline`. Returns its status then: `None` when it
    /// is not paused.
    pub fn wait(&self, template: &str, deadline: Instant) -> Option<PauseStatus> {
        let mut registry = self.lock();
        loop {
            let found = registry
                .paused
                .get(template)
                .map(|since| status(&registry, template, *since));
            let now = Instant::now();
            if !matches!(found, Some(s) if s.state == PauseState::Pausing) || now >= deadline {
                return found;
            }
            registry = self
                .changed
                .wait_timeout(registry, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// A pass's admissions, released when it is dropped: after the pass
    /// commits, or when it ends without committing.
    pub fn admitting(self: &Arc<Self>) -> Admitted {
        Admitted {
            pauses: Arc::clone(self),
            templates: Mutex::new(BTreeSet::new()),
        }
    }
}

fn status(registry: &Registry, template: &str, since: Epoch) -> PauseStatus {
    let state = match registry.busy.get(template).copied().unwrap_or(0) {
        0 => PauseState::Paused,
        _ => PauseState::Pausing,
    };
    PauseStatus { since, state }
}

/// The templates one pass admitted turns of, counted as busy in the
/// registry until the pass is dropped.
pub struct Admitted {
    pauses: Arc<Pauses>,
    templates: Mutex<BTreeSet<String>>,
}

impl Admitted {
    /// Whether a turn of `template` may run in this pass: false once the
    /// template is paused. The first turn admitted counts the pass as busy
    /// with the template, under the registry's lock, so a pause applied
    /// after it reads `Pausing` until the pass is dropped.
    pub fn admit(&self, template: &str) -> bool {
        let mut registry = self.pauses.lock();
        if registry.paused.contains_key(template) {
            return false;
        }
        let mut templates = self.templates.lock().unwrap_or_else(|e| e.into_inner());
        if templates.insert(template.to_owned()) {
            *registry.busy.entry(template.to_owned()).or_default() += 1;
        }
        true
    }

    /// The paused templates now.
    pub fn paused(&self) -> BTreeSet<String> {
        self.pauses.paused()
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        let templates = std::mem::take(self.templates.get_mut().unwrap_or_else(|e| e.into_inner()));
        if templates.is_empty() {
            return;
        }
        let mut registry = self.pauses.lock();
        for t in templates {
            if let Some(n) = registry.busy.get_mut(&t) {
                *n -= 1;
                if *n == 0 {
                    registry.busy.remove(&t);
                }
            }
        }
        drop(registry);
        self.pauses.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_pause_drains_the_passes_that_admitted_it() {
        let pauses = Arc::new(Pauses::default());
        let pass = pauses.admitting();
        assert!(pass.admit("t"));
        assert!(pass.admit("t"));
        pauses.apply(&[("t".to_owned(), Some(4))].into());
        // The pass in flight admits no more turns, and holds `Pausing`.
        assert!(!pass.admit("t"));
        assert!(pass.admit("u"));
        assert_eq!(pauses.status()["t"].state, PauseState::Pausing);
        let soon = Instant::now() + Duration::from_millis(10);
        assert_eq!(pauses.wait("t", soon).unwrap().state, PauseState::Pausing);
        drop(pass);
        let status = pauses.status()["t"];
        assert_eq!((status.since, status.state), (4, PauseState::Paused));
        // A pass begun after the pause never counts.
        let later = pauses.admitting();
        assert!(!later.admit("t"));
        assert_eq!(pauses.status()["t"].state, PauseState::Paused);
        // Pausing again keeps the first epoch; resuming ends it.
        pauses.apply(&[("t".to_owned(), Some(9))].into());
        assert_eq!(pauses.status()["t"].since, 4);
        pauses.apply(&[("t".to_owned(), None)].into());
        assert!(pauses.status().is_empty());
        assert!(later.admit("t"));
        assert_eq!(pauses.wait("t", Instant::now()), None);
    }
}
