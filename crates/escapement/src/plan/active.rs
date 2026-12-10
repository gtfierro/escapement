//! A plan shared between epochs, with what is worked out from it kept.
//!
//! An epoch reads the plan active at its base, the plans at its records'
//! cuts, and compares them. At Eichler's 30,079 instances copying a plan
//! took 90 ms and freeing the copies longer, every epoch, and each
//! definition digest re-serializes and hashes the instance's definition.
//!
//! An [`Active`] owns a plan that can no longer change: it is only ever
//! reached through `&` (stores hand it out behind `Arc`), so what it works
//! out on first use stays true for as long as it lives:
//!
//! - every instance's definition digest ([`Active::digest`]);
//! - the plan's rows ([`Active::rows`]), which [`compare_active`] diffs;
//! - its validation and graph ([`Active::dag`]);
//! - each template's execution context ([`Active::context`]): every
//!   instance's parameters, outputs and bindings, and the JSON and digest
//!   a worker is sent, which at 30,079 instances took tens of milliseconds
//!   to build and to free in every epoch that evaluated anything.
//!
//! Each is computed at most once per `Active`, by whichever thread asks
//! first; the others wait for it. A store keeps the `Active` for its
//! active plan until a publication activates another
//! ([`crate::store`]'s `Current`), so an epoch that activates nothing
//! reuses all of them.

use crate::exec::Context;
use crate::plan::compare::{Comparison, compare_rows};
use crate::plan::model::{InstanceId, Plan};
use crate::plan::rows::Rows;
use crate::plan::validate::{Dag, Invalid};
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::sync::OnceLock;

/// A plan that no longer changes, with its digests, rows and graph worked
/// out once, on first use. Dereferences to the [`Plan`].
pub struct Active {
    plan: Plan,
    digests: OnceLock<BTreeMap<InstanceId, String>>,
    rows: OnceLock<Rows>,
    dag: OnceLock<Result<Dag, Invalid>>,
    /// Each template's context, or `None` for one it cannot build.
    contexts: OnceLock<BTreeMap<String, OnceLock<Option<Context>>>>,
}

impl Active {
    /// Holds `plan`. Nothing is worked out yet.
    pub fn new(plan: Plan) -> Self {
        Self {
            plan,
            digests: OnceLock::new(),
            rows: OnceLock::new(),
            dag: OnceLock::new(),
            contexts: OnceLock::new(),
        }
    }

    /// The plan.
    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// The definition digest of `id`, as [`Plan::digest`] gives it. The
    /// first call digests every instance, in parallel; later calls look it
    /// up.
    pub fn digest(&self, id: &InstanceId) -> Option<&str> {
        self.digests().get(id).map(String::as_str)
    }

    /// Every instance's definition digest.
    pub fn digests(&self) -> &BTreeMap<InstanceId, String> {
        self.digests.get_or_init(|| {
            let ids: Vec<&InstanceId> = self.plan.instances.keys().collect();
            ids.into_par_iter()
                .filter_map(|id| Some((id.clone(), self.plan.digest(id)?)))
                .collect()
        })
    }

    /// The plan as rows of the three tables, as [`Plan::rows`] gives them.
    pub fn rows(&self) -> &Rows {
        self.rows.get_or_init(|| self.plan.rows())
    }

    /// [`Plan::validate`], worked out once.
    pub fn dag(&self) -> Result<&Dag, Invalid> {
        self.dag
            .get_or_init(|| self.plan.validate())
            .as_ref()
            .map_err(Clone::clone)
    }

    /// The execution context of `template`, as [`Context::new`] builds it,
    /// built on its first use: a template none of whose instances runs is
    /// never serialized. `None` when the plan has no such template, or
    /// [`Context::new`] refuses it, which it does not for a valid plan.
    pub fn context(&self, template: &str) -> Option<&Context> {
        let contexts = self.contexts.get_or_init(|| {
            self.plan
                .templates
                .keys()
                .map(|t| (t.clone(), OnceLock::new()))
                .collect()
        });
        contexts
            .get(template)?
            .get_or_init(|| Context::new(&self.plan, template).ok())
            .as_ref()
    }
}

impl std::ops::Deref for Active {
    type Target = Plan;

    fn deref(&self) -> &Plan {
        &self.plan
    }
}

impl std::fmt::Debug for Active {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.plan.fmt(f)
    }
}

impl PartialEq for Active {
    /// Equal plans; what was worked out from them does not count.
    fn eq(&self, other: &Self) -> bool {
        self.plan == other.plan
    }
}

/// [`crate::plan::compare`] of two held plans, from their kept rows and
/// digests: neither plan is serialized again.
pub fn compare_active(active: &Active, new: &Active) -> Comparison {
    compare_rows(
        active,
        active.rows(),
        |id| active.digest(id),
        new,
        new.rows(),
        |id| new.digest(id),
    )
}
