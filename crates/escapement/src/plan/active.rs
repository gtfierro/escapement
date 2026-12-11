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
//!   to build and to free in every epoch that evaluated anything;
//! - the groups instances are visited in ([`Active::groups`]): one
//!   template at one depth of the graph, in an order where every group
//!   comes after those it reads from;
//! - the stream-to-instance index ([`Active::bound`]): each bound stream's
//!   bindings, so that what changed on a stream leads straight to the
//!   instances that read it, without walking every instance.
//!
//! Each is computed at most once per `Active`, by whichever thread asks
//! first; the others wait for it. A store keeps the `Active` for its
//! active plan until a publication activates another
//! ([`crate::store`]'s `Current`), so an epoch that activates nothing
//! reuses all of them.

use crate::exec::Context;
use crate::plan::compare::{Comparison, compare_rows};
use crate::plan::model::{Binding, InstanceId, Plan};
use crate::plan::rows::Rows;
use crate::plan::validate::{Dag, Invalid};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

/// A plan that no longer changes, with its digests, rows and graph worked
/// out once, on first use. Dereferences to the [`Plan`].
pub struct Active {
    plan: Plan,
    digests: OnceLock<BTreeMap<InstanceId, String>>,
    rows: OnceLock<Rows>,
    dag: OnceLock<Result<Dag, Invalid>>,
    groups: OnceLock<Result<Groups, Invalid>>,
    /// Each bound stream's bindings, in the plan's order.
    bound: OnceLock<BTreeMap<String, Vec<Binding>>>,
    /// Each template's context, or `None` for one it cannot build.
    contexts: OnceLock<BTreeMap<String, OnceLock<Option<Context>>>>,
}

/// A plan's instances in the groups they are visited in.
///
/// A group is the instances of one template at one depth of the graph, its
/// longest path from an instance that reads no other. No instance of a
/// group reads another, since that would put them at different depths, so
/// a group's instances can be brought in parallel once every group they
/// read from has had its turn. Groups are ordered by depth, then template,
/// so every group comes after the groups it reads from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Groups {
    /// Each group's instances, each group in the graph's order.
    pub groups: Vec<Vec<InstanceId>>,
    /// For each group, the groups that read from it.
    pub readers: Vec<Vec<usize>>,
    /// Each instance's group.
    pub of: BTreeMap<InstanceId, usize>,
}

impl Groups {
    /// The groups of the instances `dag` orders.
    pub fn new(dag: &Dag) -> Self {
        let mut depth: BTreeMap<&InstanceId, usize> = BTreeMap::new();
        let mut keys: BTreeMap<(usize, &str), Vec<InstanceId>> = BTreeMap::new();
        for id in dag.order() {
            let d = dag
                .sources(id)
                .iter()
                .map(|s| depth[s] + 1)
                .max()
                .unwrap_or(0);
            depth.insert(id, d);
            keys.entry((d, &id.template)).or_default().push(id.clone());
        }
        let groups: Vec<Vec<InstanceId>> = keys.into_values().collect();
        let of: BTreeMap<InstanceId, usize> = groups
            .iter()
            .enumerate()
            .flat_map(|(g, ids)| ids.iter().map(move |id| (id.clone(), g)))
            .collect();
        let readers = groups
            .iter()
            .map(|ids| {
                let readers: BTreeSet<usize> = ids
                    .iter()
                    .flat_map(|id| dag.readers(id))
                    .map(|r| of[r])
                    .collect();
                readers.into_iter().collect()
            })
            .collect();
        Self {
            groups,
            readers,
            of,
        }
    }
}

impl Active {
    /// Holds `plan`. Nothing is worked out yet.
    pub fn new(plan: Plan) -> Self {
        Self {
            plan,
            digests: OnceLock::new(),
            rows: OnceLock::new(),
            dag: OnceLock::new(),
            groups: OnceLock::new(),
            bound: OnceLock::new(),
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
    ///
    /// The first call digests in parallel, unless it is made on one of
    /// rayon's threads: there, waiting for its own parallel work, the
    /// thread could take another job that asks for the digests and blocks
    /// on this same initialization, which never ends. Passes ask once
    /// before their instances' turns, so that the parallel path is the one
    /// taken.
    pub fn digests(&self) -> &BTreeMap<InstanceId, String> {
        self.digests.get_or_init(|| {
            let ids: Vec<&InstanceId> = self.plan.instances.keys().collect();
            let digest = |id: &InstanceId| Some((id.clone(), self.plan.digest(id)?));
            match rayon::current_thread_index() {
                Some(_) => ids.into_iter().filter_map(digest).collect(),
                None => ids.into_par_iter().filter_map(digest).collect(),
            }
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

    /// The groups the plan's instances are visited in ([`Groups`]), worked
    /// out once from its graph. Refused, as [`Active::dag`] is, for a plan
    /// that is not valid.
    pub fn groups(&self) -> Result<&Groups, Invalid> {
        self.groups
            .get_or_init(|| self.dag().map(Groups::new))
            .as_ref()
            .map_err(Clone::clone)
    }

    /// The bindings of `stream`: every instance that reads it, with the
    /// role and the span it reads it in, in the plan's order. Empty for a
    /// stream no instance binds. The first call indexes every binding.
    pub fn bound(&self, stream: &str) -> &[Binding] {
        self.bound
            .get_or_init(|| {
                let mut index: BTreeMap<String, Vec<Binding>> = BTreeMap::new();
                for b in &self.plan.bindings {
                    index.entry(b.stream.clone()).or_default().push(b.clone());
                }
                index
            })
            .get(stream)
            .map_or(&[], Vec::as_slice)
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
