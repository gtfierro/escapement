//! Comparing a new plan with the active one.

use crate::geometry::{Interval, IntervalSet, Time};
use crate::plan::model::{Binding, InstanceId, Plan};
use crate::plan::rows::Rows;
use std::collections::{BTreeMap, BTreeSet};

/// What a new plan does to one instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Class {
    /// Only in the new plan.
    New,
    /// In both, with different definitions.
    Redefined,
    /// In both, with the same definition and different bindings or
    /// activity bounds: what it applies to changed, not what it computes.
    Rebound,
    /// In both, with the same definition and bindings. Its annotations or
    /// its template's annotations may differ.
    Unchanged,
    /// Only in the active plan.
    Removed,
}

/// How a new plan differs from the active one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Comparison {
    /// Every instance of either plan.
    pub instances: BTreeMap<InstanceId, Class>,
    /// Rows of the active plan that the new one lacks, which activation
    /// ends.
    pub ended: Rows,
    /// Rows of the new plan that the active one lacks, which activation
    /// adds.
    pub added: Rows,
    /// Each instance of both plans whose active interval differs: the
    /// active plan's, then the new plan's.
    pub activity: BTreeMap<InstanceId, (Interval, Interval)>,
}

/// Compares `new` with `active`. Neither needs to be valid, but an
/// instance whose template is missing has no definition, so it counts as
/// redefined when it is in both plans.
pub fn compare(active: &Plan, new: &Plan) -> Comparison {
    let (before, after) = (active.rows(), new.rows());
    let (a, b) = (
        |id: &InstanceId| active.digest(id),
        |id: &InstanceId| new.digest(id),
    );
    compare_rows(active, &before, a, new, &after, b)
}

/// [`compare`], given each plan's rows and a way to get each instance's
/// definition digest, so that a caller that keeps them
/// ([`crate::plan::Active`]) does not work them out again.
pub(crate) fn compare_rows<A, B>(
    active: &Plan,
    before: &Rows,
    active_digest: impl Fn(&InstanceId) -> Option<A>,
    new: &Plan,
    after: &Rows,
    new_digest: impl Fn(&InstanceId) -> Option<B>,
) -> Comparison
where
    A: PartialEq<B>,
{
    let ended = before.difference(after);
    let added = after.difference(before);

    let mut changed_bindings: BTreeSet<InstanceId> = BTreeSet::new();
    for row in ended.bindings.iter().chain(&added.bindings) {
        changed_bindings.insert(row.instance_id());
    }
    let ids: BTreeSet<&InstanceId> = active
        .instances
        .keys()
        .chain(new.instances.keys())
        .collect();
    let mut activity = BTreeMap::new();
    let instances = ids
        .into_iter()
        .map(|id| {
            let class = match (active.instances.get(id), new.instances.get(id)) {
                (None, _) => Class::New,
                (_, None) => Class::Removed,
                (Some(was), Some(now)) => {
                    if was.active != now.active {
                        activity.insert(id.clone(), (was.active, now.active));
                    }
                    let rebound = changed_bindings.contains(id) || was.active != now.active;
                    match (active_digest(id), new_digest(id)) {
                        (Some(a), Some(b)) if a == b && rebound => Class::Rebound,
                        (Some(a), Some(b)) if a == b => Class::Unchanged,
                        _ => Class::Redefined,
                    }
                }
            };
            (id.clone(), class)
        })
        .collect();
    Comparison {
        instances,
        ended,
        added,
        activity,
    }
}

impl Comparison {
    /// Whether activation would change no row.
    pub fn is_empty(&self) -> bool {
        self.ended.is_empty() && self.added.is_empty()
    }

    /// The instances of one class.
    pub fn of(&self, class: Class) -> impl Iterator<Item = &InstanceId> {
        self.instances
            .iter()
            .filter(move |(_, c)| **c == class)
            .map(|(id, _)| id)
    }

    /// The anchors of `id` that the new plan makes eligible, and those it
    /// makes ineligible, as its active interval changes. Both empty when it
    /// does not change, or `id` is not in both plans.
    ///
    /// A window newly eligible is evaluated as any dirty window is; one no
    /// longer eligible has its output retracted, without reading its
    /// inputs (`docs/windows.md`, "Activity bounds").
    pub fn reactivated(&self, id: &InstanceId) -> (IntervalSet, IntervalSet) {
        let Some(&(was, now)) = self.activity.get(id) else {
            return (IntervalSet::new(), IntervalSet::new());
        };
        let (was, now) = (IntervalSet::from(was), IntervalSet::from(now));
        (now.subtract(&was), was.subtract(&now))
    }

    /// For each role of `id`, the event times at which its bound streams or
    /// their contexts differ between the plans, when both plans are valid.
    /// At those times and no others the role's (stream, context) pairs
    /// differ. Roles whose bindings did not change are left out.
    ///
    /// For each (role, stream, context), the times are the symmetric
    /// difference of the spans of its ended rows and of its added rows. The
    /// rows the plans share do not change it: a valid plan's bindings of one
    /// stream to one role never overlap, so a shared row's span meets no
    /// ended or added row with the same stream.
    pub fn rebound_spans(&self, id: &InstanceId) -> BTreeMap<String, IntervalSet> {
        type Key<'a> = (&'a str, &'a str, &'a str);
        let mut ended: BTreeMap<Key, IntervalSet> = BTreeMap::new();
        let mut added: BTreeMap<Key, IntervalSet> = BTreeMap::new();
        for (rows, spans) in [(&self.ended, &mut ended), (&self.added, &mut added)] {
            for row in &rows.bindings {
                if row.template == id.template && row.instance == id.key {
                    let key = (row.role.as_str(), row.stream.as_str(), row.context.as_str());
                    spans.entry(key).or_default().insert(row.span());
                }
            }
        }
        let keys: BTreeSet<Key> = ended.keys().chain(added.keys()).copied().collect();
        let mut changed: BTreeMap<String, IntervalSet> = BTreeMap::new();
        let none = IntervalSet::new();
        for key in keys {
            let (e, a) = (
                ended.get(&key).unwrap_or(&none),
                added.get(&key).unwrap_or(&none),
            );
            let differ = e.subtract(a).union(&a.subtract(e));
            if !differ.is_empty() {
                let role = changed.entry(key.0.to_owned()).or_default();
                *role = role.union(&differ);
            }
        }
        changed
    }
}

impl Plan {
    /// The bindings of `id` in effect at `t`, as (role, stream, context).
    pub fn bound_at(&self, id: &InstanceId, t: Time) -> BTreeSet<(&str, &str, &str)> {
        self.bindings_of(id)
            .filter(|b: &&Binding| b.span.contains(t))
            .map(|b| (b.role.as_str(), b.stream.as_str(), b.context.as_str()))
            .collect()
    }
}
