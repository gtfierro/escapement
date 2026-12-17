//! Comparing a new plan with the active one.

use crate::geometry::{Interval, IntervalSet, Time};
use crate::plan::model::{Binding, InstanceId, Plan, Template};
use crate::plan::rows::{BindingRow, Rows};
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

/// One part of an instance that a new plan changes. An instance of both
/// plans is [`Class::Redefined`] when any of the first five apply, and
/// otherwise [`Class::Rebound`] when either of the last two does; several
/// can apply at once ([`Comparison::reasons`]).
///
/// The engine compares what the plans hold and nothing more. A caller that
/// generates its function's module from the rest of the template, as a
/// wrapper that embeds the window, changes [`Reason::Function`] along with
/// whatever it embeds; only the caller can tell those apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reason {
    /// The template's function: its module, name or digest.
    Function,
    /// The template's window.
    Window,
    /// The template's roles: a role added or removed, or its reach, whether
    /// it drives, or what it reads.
    Roles,
    /// The instance's parameters.
    Parameters,
    /// The template's ports, or the streams the instance outputs to.
    Outputs,
    /// The instance's bindings.
    Bindings,
    /// The instance's activity bounds.
    Activity,
}

impl Reason {
    /// The reason's name in the bindings and the documentation, such as
    /// `"function_changed"`.
    pub const fn name(self) -> &'static str {
        match self {
            Reason::Function => "function_changed",
            Reason::Window => "window_changed",
            Reason::Roles => "roles_changed",
            Reason::Parameters => "parameters_changed",
            Reason::Outputs => "outputs_changed",
            Reason::Bindings => "bindings_changed",
            Reason::Activity => "activity_changed",
        }
    }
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

    /// Every reason that applies to each instance of both plans, given the
    /// plans this comparison was made from. An instance left out, or with
    /// no reasons, is unchanged, new or removed.
    ///
    /// The reasons follow the fields [`Plan::definition`] digests, so an
    /// instance has a definition reason exactly when it is
    /// [`Class::Redefined`], except that a plan with an instance but not
    /// its template gives every template reason. Bindings and activity are
    /// reported for a redefined instance too: activation applies them as
    /// well, and a caller explaining the change needs them.
    pub fn reasons(&self, active: &Plan, new: &Plan) -> BTreeMap<InstanceId, BTreeSet<Reason>> {
        // One pass over the changed binding rows, rather than one per
        // instance.
        let rebound: BTreeSet<InstanceId> = self
            .ended
            .bindings
            .iter()
            .chain(&self.added.bindings)
            .map(|row| row.instance_id())
            .collect();
        let mut reasons = BTreeMap::new();
        for (id, was) in &active.instances {
            let Some(now) = new.instances.get(id) else {
                continue;
            };
            let (a, b) = (
                active.templates.get(&id.template),
                new.templates.get(&id.template),
            );
            // A missing template differs in every field.
            let differ =
                |f: fn(&Template, &Template) -> bool| a.zip(b).is_none_or(|(a, b)| f(a, b));
            let changes = [
                (Reason::Function, differ(|a, b| a.function != b.function)),
                (Reason::Window, differ(|a, b| a.window != b.window)),
                (Reason::Roles, differ(|a, b| a.roles != b.roles)),
                (Reason::Parameters, was.parameters != now.parameters),
                (
                    Reason::Outputs,
                    differ(|a, b| a.ports != b.ports) || was.outputs != now.outputs,
                ),
                (Reason::Bindings, rebound.contains(id)),
                (Reason::Activity, self.activity.contains_key(id)),
            ];
            let found = changes
                .into_iter()
                .filter_map(|(reason, changed)| changed.then_some(reason))
                .collect();
            reasons.insert(id.clone(), found);
        }
        reasons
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
        // Rows sort by template and instance first, so `id`'s rows are one
        // range: reading only it keeps a preview of many rebound instances
        // linear in the rows that changed.
        let first = BindingRow {
            template: id.template.clone(),
            instance: id.key.clone(),
            role: String::new(),
            stream: String::new(),
            valid_from: None,
            valid_to: None,
            context: String::new(),
        };
        for (rows, spans) in [(&self.ended, &mut ended), (&self.added, &mut added)] {
            let rows = rows.bindings.range(&first..);
            for row in rows.take_while(|r| r.template == id.template && r.instance == id.key) {
                let key = (row.role.as_str(), row.stream.as_str(), row.context.as_str());
                spans.entry(key).or_default().insert(row.span());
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
