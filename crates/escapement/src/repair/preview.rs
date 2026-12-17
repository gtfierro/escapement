//! What activating a plan would do, counted from the dirty rule and stored
//! extents, without evaluating anything (engine build plan, decision 11).

use crate::geometry::{Anchors, Interval, IntervalSet, Reach, UNBOUNDED_END, Window};
use crate::plan::{Class, InstanceId, Plan, Reads, compare};
use crate::repair::{Limits, Number, Result, anchors};
use crate::series::{Store, StreamId};
use std::collections::{BTreeMap, BTreeSet};

/// What activating a plan would do to each instance of the active plan or
/// of the new one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Preview {
    /// The published epoch the preview was counted at.
    pub base: Number,
    /// Every instance of either plan.
    pub instances: BTreeMap<InstanceId, InstancePreview>,
}

/// What activating a plan would do to one instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstancePreview {
    /// How the activation changes it.
    pub change: Class,
    /// At most how many windows the activation itself makes dirty: the
    /// anchors of the dirty times that driving readings can reach. A grid
    /// window with no driving reading does not exist, which only the
    /// evaluation finds out.
    pub windows: u64,
    /// At most how many stored rows those windows read.
    pub input_rows: u64,
    /// How many rows of its stored output the dirty windows own: at most
    /// what the activation replaces or retracts. All of it, for an instance
    /// redefined or removed.
    pub output_rows: u64,
    /// Whether it reads, at any depth, an instance whose output the
    /// activation may change. Whether its own output changes then depends
    /// on what the functions return; its `windows` and `input_rows` do not
    /// count that work.
    pub may_change: bool,
    /// Whether the counts are within the epoch's limits. The counts are
    /// bounds, so an instance outside them may still succeed.
    pub within_limits: bool,
}

/// What activating `plan` on the published epoch would do. It runs no
/// function and writes nothing.
pub fn preview(store: &dyn Store, limits: &Limits, plan: &Plan) -> Result<Preview> {
    let base = store.published()?;
    let active = store.plan(base)?;
    let comparison = compare(&active, plan);
    let dag = plan
        .validate()
        .map_err(|e| crate::repair::Error::Invalid(format!("plan: {e}")))?;
    let names: Vec<&str> = plan
        .instances
        .keys()
        .flat_map(|id| plan.bindings_of(id).map(|b| b.stream.as_str()))
        .chain(active.outputs().map(|(stream, _, _)| stream))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let known = store.streams()?.at(base);
    let ids: BTreeMap<&str, StreamId> = names
        .iter()
        .filter_map(|n| Some((*n, known.id(n)?)))
        .collect();
    let counter = Counter { store, base, ids };

    let mut instances = BTreeMap::new();
    for (id, class) in &comparison.instances {
        if *class == Class::Removed {
            let output_rows = counter.output(&active, id, &Interval::ALL.into())?;
            instances.insert(
                id.clone(),
                InstancePreview {
                    change: Class::Removed,
                    windows: 0,
                    input_rows: 0,
                    output_rows,
                    may_change: false,
                    within_limits: true,
                },
            );
        }
    }
    // An instance's output may change when the activation dirties it, when
    // it is removed, or when it reads one whose output may change.
    let removed: BTreeSet<&str> = active
        .instances
        .iter()
        .filter(|(id, _)| !plan.instances.contains_key(*id))
        .flat_map(|(_, i)| i.outputs.values().map(String::as_str))
        .collect();
    let mut changing: BTreeSet<&InstanceId> = BTreeSet::new();
    for id in dag.order() {
        let change = comparison.instances[id];
        let dirty = match change {
            Class::New | Class::Redefined => Interval::ALL.into(),
            Class::Rebound => {
                let template = &plan.templates[&id.template];
                let window = template.window;
                let mut dirty = IntervalSet::new();
                for (role, spans) in comparison.rebound_spans(id) {
                    let role = template.roles[&role].role();
                    dirty = dirty.union(&anchors::readers(&window, &role, &spans));
                }
                // Anchors whose eligibility changes: those newly eligible
                // are counted as windows, those no longer eligible as the
                // output they retract.
                let (activated, deactivated) = comparison.reactivated(id);
                dirty.union(&activated).union(&deactivated)
            }
            Class::Unchanged | Class::Removed => IntervalSet::new(),
        };
        let (windows, input_rows) = counter.count(plan, id, &dirty)?;
        // What the dirty anchors own of the output, as the active plan
        // stored it.
        let output_rows = match change {
            Class::New | Class::Unchanged | Class::Removed => 0,
            Class::Redefined => counter.output(&active, id, &Interval::ALL.into())?,
            Class::Rebound => {
                let window = plan.templates[&id.template].window;
                counter.output(&active, id, &anchors::bodies(&window, &dirty))?
            }
        };
        let may_change = dag.sources(id).iter().any(|s| changing.contains(s))
            || plan
                .bindings_of(id)
                .any(|b| removed.contains(b.stream.as_str()));
        if windows > 0 || output_rows > 0 || may_change {
            changing.insert(id);
        }
        instances.insert(
            id.clone(),
            InstancePreview {
                change,
                windows,
                input_rows,
                output_rows,
                may_change,
                within_limits: windows <= limits.windows && input_rows <= limits.input_rows,
            },
        );
    }
    Ok(Preview { base, instances })
}

/// Counts from stored extents at the base.
struct Counter<'a> {
    store: &'a dyn Store,
    base: Number,
    /// The bound streams and the active plan's outputs that exist.
    ids: BTreeMap<&'a str, StreamId>,
}

/// A binding as the counts need it.
struct Bound {
    role: crate::geometry::Role,
    latest: bool,
    stream: Option<StreamId>,
    span: Interval,
}

impl Counter<'_> {
    /// The readings of `stream` in `interval`, and their first and last.
    fn extent(
        &self,
        stream: Option<StreamId>,
        interval: Interval,
    ) -> Result<Option<(u64, Interval)>> {
        let Some(stream) = stream.filter(|_| !interval.is_empty()) else {
            return Ok(None);
        };
        let found = self
            .store
            .extent(self.base, Some(&[stream]), interval, None)?;
        Ok(found
            .first()
            .map(|e| (e.count, Interval::new(e.first, e.last.saturating_add(1)))))
    }

    /// The rows `id`'s output in `plan` has in `set`.
    fn output(&self, plan: &Plan, id: &InstanceId, set: &IntervalSet) -> Result<u64> {
        let mut rows = 0;
        for stream in plan.instances[id].outputs.values() {
            for i in set.iter() {
                let found = self.extent(self.ids.get(stream.as_str()).copied(), *i)?;
                rows += found.map_or(0, |(count, _)| count);
            }
        }
        Ok(rows)
    }

    /// At most how many windows of `id` the times `dirty` hold, and the
    /// rows they read. Only anchors in its active interval count.
    fn count(&self, plan: &Plan, id: &InstanceId, dirty: &IntervalSet) -> Result<(u64, u64)> {
        if dirty.is_empty() {
            return Ok((0, 0));
        }
        let template = &plan.templates[&id.template];
        let window = template.window;
        let bound: Vec<Bound> = plan
            .bindings_of(id)
            .map(|b| {
                let spec = &template.roles[&b.role];
                Bound {
                    role: spec.role(),
                    latest: matches!(spec.reach, Reach::Latest { .. }),
                    stream: self.ids.get(b.stream.as_str()).copied(),
                    span: b.span,
                }
            })
            .collect();
        // An instance that reads its own output evaluates every window
        // from its first dirty one.
        let own = template
            .roles
            .values()
            .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
        let scope: IntervalSet = match (own, dirty.hull()) {
            (true, Some(h)) => Interval::new(h.start, UNBOUNDED_END).into(),
            _ => dirty.clone(),
        };
        let scope = scope.intersect(&plan.instances[id].active.into());
        // The anchors driving readings reach, as intervals of anchor time,
        // and how many there are at most.
        let mut reached = IntervalSet::new();
        let mut instants = 0;
        for b in bound.iter().filter(|b| b.role.driving) {
            match window.anchors() {
                Anchors::Instant => {
                    for i in scope.intersect(&b.span.into()).iter() {
                        if let Some((count, hull)) = self.extent(b.stream, *i)? {
                            instants += count;
                            reached.insert(hull);
                        }
                    }
                }
                Anchors::Grid { .. } => {
                    if let Some((_, hull)) = self.extent(b.stream, b.span)? {
                        reached.insert(window.readers(&b.role, hull));
                    }
                }
            }
        }
        let anchors = scope.intersect(&reached);
        let windows = match window.anchors() {
            Anchors::Instant => instants,
            Anchors::Grid { .. } => anchors
                .iter()
                .map(|i| window.anchors_in(*i).map_or(0, |r| r.len()))
                .sum(),
        };
        // Each binding's rows: those in what the windows read.
        let mut rows = 0;
        for b in &bound {
            let mut found = 0;
            for i in covered(&window, &b.role, &anchors)
                .intersect(&b.span.into())
                .iter()
            {
                found += self.extent(b.stream, *i)?.map_or(0, |(count, _)| count);
            }
            rows += if b.latest { found.min(windows) } else { found };
        }
        Ok((windows, rows))
    }
}

/// The times the windows anchored in `anchors` read for `role`.
fn covered(window: &Window, role: &crate::geometry::Role, anchors: &IntervalSet) -> IntervalSet {
    anchors
        .iter()
        .filter_map(|i| {
            let (first, last) = match window.anchors() {
                Anchors::Instant => (i.start, i.end.checked_sub(1)?),
                Anchors::Grid { .. } => {
                    let range = window.anchors_in(*i)?;
                    (range.first()?, range.last()?)
                }
            };
            Some(Interval::new(
                window.reads(role, first).start,
                window.reads(role, last).end,
            ))
        })
        .filter(|i| !i.is_empty())
        .collect()
}
