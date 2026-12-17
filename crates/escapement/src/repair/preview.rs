//! What activating a plan would do, counted from the dirty rule and stored
//! extents, without evaluating anything (engine build plan, decision 11).
//!
//! The preview walks the new plan in dependency order. Each instance the
//! activation changes directly gets its reasons ([`Comparison::reasons`])
//! and the anchors whose windows the activation makes dirty: all of them
//! for a new or redefined instance, those whose bindings or eligibility
//! changed for a rebound one. Those anchors are cut down to the instance's
//! activity bounds and to where its driving streams have readings, then
//! counted ([`Counter::count`]) and reported as ranges. Anchors that leave
//! the bounds, and every anchor of a removed instance, are reported
//! separately as the output they retract.
//!
//! An instance downstream of a change is only exposed to it: whether its
//! output changes depends on what the functions return. The preview names
//! the immediate upstream instances it is exposed through and counts none
//! of that work, so it reads nothing beyond extents (`docs/execution.md`,
//! "Other kinds of change").

use crate::geometry::{Anchors, Interval, IntervalSet, Reach, Role, Source, UNBOUNDED_END, Window};
use crate::plan::{Class, InstanceId, Plan, Reads, Reason, compare};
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
///
/// `calculate` and `retract` are anchor ranges: intervals of anchor time,
/// merged where they overlap or touch, each running from its first anchor
/// to one grid step past its last, or one nanosecond past it for instant
/// anchors. Every output row a window anchored in a range owns lies in that
/// range. They describe potential work: a range can span gaps in the data,
/// as the counts can.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstancePreview {
    /// How the activation changes it.
    pub change: Class,
    /// Every part of it the activation changes, for an instance of both
    /// plans; empty otherwise.
    pub reasons: BTreeSet<Reason>,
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
    /// Where the `windows` are anchored.
    pub calculate: IntervalSet,
    /// Where the windows whose stored output the activation removes, with
    /// nothing calculated in their place, are anchored: those that leave
    /// its activity bounds, dirty ones no driving reading reaches any more
    /// (where a binding ended, say), and all of a removed instance's. Only
    /// anchors that own stored output are included.
    pub retract: IntervalSet,
    /// Whether it reads, at any depth, an instance whose output the
    /// activation may change. Whether its own output changes then depends
    /// on what the functions return; its `windows` and `input_rows` do not
    /// count that work.
    pub may_change: bool,
    /// The instances it reads directly whose output the activation may
    /// change, and the removed instances whose output it was bound to:
    /// empty exactly when `may_change` is false. Following these links
    /// upstream leads to the instances the activation changes directly.
    pub affected_by: BTreeSet<InstanceId>,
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
    let mut reasons = comparison.reasons(&active, plan);
    let mut instances = BTreeMap::new();

    // A removed instance retracts its output from every anchor it had.
    for id in comparison.of(Class::Removed) {
        let output_rows = counter.output(&active, id, &Interval::ALL.into())?;
        let retract = counter.retract(&active, id, &active.instances[id].active.into())?;
        instances.insert(
            id.clone(),
            InstancePreview {
                change: Class::Removed,
                reasons: BTreeSet::new(),
                windows: 0,
                input_rows: 0,
                output_rows,
                calculate: IntervalSet::new(),
                retract,
                may_change: false,
                affected_by: BTreeSet::new(),
                within_limits: true,
            },
        );
    }
    // Readers of a removed instance's output lose that input.
    let removed: BTreeMap<&str, &InstanceId> = active
        .outputs()
        .filter(|(_, id, _)| !plan.instances.contains_key(*id))
        .map(|(stream, id, _)| (stream, id))
        .collect();
    // The instances whose output may change: those the activation dirties,
    // and those that read one whose output may change. The dependency
    // order puts each instance after everything it reads, so its sources
    // are settled by the time it is reached.
    let mut changing: BTreeSet<&InstanceId> = BTreeSet::new();
    for id in dag.order() {
        let change = comparison.instances[id];
        let (activated, deactivated) = comparison.reactivated(id);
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
                dirty.union(&activated).union(&deactivated)
            }
            Class::Unchanged | Class::Removed => IntervalSet::new(),
        };
        let (windows, input_rows, anchors) = counter.count(plan, id, &dirty)?;
        let calculate = ranges(&plan.templates[&id.template].window, &anchors);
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
        // The output the activation deletes without calculating anew: that
        // of anchors leaving the instance's bounds, and of dirty anchors no
        // driving reading reaches any more, such as those whose bindings
        // ended. Each has no window to replace its output, so the build
        // only removes it. A redefined instance replaces the output of the
        // anchors it keeps.
        let retract = match change {
            Class::Redefined | Class::Rebound => {
                let unreached = dirty
                    .intersect(&plan.instances[id].active.into())
                    .subtract(&anchors);
                let lost = deactivated.union(&unreached);
                if lost.is_empty() {
                    IntervalSet::new()
                } else {
                    counter.retract(&active, id, &lost)?
                }
            }
            _ => IntervalSet::new(),
        };
        let affected_by: BTreeSet<InstanceId> = dag
            .sources(id)
            .iter()
            .filter(|s| changing.contains(s))
            .chain(
                plan.bindings_of(id)
                    .filter_map(|b| removed.get(b.stream.as_str()).copied()),
            )
            .cloned()
            .collect();
        let may_change = !affected_by.is_empty();
        if windows > 0 || output_rows > 0 || may_change {
            changing.insert(id);
        }
        instances.insert(
            id.clone(),
            InstancePreview {
                change,
                reasons: reasons.remove(id).unwrap_or_default(),
                windows,
                input_rows,
                output_rows,
                calculate,
                retract,
                may_change,
                affected_by,
                within_limits: windows <= limits.windows && input_rows <= limits.input_rows,
            },
        );
    }
    Ok(Preview { base, instances })
}

/// What recomputing a selection would do to each instance it names
/// (`docs/freshness.md`, "Recomputation"), counted without evaluating or
/// writing anything.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecomputePreview {
    /// The published epoch the preview was counted at.
    pub base: Number,
    /// Each instance named.
    pub instances: BTreeMap<InstanceId, RecomputeInstance>,
}

/// What recomputing one instance would do. Sets are anchor ranges, as in
/// [`InstancePreview`]; counts are at most what runs, from stored extents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecomputeInstance {
    /// The ranges, merged, before the active interval cuts them.
    pub requested: IntervalSet,
    /// The anchors the request would force: the ranges within its active
    /// interval. Empty when they miss it, with `skipped` saying so.
    pub effective: IntervalSet,
    /// Why nothing would be forced: it has failed (retry it), or the
    /// ranges miss its active interval.
    pub skipped: Option<String>,
    /// Effective anchors before its frontier, which are built and would be
    /// evaluated again.
    pub reevaluated: IntervalSet,
    /// Effective anchors already pending: past its frontier in a backfill,
    /// or remaining in another recomputation. They are evaluated once, for
    /// every request that wants them.
    pub pending: IntervalSet,
    /// At most how many windows of `reevaluated` exist.
    pub windows: u64,
    /// At most how many windows of `pending` exist.
    pub pending_windows: u64,
    /// At most how many stored rows all those windows read.
    pub input_rows: u64,
    /// How many rows of its stored output those windows own.
    pub output_rows: u64,
    /// It reads its own output: where a result differs, evaluation goes on
    /// past the ranges until results stop changing.
    pub sequential: bool,
    /// The instances that read it, at any depth. Each is evaluated only
    /// where an output it reads changes.
    pub downstream: BTreeSet<InstanceId>,
    /// Whether `windows` and `input_rows` are within one pass's limits.
    /// Build passes split the work by rows, so an instance past them may
    /// still succeed.
    pub within_limits: bool,
}

/// What recomputing `instances` over `ranges` (all of history for `None`)
/// would do, on the published epoch. It runs no function and writes
/// nothing: not the plan, the log, the readings, nor any request's
/// progress. Refused for an instance not in the plan.
pub fn preview_recompute(
    store: &dyn Store,
    limits: &Limits,
    instances: &BTreeSet<InstanceId>,
    ranges: Option<&[Interval]>,
) -> Result<RecomputePreview> {
    let base = store.published()?;
    let plan = store.active(base)?;
    let dag = plan
        .dag()
        .map_err(|e| crate::repair::Error::Invalid(format!("plan: {e}")))?;
    if let Some(id) = instances
        .iter()
        .find(|id| !plan.instances.contains_key(*id))
    {
        return Err(crate::repair::Error::Invalid(format!(
            "{id} is not an instance of the plan"
        )));
    }
    let records = store.maintenance(base)?;
    let forced = store.forced()?;
    let known = store.streams()?.at(base);
    let names: BTreeSet<&str> = instances
        .iter()
        .flat_map(|id| {
            plan.bindings_of(id)
                .map(|b| b.stream.as_str())
                .chain(plan.instances[id].outputs.values().map(String::as_str))
        })
        .collect();
    let ids = names
        .into_iter()
        .filter_map(|n| Some((n, known.id(n)?)))
        .collect();
    let counter = Counter { store, base, ids };
    let requested: IntervalSet = match ranges {
        None => Interval::ALL.into(),
        Some(r) => r.iter().copied().collect(),
    };
    let mut out = BTreeMap::new();
    for id in instances {
        let instance = &plan.instances[id];
        let template = &plan.templates[&id.template];
        let window = template.window;
        let effective = requested.intersect(&instance.active.into());
        let record = records.get(id);
        let skipped = match record.and_then(|r| r.error.as_ref()) {
            Some(crate::series::RecordError::Failed { kind, message, .. }) => Some(format!(
                "it has failed ({kind}: {message}): retry it, then recompute it"
            )),
            None if effective.is_empty() => {
                Some("the ranges are outside its active interval".to_owned())
            }
            None => None,
        };
        let frontier = record.map_or(UNBOUNDED_END, |r| r.frontier);
        let others = forced
            .iter()
            .filter(|((_, i), _)| i == id)
            .fold(IntervalSet::new(), |u, (_, r)| u.union(&r.remaining));
        let stale: IntervalSet = Interval::new(frontier, UNBOUNDED_END).into();
        let (reevaluated, pending) = match skipped {
            Some(_) => (IntervalSet::new(), IntervalSet::new()),
            None => {
                let pending = effective.intersect(&stale.union(&others));
                (effective.subtract(&pending), pending)
            }
        };
        let (windows, rows, reached) = counter.count_carried(&plan, id, &reevaluated, false)?;
        let (pending_windows, pending_rows, pending_reached) =
            counter.count_carried(&plan, id, &pending, false)?;
        let output_rows = counter.output(
            &plan,
            id,
            &anchors::bodies(&window, &reached.union(&pending_reached)),
        )?;
        let sequential = template
            .roles
            .values()
            .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
        let downstream: BTreeSet<InstanceId> =
            crate::repair::build::reachable([id], |i| dag.readers(i))
                .into_iter()
                .filter(|i| *i != id)
                .cloned()
                .collect();
        let input_rows = rows + pending_rows;
        out.insert(
            id.clone(),
            RecomputeInstance {
                requested: requested.clone(),
                effective: ranges_of(&window, &effective),
                skipped,
                reevaluated: ranges_of(&window, &reached),
                pending: ranges_of(&window, &pending_reached),
                windows,
                pending_windows,
                input_rows,
                output_rows,
                sequential,
                downstream,
                within_limits: windows + pending_windows <= limits.windows
                    && input_rows <= limits.input_rows,
            },
        );
    }
    Ok(RecomputePreview {
        base,
        instances: out,
    })
}

/// [`ranges`] for a set that may be unbounded: an open end stays open
/// rather than being enumerated.
fn ranges_of(window: &Window, set: &IntervalSet) -> IntervalSet {
    match set.hull() {
        Some(h) if h.start > crate::geometry::UNBOUNDED_START && h.end < UNBOUNDED_END => {
            ranges(window, set)
        }
        _ => set.clone(),
    }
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
    role: Role,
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

    /// Where `id`'s windows in `plan` anchored in `anchors` own stored
    /// output, as anchor ranges. Each output stream's first and last rows
    /// bound where it has any, so the gaps between are not found.
    fn retract(&self, plan: &Plan, id: &InstanceId, anchors: &IntervalSet) -> Result<IntervalSet> {
        let window = plan.templates[&id.template].window;
        // The anchors whose bodies meet a time are its readers in a role
        // that reads just the body.
        let body = Role {
            reach: Reach::Span {
                before: 0,
                after: 0,
            },
            driving: true,
            source: Source::Bound,
        };
        let mut owners = IntervalSet::new();
        for stream in plan.instances[id].outputs.values() {
            if let Some((_, hull)) =
                self.extent(self.ids.get(stream.as_str()).copied(), Interval::ALL)?
            {
                owners.insert(window.readers(&body, hull));
            }
        }
        Ok(ranges(&window, &anchors.intersect(&owners)))
    }

    /// At most how many windows of `id` the times `dirty` hold, the rows
    /// they read, and the anchor times where driving readings reach them,
    /// which hold every such window. Only anchors in its active interval
    /// count.
    fn count(
        &self,
        plan: &Plan,
        id: &InstanceId,
        dirty: &IntervalSet,
    ) -> Result<(u64, u64, IntervalSet)> {
        self.count_carried(plan, id, dirty, true)
    }

    /// [`Counter::count`], and with `carried` false, only the windows in
    /// `dirty` even for an instance that reads its own output, whose
    /// evaluation goes on past them only while outputs change.
    fn count_carried(
        &self,
        plan: &Plan,
        id: &InstanceId,
        dirty: &IntervalSet,
        carried: bool,
    ) -> Result<(u64, u64, IntervalSet)> {
        if dirty.is_empty() {
            return Ok((0, 0, IntervalSet::new()));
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
        let scope: IntervalSet = match (own && carried, dirty.hull()) {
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
        Ok((windows, rows, anchors))
    }
}

/// The anchors in `set` as anchor ranges ([`InstancePreview`]): on a grid,
/// each interval runs from its first anchor to one step past its last, so
/// neighbouring anchors in separate intervals merge and an interval with
/// no anchor drops out. Instant anchors lie anywhere, so `set` is kept.
fn ranges(window: &Window, set: &IntervalSet) -> IntervalSet {
    let Anchors::Grid { step, .. } = window.anchors() else {
        return set.clone();
    };
    set.iter()
        .filter_map(|i| {
            let anchors = window.anchors_in(*i)?;
            let (first, last) = (anchors.first()?, anchors.last()?);
            Some(Interval::new(first, last.saturating_add(step)))
        })
        .collect()
}

/// The times the windows anchored in `anchors` read for `role`.
fn covered(window: &Window, role: &Role, anchors: &IntervalSet) -> IntervalSet {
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
