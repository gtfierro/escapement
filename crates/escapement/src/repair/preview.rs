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
//! output changes depends on what the functions return. Its **potential**
//! work is counted apart from the direct work ([`Potential`]), by one walk
//! in dependency order shared with [`preview_recompute`]:
//!
//! ```text
//!   direct anchors of U ──bodies──► output times of U that may change
//!        │                                   │
//!        │          readers(window of R, role, times ∩ binding span)
//!        ▼                                   ▼
//!   R's exposure: the union over every changing input, merged once,
//!   carried to the end of time when R reads its own output, cut to its
//!   active interval, less R's own direct anchors ─► counted from extents
//! ```
//!
//! Paths that meet at an instance are merged before counting, and an
//! instance with direct work of its own counts only what lies beyond it,
//! so nothing is counted twice. Counts come from stored extents, so output
//! an upstream instance would write where it has none stored (a new
//! instance, or windows that had none) can make windows the counts do not
//! see: those are flagged `uncertain`. The preview reads nothing beyond
//! extents (`docs/execution.md`, "Other kinds of change").

use crate::geometry::{
    Anchors, Interval, IntervalSet, Reach, Role, Source, Time, UNBOUNDED_END, UNBOUNDED_START,
    Window,
};
use crate::plan::{Class, Dag, InstanceId, Plan, Reads, Reason, compare};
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
    /// The work it may do beyond `calculate` because output it reads may
    /// change: none unless `may_change`.
    pub potential: Potential,
    /// It reads its own output: once a window's result changes, evaluation
    /// goes on past `calculate` and `potential` until results stop
    /// changing, which only the evaluation finds out.
    pub sequential: bool,
    /// The first anchor of `calculate`, `retract` and `potential.anchors`:
    /// the earliest window the activation may change. `None` when none.
    pub earliest: Option<Time>,
}

/// Work an instance may do because output it reads may change: whether it
/// runs, and changes anything, depends on what upstream functions return.
/// Counted from stored extents, like the direct work, and never
/// overlapping it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Potential {
    /// Anchor ranges of the windows that read output that may change,
    /// where stored driving readings reach, less the instance's direct
    /// work. For an instance that reads its own output, they run from the
    /// first such window to the last its driving readings reach.
    pub anchors: IntervalSet,
    /// At most how many windows `anchors` hold.
    pub windows: u64,
    /// At most how many stored rows they read.
    pub input_rows: u64,
    /// An input it is driven by may get output where none is stored now,
    /// so windows may come to exist that no count here sees, direct or
    /// potential.
    pub uncertain: bool,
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
    let mut counter = Counter {
        store,
        base,
        ids,
        whole: BTreeMap::new(),
    };
    // A first deployment often binds thousands of separate probes. Group
    // their whole-stream counts at this preview's epoch. Leave bounded
    // deployments and unchanged instances out to avoid reading cold history.
    let inputs: BTreeSet<_> = comparison
        .of(Class::New)
        .chain(comparison.of(Class::Redefined))
        .filter(|id| plan.instances[*id].active == Interval::ALL)
        .flat_map(|id| {
            plan.bindings_of(id).filter(move |b| {
                b.span == Interval::ALL
                    && plan.templates[&id.template].roles[&b.role].role().driving
            })
        })
        .filter_map(|b| counter.ids.get(b.stream.as_str()).copied())
        .collect();
    counter.prefetch(inputs)?;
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
                potential: Potential::default(),
                sequential: false,
                earliest: None,
            },
        );
    }
    // Readers of a removed instance's output lose that input.
    let removed: BTreeMap<&str, &InstanceId> = active
        .outputs()
        .filter(|(_, id, _)| !plan.instances.contains_key(*id))
        .map(|(stream, id, _)| (stream, id))
        .collect();
    // Where each changing instance's output may change, as times, for the
    // walk downstream: a removed instance's wherever it retracts.
    let mut walk = Walk::default();
    for id in comparison.of(Class::Removed) {
        let window = active.templates[&id.template].window;
        let retract = &instances[id].retract;
        walk.changing(id, output_times(&window, retract), false);
    }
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
        // The direct work's anchors, before extents cut them: the
        // instance's potential work lies outside them.
        let direct = scope(plan, id, &dirty);
        let Exposed {
            potential,
            sequential,
            exposure,
            ..
        } = walk.potential(&counter, plan, &dag, id, &direct, |stream| {
            removed.get(stream).copied()
        })?;
        // Whether it computes output where none is stored, which the
        // extents downstream cannot see.
        let window = plan.templates[&id.template].window;
        let fresh = match (calculate.is_empty(), active.instances.contains_key(id)) {
            (true, _) => false,
            (false, true) => !calculate
                .subtract(&counter.retract(&active, id, &calculate)?)
                .is_empty(),
            (false, false) => true,
        };
        let times = output_times(&window, &calculate.union(&retract).union(&exposure));
        walk.changing(id, times, fresh || potential.uncertain);
        let earliest = (calculate.union(&retract).union(&potential.anchors))
            .hull()
            .map(|h| h.start);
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
                potential,
                sequential,
                earliest,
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
    /// Each instance that reads a named one, at any depth, and may be
    /// evaluated where what it reads changes, merged over every path.
    pub downstream: BTreeMap<InstanceId, Downstream>,
}

/// What a recomputation may make an instance downstream of it do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Downstream {
    /// The windows that read output the recomputation may change.
    pub potential: Potential,
    /// It reads its own output, so evaluation may go on past `potential`
    /// until results stop changing.
    pub sequential: bool,
    /// The first anchor of `potential.anchors`, if any.
    pub earliest: Option<Time>,
    /// The instances it reads directly whose output may change.
    pub via: BTreeSet<InstanceId>,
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
    /// What it may evaluate beyond the ranges: for an instance that reads
    /// its own output, the windows after them, which run while results
    /// differ; for one that reads another named instance, the windows
    /// that read its changed output.
    pub potential: Potential,
    /// The first anchor of `reevaluated`, `pending` and
    /// `potential.anchors`, if any.
    pub earliest: Option<Time>,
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
    // The named instances and every reader of one, at any depth: the walk
    // downstream counts their windows too.
    let reach: BTreeSet<InstanceId> =
        crate::repair::build::reachable(instances.iter(), |i| dag.readers(i))
            .into_iter()
            .cloned()
            .collect();
    let names: BTreeSet<&str> = reach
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
    let counter = Counter {
        store,
        base,
        ids,
        whole: BTreeMap::new(),
    };
    let requested: IntervalSet = match ranges {
        None => Interval::ALL.into(),
        Some(r) => r.iter().copied().collect(),
    };
    let mut out = BTreeMap::new();
    let mut downstream = BTreeMap::new();
    let mut walk = Walk::default();
    for id in dag.order().iter().filter(|i| reach.contains(*i)) {
        if !instances.contains(id) {
            let Exposed {
                potential,
                sequential,
                exposure,
                via,
            } = walk.potential(&counter, &plan, dag, id, &IntervalSet::new(), |_| None)?;
            if exposure.is_empty() {
                continue;
            }
            let window = plan.templates[&id.template].window;
            walk.changing(id, output_times(&window, &exposure), potential.uncertain);
            let earliest = potential.anchors.hull().map(|h| h.start);
            downstream.insert(
                id.clone(),
                Downstream {
                    potential,
                    sequential,
                    earliest,
                    via,
                },
            );
            continue;
        }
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
        let readers: BTreeSet<InstanceId> =
            crate::repair::build::reachable([id], |i| dag.readers(i))
                .into_iter()
                .filter(|i| *i != id)
                .cloned()
                .collect();
        let input_rows = rows + pending_rows;
        // What it may do beyond the ranges: a carry past them, and windows
        // reading another named instance's changed output.
        let direct = reevaluated.union(&pending);
        let Exposed {
            mut potential,
            exposure,
            ..
        } = walk.potential(&counter, &plan, dag, id, &direct, |_| None)?;
        let carry = match (sequential, direct.hull()) {
            (true, Some(h)) => Interval::new(h.start, UNBOUNDED_END)
                .intersect(&instance.active)
                .into(),
            _ => IntervalSet::new(),
        };
        let beyond = carry.subtract(&direct).subtract(&exposure);
        if !beyond.is_empty() {
            let (w, r, more) = counter.count_carried(&plan, id, &beyond, false)?;
            potential.windows += w;
            potential.input_rows += r;
            potential.anchors = potential.anchors.union(&ranges_of(&window, &more));
        }
        let changed = direct.union(&exposure).union(&carry);
        let fresh = !reached
            .union(&pending_reached)
            .subtract(&counter.retract(&plan, id, &reached.union(&pending_reached))?)
            .is_empty();
        walk.changing(
            id,
            output_times(&window, &changed),
            fresh || potential.uncertain,
        );
        let reevaluated = ranges_of(&window, &reached);
        let pending = ranges_of(&window, &pending_reached);
        let earliest = (reevaluated.union(&pending).union(&potential.anchors))
            .hull()
            .map(|h| h.start)
            .filter(|t| *t > UNBOUNDED_START);
        out.insert(
            id.clone(),
            RecomputeInstance {
                requested: requested.clone(),
                effective: ranges_of(&window, &effective),
                skipped,
                reevaluated,
                pending,
                windows,
                pending_windows,
                input_rows,
                output_rows,
                sequential,
                downstream: readers,
                within_limits: windows + pending_windows <= limits.windows
                    && input_rows <= limits.input_rows,
                potential,
                earliest,
            },
        );
    }
    Ok(RecomputePreview {
        base,
        instances: out,
        downstream,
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

/// The walk downstream of a change, in dependency order: for each instance
/// whose output may change, the times it may change at, and whether
/// output may appear where none is stored (see the module overview).
#[derive(Default)]
struct Walk {
    times: BTreeMap<InstanceId, (IntervalSet, bool)>,
}

impl Walk {
    /// Records that `id`'s output may change at `times`, and with `fresh`,
    /// that it may appear where none is stored now. Nothing for no times.
    fn changing(&mut self, id: &InstanceId, times: IntervalSet, fresh: bool) {
        if !times.is_empty() {
            self.times.insert(id.clone(), (times, fresh));
        }
    }

    /// `id`'s exposure to what changes upstream, once every instance it
    /// reads has had its turn, and its potential work beyond its `direct`
    /// anchors. `gone` names the instance whose output a bound stream was,
    /// when the plan no longer has it.
    fn potential<'s>(
        &self,
        counter: &Counter,
        plan: &Plan,
        dag: &Dag,
        id: &InstanceId,
        direct: &IntervalSet,
        gone: impl Fn(&str) -> Option<&'s InstanceId>,
    ) -> Result<Exposed> {
        let template = &plan.templates[&id.template];
        let window = template.window;
        let sequential = template
            .roles
            .values()
            .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
        let mut exposure = IntervalSet::new();
        let mut via = BTreeSet::new();
        let mut fresh = false;
        for b in plan.bindings_of(id) {
            let owner = dag
                .owner(&b.stream)
                .map(|(o, _)| o)
                .or_else(|| gone(&b.stream));
            let Some((owner, (times, new))) = owner.and_then(|o| Some((o, self.times.get(o)?)))
            else {
                continue;
            };
            let role = template.roles[&b.role].role();
            let read = times.intersect(&b.span.into());
            let readers = anchors::readers(&window, &role, &read);
            if readers.is_empty() {
                continue;
            }
            exposure = exposure.union(&readers);
            via.insert(owner.clone());
            // Windows exist only where driving readings do: new output on
            // a driving input can make windows no extent shows.
            fresh |= *new && role.driving;
        }
        // One changed window of an instance that reads its own output can
        // change every later one.
        if sequential && let Some(h) = exposure.hull() {
            exposure = Interval::new(h.start, UNBOUNDED_END).into();
        }
        let exposure = exposure.intersect(&plan.instances[id].active.into());
        let beyond = exposure.subtract(direct);
        let (windows, input_rows, reached) = counter.count_carried(plan, id, &beyond, false)?;
        Ok(Exposed {
            potential: Potential {
                anchors: ranges_of(&window, &reached),
                windows,
                input_rows,
                uncertain: fresh && !exposure.is_empty(),
            },
            sequential,
            exposure,
            via,
        })
    }
}

/// An instance's place in the [`Walk`].
struct Exposed {
    /// Its potential work beyond its direct anchors.
    potential: Potential,
    /// It reads its own output.
    sequential: bool,
    /// The anchors that read output that may change, carried and cut to
    /// its active interval, before its direct anchors and the extents cut
    /// them.
    exposure: IntervalSet,
    /// The instances it reads whose output may change there.
    via: BTreeSet<InstanceId>,
}

/// The anchors an activation evaluates `id` at for `dirty` ones: an
/// instance that reads its own output evaluates every window from its
/// first dirty one. Cut to its active interval.
fn scope(plan: &Plan, id: &InstanceId, dirty: &IntervalSet) -> IntervalSet {
    let own = plan.templates[&id.template]
        .roles
        .values()
        .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
    let scope = match (own, dirty.hull()) {
        (true, Some(h)) => Interval::new(h.start, UNBOUNDED_END).into(),
        _ => dirty.clone(),
    };
    scope.intersect(&plan.instances[id].active.into())
}

/// The times the windows anchored in `anchors` own output in: their
/// bodies. An open end stays open, so that no grid is enumerated to the
/// end of time.
fn output_times(window: &Window, anchors: &IntervalSet) -> IntervalSet {
    let Anchors::Grid { step, .. } = window.anchors() else {
        return anchors.clone();
    };
    anchors
        .iter()
        .filter_map(|i| {
            let first = match i.start {
                UNBOUNDED_START => Some(UNBOUNDED_START),
                s => window
                    .anchors_in(Interval::new(s, s.saturating_add(step)).intersect(i))
                    .and_then(|r| r.first())
                    .map(|a| window.body(a).start),
            };
            let last = match i.end {
                UNBOUNDED_END => Some(UNBOUNDED_END),
                e => window
                    .anchors_in(Interval::new(e.saturating_sub(step), e).intersect(i))
                    .and_then(|r| r.last())
                    .map(|a| window.body(a).end),
            };
            Some(Interval::new(first?, last?)).filter(|i| !i.is_empty())
        })
        .collect()
}

/// Counts from stored extents at the base.
struct Counter<'a> {
    store: &'a dyn Store,
    base: Number,
    /// The bound streams and the active plan's outputs that exist.
    ids: BTreeMap<&'a str, StreamId>,
    /// Missing keys were never queried. A cached None is a known empty stream.
    whole: BTreeMap<StreamId, Option<(u64, Interval)>>,
}

/// A binding as the counts need it.
struct Bound {
    role: Role,
    latest: bool,
    stream: Option<StreamId>,
    span: Interval,
}

impl Counter<'_> {
    /// Limit the size of the SQL stream filter while sharing the snapshot
    /// reconstruction and aggregate across all streams in a batch.
    fn prefetch(&mut self, inputs: BTreeSet<StreamId>) -> Result<()> {
        let inputs: Vec<_> = inputs.into_iter().collect();
        for batch in inputs.chunks(1024) {
            self.whole.extend(batch.iter().map(|&id| (id, None)));
            for e in self
                .store
                .extent(self.base, Some(batch), Interval::ALL, None)?
            {
                self.whole.insert(
                    e.stream,
                    Some((e.count, Interval::new(e.first, e.last.saturating_add(1)))),
                );
            }
        }
        Ok(())
    }

    /// The readings of `stream` in `interval`, and their first and last.
    fn extent(
        &self,
        stream: Option<StreamId>,
        interval: Interval,
    ) -> Result<Option<(u64, Interval)>> {
        let Some(stream) = stream.filter(|_| !interval.is_empty()) else {
            return Ok(None);
        };
        // A hull gives exact counts for a covering or disjoint interval.
        // Partial overlaps still need the store, since readings can have gaps.
        if let Some(entry) = self.whole.get(&stream) {
            let Some((_, hull)) = entry else {
                return Ok(None);
            };
            let overlap = hull.intersect(&interval);
            if overlap.is_empty() {
                return Ok(None);
            }
            if overlap == *hull {
                return Ok(*entry);
            }
        }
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
        let scope = match carried {
            true => scope(plan, id, dirty),
            false => dirty.intersect(&plan.instances[id].active.into()),
        };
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
