//! One instance brought from its cut to a pass's read point `H`: the dirty
//! rule, its runs, and the comparison of their results with storage.
//!
//! An instance's cut is where its stored output stands: the cursor `G` and
//! the plan then for one with no record, and its record's `reflects` and
//! `definition` otherwise. The windows that may differ between the cut and
//! `H` are dirty; they are read, sent to the executor, and what comes back
//! replaces the stored output in the pass's overlay.
//!
//! A record splits the output at its frontier (`series::maintenance`).
//! Windows before it are built, current at `G`; the rest are stale, and
//! wait for build passes. A turn is one of two kinds:
//!
//! ```text
//!   live pass    windows before min(frontier, cap): the live work since G
//!                a new or redefined instance: a record, frontier START
//!                work that does not fit the pass budget: frontier back to
//!                its earliest dirty window, nothing read; for an own-ports
//!                carry, back to where the budget ran out
//!   build pass   a slice [frontier, end): every window when the record's
//!                definition is not current, else those whose inputs
//!                changed since `reflects`; frontier = end
//! ```
//!
//! The budget (`repair::Budget`, section 4 of the design), which bounds
//! what a pass reads, is checked when a turn begins and, for an instance that reads alone, again with a count
//! of what it would read before it reads it ([`Work::fit`]).
//!
//! The cap ([`cap`]) keeps a reader behind its inputs' frontiers: no
//! window before it reads an input's stale side (`docs/freshness.md`,
//! "Holds"). A failure moves the frontier back,
//! or in a slice keeps it: to the first anchor that failed when the
//! function named its windows, keeping the windows before it, and
//! otherwise to the first dirty anchor (a live turn) or the slice's start,
//! keeping nothing (section 7).

use crate::exec::{Context, Executor, FailureKind, InputRow, Outcome, OutputRow, Run, WindowRef};
use crate::geometry::{
    Anchors, Interval, IntervalSet, Reach, Role, Time, UNBOUNDED_END, UNBOUNDED_START, Window,
};
use crate::plan::{Active, Class, Comparison, Dag, InstanceId, Reads, Template};
use crate::repair::prefetch::Wanted;
use crate::repair::{
    Budget, Clock, Error, Gate, InstanceReport, Number, Part, Progress, Result, Settings, Status,
    building,
};
use crate::repair::{anchors, build};
use crate::series::view;
use crate::series::{
    Changes, Edge, End, Op, Reading, Record, RecordError, Records, Store, StreamId, Value,
    by_stream,
};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

/// What every instance's task in a pass shares.
pub(crate) struct Shared<'a> {
    /// Where every read goes: a `PassStore`, which answers reads at `base`
    /// with sources there and derived streams at the published epoch.
    pub store: &'a dyn Store,
    pub executor: &'a dyn Executor,
    pub settings: &'a Settings,
    /// The read point `H`: the epoch the pass reads at and its overlay is
    /// on top of. `G` itself in a build pass.
    pub base: Number,
    /// The cursor `G`: the cut of every instance with no record.
    pub cursor: Number,
    /// The plan at the cursor.
    pub base_plan: &'a Active,
    /// The plan at the read point.
    pub plan: &'a Active,
    pub dag: &'a Dag,
    /// The records, as the last pass and activations left them.
    pub records: &'a Records,
    pub retry: &'a BTreeSet<InstanceId>,
    /// Every stream, looked up by name.
    pub streams: &'a crate::series::Streams,
    /// How the plan at the read point differs from the plan at each cut,
    /// by the cut's epoch.
    pub comparisons: &'a BTreeMap<Number, std::sync::Arc<Comparison>>,
    /// In a build pass, the slice of each root it chose; `None` in a live
    /// pass.
    pub slices: Option<&'a BTreeMap<InstanceId, Slice>>,
    /// In a build pass, the anchors each instance's recomputation rows
    /// still force, those applied at or before the cursor: a slice
    /// evaluates the ones it reaches whether or not anything changed.
    /// Empty in a live pass.
    pub forced: &'a BTreeMap<InstanceId, IntervalSet>,
    /// In a build pass, the forced anchors before its frontier that each
    /// root chosen for them evaluates, as live work on its built side
    /// ([`live`]). Empty in a live pass.
    pub chunks: &'a BTreeMap<InstanceId, IntervalSet>,
    /// Where the time goes.
    pub clock: &'a Clock,
    /// Optional live progress counters updated as instances finish.
    pub progress: Option<&'a Progress>,
    /// What the pass has charged to its budget.
    pub budget: &'a Budget,
    /// In a build pass, the places its runs take with the build workers;
    /// `None` in a live pass, whose runs go to the live workers at once.
    pub gate: Option<&'a Gate>,
    /// Which templates the pass must not evaluate.
    pub paused: Paused<'a>,
}

/// The templates a pass must not evaluate (`docs/freshness.md`,
/// "Pausing"): those paused when it was planned, and in an engine, those
/// paused since, which its registry ([`crate::pause`]) knows as soon as
/// the epoch that paused them commits.
pub(crate) struct Paused<'a> {
    /// Paused as of the memory the pass was planned from.
    pub planned: &'a BTreeSet<String>,
    /// The pass's admissions in the engine's registry; `None` outside an
    /// engine.
    pub admitted: Option<&'a crate::pause::Admitted>,
}

impl Paused<'_> {
    /// Whether a turn of `template` must evaluate nothing. A turn that
    /// may is admitted: the registry counts the pass as busy with the
    /// template until it commits or ends.
    pub fn holds(&self, template: &str) -> bool {
        self.planned.contains(template) || self.admitted.is_some_and(|a| !a.admit(template))
    }
}

/// A build pass's slice of one instance (section 5 of the design): the
/// anchors in `[start, stop)` are evaluated, and once they are the
/// frontier moves to `end`. `frontier <= start <= stop <= end`.
///
/// The planner sets `start` past the frontier, and `stop` short of `end`,
/// only where no window can exist: before the readers of the first input
/// reading, after the readers of the last. There a record whose definition
/// is not current has its stored output retracted instead, which needs no
/// input read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Slice {
    pub start: Time,
    pub stop: Time,
    pub end: Time,
}

/// An instance's cap now, after its inputs' turns in the pass, and as the
/// records stood before the pass (`was`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Caps {
    pub now: Time,
    pub was: Time,
}

/// What one instance's turn produced.
pub(crate) struct Visited {
    /// The changes to the streams it owns, when it publishes them.
    pub changes: Option<Changes>,
    /// The streams it owns: its outputs, and the streams its earlier
    /// definition output that no instance outputs now.
    pub owned: BTreeSet<StreamId>,
    /// Its record once its turn is over.
    pub record: Option<Record>,
    pub report: InstanceReport,
    /// The anchors whose windows the turn brought to the read point:
    /// evaluated, retracted, or found to have no window. What a
    /// recomputation counts as done, and what a build pass claims on the
    /// built side (`repair::reconcile`).
    pub done: IntervalSet,
}

impl Visited {
    /// A turn that changes no stream.
    fn unchanged(record: Option<Record>, status: Status) -> Self {
        Self {
            changes: None,
            owned: BTreeSet::new(),
            record,
            report: InstanceReport::new(status),
            done: IntervalSet::new(),
        }
    }
}

/// The cap of `id` (section 1 of the design, holds): the first of its
/// anchors whose window reads an input's stale side, where `frontier`
/// gives the frontier of each instance with a record. `UNBOUNDED_END` when
/// no input has a record, or none that a binding's span reaches.
///
/// An input's stale side is its output from its frontier on: the windows
/// before it own nothing later than their anchors' bodies, which start
/// before the frontier, so `[frontier, end of time)` holds every stale row.
/// A role that reads back two days gets a cap two days behind. Only the
/// reader's eligible anchors count (`Instance::active`).
pub(crate) fn cap(
    plan: &Active,
    dag: &Dag,
    id: &InstanceId,
    frontier: impl Fn(&InstanceId) -> Option<Time>,
) -> Time {
    let mut cap = UNBOUNDED_END;
    if dag.sources(id).is_empty() {
        return cap;
    }
    let template = &plan.templates[&id.template];
    let active = plan.instances[id].active;
    for b in plan.bindings_of(id) {
        let Some((input, _)) = dag.owner(&b.stream) else {
            continue;
        };
        let Some(f) = frontier(input) else {
            continue;
        };
        let stale = Interval::new(f, UNBOUNDED_END).intersect(&b.span);
        if stale.is_empty() {
            continue;
        }
        let role = template.roles[&b.role].role();
        // Only an eligible window can read the stale side: a reader active
        // from October is not held by an input still building September.
        let readers = template.window.readers(&role, stale).intersect(&active);
        if !readers.is_empty() {
            cap = cap.min(readers.start);
        }
    }
    cap
}

impl<'a> Shared<'a> {
    fn id_of(&self, name: &str) -> Result<StreamId> {
        self.streams
            .id(name)
            .ok_or_else(|| Error::Invalid(format!("no stream {name:?}")))
    }

    /// The execution context for `template`, kept with the plan
    /// ([`Active::context`]) from one epoch to the next.
    pub fn context(&self, template: &str) -> &'a Context {
        self.plan
            .context(template)
            .expect("a validated plan builds a context")
    }

    /// The most input rows one run sends: the row budget, or in a build
    /// pass the smaller [`Settings::build_run_rows`], the unit a build's
    /// work is spread over its workers in.
    pub fn run_rows(&self) -> usize {
        match self.slices {
            Some(_) => self.settings.build_run_rows(),
            None => self.settings.row_budget,
        }
    }

    /// The most windows one run sends: in a build pass
    /// [`Settings::build_run_windows`], for the same reason as
    /// [`Shared::run_rows`]; in a live pass no more than its rows allow.
    pub fn run_windows(&self) -> usize {
        match self.slices {
            Some(_) => self.settings.build_run_windows(),
            None => usize::MAX,
        }
    }

    /// In a build pass, waits for a place with the build workers for one
    /// run ([`Gate::enter`]); `None` in a live pass.
    pub(crate) fn enter(&self) -> Option<crate::repair::Entered<'a>> {
        self.gate.map(Gate::enter)
    }

    /// The streams `id` owns: its outputs. A stream it output under an
    /// earlier definition and no instance outputs now is left as it is:
    /// no read finds it (section 6 of the design).
    pub fn owned(&self, id: &InstanceId) -> Result<BTreeSet<StreamId>> {
        let mut owned = BTreeSet::new();
        for stream in self.plan.instances[id].outputs.values() {
            owned.insert(self.id_of(stream)?);
        }
        Ok(owned)
    }

    /// The streams `id`'s task reads or writes.
    pub fn touched(&self, id: &InstanceId) -> Result<BTreeSet<StreamId>> {
        let mut streams = self.owned(id)?;
        for b in self.plan.bindings_of(id) {
            streams.insert(self.id_of(&b.stream)?);
        }
        Ok(streams)
    }

    /// The definition a record of `id` that was `old` names once its
    /// frontier is `frontier`. Windows behind a frontier that moves back
    /// were built under the plan at the cursor; if that is not the
    /// definition `old` names, one definition no longer describes the
    /// stale side, and the record names none (`""`), which claims nothing
    /// and is evaluated whole when built.
    fn given_up(&self, id: &InstanceId, old: &Record, frontier: Time) -> String {
        let built = self.base_plan.digest(id).unwrap_or_default();
        match frontier < old.frontier && old.definition != built {
            true => String::new(),
            false => old.definition.clone(),
        }
    }

    /// The cut: the record's `(reflects, Some(definition))`, or
    /// `(cursor, None)` so that `base_plan.digest(id)` is only computed if
    /// a record is actually written for `id`.
    fn cut(&self, id: &InstanceId) -> (Number, Option<String>) {
        match self.records.get(id) {
            Some(r) => (r.reflects, Some(r.definition.clone())),
            None => (self.cursor, None),
        }
    }
}

/// `id`'s turn in the pass, as far as its reads: `caps` its cap now and
/// before the pass, `changes` the pass so far on the streams it touches.
/// Every read the turn makes goes to `store`, which must answer as the
/// pass's store would.
///
/// The turn is over unless the instance has dirty windows to bring
/// ([`Begun::Dirty`]), which the scheduler reads for together with the
/// others of its group before it goes on.
pub(crate) fn begin<'a>(
    shared: &'a Shared<'a>,
    store: &'a dyn Store,
    id: &'a InstanceId,
    caps: Caps,
    changes: Changes,
) -> Result<Begun<'a>> {
    let Some(slices) = shared.slices else {
        return live(shared, store, id, caps.now, changes, IntervalSet::new());
    };
    if shared.paused.holds(&id.template) {
        return paused(shared, store, id, caps.now, changes).map(Begun::Done);
    }
    // A build pass. A root chosen for forced anchors on its built side
    // evaluates them as live work, and so does any instance whose inputs'
    // turns changed its built side: forced work there changes output that
    // readers before their frontiers read. Either turn leaves the frontier
    // where it is, so an instance takes no slice in the same pass; it is a
    // root again in the next.
    if let Some(chunk) = shared.chunks.get(id) {
        return live(shared, store, id, caps.now, changes, chunk.clone());
    }
    if !changes.is_empty() && built_side_changed(shared, store, id, caps.now, &changes)? {
        return live(shared, store, id, caps.now, changes, IntervalSet::new());
    }
    slice(shared, store, id, caps, slices.get(id).copied(), changes)
}

/// Whether what the build pass so far changed, `changes`, dirties a window
/// of `id` before its frontier and `cap`. Changes to an input's stale side
/// reach only windows past the reader's cap, so this is only forced work
/// on an input's built side.
fn built_side_changed(
    shared: &Shared,
    store: &dyn Store,
    id: &InstanceId,
    cap: Time,
    changes: &Changes,
) -> Result<bool> {
    let (_, dirty) = built_side_dirty(shared, store, id, cap, changes)?;
    Ok(!dirty.is_empty())
}

/// The windows of `id` before its frontier and `cap` that what the build
/// pass so far changed, `changes`, dirties, with the turn's work.
fn built_side_dirty<'a>(
    shared: &'a Shared<'a>,
    store: &'a dyn Store,
    id: &'a InstanceId,
    cap: Time,
    changes: &Changes,
) -> Result<(Work<'a>, IntervalSet)> {
    let template = &shared.plan.templates[&id.template];
    let frontier = shared
        .records
        .get(id)
        .map_or(UNBOUNDED_END, |r| r.frontier)
        .min(cap);
    let (reflects, definition) = shared.cut(id);
    let mut work =
        Work::new(shared, id, template, changes.clone(), reflects, definition)?.reading(store);
    work.cap = cap;
    work.limit = (frontier < UNBOUNDED_END).then_some(frontier);
    let before: IntervalSet = Interval::new(UNBOUNDED_START, frontier).into();
    let dirty = match work.dirty(shared.cursor)? {
        Some(d) => d.intersect(&before).intersect(&work.active.into()),
        None => IntervalSet::new(),
    };
    Ok((work, dirty))
}

/// A build pass's turn of a paused instance: it takes no slice, follows no
/// input, and evaluates no chunk. When the pass's earlier turns changed
/// its built side, its frontier moves back to the first window they
/// dirtied, as a live pass's postponement moves it, so that the build
/// passes after it is resumed evaluate them.
///
/// A record whose `reflects` is the cursor names no definition then
/// (`""`), and is evaluated whole from its frontier: a build pass never
/// moves the cursor, so `changed` since it would hide the derived changes
/// this very pass made from every later slice.
fn paused(
    shared: &Shared,
    store: &dyn Store,
    id: &InstanceId,
    cap: Time,
    changes: Changes,
) -> Result<Visited> {
    let record = shared.records.get(id).cloned();
    let mut visited = match changes.is_empty() {
        true => Visited::unchanged(record, Status::Paused),
        false => {
            let (work, dirty) = built_side_dirty(shared, store, id, cap, &changes)?;
            match dirty.is_empty() {
                true => Visited::unchanged(record, Status::Paused),
                false => {
                    let mut visited = work.postpone(&dirty);
                    if let Some(r) = visited.record.as_mut()
                        && r.reflects == shared.cursor
                    {
                        r.definition = String::new();
                    }
                    visited
                }
            }
        }
    };
    visited.report.status = Status::Paused;
    Ok(visited)
}

/// A live turn (section 3): the live work since `G` before the frontier,
/// which is the record's, or none, and at most `cap`, and the forced
/// anchors `forced` there, evaluated whether or not anything they read
/// changed.
///
/// In a build pass this is the turn on an instance's built side: its
/// cursor is `G` itself, so the live work is what the pass's own earlier
/// turns changed, and `forced` the chunk the planner gave it.
fn live<'a>(
    shared: &'a Shared<'a>,
    store: &'a dyn Store,
    id: &'a InstanceId,
    cap: Time,
    changes: Changes,
    forced: IntervalSet,
) -> Result<Begun<'a>> {
    let template = &shared.plan.templates[&id.template];
    let record = shared.records.get(id);
    let class = shared.comparisons[&shared.cursor].instances.get(id);
    if matches!(class, Some(Class::New | Class::Redefined)) {
        // Section 6: nothing is evaluated now. Every window is stale,
        // under a definition that is not current, and the build passes
        // bring them from the start. A record already building keeps its
        // `reflects` and starts over; a failure is lifted.
        let record = match record {
            Some(r) => Record {
                definition: shared.given_up(id, r, UNBOUNDED_START),
                frontier: UNBOUNDED_START,
                error: None,
                ..r.clone()
            },
            None => Record {
                definition: shared.base_plan.digest(id).unwrap_or_default().to_owned(),
                reflects: shared.cursor,
                frontier: UNBOUNDED_START,
                error: None,
            },
        };
        let status = match cap < UNBOUNDED_END {
            _ if shared.paused.holds(&id.template) => Status::Paused,
            true => Status::Held,
            false => Status::Building,
        };
        return Ok(Begun::Done(Visited::unchanged(Some(record), status)));
    }
    let (reflects, definition) = shared.cut(id);
    let mut work = Work::new(shared, id, template, changes, reflects, definition)?.reading(store);
    work.cap = cap;
    let frontier = record.map_or(UNBOUNDED_END, |r| r.frontier).min(cap);
    work.limit = (frontier < UNBOUNDED_END).then_some(frontier);
    if let Some(Record {
        error: Some(RecordError::Failed { windows, .. }),
        ..
    }) = record
    {
        // Not due: the failure stays, and so does the frontier unless the
        // cap moves it back. Due: the failure is lifted, the frontier
        // stays, and the next build pass continues from it (section 7).
        work.kept = !work.due(windows, shared.cursor)?;
    }
    // The built side, before the frontier, from the cursor under the plan
    // then. The plan left the instance's definition alone since the
    // cursor (that case is above), so this is never every window.
    let before: IntervalSet = Interval::new(UNBOUNDED_START, frontier).into();
    let changed = match work.dirty(shared.cursor)? {
        Some(d) => d.intersect(&before),
        None => before.clone(),
    };
    // The windows before the frontier are current at the cursor, whatever
    // the record reflects: only those eligible then can own output.
    let changed = work.eligible(changed, shared.cursor);
    let forced = forced.intersect(&before).intersect(&work.active.into());
    let dirty = changed.union(&forced);
    if dirty.is_empty() && work.gone.is_empty() {
        return Ok(Begun::Done(work.untouched(frontier)));
    }
    if shared.slices.is_none() && shared.paused.holds(&id.template) {
        // Paused: as when the budget is spent, the frontier moves back to
        // the first dirty window and nothing is read. Writes keep their
        // place in the stale side; the build passes after a resume bring
        // it. A failure stays unless a retry or a change made it due, in
        // which case it is lifted, as the retry asked, for those passes.
        let mut visited = work.postpone(&changed);
        visited.report.status = Status::Paused;
        return Ok(Begun::Done(visited));
    }
    if shared.budget.spent() && shared.slices.is_none() {
        // Section 4: a turn that comes once the budget is spent reads
        // nothing; its work builds instead, from a record reflecting the
        // cursor, which `G` then passes. A build pass's turn on the built
        // side runs whatever the budget ([`Dirty::built_side`]).
        return Ok(Begun::Done(work.postpone(&changed)));
    }
    if work.kept {
        work.report.status = Status::Kept;
    }
    Ok(Begun::Dirty(Dirty {
        work,
        dirty,
        changed,
        alone: false,
    }))
}

/// A build turn (section 5): `chosen` the slice the planner gave a root,
/// or for one of their readers, the windows up to its new cap when its
/// frontier was at its cap before the pass.
fn slice<'a>(
    shared: &'a Shared<'a>,
    store: &'a dyn Store,
    id: &'a InstanceId,
    caps: Caps,
    chosen: Option<Slice>,
    changes: Changes,
) -> Result<Begun<'a>> {
    let Some(r) = shared.records.get(id) else {
        // Built through: a reader no stale side reaches.
        return Ok(Begun::Done(Visited::unchanged(None, Status::Current)));
    };
    if r.error.is_some() {
        // A failure stops the frontier until a live pass finds it due.
        return Ok(Begun::Done(Visited::unchanged(
            Some(r.clone()),
            Status::Kept,
        )));
    }
    let f = r.frontier;
    let slice = match chosen {
        Some(s) => Slice {
            start: s.start.min(caps.now),
            stop: s.stop.min(caps.now),
            end: s.end.min(caps.now),
        },
        // A reader held at its cap follows its inputs, as far as they
        // moved, while the budget lasts (the roots had half of it); one
        // behind its cap is a root of its own, which waits to be chosen,
        // since moving it past an unbuilt part is impossible. A reader the
        // budget leaves behind is a root in the next pass.
        None if f >= caps.was && !shared.budget.spent() => Slice {
            start: f,
            stop: caps.now,
            end: caps.now,
        },
        None => Slice {
            start: f,
            stop: f,
            end: f,
        },
    };
    let template = &shared.plan.templates[&id.template];
    let mut work = Work::new(
        shared,
        id,
        template,
        changes,
        r.reflects,
        Some(r.definition.clone()),
    )?
    .reading(store);
    work.cap = caps.now;
    if slice.end <= f {
        return Ok(Begun::Done(work.untouched(f)));
    }
    work.slice = Some(slice);
    work.limit = (slice.end < UNBOUNDED_END).then_some(slice.end);
    // Every window of the slice when the definition is not current, or the
    // instance reads its own output, whose first window must read the one
    // before the frontier as it is now; otherwise those whose inputs
    // changed since `reflects`, which is every stale window that can
    // differ (section 1).
    let current = Some(r.definition.as_str()) == shared.plan.digest(id);
    let all = Interval::new(f, slice.end);
    let evaluated: IntervalSet = Interval::new(slice.start, slice.stop).into();
    let changed = match current {
        true => work.dirty(r.reflects)?.map(|d| d.intersect(&all.into())),
        false => None,
    };
    // Anchors a recomputation forces, which the frontier must not pass
    // without evaluating, whether or not their inputs changed.
    let forced = shared
        .forced
        .get(id)
        .map(|f| f.intersect(&all.into()))
        .unwrap_or_default();
    let dirty = match (changed, work.own.is_empty()) {
        (Some(changed), true) => changed.union(&forced),
        (Some(changed), false) => changed.union(&evaluated).union(&forced),
        (None, _) => {
            // Where no window can exist, before the first reading, after
            // the last or outside the active interval, the old
            // definition's output is retracted without reading anything.
            let evaluated = evaluated.intersect(&work.active.into());
            work.gone = IntervalSet::from(all).subtract(&evaluated);
            evaluated
        }
    };
    let dirty = work.eligible(dirty, r.reflects);
    if dirty.is_empty() && work.gone.is_empty() {
        return Ok(Begun::Done(work.untouched(slice.end)));
    }
    Ok(Begun::Dirty(Dirty {
        work,
        changed: dirty.clone(),
        dirty,
        alone: false,
    }))
}

/// How far an instance's turn got before its reads.
// Each lives only until its group's turns have begun, as `Started` does.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Begun<'a> {
    /// The turn is over.
    Done(Visited),
    /// It has dirty windows to bring.
    Dirty(Dirty<'a>),
}

/// An instance with dirty windows, before it reads them.
pub(crate) struct Dirty<'a> {
    work: Work<'a>,
    dirty: IntervalSet,
    /// The dirty windows whose postponement moves a live turn's frontier
    /// back: all of them but the forced anchors of a build pass's turn on
    /// the built side, which stay in their recomputation rows instead.
    changed: IntervalSet,
    /// It reads by itself, not with a part of its group: in a live pass,
    /// what it reads is counted against the budget first ([`Work::fit`]).
    alone: bool,
}

impl<'a> Dirty<'a> {
    /// The instance.
    pub fn id(&self) -> &'a InstanceId {
        self.work.id
    }

    /// The same, reading by itself rather than with a part of its group.
    pub fn alone(self) -> Self {
        Self {
            alone: true,
            ..self
        }
    }

    /// Whether it is a build pass's turn on an instance's built side: a
    /// recomputation's chunk, or a reader whose built side the pass
    /// changed. Such a turn is never postponed. Postponing gives a record
    /// that reflects the build's cursor, and a cursor a build pass never
    /// moves hides the changes build epochs published from every later
    /// slice, so the windows would never be evaluated. Its work is bounded
    /// all the same: the planner sized the chunk, and a reader evaluates
    /// only where an output the pass changed. The exception is an
    /// instance that reads its own output, whose carry would otherwise run
    /// to its frontier: it stops where the budget does and moves its
    /// frontier back, as in a live pass ([`Dirty::start`]).
    pub fn built_side(&self) -> bool {
        self.work.shared.slices.is_some() && self.work.slice.is_none()
    }

    /// Its turn when the pass's budget is spent before its part is read:
    /// in a live pass, a frontier at its earliest dirty window; in a build
    /// pass, its frontier where it was.
    pub fn postpone(self) -> Visited {
        self.work.postpone(&self.changed)
    }

    /// Whether its reads can be made with others': it does not read its
    /// own output, and its dirty anchors are bounded, so that what it reads
    /// is known before it reads it.
    fn shareable(&self) -> bool {
        let w = &self.work;
        // A live turn that retracts what is no longer eligible reads alone,
        // so that what it removes is counted against the budget first
        // ([`Work::fit`]).
        w.own.is_empty()
            && (w.gone.is_empty() || w.slice.is_some())
            && self
                .dirty
                .hull()
                .is_some_and(|h| h.start > UNBOUNDED_START && h.end < UNBOUNDED_END)
    }

    /// For instant anchors, what finding its candidate windows reads: the
    /// driving bindings over its dirty anchors. Empty for a grid, whose
    /// candidates read nothing, and for an instance that reads alone.
    pub fn candidate_reads(&self) -> Vec<(StreamId, Interval)> {
        if !self.shareable() || !matches!(self.work.window.anchors(), Anchors::Instant) {
            return Vec::new();
        }
        self.work.candidate_requests(&self.dirty)
    }

    /// How much its reads hold, in stream time, for cutting a group's
    /// reads into parts of at most [`Settings::read_span`]; `None` when it
    /// reads alone. For a grid, the times its windows' inputs cover; for
    /// instant anchors, the times its candidates are found in.
    pub fn size(&self) -> Option<u128> {
        let limit = u128::from(self.work.shared.settings.read_span);
        if limit == 0 || !self.shareable() {
            return None;
        }
        let size = match self.work.window.anchors() {
            Anchors::Instant => span(&self.candidate_reads()),
            Anchors::Grid { .. } => {
                let anchors = anchors::grid(&self.work.window, &self.dirty).expect("a grid");
                let (spans, _, _) = self.work.requests(&anchors);
                spans.iter().flat_map(IntervalSet::iter).map(width).sum()
            }
        };
        (size <= limit).then_some(size)
    }

    /// What its turn will read at the base, in the shapes its own reads
    /// take: its windows' inputs, and its stored output over the bodies of
    /// its dirty anchors, which it replaces or retracts. Instant anchors'
    /// candidates are found through its store, so read
    /// [`Dirty::candidate_reads`] into that store first.
    pub fn wanted(&self) -> Result<Wanted> {
        let w = &self.work;
        let candidates = w.candidates(&self.dirty)?;
        let (spans, edges, _) = w.requests(&candidates);
        let inputs = w
            .bound
            .iter()
            .zip(&spans)
            .flat_map(|(b, set)| set.iter().map(move |i| (b.id, *i)))
            .collect();
        // `Store::touched` reads at most `READ_INTERVALS` intervals of a
        // stream, filling the gaps between them; past that many, the hull
        // holds whatever it reads.
        let mut bodies = anchors::bodies(&w.window, &self.dirty.union(&w.gone));
        if bodies.len() > view::READ_INTERVALS {
            bodies = bodies.hull().map(IntervalSet::from).unwrap_or_default();
        }
        let outputs = w
            .output_streams()
            .flat_map(|stream| bodies.iter().map(move |i| (stream, *i)))
            .collect();
        Ok(Wanted {
            inputs,
            edges,
            outputs,
        })
    }

    /// Brings the instance from its cut to the read point, or, when
    /// its dirty windows fit in one run, as far as that run, for the
    /// scheduler to send in one message with others of its group.
    pub fn start(self) -> Result<Started<'a>> {
        let Self {
            mut work,
            dirty,
            alone,
            ..
        } = self;
        let mut reserved = 0;
        // A live pass's turn that reads alone runs what fits the budget and
        // postpones the rest. A build pass's turn on the built side is
        // never postponed ([`Dirty::built_side`]), but one that reads its
        // own output still stops at a cut: its carry runs to the frontier,
        // so without one a change anywhere would be carried through the
        // rest of the history in a single pass. Where it stops its frontier
        // moves back ([`Work::rewound`]), and the slices of later build
        // passes evaluate every window from there, whatever `reflects`
        // says, so nothing the cut leaves is lost.
        let build = work.shared.slices.is_some();
        if alone && work.slice.is_none() && (!build || !work.own.is_empty()) {
            // A built-side turn retracts whole, uncounted; its reads
            // always fit as far as their first bucket, even with the
            // budget spent ([`Work::fit_reads`]), so it never comes to
            // `Fit::None`.
            let (fit, rows) = match build {
                true => work.fit_reads(&dirty)?,
                false => work.fit(&dirty)?,
            };
            reserved = rows;
            match fit {
                Fit::All => {}
                Fit::None if build => {}
                Fit::None => return Ok(Started::Done(work.postpone(&dirty))),
                Fit::Until(cut) => work.cut = Some(cut),
            }
        }
        let prepared = work.prepare(&dirty);
        // Its reads are charged now: what `fit` reserved for them is let go.
        work.shared.budget.release(reserved);
        let prepared = match prepared? {
            Ok(p) => p,
            Err(stop) => return Ok(Started::Done(work.finish(Err(stop), dirty)?)),
        };
        let Some(start) = next(&prepared.exists, &prepared.pending, 0) else {
            work.rewound(&prepared.pending);
            let stopped = work.conclude(None)?;
            return Ok(Started::Done(work.finish(stopped, dirty)?));
        };
        let until = start.saturating_add(work.shared.run_windows());
        let (end, input) = work.take(&prepared.exists, start, &prepared.rows, until);
        work.first = prepared.exists[start];
        let windows = work.windows(&prepared.exists[start..end], &prepared.pending);
        if next(&prepared.exists, &prepared.pending, end).is_none() {
            let stored = work.stored(&windows)?;
            return Ok(Started::Run(Pending {
                work,
                prepared,
                start,
                end,
                windows,
                input,
                stored,
                dirty,
            }));
        }
        let Prepared {
            exists,
            rows,
            mut pending,
        } = prepared;
        if work.at_once() {
            let run = Run {
                context: work.context(),
                windows,
                rows: input,
                stored: Vec::new(),
            };
            let first = (start, end, run);
            let stopped = work.runs_at_once(&exists, &rows, first, &mut pending)?;
            return Ok(Started::Done(work.finish(stopped, dirty)?));
        }
        // More than one run: the first, already taken, and then the rest,
        // one after another, as `Work::runs_from` makes them.
        let step = work.evaluate(windows, &input)?;
        let mut raised = None;
        let run = (&exists[..], &rows, start, end);
        let stopped = match work.absorb(run, step, &mut raised, &mut pending)? {
            Some(stop) => Err(stop),
            None => work.runs_from(&exists, &rows, end, &mut pending, raised)?,
        };
        Ok(Started::Done(work.finish(stopped, dirty)?))
    }
}

/// How far an instance got towards its runs.
// Each lives only until its part's messages are answered.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Started<'a> {
    /// Its turn is over.
    Done(Visited),
    /// It waits for its one run, which may share a message.
    Run(Pending<'a>),
}

/// An instance waiting for its one run.
pub(crate) struct Pending<'a> {
    work: Work<'a>,
    prepared: Prepared,
    /// Where in `prepared.exists` the run's windows start and end.
    start: usize,
    end: usize,
    windows: Vec<WindowRef>,
    input: Vec<InputRow>,
    /// For an instance that reads its own output, the stored rows the run
    /// compares with.
    stored: Vec<OutputRow>,
    dirty: IntervalSet,
}

impl<'a> Pending<'a> {
    /// The instance.
    pub fn id(&self) -> &'a InstanceId {
        self.work.id
    }

    /// Its template's context, which a message of its group shares.
    pub fn context(&self) -> &'a Context {
        self.work.context()
    }

    /// The run's windows.
    pub fn windows(&self) -> &[WindowRef] {
        &self.windows
    }

    /// The run's input rows.
    pub fn input(&self) -> &[InputRow] {
        &self.input
    }

    /// The run's stored rows.
    pub fn stored(&self) -> &[OutputRow] {
        &self.stored
    }

    /// The instance's turn, given what the message it was sent in answered
    /// for it: its `Done` outcome and its output rows, or `None` when the
    /// message gave no answer it can keep, and its run is then made alone,
    /// with a crash or a timeout tried again once, as if it had never been
    /// shared. An instance that reads its own output and carries a change
    /// past the run's windows goes on alone.
    pub fn finish(self, answer: Option<(&Outcome, Vec<OutputRow>)>) -> Result<Visited> {
        let Self {
            mut work,
            prepared,
            start,
            end,
            windows,
            input,
            dirty,
            ..
        } = self;
        let step = match answer {
            Some((outcome, output)) => match work.answer(Some(outcome), output, input.len())? {
                Some(step) => step,
                None => work.evaluate(windows, &input)?,
            },
            None => work.evaluate(windows, &input)?,
        };
        let Prepared {
            exists,
            rows,
            mut pending,
        } = prepared;
        let mut raised = None;
        let run = (&exists[..], &rows, start, end);
        let stopped = match work.absorb(run, step, &mut raised, &mut pending)? {
            Some(stop) => Err(stop),
            None => work.runs_from(&exists, &rows, end, &mut pending, raised)?,
        };
        work.finish(stopped, dirty)
    }
}

/// The length of `i`, in nanoseconds.
fn width(i: &Interval) -> u128 {
    (i.end as i128 - i.start as i128) as u128
}

/// The stream time `requests` cover, each stream's times counted once.
pub(crate) fn span(requests: &[(StreamId, Interval)]) -> u128 {
    by_stream(requests.iter().copied())
        .values()
        .flat_map(IntervalSet::iter)
        .map(width)
        .sum()
}

/// A binding of a bound role.
struct Bound {
    role: String,
    geometry: Role,
    latest: bool,
    stream: String,
    id: StreamId,
    span: Interval,
}

/// An own-ports role, and the streams of the ports it reads.
struct Own {
    geometry: Role,
    reach: Reach,
    ports: Vec<(String, StreamId)>,
}

/// The readings a set of windows reads, by binding, sorted by strictly
/// increasing time.
type Rows = Vec<Vec<(Time, Value)>>;

/// The slice of a sorted binding-row vector lying in `interval`.
fn slice_range(rows: &[(Time, Value)], interval: Interval) -> &[(Time, Value)] {
    if interval.is_empty() || rows.is_empty() {
        return &[];
    }
    let lo = rows.partition_point(|(t, _)| *t < interval.start);
    let hi = lo + rows[lo..].partition_point(|(t, _)| *t < interval.end);
    &rows[lo..hi]
}

/// What stops an instance: a failure of its function or a limit.
/// What a step of an instance's work gives, or why the instance stops.
type Stopped<T> = std::result::Result<T, Stop>;

pub(crate) struct Stop {
    kind: &'static str,
    message: String,
    windows: IntervalSet,
    /// Whether the function named the windows it failed on.
    named: bool,
    /// For a function's failure, the first anchor of the run that failed:
    /// the windows before it were evaluated and kept.
    at: Option<Time>,
}

impl Stop {
    /// The error to record, over `dirty` if it names no window.
    fn error(self, dirty: IntervalSet) -> RecordError {
        RecordError::Failed {
            kind: self.kind.into(),
            message: self.message.replace('\0', "\u{FFFD}"),
            windows: if self.windows.is_empty() {
                dirty
            } else {
                self.windows
            },
        }
    }
}

pub(crate) struct Work<'a> {
    shared: &'a Shared<'a>,
    /// Where it reads: the pass's store, or a [`Prefetched`] over it that
    /// holds what a group of instances read together.
    store: &'a dyn Store,
    id: &'a InstanceId,
    template: &'a Template,
    window: Window,
    bound: Vec<Bound>,
    outputs: BTreeMap<String, StreamId>,
    own: Vec<Own>,
    /// The frontier the turn works below: in a live turn the record's, or
    /// the cap; in a slice its end. Nothing at or after it is evaluated,
    /// retracted or carried to.
    limit: Option<Time>,
    /// The cap, after the inputs' turns.
    cap: Time,
    /// A failed record that is not due: its failure stays, and grows by
    /// any new one.
    kept: bool,
    /// In a build pass, the slice.
    slice: Option<Slice>,
    /// Anchors whose stored output is retracted without evaluating them: in
    /// a slice, where no window can exist; in any turn, those no longer
    /// eligible since the cut ([`Work::eligible`]).
    gone: IntervalSet,
    /// The anchors whose windows exist at all (`Instance::active`).
    active: Interval,
    /// In a turn of an instance that reads its own output, outside a
    /// slice, the time its reads stop at, where the pass budget runs out
    /// ([`Work::fit`]):
    /// no window at or after it is read or evaluated.
    cut: Option<Time>,
    /// Where an own-ports carry outside a slice stopped at the cut: the
    /// next window it would have evaluated.
    rewind: Option<Time>,
    /// The first anchor of the run being evaluated.
    first: Time,
    changes: Changes,
    reflects: Number,
    /// The cut's definition digest when already known (from an existing
    /// record); `None` defers `base_plan.digest(id)` until a record is built.
    definition: Option<String>,
    report: InstanceReport,
    retried: bool,
    /// The windows the instance has to evaluate in the epoch: those of
    /// its dirty anchors that exist, or for one that reads its own output,
    /// every one from its first dirty anchor. A failure that names no
    /// window is recorded over their range, whatever the runs.
    range: Interval,
}

fn kind_name(kind: FailureKind) -> &'static str {
    match kind {
        FailureKind::Raised => "raised",
        FailureKind::Invalid => "invalid",
        FailureKind::Load => "load",
        FailureKind::Crashed => "crashed",
        FailureKind::TimedOut => "timed_out",
        FailureKind::OutputLimit => "output_limit",
    }
}

/// `[start, end)` computed exactly and saturated into `Time`.
fn interval(start: i128, end: i128) -> Interval {
    let clamp = |x: i128| x.clamp(UNBOUNDED_START as i128, UNBOUNDED_END as i128) as Time;
    Interval::new(clamp(start), clamp(end))
}

impl<'a> Work<'a> {
    pub fn new(
        shared: &'a Shared<'a>,
        id: &'a InstanceId,
        template: &'a Template,
        changes: Changes,
        reflects: Number,
        definition: Option<String>,
    ) -> Result<Self> {
        let mut bound = Vec::new();
        for b in shared.plan.bindings_of(id) {
            let spec = &template.roles[&b.role];
            bound.push(Bound {
                role: b.role.clone(),
                geometry: spec.role(),
                latest: matches!(spec.reach, Reach::Latest { .. }),
                stream: b.stream.clone(),
                id: shared.id_of(&b.stream)?,
                span: b.span,
            });
        }
        let instance = &shared.plan.instances[id];
        let outputs = instance
            .outputs
            .iter()
            .map(|(p, s)| Ok((p.clone(), shared.id_of(s)?)))
            .collect::<Result<_>>()?;
        let mut own = Vec::new();
        for spec in template.roles.values() {
            if let Reads::OwnPorts(ports) = &spec.reads {
                own.push(Own {
                    geometry: spec.role(),
                    reach: spec.reach,
                    ports: ports
                        .iter()
                        .map(|p| Ok((p.clone(), shared.id_of(&instance.outputs[p])?)))
                        .collect::<Result<_>>()?,
                });
            }
        }
        Ok(Self {
            shared,
            store: shared.store,
            id,
            template,
            window: template.window,
            bound,
            outputs,
            own,
            limit: None,
            cap: UNBOUNDED_END,
            kept: false,
            slice: None,
            gone: IntervalSet::new(),
            active: instance.active,
            cut: None,
            rewind: None,
            first: UNBOUNDED_START,
            changes,
            reflects,
            definition,
            report: InstanceReport::new(Status::Evaluated),
            retried: false,
            range: Interval::EMPTY,
        })
    }

    fn store(&self) -> &'a dyn Store {
        self.store
    }

    /// The same work, reading from `store`, which must answer every read
    /// as the epoch's store would.
    pub(crate) fn reading(self, store: &'a dyn Store) -> Self {
        Self { store, ..self }
    }

    fn context(&self) -> &'a Context {
        self.shared.context(&self.id.template)
    }

    fn cut_definition(&self) -> String {
        self.definition.clone().unwrap_or_else(|| {
            (self.shared.base_plan)
                .digest(self.id)
                .unwrap_or_default()
                .to_owned()
        })
    }

    /// The anchors whose windows may differ between epoch `after` and the
    /// epoch being built: every one (`None`) when the definition differs,
    /// otherwise the readers of each binding's changed times and of each
    /// rebound span, and the anchors whose eligibility changed. Callers
    /// split them with [`Work::eligible`].
    fn dirty(&self, after: Number) -> Result<Option<IntervalSet>> {
        let clock = self.shared.clock;
        clock.time(Part::Dirty, || {
            let comparison = &self.shared.comparisons[&after];
            // A validated plan gives `self.id` a definition digest; it matches
            // the cut's digest iff `compare` classified it Unchanged or Rebound.
            if !matches!(
                comparison.instances.get(self.id),
                Some(Class::Unchanged | Class::Rebound)
            ) {
                return Ok(None);
            }
            // Deduplicate bound stream IDs before querying `view::changed` so a
            // stream bound across multiple spans or roles is queried once.
            let mut unique: Vec<StreamId> = Vec::with_capacity(self.bound.len());
            let mut index: Vec<usize> = Vec::with_capacity(self.bound.len());
            for b in &self.bound {
                if let Some(pos) = unique.iter().position(|&s| s == b.id) {
                    index.push(pos);
                } else {
                    index.push(unique.len());
                    unique.push(b.id);
                }
            }
            let changed = view::changed(self.store(), &building(&self.changes), &unique, after)?;
            let mut dirty = IntervalSet::new();
            for (b, pos) in self.bound.iter().zip(index) {
                if changed[pos].is_empty() {
                    continue;
                }
                let set = changed[pos].intersect(&b.span.into());
                dirty = dirty.union(&anchors::readers(&self.window, &b.geometry, &set));
            }
            if comparison.instances.get(self.id) == Some(&Class::Rebound) {
                for (role, spans) in comparison.rebound_spans(self.id) {
                    let geometry = self.template.roles[&role].role();
                    dirty = dirty.union(&anchors::readers(&self.window, &geometry, &spans));
                }
                // Bounds are in anchor time already: no reach to apply.
                let (activated, deactivated) = comparison.reactivated(self.id);
                dirty = dirty.union(&activated).union(&deactivated);
            }
            Ok(Some(dirty))
        })
    }

    /// The anchors of `dirty`, dirty since the cut `after`, that the turn
    /// evaluates: those in the active interval. Of the rest, those that
    /// were eligible at the cut may still own output, which joins
    /// [`Work::gone`] to be retracted without reading inputs; the others
    /// own nothing and are dropped. So nothing outside the interval is
    /// ever enumerated or read, whatever dirtied it: a correction to a
    /// reading before `active_from` repairs only the eligible windows that
    /// read it.
    fn eligible(&mut self, dirty: IntervalSet, after: Number) -> IntervalSet {
        let (_, deactivated) = self.shared.comparisons[&after].reactivated(self.id);
        self.gone = self.gone.union(&dirty.intersect(&deactivated));
        dirty.intersect(&self.active.into())
    }

    /// Whether a failed instance is retried (decision 8): on request; when
    /// a plan activated after `since` changes it; or when what changed
    /// after `since` dirties one of its failed windows, or for an instance
    /// that reads its own output, an anchor at or before the last of them.
    /// `since` is the base.
    fn due(&self, failed: &IntervalSet, since: Number) -> Result<bool> {
        if self.shared.retry.contains(self.id) || self.changed_by_plan(self.id, since) {
            return Ok(true);
        }
        let Some(dirty) = self.dirty(since)? else {
            return Ok(true);
        };
        if self.own.is_empty() {
            return Ok(!dirty.intersect(failed).is_empty());
        }
        let Some(hull) = failed.hull() else {
            return Ok(false);
        };
        Ok(dirty.meets(&Interval::new(UNBOUNDED_START, hull.end)))
    }

    /// Whether a plan activated after `since` redefines, rebinds, adds or
    /// removes `id`.
    fn changed_by_plan(&self, id: &InstanceId, since: Number) -> bool {
        let class = self.shared.comparisons[&since].instances.get(id);
        matches!(
            class,
            Some(Class::Redefined | Class::Rebound | Class::New | Class::Removed)
        )
    }

    /// For a grid, the anchors in `scope` whose windows may exist: the
    /// readers of each driving binding's readings, found from what the
    /// anchors in `scope` read only, so that a slice from its frontier to
    /// the end of time asks for no more than its part of the stream.
    /// `None` for instant anchors.
    fn hull(&self, scope: &IntervalSet) -> Result<Option<IntervalSet>> {
        if matches!(self.window.anchors(), Anchors::Instant) {
            return Ok(None);
        }
        let mut hull = IntervalSet::new();
        let Some(h) = scope.hull() else {
            return Ok(Some(hull));
        };
        for b in self.bound.iter().filter(|b| b.geometry.driving) {
            let from = match h.start > UNBOUNDED_START {
                true => self.window.reads(&b.geometry, h.start).start,
                false => UNBOUNDED_START,
            };
            let to = match h.end < UNBOUNDED_END {
                true => self.window.reads(&b.geometry, h.end).end,
                false => UNBOUNDED_END,
            };
            let found = view::extent(
                self.store(),
                &building(&self.changes),
                Some(&[b.id]),
                b.span.intersect(&Interval::new(from, to)),
            )?;
            for e in found {
                let readings = interval(e.first as i128, e.last as i128 + 1);
                hull.insert(self.window.readers(&b.geometry, readings));
            }
        }
        Ok(Some(hull))
    }

    /// For instant anchors, what finding the candidates in `scope` reads:
    /// every driving binding over `scope`, within its span.
    fn candidate_requests(&self, scope: &IntervalSet) -> Vec<(StreamId, Interval)> {
        let mut requests = Vec::new();
        for b in self.bound.iter().filter(|b| b.geometry.driving) {
            for i in scope.intersect(&b.span.into()).iter() {
                requests.push((b.id, *i));
            }
        }
        requests
    }

    /// The anchors to consider within `scope`: for a grid, those in the
    /// hull; for instant anchors, the times of driving readings.
    fn candidates(&self, scope: &IntervalSet) -> Result<Vec<Time>> {
        let clock = self.shared.clock;
        clock.time(Part::Dirty, || {
            if !matches!(self.window.anchors(), Anchors::Instant) {
                // A bounded scope is enumerated as it is: `existing` drops the
                // windows that do not exist. An unbounded one, when computed
                // whole or carried to the end, is bounded by the readings.
                let bounded = scope
                    .hull()
                    .is_none_or(|h| h.start > UNBOUNDED_START && h.end < UNBOUNDED_END);
                let scope = match bounded {
                    true => scope.clone(),
                    false => scope.intersect(&self.hull(scope)?.expect("a grid")),
                };
                return Ok(anchors::grid(&self.window, &scope).expect("a grid"));
            }
            let requests = self.candidate_requests(scope);
            if requests.is_empty() {
                return Ok(Vec::new());
            }
            let found = view::range(self.store(), &building(&self.changes), &requests)?;
            let mut times: Vec<Time> = Vec::new();
            for r in found {
                let driving = self
                    .bound
                    .iter()
                    .any(|b| b.geometry.driving && b.id == r.stream && b.span.contains(r.time));
                if driving && scope.contains(r.time) {
                    times.push(r.time);
                }
            }
            times.sort_unstable();
            times.dedup();
            Ok(times)
        })
    }

    /// What binding `k` of window `t` covers: what the window reads,
    /// within the binding's span.
    fn covers(&self, k: usize, t: Time) -> Interval {
        let b = &self.bound[k];
        self.window.reads(&b.geometry, t).intersect(&b.span)
    }

    /// What the windows at `anchors` read, by binding: the times each
    /// `Span` binding covers, and a request for the latest reading each
    /// window's `Latest` binding covers, with the binding it is for.
    fn requests(&self, anchors: &[Time]) -> (Vec<IntervalSet>, Vec<Edge>, Vec<usize>) {
        let mut spans: Vec<IntervalSet> = vec![IntervalSet::new(); self.bound.len()];
        let (mut edges, mut owners) = (Vec::new(), Vec::new());
        for &t in anchors {
            for (k, b) in self.bound.iter().enumerate() {
                let covers = self.covers(k, t);
                if covers.is_empty() {
                    continue;
                }
                if b.latest {
                    edges.push(Edge {
                        stream: b.id,
                        interval: covers,
                        limit: 1,
                        end: End::Newest,
                    });
                    owners.push(k);
                } else {
                    spans[k].insert(covers);
                }
            }
        }
        (spans, edges, owners)
    }

    /// The readings `anchors` read, by binding: every reading a `Span`
    /// binding covers, and the latest each window's `Latest` binding covers.
    fn read(&self, anchors: &[Time]) -> Result<Rows> {
        let clock = self.shared.clock;
        clock.time(Part::Reads, || {
            let mut rows: Rows = vec![Vec::new(); self.bound.len()];
            if anchors.is_empty() {
                return Ok(rows);
            }
            let (spans, edges, owners) = self.requests(anchors);
            let view = building(&self.changes);
            let requests: Vec<(StreamId, Interval)> = self
                .bound
                .iter()
                .zip(&spans)
                .flat_map(|(b, set)| set.iter().map(move |i| (b.id, *i)))
                .collect();
            if !requests.is_empty() {
                // `found` is strictly sorted by `(stream, time)`, so binary-search
                // directly to each binding's stream slice and preserve time order.
                let found = view::range(self.store(), &view, &requests)?;
                for (k, (b, set)) in self.bound.iter().zip(&spans).enumerate() {
                    if set.is_empty() {
                        continue;
                    }
                    let lo = found.partition_point(|r| r.stream < b.id);
                    for r in &found[lo..] {
                        if r.stream != b.id {
                            break;
                        }
                        if set.contains(r.time) {
                            rows[k].push((r.time, r.value.clone()));
                        }
                    }
                }
            }
            if !edges.is_empty() {
                let found = view::edges(self.store(), &view, &edges)?;
                for row in found {
                    rows[owners[row.request as usize]].push((row.reading.time, row.reading.value));
                }
                for (k, b) in self.bound.iter().enumerate() {
                    if b.latest && rows[k].len() > 1 {
                        rows[k].sort_unstable_by_key(|(t, _)| *t);
                        rows[k].dedup_by_key(|(t, _)| *t);
                    }
                }
            }
            Ok(rows)
        })
    }

    fn input_row(&self, k: usize, time: Time, value: &Value) -> InputRow {
        let b = &self.bound[k];
        InputRow {
            instance: self.id.key.clone(),
            role: b.role.clone(),
            stream: b.stream.clone(),
            time,
            value: value.clone(),
        }
    }

    /// Of `anchors`, those whose windows exist: a driving binding has a reading
    /// in what the window reads, or at instant anchors, at the anchor itself.
    fn existing(&self, anchors: &[Time], rows: &Rows) -> Result<Vec<Time>> {
        let clock = self.shared.clock;
        clock.time(Part::Dirty, || {
            let instant = matches!(self.window.anchors(), Anchors::Instant);
            let exists = anchors
                .iter()
                .copied()
                .filter(|&t| {
                    self.bound.iter().enumerate().any(|(k, b)| {
                        if !b.geometry.driving || rows[k].is_empty() {
                            return false;
                        }
                        let cover = self.covers(k, t);
                        if cover.is_empty() {
                            return false;
                        }
                        if instant {
                            cover.contains(t)
                                && rows[k].binary_search_by_key(&t, |(time, _)| *time).is_ok()
                        } else {
                            !slice_range(&rows[k], cover).is_empty()
                        }
                    })
                })
                .collect();
            Ok(exists)
        })
    }

    fn apply(&mut self, ops: &[Op]) -> Result<()> {
        let clock = self.shared.clock;
        clock.time(Part::Comparison, || {
            view::apply(self.store(), &mut self.changes, ops)?;
            Ok(())
        })
    }

    fn output_streams(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.outputs.values().copied()
    }

    /// The ops that replace the output in `region`, on every output, with
    /// `rows`.
    fn replace(&self, region: &IntervalSet, rows: impl IntoIterator<Item = Reading>) -> Vec<Op> {
        let mut ops: Vec<Op> = self
            .output_streams()
            .flat_map(|stream| {
                region
                    .iter()
                    .map(move |&interval| Op::Delete { stream, interval })
            })
            .collect();
        ops.extend(rows.into_iter().map(|r| Op::Put {
            stream: r.stream,
            time: r.time,
            value: r.value,
        }));
        ops
    }

    /// Deletes what the anchors in `set` own, on every output.
    fn retract(&mut self, set: &IntervalSet) -> Result<()> {
        let ops = self.replace(&anchors::bodies(&self.window, set), []);
        self.apply(&ops)
    }

    /// The anchors after `after` whose own-ports reads differ from storage
    /// at the base because of a change in `within`: for a `Span`, the
    /// readers of every changed time; for a `Latest`, the anchors whose
    /// latest row is one that changed.
    ///
    /// After a run only the run's bodies are looked at. What earlier runs
    /// changed is already in the pending set, which keeps it until it is
    /// evaluated, and a row a later run changes brings the windows that
    /// read it itself. Looking at every change of the turn after every run
    /// would read the stored output from the first change on each time,
    /// which grows with the square of the windows a long carry evaluates.
    fn carry(&self, after: Time, within: Interval) -> Result<IntervalSet> {
        let clock = self.shared.clock;
        clock.time(Part::Dirty, || {
            let mut carried = IntervalSet::new();
            for own in &self.own {
                for (_, stream) in &own.ports {
                    let changed: BTreeSet<Time> = self
                        .changes
                        .range(*stream, within)
                        .map(|(k, _)| k.time)
                        .collect();
                    let (Some(&first), Some(&last)) = (changed.first(), changed.last()) else {
                        continue;
                    };
                    match own.reach {
                        Reach::Span { .. } => {
                            let set = anchors::points(changed.iter().copied());
                            carried =
                                carried.union(&anchors::readers(&self.window, &own.geometry, &set));
                        }
                        Reach::Latest { max_age } => {
                            // The times now stored that this epoch has not
                            // changed, which every state agrees on.
                            let view = building(&self.changes);
                            let mut kept: BTreeSet<Time> = BTreeSet::new();
                            let span = interval(first as i128, last as i128 + 1);
                            for r in view::range(self.store(), &view, &[(*stream, span)])? {
                                if !changed.contains(&r.time) {
                                    kept.insert(r.time);
                                }
                            }
                            let next = Edge {
                                stream: *stream,
                                interval: interval(last as i128 + 1, UNBOUNDED_END as i128),
                                limit: 1,
                                end: End::Oldest,
                            };
                            let found = view::edges(self.store(), &view, &[next])?;
                            kept.extend(found.iter().map(|r| r.reading.time));
                            // A window at w reads the latest row before w, in
                            // [w - max_age, w): the changed row c is that row
                            // for w in (c, n], n the next kept row.
                            for &c in &changed {
                                let n =
                                    kept.range(c + 1..).next().copied().unwrap_or(UNBOUNDED_END);
                                let mut end = n as i128 + 1;
                                if let Some(m) = max_age {
                                    end = end.min(c as i128 + m as i128 + 1);
                                }
                                carried.insert(interval(c as i128 + 1, end));
                            }
                        }
                    }
                }
            }
            Ok(carried.intersect(&interval(after as i128 + 1, UNBOUNDED_END as i128).into()))
        })
    }

    /// The stored output a run of `windows` reads through its own-ports
    /// roles, as `exec` requires. In the bodies of the run's own windows it
    /// is the output published at the base: the run replaces those rows
    /// before any later window reads them, and `exec`, as storage does,
    /// keeps a published value that a new row equals. Elsewhere it is the
    /// epoch so far, with what no longer exists retracted.
    fn stored(&self, windows: &[WindowRef]) -> Result<Vec<OutputRow>> {
        if self.own.is_empty() {
            return Ok(Vec::new());
        }
        let clock = self.shared.clock;
        clock.time(Part::Reads, || {
            let (first, last) = (windows[0].anchor, windows[windows.len() - 1].anchor);
            let view = building(&self.changes);
            let end = self.window.body(last).end;
            let mut rows: BTreeMap<(String, Time), Value> = BTreeMap::new();
            for own in &self.own {
                let reads = self.window.reads(&own.geometry, first);
                for (port, stream) in &own.ports {
                    let found = match own.reach {
                        Reach::Span { .. } => view::range(
                            self.store(),
                            &view,
                            &[(*stream, Interval::new(reads.start, end))],
                        )?,
                        Reach::Latest { .. } => {
                            let mut found = view::range(
                                self.store(),
                                &view,
                                &[(*stream, Interval::new(first, end))],
                            )?;
                            let before = Edge {
                                stream: *stream,
                                interval: reads,
                                limit: 1,
                                end: End::Newest,
                            };
                            let latest = view::edges(self.store(), &view, &[before])?;
                            found.extend(latest.into_iter().map(|r| r.reading));
                            found
                        }
                    };
                    for r in found {
                        rows.insert((port.clone(), r.time), r.value);
                    }
                }
            }
            let bodies: Vec<Interval> =
                windows.iter().map(|w| self.window.body(w.anchor)).collect();
            for own in &self.own {
                for (port, stream) in &own.ports {
                    for body in &bodies {
                        let keys: Vec<(String, Time)> = rows
                            .range((port.clone(), body.start)..(port.clone(), body.end))
                            .map(|(k, _)| k.clone())
                            .collect();
                        for key in keys {
                            rows.remove(&key);
                        }
                    }
                    let requests: Vec<(StreamId, Interval)> =
                        bodies.iter().map(|b| (*stream, *b)).collect();
                    let base = view::range(
                        self.store(),
                        &crate::series::view::View::published(self.shared.base),
                        &requests,
                    )?;
                    for r in base {
                        rows.insert((port.clone(), r.time), r.value);
                    }
                }
            }
            Ok(rows
                .into_iter()
                .map(|((port, time), value)| OutputRow {
                    instance: self.id.key.clone(),
                    port,
                    time,
                    value,
                })
                .collect())
        })
    }

    /// The windows from `exists[start]` that fit in one run, and the rows
    /// they read: windows are added until the rows would pass the budget,
    /// or `until` is reached, and a run has at least one.
    fn take(
        &self,
        exists: &[Time],
        start: usize,
        rows: &Rows,
        until: usize,
    ) -> (usize, Vec<InputRow>) {
        let clock = self.shared.clock;
        clock.time(Part::Reads, || {
            let budget = self.shared.run_rows();
            // `exists` is strictly increasing, so each span binding's `covers`
            // has non-decreasing `start` and `end`. That means `covers` can only
            // overlap the last interval in `covered[k]`, and its fresh tail is
            // always `[max(covers.start, prev_end), covers.end)`.
            let mut covered: Vec<Vec<Interval>> = vec![Vec::new(); self.bound.len()];
            let mut latest: BTreeSet<(usize, Time)> = BTreeSet::new();
            let mut count = 0usize;
            let mut end = start;
            while end < exists.len().min(until) {
                let t = exists[end];
                let mut new = 0usize;
                let mut add_covers = Vec::new();
                let mut add_latest = Vec::new();
                for k in 0..self.bound.len() {
                    let covers = self.covers(k, t);
                    if covers.is_empty() {
                        continue;
                    }
                    if self.bound[k].latest {
                        if let Some(&(time, _)) = slice_range(&rows[k], covers).last()
                            && !latest.contains(&(k, time))
                        {
                            new += 1;
                            add_latest.push((k, time));
                        }
                    } else {
                        let prev_end = covered[k].last().map_or(UNBOUNDED_START, |i| i.end);
                        let fresh = Interval::new(covers.start.max(prev_end), covers.end);
                        new += slice_range(&rows[k], fresh).len();
                        add_covers.push((k, covers));
                    }
                }
                if end > start && count + new > budget {
                    break;
                }
                count += new;
                for (k, c) in add_covers {
                    match covered[k].last_mut() {
                        Some(last) if c.start <= last.end => last.end = last.end.max(c.end),
                        _ => covered[k].push(c),
                    }
                }
                latest.extend(add_latest);
                end += 1;
            }
            let mut input = Vec::with_capacity(count);
            for (k, intervals) in covered.iter().enumerate() {
                for &i in intervals {
                    for (time, value) in slice_range(&rows[k], i) {
                        input.push(self.input_row(k, *time, value));
                    }
                }
            }
            for &(k, time) in &latest {
                let pos = rows[k]
                    .binary_search_by_key(&time, |(t, _)| *t)
                    .expect("latest time came from rows");
                input.push(self.input_row(k, time, &rows[k][pos].1));
            }
            (end, input)
        })
    }

    /// Evaluates one run alone, retrying a crash or a timeout once. The
    /// anchors evaluated, and the output rows; or why the instance stops.
    fn evaluate(&mut self, windows: Vec<WindowRef>, rows: &[InputRow]) -> Result<Step> {
        let stored = self.stored(&windows)?;
        let context = self.context();
        loop {
            let run = Run::new(context, windows.clone(), rows, &stored);
            let executor = self.shared.executor;
            let result = {
                // Retries and the shorter run before a failed window use
                // the same build worker places as the original runs.
                let _entered = self.shared.enter();
                (self.shared.clock).time(Part::Executor, || crate::exec::run(executor, &run))?
            };
            let outcome = result.instances.get(&self.id.key);
            if let Some(step) = self.answer(outcome, result.outputs, rows.len())? {
                return Ok(step);
            }
        }
    }

    /// What a run's `outcome` for the instance, with its `output` rows,
    /// comes to: the anchors evaluated and the output, or why the instance
    /// stops; `None` for a crash or a timeout to try again, once. `rows` is
    /// how many input rows the run had of the instance's.
    fn answer(
        &mut self,
        outcome: Option<&Outcome>,
        output: Vec<OutputRow>,
        rows: usize,
    ) -> Result<Option<Step>> {
        self.report.runs += 1;
        self.report.input_rows += rows as u64;
        match outcome {
            Some(Outcome::Done { evaluated }) => {
                self.report.output_rows += output.len() as u64;
                Ok(Some(Ok((evaluated.clone(), output))))
            }
            Some(Outcome::Failed {
                failure,
                windows: failed,
            }) => {
                let retry = matches!(failure.kind, FailureKind::Crashed | FailureKind::TimedOut);
                if retry && !self.retried {
                    self.retried = true;
                    return Ok(None);
                }
                // A function's raise or invalid output names the windows that failed.
                let per_window = matches!(failure.kind, FailureKind::Raised | FailureKind::Invalid);
                let windows = if per_window && !failed.is_empty() {
                    anchors::points(failed.iter().copied())
                } else {
                    self.range.into()
                };
                Ok(Some(Err(Stop {
                    kind: kind_name(failure.kind),
                    message: failure.message.clone(),
                    windows,
                    named: per_window,
                    at: Some(self.first),
                })))
            }
            None => Err(Error::Invalid(format!(
                "the run's result has no outcome for {}",
                self.id
            ))),
        }
    }

    fn limit(&self, name: &str, limit: u64) -> Stop {
        Stop {
            kind: "limit",
            message: format!("{} exceeds the {name} limit of {limit}", self.id),
            windows: IntervalSet::new(),
            named: false,
            at: None,
        }
    }

    /// The record once the turn is over, with `frontier` where the turn
    /// leaves the frontier and `error` its failure: none once the instance
    /// is built through with no failure. A frontier that moves back gives
    /// up the record's definition when the plan at the cursor is another
    /// ([`Shared::given_up`]).
    fn record(&self, frontier: Time, error: Option<RecordError>) -> Option<Record> {
        if frontier == UNBOUNDED_END && error.is_none() {
            return None;
        }
        Some(match self.shared.records.get(self.id) {
            Some(r) => Record {
                definition: self.shared.given_up(self.id, r, frontier),
                reflects: r.reflects,
                frontier,
                error,
            },
            None => Record {
                definition: self.cut_definition(),
                reflects: self.reflects,
                frontier,
                error,
            },
        })
    }

    /// The failure a turn that does not fail leaves: a kept one's.
    fn kept_error(&self) -> Option<RecordError> {
        match self.kept {
            true => self.shared.records.get(self.id)?.error.clone(),
            false => None,
        }
    }

    /// What a turn that did not fail and leaves `record` reports.
    fn status(&self, record: Option<&Record>, evaluated: bool) -> Status {
        match record {
            _ if self.kept => Status::Kept,
            None if evaluated => Status::Evaluated,
            None => Status::Current,
            Some(r) if self.cap < UNBOUNDED_END && r.frontier >= self.cap => Status::Held,
            Some(_) => Status::Building,
        }
    }

    /// The turn of an instance with nothing to evaluate, which leaves its
    /// frontier at `frontier`.
    fn untouched(self, frontier: Time) -> Visited {
        let record = self.record(frontier, self.kept_error());
        let status = self.status(record.as_ref(), false);
        Visited::unchanged(record, status)
    }

    /// The turn of an instance whose work, the windows in `dirty`, does not
    /// fit the pass's budget, before it reads anything (section 4 of the
    /// design). In a live pass its frontier moves back to the earliest
    /// dirty window, which is the general rule: work that cannot be done
    /// now moves the frontier back to the first window not done. The
    /// windows before it are current at the read point, since none is
    /// dirty; those after it were computed at the cursor, which is the
    /// record's `reflects` for an instance that had none, or later. Build
    /// passes then evaluate the windows whose inputs changed since. In a
    /// build pass the frontier stays where it was.
    fn postpone(self, dirty: &IntervalSet) -> Visited {
        let old = self.shared.records.get(self.id).map(|r| r.frontier);
        let frontier = match self.slice {
            Some(_) => old.unwrap_or(UNBOUNDED_END),
            None => {
                let below = self.limit.unwrap_or(UNBOUNDED_END);
                // Retractions wait for the build passes too.
                let start = dirty.union(&self.gone).hull().map_or(below, |h| h.start);
                if start == UNBOUNDED_START {
                    // Nothing is built: the frontier stays unbounded. Its
                    // first anchor would be a time just after it, which
                    // later passes would enumerate windows from, one by one.
                    return self.untouched(UNBOUNDED_START);
                }
                // On a grid, the first anchor of the dirty set.
                let range = self.window.anchors_in(Interval::new(start, below));
                let first = range.and_then(|r| r.first()).unwrap_or(start);
                first.min(below)
            }
        };
        self.untouched(frontier)
    }

    /// The streams the `Span` roles read for the windows anchored in
    /// `scope`, bound and own-ports alike, and the hull of the times they
    /// read there; `None` when they read nothing. A `Latest` role reads at
    /// most one row a window, which the windows' driving rows bound, so it
    /// is left out.
    fn span_reads(&self, scope: Interval) -> Option<(Vec<StreamId>, Interval)> {
        if scope.is_empty() {
            return None;
        }
        let reads = |role: &Role| {
            let start = match scope.start > UNBOUNDED_START {
                true => self.window.reads(role, scope.start).start,
                false => UNBOUNDED_START,
            };
            let end = match scope.end < UNBOUNDED_END {
                true => self.window.reads(role, scope.end).end,
                false => UNBOUNDED_END,
            };
            Interval::new(start, end)
        };
        let bound = self
            .bound
            .iter()
            .filter(|b| !b.latest)
            .map(|b| (b.id, reads(&b.geometry).intersect(&b.span)));
        let own = self
            .own
            .iter()
            .filter(|o| matches!(o.reach, Reach::Span { .. }))
            .flat_map(|o| o.ports.iter().map(move |(_, id)| (*id, reads(&o.geometry))));
        let (mut from, mut to) = (UNBOUNDED_END, UNBOUNDED_START);
        let mut streams = Vec::new();
        for (id, read) in bound.chain(own).filter(|(_, r)| !r.is_empty()) {
            streams.push(id);
            from = from.min(read.start);
            to = to.max(read.end);
        }
        streams.sort_unstable();
        streams.dedup();
        (!streams.is_empty()).then(|| (streams, Interval::new(from, to)))
    }

    /// The rows the `Span` roles hold for the windows anchored in
    /// `scope`, counted without reading them ([`Store::extent`]), with the
    /// streams and times counted.
    fn count(&self, scope: Interval) -> Result<Option<(u64, Vec<StreamId>, Interval)>> {
        let Some((streams, reads)) = self.span_reads(scope) else {
            return Ok(None);
        };
        let found = view::extent(
            self.store(),
            &building(&self.changes),
            Some(&streams),
            reads,
        )?;
        let rows = found.iter().map(|e| e.count).sum();
        Ok(Some((rows, streams, reads)))
    }

    /// Whether what a live turn over `dirty` would read fits what is left
    /// of the pass's budget, counted before reading it. Any instance but
    /// one that reads its own output counts each interval of `dirty` (the
    /// hull, past [`FIT_INTERVALS`] of them), and either fits or reads
    /// nothing ([`Fit::None`]). One that reads its own output reads from
    /// its first dirty window to its frontier, so that its carry can go
    /// on; when that does not fit, its rows are counted by bucket
    /// ([`Store::counts`]) and the turn reads as far as they fit, at least
    /// one bucket ([`Fit::Until`]). In a build pass only a built-side
    /// turn of one that reads its own output is counted ([`Dirty::start`]).
    ///
    /// What fits is reserved in the pass's budget ([`Budget::reserve`]),
    /// so that turns counted in parallel do not each take what is left;
    /// the rows reserved are returned, for the caller to release once the
    /// turn's reads are charged.
    fn fit(&self, dirty: &IntervalSet) -> Result<(Fit, u64)> {
        let budget = &self.shared.budget;
        // Retracting what is no longer eligible reads the stored output
        // there; it is done whole or postponed whole.
        let retracting = self.retracting()?;
        if !budget.reserve(retracting) {
            return Ok((Fit::None, 0));
        }
        let (fit, rows) = self.fit_reads(dirty)?;
        if matches!(fit, Fit::None) {
            budget.release(retracting);
            return Ok((Fit::None, 0));
        }
        Ok((fit, rows + retracting))
    }

    /// The stored output rows over the bodies of [`Work::gone`], which a
    /// live turn retracts.
    fn retracting(&self) -> Result<u64> {
        let Some(hull) = anchors::bodies(&self.window, &self.gone).hull() else {
            return Ok(0);
        };
        let streams: Vec<StreamId> = self.output_streams().collect();
        let extents = self
            .store()
            .extent(self.shared.base, Some(&streams), hull, None)?;
        Ok(extents.iter().map(|e| e.count).sum())
    }

    /// [`Work::fit`] for the reads of the windows in `dirty`.
    fn fit_reads(&self, dirty: &IntervalSet) -> Result<(Fit, u64)> {
        let Some(hull) = dirty.hull() else {
            return Ok((Fit::All, 0));
        };
        let budget = &self.shared.budget;
        let below = self.limit.unwrap_or(UNBOUNDED_END);
        if self.own.is_empty() {
            let mut scopes: Vec<Interval> = dirty.iter().copied().collect();
            if scopes.len() > FIT_INTERVALS {
                scopes = vec![hull];
            }
            let mut rows = 0u64;
            for scope in scopes {
                let scope = scope.intersect(&Interval::new(UNBOUNDED_START, below));
                rows += self.count(scope)?.map_or(0, |(n, _, _)| n);
                if rows > budget.left() {
                    return Ok((Fit::None, 0));
                }
            }
            return Ok(match budget.reserve(rows) {
                true => (Fit::All, rows),
                false => (Fit::None, 0),
            });
        }
        let scope = Interval::new(hull.start, below);
        let Some((rows, streams, reads)) = self.count(scope)? else {
            return Ok((Fit::All, 0));
        };
        if budget.reserve(rows) {
            return Ok((Fit::All, rows));
        }
        // Count by bucket from the first bucket read, and read as far as
        // the buckets fit. A cut in read time is a cut in anchor time to
        // within a window, which is all the budget needs.
        let width = build::width(&self.window, self.shared.settings.build_bucket);
        let start = build::floor(reads.start, width);
        let counts = self.store().counts(
            self.shared.base,
            &streams,
            Interval::new(start, reads.end),
            width,
        )?;
        let mut buckets: BTreeMap<Time, u64> = BTreeMap::new();
        for c in counts {
            *buckets.entry(build::floor(c.start, width)).or_default() += c.rows;
        }
        // The first bucket is read whatever is left, so that the carry
        // moves; the others only while they can be reserved.
        let mut taken = 0u64;
        let mut until = None;
        for (&at, &n) in &buckets {
            match until {
                None => budget.hold(n),
                Some(_) if !budget.reserve(n) => break,
                Some(_) => {}
            }
            taken += n;
            until = Some(at.saturating_add(width));
        }
        let cut = until.unwrap_or(below).max(hull.start.saturating_add(1));
        Ok(match cut < below {
            true => (Fit::Until(cut), taken),
            false => (Fit::All, taken),
        })
    }

    /// After the runs of a turn with a cut: if the carry would have gone on
    /// past it, the frontier moves back to the first anchor it would have
    /// evaluated there (section 5 of the design, a change behind the
    /// frontier).
    fn rewound(&mut self, pending: &IntervalSet) {
        let Some(cut) = self.cut else {
            return;
        };
        let below = self.limit.unwrap_or(UNBOUNDED_END);
        let rest = pending.intersect(&Interval::new(cut, below).into());
        if let Some(h) = rest.hull() {
            let at = h.start.max(cut);
            // On a grid, the first anchor at or after it.
            let at = match self.window.anchors_in(Interval::new(at, UNBOUNDED_END)) {
                Some(range) => range.first().unwrap_or(at),
                None => at,
            };
            self.rewind = Some(at.min(below));
        }
    }

    /// The instance's turn, from how its work stopped, if it did.
    ///
    /// Work that did not fail leaves the frontier at the end of a slice, or
    /// in a live turn where it worked below: the record's frontier or the
    /// cap, or where an own-ports carry stopped.
    ///
    /// A failure sets the frontier (section 7 of the design). One the
    /// function named windows for keeps what the turn did before the body
    /// of the first anchor that failed, which becomes the frontier: the
    /// windows evaluated before it, and what was retracted there. From the
    /// frontier on the stored output stays as it was. Any other failure
    /// keeps nothing: a live turn's frontier is then the first dirty
    /// anchor, and a slice's stays where it was. A frontier only moves
    /// back in a live turn, never past where it worked below, and a kept
    /// failure adds its windows to those already failed. A live turn that
    /// keeps nothing moves its frontier back to its first retraction too,
    /// so windows that left the active interval are not left behind it.
    fn finish(mut self, stopped: Stopped<()>, dirty: IntervalSet) -> Result<Visited> {
        let owned = self.shared.owned(self.id)?;
        self.report.evaluated.sort_unstable();
        let below = self.limit.unwrap_or(UNBOUNDED_END);
        // Every dirty window was evaluated or retracted, or found to have
        // no window, up to where the turn stopped.
        let processed = dirty.union(&self.gone);
        let before = |t: Time| processed.intersect(&Interval::new(UNBOUNDED_START, t).into());
        let stop = match stopped {
            Ok(()) => {
                let (frontier, changes, done) = match (self.slice, self.rewind) {
                    (Some(slice), _) => {
                        (slice.end, self.changes.restrict(&owned), before(slice.end))
                    }
                    (None, Some(at)) => {
                        let built = Interval::new(UNBOUNDED_START, self.window.body(at).start);
                        (
                            at.min(below),
                            self.changes.restrict_within(&owned, built),
                            before(at.min(below)),
                        )
                    }
                    (None, None) => (below, self.changes.restrict(&owned), processed.clone()),
                };
                let record = self.record(frontier, self.kept_error());
                self.report.status = self.status(record.as_ref(), true);
                return Ok(Visited {
                    changes: Some(changes),
                    owned,
                    record,
                    report: self.report,
                    done,
                });
            }
            Err(stop) => stop,
        };
        let named = stop.named && stop.at.is_some();
        let old = self.shared.records.get(self.id).map(|r| r.frontier);
        let frontier = match (self.slice, stop.at) {
            (Some(_), Some(at)) if named => at.max(old.unwrap_or(at)),
            (Some(_), _) => old.unwrap_or(UNBOUNDED_START),
            (None, Some(at)) if named => at,
            // Nothing kept, the retractions included: they are done again
            // from the first of them.
            (None, _) => dirty
                .union(&self.gone)
                .hull()
                .map_or(UNBOUNDED_START, |h| h.start),
        }
        .min(below);
        // What the function named kept the windows before the first that
        // failed, which is where the frontier stays or moves back to.
        let done = match named {
            true => before(frontier),
            false => IntervalSet::new(),
        };
        let error = match self.kept {
            true => union(
                self.shared.records[self.id].error.as_ref(),
                stop.error(dirty),
            ),
            false => stop.error(dirty),
        };
        let record = self.record(frontier, Some(error));
        let mut report = self.report;
        report.status = Status::Failed;
        if !named {
            report.evaluated.clear();
            return Ok(Visited {
                record,
                report,
                ..Visited::unchanged(None, Status::Failed)
            });
        }
        let built = Interval::new(UNBOUNDED_START, self.window.body(frontier).start);
        report.evaluated.retain(|t| *t < frontier);
        Ok(Visited {
            changes: Some(self.changes.restrict_within(&owned, built)),
            owned,
            record,
            report,
            done,
        })
    }

    /// Everything before the runs: the windows that exist and the rows
    /// they read, the limits that can be checked before any call, and the
    /// retraction of what no longer exists.
    fn prepare(&mut self, dirty: &IntervalSet) -> Result<Stopped<Prepared>> {
        let own = !self.own.is_empty();
        // An instance that reads its own output sends every window from its
        // first dirty or retracted one, so that its runs carry changes
        // forward: after anchors leave the active interval, the first
        // eligible window starts again from empty state. Never at or past
        // a limit, and never outside the active interval.
        let mut scope = match (own, dirty.union(&self.gone).hull()) {
            (true, Some(hull)) => Interval::new(hull.start, UNBOUNDED_END).into(),
            _ => dirty.clone(),
        };
        scope = scope.intersect(&self.active.into());
        if let Some(limit) = self.limit {
            scope = scope.intersect(&Interval::new(UNBOUNDED_START, limit).into());
        }
        if let Some(cut) = self.cut {
            scope = scope.intersect(&Interval::new(UNBOUNDED_START, cut).into());
        }
        let candidates = self.candidates(&scope)?;
        let rows = self.read(&candidates)?;
        let exists = self.existing(&candidates, &rows)?;
        if let (Some(&first), Some(&last)) = (exists.first(), exists.last()) {
            self.range = Interval::new(first, last.saturating_add(1));
        }
        // The limits count what the epoch may need of the instance, never
        // how its runs divide it, so that what is recorded does not depend
        // on the row budget. Windows and input rows are checked before any
        // call: the windows that exist in the scope (for an instance that
        // reads its own output, every one from its first dirty anchor) and
        // the distinct rows they read. Output rows can only be counted once
        // the function has answered, so they are checked after every run
        // has succeeded: a function's failure is recorded first.
        let limits = self.shared.settings.limits;
        if exists.len() as u64 > limits.windows {
            return Ok(Err(self.limit("windows", limits.windows)));
        }
        let read: usize = rows.iter().map(Vec::len).sum();
        if read as u64 > limits.input_rows {
            return Ok(Err(self.limit("input_rows", limits.input_rows)));
        }

        // What no longer exists is retracted, and in a slice, what cannot
        // exist.
        // Past a cut nothing was looked for, so nothing there is gone.
        let looked = match self.cut {
            Some(cut) => dirty.intersect(&Interval::new(UNBOUNDED_START, cut).into()),
            None => dirty.clone(),
        };
        let existing = anchors::points(exists.iter().copied().filter(|t| looked.contains(*t)));
        let gone = looked.subtract(&existing).union(&self.gone);
        self.retract(&gone)?;
        let mut pending = dirty.clone();
        if own {
            pending = pending.union(&self.carry(UNBOUNDED_START, Interval::ALL)?);
        }
        if let Some(limit) = self.limit {
            pending = pending.intersect(&Interval::new(UNBOUNDED_START, limit).into());
        }
        Ok(Ok(Prepared {
            exists,
            rows,
            pending,
        }))
    }

    /// The run of the windows at `anchors`.
    fn windows(&self, anchors: &[Time], pending: &IntervalSet) -> Vec<WindowRef> {
        let own = !self.own.is_empty();
        anchors
            .iter()
            .map(|&t| WindowRef {
                direct: !own || pending.contains(t),
                ..WindowRef::new(&self.id.key, t)
            })
            .collect()
    }

    /// Whether the instance's runs may be evaluated at once rather than one
    /// after another ([`Work::runs_at_once`]): in a build pass, for an
    /// instance that does not read its own output. Such an instance's runs
    /// are independent: a window reads only bound inputs, which no run of
    /// the instance writes, so a run's windows and rows are the same
    /// whatever the runs before it returned.
    ///
    /// An instance that reads its own output carries each run's output into
    /// the next, and stays in order. A live turn's runs stay in order too:
    /// a live pass's large work goes to building, and its runs go to the
    /// live workers, which a single turn should not take all of.
    fn at_once(&self) -> bool {
        self.slice.is_some() && self.own.is_empty()
    }

    /// The runs of the windows from `first`, a run already cut, on, all
    /// sent to the executor at once ([`Work::at_once`]), and their answers
    /// taken in order as [`Work::runs_from`] takes them.
    ///
    /// The runs are cut first, in order, exactly as `runs_from` cuts them,
    /// so that what each one holds does not depend on how they are sent.
    /// Each waits for a place with the build's workers (`Shared::enter`),
    /// so a slice of thousands of windows keeps every worker busy by
    /// itself: on Eichler a build pass of one `kwh-*` reader's 50,000
    /// windows used to keep one worker of two busy, its runs one after
    /// another. Every answer is then taken in order: a crash or a timeout
    /// is tried again alone, once, a raise names its windows and the later
    /// runs' output is discarded, and a stop ends the turn, as if the runs
    /// had been made one after another. What changes is only the work done:
    /// runs after a stop were evaluated anyway, and the report counts the
    /// runs answered.
    fn runs_at_once(
        &mut self,
        exists: &[Time],
        rows: &Rows,
        first: (usize, usize, Run<'a>),
        pending: &mut IntervalSet,
    ) -> Result<Stopped<()>> {
        let mut runs = vec![first];
        let mut i = runs[0].1;
        while let Some(start) = next(exists, pending, i) {
            let until = start.saturating_add(self.shared.run_windows());
            let (end, input) = self.take(exists, start, rows, until);
            let windows = self.windows(&exists[start..end], pending);
            let run = Run {
                context: self.context(),
                windows,
                rows: input,
                stored: Vec::new(),
            };
            runs.push((start, end, run));
            i = end;
        }
        let shared = self.shared;
        let answers = runs
            .par_iter()
            .map(|(_, _, run)| {
                let _entered = shared.enter();
                (shared.clock).time(Part::Executor, || crate::exec::run(shared.executor, run))
            })
            .collect::<Vec<_>>();
        let mut raised = None;
        for ((start, end, run), answer) in runs.into_iter().zip(answers) {
            self.first = exists[start];
            let crate::exec::RunResult { outputs, instances } = answer?;
            let outcome = instances.get(&self.id.key);
            let step = match self.answer(outcome, outputs, run.rows.len())? {
                Some(step) => step,
                None => self.evaluate(run.windows, &run.rows)?,
            };
            if let Some(stop) =
                self.absorb((exists, rows, start, end), step, &mut raised, pending)?
            {
                return Ok(Err(stop));
            }
        }
        self.rewound(pending);
        self.conclude(raised)
    }

    /// The runs from window `i` of `exists`, after a raise if `raised`.
    fn runs_from(
        &mut self,
        exists: &[Time],
        rows: &Rows,
        mut i: usize,
        pending: &mut IntervalSet,
        mut raised: Option<Stop>,
    ) -> Result<Stopped<()>> {
        while let Some(start) = next(exists, pending, i) {
            let until = start.saturating_add(self.shared.run_windows());
            let (end, input) = self.take(exists, start, rows, until);
            self.first = exists[start];
            let windows = self.windows(&exists[start..end], pending);
            let step = self.evaluate(windows, &input)?;
            if let Some(stop) =
                self.absorb((exists, rows, start, end), step, &mut raised, pending)?
            {
                return Ok(Err(stop));
            }
            i = end;
        }
        self.rewound(pending);
        self.conclude(raised)
    }

    /// Takes the step of the run of `exists[start..end]` into the pass: its
    /// output applied. `Some` when the instance stops now. `run` is
    /// `(exists, rows, start, end)`.
    ///
    /// After a window raises, an instance that does not read its own output
    /// goes on through its runs, discarding their output, so that the
    /// record names every window that raises however the runs fall.
    ///
    /// The first run that fails on windows it names is made again over its
    /// windows before the first failed one, by themselves, and their output
    /// kept: what a failure keeps is then every window before it, whatever
    /// the runs. The failure's frontier is that first failed window, or the
    /// run's first if the shorter run fails too.
    fn absorb(
        &mut self,
        run: (&[Time], &Rows, usize, usize),
        step: Step,
        raised: &mut Option<Stop>,
        pending: &mut IntervalSet,
    ) -> Result<Option<Stop>> {
        let (exists, _, _, end) = run;
        let own = !self.own.is_empty();
        let (evaluated, output) = match (step, &mut *raised) {
            (Ok(_), Some(_)) => return Ok(None),
            (Ok(done), None) => done,
            (Err(mut stop), raised) if stop.named => {
                if raised.is_none() {
                    stop.at = Some(self.before_failure(run, &stop, pending)?);
                }
                if own {
                    // Its later windows read this one's output, so it
                    // stops at the first that failed, and records that one
                    // alone: which others a run names depends on how the
                    // windows fell into runs.
                    if let Some(first) = stop.windows.hull() {
                        stop.windows = Interval::point(first.start).into();
                    }
                    return Ok(Some(stop));
                }
                match raised {
                    Some(first) => first.windows = first.windows.union(&stop.windows),
                    None => *raised = Some(stop),
                }
                return Ok(None);
            }
            (Err(stop), _) => return Ok(Some(stop)),
        };
        self.keep(exists, end, evaluated, output, pending)?;
        Ok(None)
    }

    /// Applies one run's output, ending at `exists[end - 1]`: its anchors'
    /// bodies replaced with `output`.
    fn keep(
        &mut self,
        exists: &[Time],
        end: usize,
        evaluated: Vec<Time>,
        output: Vec<OutputRow>,
        pending: &mut IntervalSet,
    ) -> Result<()> {
        let bodies: IntervalSet = evaluated.iter().map(|&t| self.window.body(t)).collect();
        let rows: Vec<Reading> = output
            .into_iter()
            .map(|row| Reading {
                stream: self.outputs[&row.port],
                time: row.time,
                value: row.value,
            })
            .collect();
        let ops = self.replace(&bodies, rows);
        self.apply(&ops)?;
        self.report.evaluated.extend(evaluated);
        if !self.own.is_empty() {
            let last = exists[end - 1];
            let within = bodies.hull().unwrap_or(Interval::new(last, last));
            *pending = pending.union(&self.carry(last, within)?);
            if let Some(limit) = self.limit {
                *pending = pending.intersect(&Interval::new(UNBOUNDED_START, limit).into());
            }
        }
        Ok(())
    }

    /// For the first run that failed on windows it named, `run`, the
    /// frontier: its windows before the first failed one are made again by
    /// themselves and kept, and the frontier is that window; if they fail
    /// too, nothing of the run is kept and the frontier is its first window.
    fn before_failure(
        &mut self,
        run: (&[Time], &Rows, usize, usize),
        stop: &Stop,
        pending: &mut IntervalSet,
    ) -> Result<Time> {
        let (exists, rows, start, end) = run;
        let failed = stop.windows.hull().map_or(exists[start], |h| h.start);
        let k = start + exists[start..end].partition_point(|&t| t < failed);
        if k == start {
            return Ok(exists[start]);
        }
        let (_, input) = self.take(exists, start, rows, k);
        let windows = self.windows(&exists[start..k], pending);
        match self.evaluate(windows, &input)? {
            Ok((evaluated, output)) => {
                self.keep(exists, k, evaluated, output, pending)?;
                Ok(failed)
            }
            Err(_) => Ok(exists[start]),
        }
    }

    /// After the last run: the first raise and the output limit.
    fn conclude(&mut self, raised: Option<Stop>) -> Result<Stopped<()>> {
        if let Some(stop) = raised {
            return Ok(Err(stop));
        }
        let limits = self.shared.settings.limits;
        if self.report.output_rows > limits.output_rows {
            return Ok(Err(self.limit("output_rows", limits.output_rows)));
        }
        Ok(Ok(()))
    }
}

/// One run's step for an instance: the anchors evaluated and the output
/// rows, or why the instance stops.
type Step = Stopped<(Vec<Time>, Vec<OutputRow>)>;

/// An instance's windows that exist and the rows they read, ready for its
/// runs: the windows in `pending`.
struct Prepared {
    exists: Vec<Time>,
    rows: Rows,
    pending: IntervalSet,
}

/// The first of `exists` at or after `i` in `pending`.
fn next(exists: &[Time], pending: &IntervalSet, i: usize) -> Option<usize> {
    (i..exists.len()).find(|&j| pending.contains(exists[j]))
}

/// `new`, with the windows of `old`, a failure already recorded, added to
/// its own.
fn union(old: Option<&RecordError>, new: RecordError) -> RecordError {
    let RecordError::Failed {
        kind,
        message,
        windows,
    } = new;
    let windows = match old {
        Some(RecordError::Failed { windows: w, .. }) => windows.union(w),
        None => windows,
    };
    RecordError::Failed {
        kind,
        message,
        windows,
    }
}

/// The most intervals of dirty windows [`Work::fit`] counts one by one.
const FIT_INTERVALS: usize = 16;

/// How much of a live turn fits the pass's budget ([`Work::fit`]).
enum Fit {
    /// All of it.
    All,
    /// None of it: the instance gets a frontier at its earliest dirty
    /// window.
    None,
    /// For an instance that reads its own output, the windows before this
    /// time.
    Until(Time),
}
