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
//! Windows before it are current at `G` and get the live work since `G`;
//! a failed instance that is not due for a retry gets only that, and the
//! windows from its frontier on wait. A failure moves the frontier back:
//! to the first anchor of the run that failed when the function named its
//! windows, keeping the windows before it, and otherwise to the first
//! dirty anchor, keeping nothing.

use crate::exec::{Context, Executor, FailureKind, InputRow, Outcome, OutputRow, Run, WindowRef};
use crate::geometry::{
    Anchors, Interval, IntervalSet, Reach, Role, Time, UNBOUNDED_END, UNBOUNDED_START, Window,
};
use crate::plan::{Active, Class, Comparison, Dag, InstanceId, Reads, Template};
use crate::repair::anchors;
use crate::repair::prefetch::Wanted;
use crate::repair::{
    Clock, Error, InstanceReport, Number, Part, Progress, Result, Settings, Status, building,
};
use crate::series::view;
use crate::series::{
    Changes, Edge, End, Op, Reading, Record, RecordError, Records, Store, StreamId, Value,
    by_stream,
};
use std::collections::{BTreeMap, BTreeSet};

/// What every instance's task in a pass shares.
pub(crate) struct Shared<'a> {
    /// Where every read goes: a `PassStore`, which answers reads at `base`
    /// with sources there and derived streams at the published epoch.
    pub store: &'a dyn Store,
    pub executor: &'a dyn Executor,
    pub settings: &'a Settings,
    /// The read point `H`: the epoch the pass reads at and its overlay is
    /// on top of.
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
    /// Every stream's id, by name.
    pub ids: &'a BTreeMap<String, StreamId>,
    /// How the plan at the read point differs from the plan at each cut,
    /// by the cut's epoch.
    pub comparisons: &'a BTreeMap<Number, std::sync::Arc<Comparison>>,
    /// Where the time goes.
    pub clock: &'a Clock,
    /// Optional live progress counters updated as instances finish.
    pub progress: Option<&'a Progress>,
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
}

impl Visited {
    /// A turn that changes no stream.
    fn unchanged(record: Option<Record>, status: Status) -> Self {
        Self {
            changes: None,
            owned: BTreeSet::new(),
            record,
            report: InstanceReport::new(status),
        }
    }
}

impl<'a> Shared<'a> {
    fn id_of(&self, name: &str) -> Result<StreamId> {
        self.ids
            .get(name)
            .copied()
            .ok_or_else(|| Error::Invalid(format!("no stream {name:?}")))
    }

    /// The execution context for `template`, kept with the plan
    /// ([`Active::context`]) from one epoch to the next.
    pub fn context(&self, template: &str) -> &'a Context {
        self.plan
            .context(template)
            .expect("a validated plan builds a context")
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
    /// and is evaluated whole when due.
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

/// `id`'s turn in the pass, as far as its reads: `held` when an instance
/// it reads has a record, `changes` the pass so far on the streams it
/// touches. Every read the turn makes goes to `store`, which must answer
/// as the pass's store would.
///
/// The turn is over unless the instance has dirty windows to bring
/// ([`Begun::Dirty`]), which the scheduler reads for together with the
/// others of its group before it goes on.
pub(crate) fn begin<'a>(
    shared: &'a Shared<'a>,
    store: &'a dyn Store,
    id: &'a InstanceId,
    held: bool,
    changes: Changes,
) -> Result<Begun<'a>> {
    let template = &shared.plan.templates[&id.template];
    let record = shared.records.get(id);
    let (reflects, definition) = shared.cut(id);
    let unchanged = |status| Visited::unchanged(record.cloned(), status);
    if held {
        // Nothing is built while an input is behind: the frontier goes
        // back to the start, and a failure stays recorded.
        let record = match record {
            Some(r) => Record {
                definition: shared.given_up(id, r, UNBOUNDED_START),
                frontier: UNBOUNDED_START,
                ..r.clone()
            },
            None => Record {
                definition: definition
                    .unwrap_or_else(|| shared.base_plan.digest(id).unwrap_or_default().to_owned()),
                reflects,
                frontier: UNBOUNDED_START,
                error: None,
            },
        };
        return Ok(Begun::Done(Visited {
            record: Some(record),
            ..unchanged(Status::Held)
        }));
    }
    // No shortcut for an instance with no record: its source changes are
    // in the store at the read point, not in `changes`, and the dirty rule
    // finds them in memory (`PassStore::changed`) without a query.
    let mut work = Work::new(shared, id, template, changes, reflects, definition)?.reading(store);
    if let Some(Record {
        error: Some(RecordError::Failed { windows, .. }),
        frontier,
        ..
    }) = record
        && !work.due(windows, shared.cursor)?
    {
        // Not due: the windows before the frontier are current at the
        // cursor and get the live work since it; the rest wait. Not being
        // due means the plan left the instance alone since the cursor, so
        // the dirty rule from there is never the whole instance. An
        // instance that reads its own output has nothing built (below).
        let before: IntervalSet = Interval::new(UNBOUNDED_START, *frontier).into();
        let dirty = match work.dirty(shared.cursor)? {
            Some(d) => d.intersect(&before),
            None => before,
        };
        if dirty.is_empty() || !work.own.is_empty() {
            return Ok(Begun::Done(unchanged(Status::Kept)));
        }
        work.limit = Some(*frontier);
        work.report.status = Status::Kept;
        return Ok(Begun::Dirty(Dirty {
            work,
            whole: false,
            dirty,
        }));
    }
    // The stale side from the record's cut, whole unless the record names
    // the current definition; the built side, before the frontier, from
    // the cursor, under the plan then.
    let mut dirty = match record {
        Some(r) if Some(r.definition.as_str()) != shared.plan.digest(id) => None,
        _ => work.dirty(work.reflects)?,
    };
    if let Some(r) = record
        && r.frontier > UNBOUNDED_START
    {
        let before: IntervalSet = Interval::new(UNBOUNDED_START, r.frontier).into();
        let built = match work.dirty(shared.cursor)? {
            Some(d) => d.intersect(&before),
            None => before,
        };
        dirty = dirty.map(|d| d.union(&built));
    }
    let whole = dirty.is_none();
    let dirty = dirty.unwrap_or_else(|| Interval::ALL.into());
    if dirty.is_empty() {
        return Ok(Begun::Done(Visited::unchanged(None, Status::Current)));
    }
    Ok(Begun::Dirty(Dirty { work, whole, dirty }))
}

/// How far an instance's turn got before its reads.
pub(crate) enum Begun<'a> {
    /// The turn is over.
    Done(Visited),
    /// It has dirty windows to bring.
    Dirty(Dirty<'a>),
}

/// An instance with dirty windows, before it reads them.
pub(crate) struct Dirty<'a> {
    work: Work<'a>,
    /// Whether every window is dirty: its definition is not the cut's.
    whole: bool,
    dirty: IntervalSet,
}

impl<'a> Dirty<'a> {
    /// The instance.
    pub fn id(&self) -> &'a InstanceId {
        self.work.id
    }

    /// Whether its reads can be made with others': it is not computed
    /// whole, does not read its own output, and its dirty anchors are
    /// bounded, so that what it reads is known before it reads it.
    fn shareable(&self) -> bool {
        let w = &self.work;
        !self.whole
            && w.own.is_empty()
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
        // `view::apply` reads at most `READ_INTERVALS` intervals of a
        // stream, filling the gaps between them; past that many, the hull
        // holds whatever it reads.
        let mut bodies = anchors::bodies(&w.window, &self.dirty);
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
            whole,
            dirty,
        } = self;
        let prepared = match work.prepare(whole, &dirty)? {
            Ok(p) => p,
            Err(stop) => return Ok(Started::Done(work.finish(Err(stop), dirty)?)),
        };
        let Some(start) = next(&prepared.exists, &prepared.pending, 0) else {
            let stopped = work.conclude(None)?;
            return Ok(Started::Done(work.finish(stopped, dirty)?));
        };
        let (end, input) = work.take(&prepared.exists, start, &prepared.rows, usize::MAX);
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
        // More than one run: the first, already taken, and then the rest,
        // one after another, as `Work::runs` makes them.
        let Prepared {
            exists,
            rows,
            mut pending,
        } = prepared;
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
    /// For a failed instance not due for a retry, its frontier: nothing at
    /// or after it is evaluated, retracted or carried to.
    limit: Option<Time>,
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
    /// rebound span.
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
            }
            Ok(Some(dirty))
        })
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

    /// For a grid, the anchors whose windows may exist: the readers of each
    /// driving binding's readings. `None` for instant anchors.
    fn hull(&self) -> Result<Option<IntervalSet>> {
        if matches!(self.window.anchors(), Anchors::Instant) {
            return Ok(None);
        }
        let mut hull = IntervalSet::new();
        for b in self.bound.iter().filter(|b| b.geometry.driving) {
            let found = view::extent(
                self.store(),
                &building(&self.changes),
                Some(&[b.id]),
                b.span,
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
                    false => scope.intersect(&self.hull()?.expect("a grid")),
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
    /// at the base: for a `Span`, the readers of every changed time; for a
    /// `Latest`, the anchors whose latest row is one that changed.
    fn carry(&self, after: Time) -> Result<IntervalSet> {
        let clock = self.shared.clock;
        clock.time(Part::Dirty, || {
            let mut carried = IntervalSet::new();
            for own in &self.own {
                for (_, stream) in &own.ports {
                    let changed: BTreeSet<Time> = self
                        .changes
                        .range(*stream, Interval::ALL)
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
            let budget = self.shared.settings.row_budget;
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
            let result =
                (self.shared.clock).time(Part::Executor, || crate::exec::run(executor, &run))?;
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

    /// The instance's turn, from how its work stopped, if it did.
    ///
    /// A failure sets the frontier (section 7 of the design). One the
    /// function named windows for keeps what the pass did before the body
    /// of the run's first anchor, which becomes the frontier: the windows
    /// evaluated before that run, and what was retracted there. From the
    /// frontier on the stored output stays as it was. Any other failure
    /// keeps nothing, and the frontier is the first dirty anchor. A failed
    /// instance's live work below its frontier can only move the frontier
    /// back, and adds its windows to those already failed.
    fn finish(mut self, stopped: Stopped<()>, dirty: IntervalSet) -> Result<Visited> {
        let old = self.shared.records.get(self.id);
        match stopped {
            Ok(()) => {
                let owned = self.shared.owned(self.id)?;
                let changes = self.changes.restrict(&owned);
                self.report.evaluated.sort_unstable();
                // Live work below a frontier leaves the record as it was.
                let record = self.limit.and(old.cloned());
                Ok(Visited {
                    changes: Some(changes),
                    owned,
                    record,
                    report: self.report,
                })
            }
            Err(stop) => {
                // An instance that reads its own output keeps nothing and
                // has nothing built: its carry compares each window with
                // the stored one before it, which a frontier would leave
                // at two cursors. Building it in slices is step 3d's.
                let own = !self.own.is_empty();
                let named = stop.named && stop.at.is_some() && !own;
                let frontier = match (named, stop.at) {
                    _ if own => UNBOUNDED_START,
                    (true, Some(at)) => at,
                    _ => dirty.hull().map_or(UNBOUNDED_START, |h| h.start),
                };
                let error = stop.error(dirty);
                let record = match (old, self.limit) {
                    (Some(r), Some(limit)) => {
                        let frontier = frontier.min(limit).min(r.frontier);
                        Record {
                            definition: self.shared.given_up(self.id, r, frontier),
                            frontier,
                            error: Some(union(r.error.as_ref(), error)),
                            ..r.clone()
                        }
                    }
                    (Some(r), None) => Record {
                        definition: self.shared.given_up(self.id, r, frontier),
                        frontier,
                        error: Some(error),
                        ..r.clone()
                    },
                    (None, _) => Record {
                        definition: self.cut_definition(),
                        reflects: self.reflects,
                        frontier,
                        error: Some(error),
                    },
                };
                let mut report = self.report;
                report.status = Status::Failed;
                if !named {
                    report.evaluated.clear();
                    return Ok(Visited {
                        record: Some(record),
                        report,
                        ..Visited::unchanged(None, Status::Failed)
                    });
                }
                report.evaluated.sort_unstable();
                let owned = self.shared.owned(self.id)?;
                let built = Interval::new(UNBOUNDED_START, self.window.body(record.frontier).start);
                Ok(Visited {
                    changes: Some(self.changes.restrict_within(&owned, built)),
                    owned,
                    record: Some(record),
                    report,
                })
            }
        }
    }

    /// Everything before the runs: the windows that exist and the rows
    /// they read, the limits that can be checked before any call, and the
    /// retraction of what no longer exists.
    fn prepare(&mut self, whole: bool, dirty: &IntervalSet) -> Result<Stopped<Prepared>> {
        let own = !self.own.is_empty();
        // An instance that reads its own output sends every window from its
        // first dirty one, so that its runs carry changes forward; never at
        // or past a limit.
        let mut scope = match (own, dirty.hull()) {
            (true, Some(hull)) => Interval::new(hull.start, UNBOUNDED_END).into(),
            _ => dirty.clone(),
        };
        if let Some(limit) = self.limit {
            scope = scope.intersect(&Interval::new(UNBOUNDED_START, limit).into());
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

        // What no longer exists is retracted: everything, when computed
        // whole.
        if whole {
            let ops: Vec<Op> = self
                .output_streams()
                .map(|stream| Op::Delete {
                    stream,
                    interval: Interval::ALL,
                })
                .collect();
            self.apply(&ops)?;
        } else {
            let existing = anchors::points(exists.iter().copied().filter(|t| dirty.contains(*t)));
            let gone = dirty.subtract(&existing);
            self.retract(&gone)?;
        }
        let mut pending = dirty.clone();
        if own && !whole {
            pending = pending.union(&self.carry(UNBOUNDED_START)?);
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
            let (end, input) = self.take(exists, start, rows, usize::MAX);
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
                if raised.is_none() && !own {
                    stop.at = Some(self.before_failure(run, &stop, pending)?);
                }
                if own {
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
            *pending = pending.union(&self.carry(last)?);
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
