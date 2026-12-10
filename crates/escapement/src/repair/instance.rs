//! One instance brought from its cut to the epoch being built: the dirty
//! rule, its runs, and the comparison of their results with storage.

use crate::exec::{Context, Executor, FailureKind, InputRow, Outcome, OutputRow, Run, WindowRef};
use crate::geometry::{
    Anchors, Interval, IntervalSet, Reach, Role, Time, UNBOUNDED_END, UNBOUNDED_START, Window,
};
use crate::plan::{Active, Class, Comparison, Dag, Freshness, InstanceId, Plan, Reads, Template};
use crate::repair::anchors;
use crate::repair::prefetch::Wanted;
use crate::repair::{
    Clock, Error, InstanceReport, Number, Part, Progress, Result, Settings, Status, building,
};
use crate::series::view;
use crate::series::{
    Changes, Edge, End, Extent, Key, Op, Reading, Record, RecordError, Records, Store, StreamId,
    Value, by_stream,
};
use std::collections::{BTreeMap, BTreeSet};

/// What every instance's task in an epoch shares.
pub(crate) struct Shared<'a> {
    pub store: &'a dyn Store,
    pub executor: &'a dyn Executor,
    pub settings: &'a Settings,
    /// The published epoch the epoch is built on.
    pub base: Number,
    pub base_plan: &'a Active,
    /// The plan of the epoch being built.
    pub plan: &'a Active,
    /// Every stream the plan outputs.
    pub outputs: &'a BTreeSet<&'a str>,
    pub dag: &'a Dag,
    /// The records at the base.
    pub records: &'a Records,
    pub retry: &'a BTreeSet<InstanceId>,
    /// Every stream's id, by name, with the streams the epoch adds.
    pub ids: &'a BTreeMap<String, StreamId>,
    /// The plan at each cut, and at the base.
    pub plans: &'a BTreeMap<Number, std::sync::Arc<Active>>,
    /// How the plan built differs from each of `plans`.
    pub comparisons: &'a BTreeMap<Number, Comparison>,
    /// What the epoch does with an asynchronous instance's refresh.
    pub applying: Option<&'a Applying>,
    /// Where the time goes.
    pub clock: &'a Clock,
    /// Optional live progress counters updated as instances finish.
    pub progress: Option<&'a Progress>,
    /// Instances deferred into chunked `Backfilling` epochs during this activation.
    pub defer_backfill: &'a BTreeSet<InstanceId>,
}

/// What an epoch does with an asynchronous instance's refresh, pinned at
/// `pinned`, whose plan is among [`Shared::plans`].
pub(crate) enum Applying {
    /// Replaces the instance's output in `region` with the queued `rows`.
    Rows {
        id: InstanceId,
        pinned: Number,
        region: IntervalSet,
        rows: Vec<Reading>,
    },
    /// Records the refresh's failure.
    Failed {
        id: InstanceId,
        pinned: Number,
        error: RecordError,
    },
}

impl Applying {
    pub fn pinned(&self) -> Number {
        match self {
            Self::Rows { pinned, .. } | Self::Failed { pinned, .. } => *pinned,
        }
    }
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

    /// The streams `id` owns in the epoch.
    pub fn owned(&self, id: &InstanceId) -> Result<BTreeSet<StreamId>> {
        let mut owned = BTreeSet::new();
        for stream in self.plan.instances[id].outputs.values() {
            owned.insert(self.id_of(stream)?);
        }
        for stream in self.orphaned(id, self.base_plan) {
            owned.insert(self.id_of(stream)?);
        }
        Ok(owned)
    }

    /// The streams `id` output in `then` that no instance outputs now.
    fn orphaned<'p>(
        &'p self,
        id: &InstanceId,
        then: &'p Plan,
    ) -> impl Iterator<Item = &'p str> + 'p {
        let outputs = self.outputs;
        then.instances
            .get(id)
            .into_iter()
            .flat_map(|i| i.outputs.values())
            .map(String::as_str)
            .filter(move |s| !outputs.contains(s))
    }

    /// The streams `id`'s task reads or writes.
    pub fn touched(&self, id: &InstanceId) -> Result<BTreeSet<StreamId>> {
        let mut streams = self.owned(id)?;
        for b in self.plan.bindings_of(id) {
            streams.insert(self.id_of(&b.stream)?);
        }
        Ok(streams)
    }

    /// The cut: the record's `(reflects, Some(definition))`, or `(base, None)`
    /// so that `base_plan.digest(id)` is only computed if a record is actually
    /// written for `id`.
    fn cut(&self, id: &InstanceId) -> (Number, Option<String>) {
        match self.records.get(id) {
            Some(r) => (r.reflects, Some(r.definition.clone())),
            None => (self.base, None),
        }
    }
}

/// `id`'s turn in the epoch, as far as its reads: `held` when a synchronous
/// instance it reads has a record, `changes` the epoch so far on the
/// streams it touches. Every read the turn makes goes to `store`, which
/// must answer as the epoch's store would.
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
    if template.freshness == Freshness::Asynchronous {
        let work = Work::new(shared, id, template, changes, reflects, definition)?.reading(store);
        return Ok(Begun::Done(work.asynchronous(record)?));
    }
    if held {
        let record = record.cloned().unwrap_or_else(|| Record {
            definition: definition
                .unwrap_or_else(|| shared.base_plan.digest(id).unwrap_or_default().to_owned()),
            reflects,
            frontier: None,
            error: None,
        });
        return Ok(Begun::Done(Visited {
            record: Some(record),
            ..unchanged(Status::Held)
        }));
    }
    if shared.defer_backfill.contains(id) {
        // Nothing built yet: the frontier at the earliest time.
        let record = Record {
            definition: shared.plan.digest(id).unwrap_or_default().to_owned(),
            reflects: shared.base,
            frontier: Some(UNBOUNDED_START),
            error: None,
        };
        return Ok(Begun::Done(Visited {
            record: Some(record),
            ..unchanged(Status::Backfilling)
        }));
    }
    if let Some(existing) = record
        && existing.frontier.is_some()
        && shared.plan.digest(id) == Some(existing.definition.as_str())
    {
        return Ok(Begun::Done(Visited {
            record: Some(existing.clone()),
            ..unchanged(Status::Backfilling)
        }));
    }
    // The common case, decided without building the instance's work: no
    // record, a definition and bindings the epoch leaves alone, and no
    // change so far on any stream it touches. The dirty rule would read
    // nothing and find no window, so the instance is current.
    if record.is_none()
        && changes.is_empty()
        && shared.comparisons[&shared.base].instances.get(id) == Some(&Class::Unchanged)
    {
        return Ok(Begun::Done(Visited::unchanged(None, Status::Current)));
    }
    let work = Work::new(shared, id, template, changes, reflects, definition)?.reading(store);
    if let Some(Record {
        error: Some(RecordError::Failed { windows, .. }),
        ..
    }) = record
        && !work.due(windows, shared.base)?
    {
        return Ok(Begun::Done(unchanged(Status::Kept)));
    }
    let dirty = work.dirty(work.reflects)?;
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
            && w.stage.is_none()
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

    /// Brings the instance from its cut to the epoch being built, or, when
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
        let (end, input) = work.take(&prepared.exists, start, &prepared.rows);
        let windows = work.windows(&prepared.exists[start..end], &prepared.pending);
        if next(&prepared.exists, &prepared.pending, end).is_none() {
            let stored = work.stored(&windows)?;
            return Ok(Started::Run(Pending {
                work,
                prepared,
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
        let stopped = match work.absorb(&exists, end, step, &mut raised, &mut pending)? {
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
    /// Where in `prepared.exists` the run's windows end.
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
        let stopped = match work.absorb(&exists, end, step, &mut raised, &mut pending)? {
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
}

/// Outcome of one chunked backfill slice for an instance.
pub(crate) enum SliceOutcome {
    /// Every anchor of the instance is now current as of `shared.base`.
    Done,
    /// Anchors strictly before `Time` are written; continue from `Time` next.
    More(Time),
    /// The instance failed or hit a limit.
    Failed(Stop),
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
    /// Where it reads: the epoch's store, or a [`Prefetched`] over it that
    /// holds what a group of instances read together.
    store: &'a dyn Store,
    id: &'a InstanceId,
    template: &'a Template,
    window: Window,
    bound: Vec<Bound>,
    outputs: BTreeMap<String, StreamId>,
    orphaned: Vec<StreamId>,
    own: Vec<Own>,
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
    /// When refreshing: the replacement region and output rows collected in memory.
    stage: Option<Stage>,
}

/// The outcome of computing an asynchronous refresh: either the replacement
/// region and output rows to install, or the failure to record.
pub(crate) type RefreshOutcome = std::result::Result<(IntervalSet, Vec<Reading>), RecordError>;

/// Output collected in memory during a background refresh.
#[derive(Default)]
struct Stage {
    region: IntervalSet,
    rows: BTreeMap<Key, Value>,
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
        let orphaned = shared
            .orphaned(id, shared.base_plan)
            .map(|s| shared.id_of(s))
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
            orphaned,
            own,
            changes,
            reflects,
            definition,
            report: InstanceReport::new(Status::Evaluated),
            retried: false,
            range: Interval::EMPTY,
            stage: None,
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
    /// `since` is the base, but for a refresh's failure, which is recorded
    /// as of the epoch it was pinned at.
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

    /// Whether a refresh that `reader` rejected is tried again: on request,
    /// when the plan activated changes the instance or the reader, or when
    /// this epoch's changes dirty the instance.
    fn rejection_due(&self, reader: &InstanceId) -> Result<bool> {
        let base = self.shared.base;
        if self.shared.retry.contains(self.id)
            || self.changed_by_plan(self.id, base)
            || self.changed_by_plan(reader, base)
        {
            return Ok(true);
        }
        Ok(self.dirty(base)?.is_none_or(|d| !d.is_empty()))
    }

    /// An asynchronous instance's turn: it is not evaluated in epochs. It
    /// installs its refresh if the epoch applies one. Otherwise it keeps its
    /// record; one with an error loses it when it is due for a retry, so
    /// that the refresher tries again; and one with none gets one, at its
    /// cut, when the epoch dirties it.
    fn asynchronous(self, record: Option<&Record>) -> Result<Visited> {
        let base = self.shared.base;
        match self.shared.applying {
            Some(Applying::Rows {
                id,
                pinned,
                region,
                rows,
            }) if id == self.id => return self.install(*pinned, region, rows),
            Some(Applying::Failed { id, pinned, error }) if id == self.id => {
                let record = record.expect("a refresh's instance is behind");
                let due = match error {
                    RecordError::Failed { windows, .. } => self.due(windows, *pinned)?,
                    RecordError::Rejected { .. } => false,
                };
                let failed = Record {
                    frontier: None,
                    error: Some(error.clone()),
                    ..record.clone()
                };
                return Ok(Visited::unchanged(
                    Some(if due { record.clone() } else { failed }),
                    Status::Failed,
                ));
            }
            _ => {}
        }
        let plain = || Record {
            definition: self.cut_definition(),
            reflects: self.reflects,
            frontier: None,
            error: None,
        };
        let record = match record {
            Some(r) => {
                let due = match &r.error {
                    // Switched from synchronous backfill to asynchronous: clear
                    // the frontier so the refresher picks it up cleanly.
                    None => r.frontier.is_some(),
                    Some(RecordError::Failed { windows, .. }) => self.due(windows, base)?,
                    Some(RecordError::Rejected { reader, .. }) => self.rejection_due(reader)?,
                };
                Some(if due { plain() } else { r.clone() })
            }
            None => match self.dirty(base)? {
                Some(dirty) if dirty.is_empty() => None,
                _ => Some(plain()),
            },
        };
        Ok(Visited::unchanged(record, Status::Skipped))
    }

    /// Installs a refresh pinned at `pinned`: the output in `region` is
    /// replaced by `rows`, and what the instance output under the
    /// definition at its cut that no instance outputs now is retracted. The
    /// instance reflects `pinned`, or the epoch when nothing it reads has
    /// changed since.
    fn install(
        mut self,
        pinned: Number,
        region: &IntervalSet,
        rows: &[Reading],
    ) -> Result<Visited> {
        let then = &self.shared.plans[&self.reflects];
        let orphaned: Vec<StreamId> = self
            .shared
            .orphaned(self.id, then)
            .map(|s| self.shared.id_of(s))
            .collect::<Result<_>>()?;
        let mut ops = self.replace(region, rows.iter().cloned());
        ops.extend(orphaned.iter().map(|&stream| Op::Delete {
            stream,
            interval: Interval::ALL,
        }));
        self.apply(&ops)?;
        let behind = self.dirty(pinned)?.is_none_or(|d| !d.is_empty());
        let record = behind.then(|| Record {
            definition: self
                .shared
                .plan
                .digest(self.id)
                .unwrap_or_default()
                .to_owned(),
            reflects: pinned,
            frontier: None,
            error: None,
        });
        let mut owned = self.shared.owned(self.id)?;
        owned.extend(orphaned);
        let changes = self.changes.restrict(&owned);
        Ok(Visited {
            changes: Some(changes),
            owned,
            record,
            report: InstanceReport::new(Status::Applied),
        })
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
    /// and a run has at least one.
    fn take(&self, exists: &[Time], start: usize, rows: &Rows) -> (usize, Vec<InputRow>) {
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
            while end < exists.len() {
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
        }
    }

    /// Brings the instance from its cut to the epoch being built.
    pub(crate) fn bring(mut self) -> Result<Visited> {
        let dirty = self.dirty(self.reflects)?;
        let whole = dirty.is_none();
        let dirty = dirty.unwrap_or_else(|| Interval::ALL.into());
        if dirty.is_empty() {
            return Ok(Visited::unchanged(None, Status::Current));
        }
        let stopped = self.evaluate_dirty(whole, &dirty)?;
        self.finish(stopped, dirty)
    }

    /// Packages a successful `Work` turn into a `Visited` with its owned
    /// stream changes restricted and evaluated anchors sorted.
    pub(crate) fn finish_ok(mut self, owned: BTreeSet<StreamId>) -> Visited {
        let changes = self.changes.restrict(&owned);
        self.report.evaluated.sort_unstable();
        Visited {
            changes: Some(changes),
            owned,
            record: None,
            report: self.report,
        }
    }

    /// Packages a failed `Work` turn into a `Visited` carrying the recorded
    /// failure.
    pub(crate) fn finish_err(self, stop: Stop, dirty: IntervalSet) -> Result<Visited> {
        self.finish(Err(stop), dirty)
    }

    /// Advances a non-own-ports instance by one bounded backfill slice starting
    /// at `cursor`, reading at most roughly `budget` input rows into memory.
    ///
    /// On the final slice of a multi-slice backfill (`cursor.is_some()`), also
    /// catches up any earlier anchors `< cursor` dirtied by live writes since
    /// `self.reflects`.
    pub(crate) fn bring_backfill_slice(
        &mut self,
        cursor: Option<Time>,
        budget: usize,
        extents_map: &BTreeMap<StreamId, Extent>,
    ) -> Result<SliceOutcome> {
        // Determine driving bounds and total row count as of `shared.base`.
        let mut first_opt: Option<Time> = None;
        let mut last_opt: Option<Time> = None;
        let mut total_count = 0u64;
        for b in self.bound.iter().filter(|b| b.geometry.driving) {
            if b.span == Interval::ALL
                && let Some(ext) = extents_map.get(&b.id)
            {
                first_opt = Some(first_opt.map_or(ext.first, |v| v.min(ext.first)));
                last_opt = Some(last_opt.map_or(ext.last, |v| v.max(ext.last)));
                total_count = total_count.saturating_add(ext.count);
                continue;
            }
            let found = view::extent(
                self.store(),
                &building(&self.changes),
                Some(&[b.id]),
                b.span,
            )?;
            for ext in found {
                first_opt = Some(first_opt.map_or(ext.first, |v| v.min(ext.first)));
                last_opt = Some(last_opt.map_or(ext.last, |v| v.max(ext.last)));
                total_count = total_count.saturating_add(ext.count);
            }
        }

        // Empty driving stream: clear any old outputs and finish.
        let (Some(first), Some(last)) = (first_opt, last_opt) else {
            let ops: Vec<Op> = self
                .output_streams()
                .chain(self.orphaned.iter().copied())
                .map(|stream| Op::Delete {
                    stream,
                    interval: Interval::ALL,
                })
                .collect();
            self.apply(&ops)?;
            return Ok(SliceOutcome::Done);
        };

        // Fast path: entire stream fits in one backfill slice.
        if cursor.is_none() && total_count <= budget as u64 {
            return match self.evaluate_dirty(true, &Interval::ALL.into())? {
                Ok(()) => Ok(SliceOutcome::Done),
                Err(stop) => Ok(SliceOutcome::Failed(stop)),
            };
        }

        // Multi-slice path: determine anchor bounds for the stream.
        let (domain_start, domain_end, grid_step) = match self.window.anchors() {
            Anchors::Grid { step, .. } => {
                let hull = self.hull()?.expect("a grid");
                let bounds = hull
                    .hull()
                    .and_then(|h| self.window.anchors_in(h))
                    .and_then(|r| Some((r.first()?, r.last()?)));
                let Some((first_a, last_a)) = bounds else {
                    let ops: Vec<Op> = self
                        .output_streams()
                        .chain(self.orphaned.iter().copied())
                        .map(|stream| Op::Delete {
                            stream,
                            interval: Interval::ALL,
                        })
                        .collect();
                    self.apply(&ops)?;
                    return Ok(SliceOutcome::Done);
                };
                let end_a =
                    (i128::from(last_a) + i128::from(step)).min(i128::from(UNBOUNDED_END)) as Time;
                (first_a, end_a, Some(step))
            }
            Anchors::Instant => (first, last.saturating_add(1), None),
        };

        let mut cur = cursor;
        let mut retracted_orphans = cursor.is_some();

        loop {
            let slice_start = cur.unwrap_or(domain_start);
            if slice_start >= domain_end {
                let retract = Interval::new(slice_start, UNBOUNDED_END);
                let ops: Vec<Op> = self
                    .output_streams()
                    .map(|stream| Op::Delete {
                        stream,
                        interval: retract,
                    })
                    .collect();
                self.apply(&ops)?;
                break;
            }

            let (slice_end, is_final) = match grid_step {
                Some(step) => {
                    let total_anchors = ((i128::from(domain_end) - i128::from(domain_start))
                        / i128::from(step))
                    .max(1);
                    let rows_per_anchor = (i128::from(total_count) / total_anchors).max(1);
                    let anchors_in_slice = (budget as i128 / rows_per_anchor).max(1);
                    let raw_end = i128::from(slice_start) + anchors_in_slice * i128::from(step);
                    if raw_end >= i128::from(domain_end) {
                        (domain_end, true)
                    } else {
                        (raw_end as Time, false)
                    }
                }
                None => {
                    let span = (i128::from(domain_end) - i128::from(domain_start)).max(1);
                    let width = ((span * budget as i128) / i128::from(total_count).max(1)).max(1);
                    let raw_end = i128::from(slice_start) + width;
                    if raw_end >= i128::from(domain_end) {
                        (domain_end, true)
                    } else {
                        (raw_end as Time, false)
                    }
                }
            };

            let retract = match (cur.is_none(), is_final) {
                (true, true) => Interval::ALL,
                (true, false) => Interval::new(UNBOUNDED_START, slice_end),
                (false, true) => Interval::new(slice_start, UNBOUNDED_END),
                (false, false) => Interval::new(slice_start, slice_end),
            };
            let mut ops: Vec<Op> = self
                .output_streams()
                .map(|stream| Op::Delete {
                    stream,
                    interval: retract,
                })
                .collect();
            if !retracted_orphans {
                retracted_orphans = true;
                ops.extend(self.orphaned.iter().copied().map(|stream| Op::Delete {
                    stream,
                    interval: Interval::ALL,
                }));
            }
            self.apply(&ops)?;

            let slice_scope: IntervalSet = Interval::new(slice_start, slice_end).into();
            let candidates = self.candidates(&slice_scope)?;
            let rows = self.read(&candidates)?;
            let exists = self.existing(&candidates, &rows)?;
            if exists.is_empty() && !is_final {
                // Skip empty gaps without burning an extra epoch.
                cur = Some(slice_end);
                continue;
            }
            if let (Some(&f), Some(&l)) = (exists.first(), exists.last()) {
                self.range = Interval::new(f, l.saturating_add(1));
            }
            let limits = self.shared.settings.limits;
            if exists.len() as u64 > limits.windows {
                return Ok(SliceOutcome::Failed(self.limit("windows", limits.windows)));
            }
            let read: usize = rows.iter().map(Vec::len).sum();
            if read as u64 > limits.input_rows {
                return Ok(SliceOutcome::Failed(
                    self.limit("input_rows", limits.input_rows),
                ));
            }
            if !exists.is_empty()
                && let Err(stop) = self.runs(Prepared {
                    exists,
                    rows,
                    pending: slice_scope,
                })?
            {
                return Ok(SliceOutcome::Failed(stop));
            }
            if !is_final {
                return Ok(SliceOutcome::More(slice_end));
            }
            break;
        }

        // Final slice finished: catch up any anchors strictly before the cursor
        // passed into this step whose inputs changed between `self.reflects`
        // and `self.shared.base`.
        if let Some(prev_cursor) = cursor {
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
            let changed = view::changed(
                self.store(),
                &building(&self.changes),
                &unique,
                self.reflects,
            )?;
            let earlier: IntervalSet = Interval::new(UNBOUNDED_START, prev_cursor).into();
            let mut catchup = IntervalSet::new();
            for (b, pos) in self.bound.iter().zip(index) {
                if changed[pos].is_empty() {
                    continue;
                }
                let set = changed[pos].intersect(&b.span.into());
                catchup = catchup.union(&anchors::readers(&self.window, &b.geometry, &set));
            }
            catchup = catchup.intersect(&earlier);
            if !catchup.is_empty()
                && let Err(stop) = self.evaluate_dirty(false, &catchup)?
            {
                return Ok(SliceOutcome::Failed(stop));
            }
        }
        Ok(SliceOutcome::Done)
    }

    /// The instance's turn, from how its work stopped, if it did.
    fn finish(mut self, stopped: Stopped<()>, dirty: IntervalSet) -> Result<Visited> {
        match stopped {
            Ok(()) => {
                let owned = self.shared.owned(self.id)?;
                let changes = self.changes.restrict(&owned);
                self.report.evaluated.sort_unstable();
                Ok(Visited {
                    changes: Some(changes),
                    owned,
                    record: None,
                    report: self.report,
                })
            }
            Err(stop) => {
                let error = stop.error(dirty);
                let record = match self.shared.records.get(self.id).cloned() {
                    // A failure ends a backfill: the record loses its
                    // frontier, as layout 8's error replaced the cursor.
                    Some(r) => Record {
                        frontier: None,
                        error: Some(error),
                        ..r
                    },
                    None => Record {
                        definition: self.cut_definition(),
                        reflects: self.reflects,
                        frontier: None,
                        error: Some(error),
                    },
                };
                let mut report = self.report;
                report.status = Status::Failed;
                report.evaluated.clear();
                Ok(Visited {
                    changes: None,
                    owned: BTreeSet::new(),
                    record: Some(record),
                    report,
                })
            }
        }
    }

    /// Computes a refresh into memory: returns the report and either the
    /// completed `(region, rows)` replacement or the error to record.
    pub fn refresh(mut self) -> Result<(InstanceReport, RefreshOutcome)> {
        self.stage = Some(Stage::default());
        let dirty = self.dirty(self.reflects)?;
        let whole = dirty.is_none();
        let dirty = dirty.unwrap_or_else(|| Interval::ALL.into());
        let stopped = if dirty.is_empty() {
            self.conclude(None)?
        } else {
            self.evaluate_dirty(whole, &dirty)?
        };
        let error = stopped.err().map(|stop| stop.error(dirty));
        self.report.evaluated.sort_unstable();
        match error {
            None => {
                let stage = self.stage.take().expect("a refresh");
                let rows = stage
                    .rows
                    .into_iter()
                    .map(|(k, v)| Reading::new(k, v))
                    .collect();
                Ok((self.report, Ok((stage.region, rows))))
            }
            Some(error) => {
                self.report.status = Status::Failed;
                self.report.evaluated.clear();
                Ok((self.report, Err(error)))
            }
        }
    }

    fn evaluate_dirty(&mut self, whole: bool, dirty: &IntervalSet) -> Result<Stopped<()>> {
        match self.prepare(whole, dirty)? {
            Ok(prepared) => self.runs(prepared),
            Err(stop) => Ok(Err(stop)),
        }
    }

    /// Everything before the runs: the windows that exist and the rows
    /// they read, the limits that can be checked before any call, and the
    /// retraction of what no longer exists.
    fn prepare(&mut self, whole: bool, dirty: &IntervalSet) -> Result<Stopped<Prepared>> {
        let own = !self.own.is_empty();
        // An instance that reads its own output sends every window from its
        // first dirty one, so that its runs carry changes forward.
        let scope = match (own, dirty.hull()) {
            (true, Some(hull)) => Interval::new(hull.start, UNBOUNDED_END).into(),
            _ => dirty.clone(),
        };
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
            if let Some(stage) = &mut self.stage {
                stage.region = Interval::ALL.into();
            }
            let ops: Vec<Op> = self
                .output_streams()
                .chain(self.orphaned.iter().copied())
                .map(|stream| Op::Delete {
                    stream,
                    interval: Interval::ALL,
                })
                .collect();
            self.apply(&ops)?;
        } else {
            let existing = anchors::points(exists.iter().copied().filter(|t| dirty.contains(*t)));
            let gone = dirty.subtract(&existing);
            if let Some(stage) = &mut self.stage {
                stage.region = stage.region.union(&anchors::bodies(&self.window, &gone));
            }
            self.retract(&gone)?;
        }
        let mut pending = dirty.clone();
        if own && !whole {
            pending = pending.union(&self.carry(UNBOUNDED_START)?);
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

    /// Every run, one after another.
    fn runs(&mut self, prepared: Prepared) -> Result<Stopped<()>> {
        let Prepared {
            exists,
            rows,
            mut pending,
        } = prepared;
        self.runs_from(&exists, &rows, 0, &mut pending, None)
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
            let (end, input) = self.take(exists, start, rows);
            let windows = self.windows(&exists[start..end], pending);
            let step = self.evaluate(windows, &input)?;
            if let Some(stop) = self.absorb(exists, end, step, &mut raised, pending)? {
                return Ok(Err(stop));
            }
            i = end;
        }
        self.conclude(raised)
    }

    /// Takes the step of the run of `exists[..end]`'s last windows into the
    /// epoch: its output applied, and accumulated when refreshing. `Some` when
    /// the instance stops now.
    ///
    /// After a window raises, an instance that does not read its own output
    /// goes on through its runs, discarding their output, so that the
    /// record names every window that raises however the runs fall.
    fn absorb(
        &mut self,
        exists: &[Time],
        end: usize,
        step: Step,
        raised: &mut Option<Stop>,
        pending: &mut IntervalSet,
    ) -> Result<Option<Stop>> {
        let own = !self.own.is_empty();
        let (evaluated, output) = match (step, &mut *raised) {
            (Ok(_), Some(_)) => return Ok(None),
            (Ok(done), None) => done,
            (Err(stop), raised) if stop.named && !own => {
                match raised {
                    Some(first) => first.windows = first.windows.union(&stop.windows),
                    None => *raised = Some(stop),
                }
                return Ok(None);
            }
            (Err(stop), _) => return Ok(Some(stop)),
        };
        let bodies: IntervalSet = evaluated.iter().map(|&t| self.window.body(t)).collect();
        let rows: Vec<Reading> = output
            .into_iter()
            .map(|row| Reading {
                stream: self.outputs[&row.port],
                time: row.time,
                value: row.value,
            })
            .collect();
        if let Some(stage) = &mut self.stage {
            stage.region = stage.region.union(&bodies);
            for r in &rows {
                stage.rows.insert(r.key(), r.value.clone());
            }
        }
        let ops = self.replace(&bodies, rows);
        self.apply(&ops)?;
        self.report.evaluated.extend(evaluated);
        if own {
            let last = exists[end - 1];
            *pending = pending.union(&self.carry(last)?);
        }
        Ok(None)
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
