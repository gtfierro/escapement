//! One instance brought from its cut to the epoch being built: the dirty
//! rule, its runs, and the comparison of their results with storage.

use crate::anchors;
use crate::{Clock, Error, InstanceReport, Number, Part, Result, Settings, Status, building};
use escapement_exec::{
    Context, Executor, FailureKind, InputRow, Outcome, OutputRow, Run, WindowRef,
};
use escapement_geometry::{
    Anchors, Interval, IntervalSet, Reach, Role, Time, UNBOUNDED_END, UNBOUNDED_START, Window,
};
use escapement_plan::{Class, Comparison, Dag, Freshness, InstanceId, Plan, Reads, Template};
use escapement_series::batch::{edges_rows, extent_rows, readings_rows};
use escapement_series::view;
use escapement_series::{
    Changes, Edge, End, Op, Reading, Record, RecordError, Records, Staging, Store, StreamId, Value,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

/// What every instance's task in an epoch shares.
pub(crate) struct Shared<'a> {
    pub store: &'a dyn Store,
    pub executor: &'a dyn Executor,
    pub settings: &'a Settings,
    /// The published epoch the epoch is built on.
    pub base: Number,
    pub base_plan: &'a Plan,
    /// The plan of the epoch being built.
    pub plan: &'a Plan,
    /// Every stream the plan outputs.
    pub outputs: &'a BTreeSet<&'a str>,
    pub dag: &'a Dag,
    /// The records at the base.
    pub records: &'a Records,
    pub retry: &'a BTreeSet<InstanceId>,
    /// Every stream's id, by name, with the streams the epoch adds.
    pub ids: &'a BTreeMap<String, StreamId>,
    /// The context of each template of the plan, built lazily on first run so
    /// templates with no dirty instances skip canonical JSON serialization.
    pub contexts: &'a BTreeMap<String, OnceLock<Context>>,
    /// The plan at each cut, and at the base.
    pub plans: &'a BTreeMap<Number, Plan>,
    /// How the plan built differs from each of `plans`.
    pub comparisons: &'a BTreeMap<Number, Comparison>,
    /// What the epoch does with an asynchronous instance's refresh.
    pub applying: Option<&'a Applying>,
    /// Where the time goes.
    pub clock: &'a Clock,
}

/// What an epoch does with an asynchronous instance's refresh, pinned at
/// `pinned`, whose plan is among [`Shared::plans`].
pub(crate) enum Applying {
    /// Replaces the instance's output in `region` with the staged `rows`.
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

    /// The execution context for `template`, built once on demand.
    pub fn context(&self, template: &str) -> &'a Context {
        self.contexts[template].get_or_init(|| {
            Context::new(self.plan, template).expect("a validated plan builds a context")
        })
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

/// `id`'s turn in the epoch: `held` when a synchronous instance it reads
/// has a record, `changes` the epoch so far on the streams it touches. It
/// may stop at its one run, for the scheduler to share.
pub(crate) fn begin<'a>(
    shared: &'a Shared<'a>,
    id: &'a InstanceId,
    held: bool,
    changes: Changes,
) -> Result<Begun<'a>> {
    let template = &shared.plan.templates[&id.template];
    let record = shared.records.get(id);
    let (reflects, definition) = shared.cut(id);
    let unchanged = |status| Visited::unchanged(record.cloned(), status);
    if template.freshness == Freshness::Asynchronous {
        let work = Work::new(shared, id, template, changes, reflects, definition)?;
        return Ok(Begun::Done(work.asynchronous(record)?));
    }
    if held {
        let record = record.cloned().unwrap_or_else(|| Record {
            definition: definition
                .unwrap_or_else(|| shared.base_plan.digest(id).unwrap_or_default()),
            reflects,
            error: None,
        });
        return Ok(Begun::Done(Visited {
            record: Some(record),
            ..unchanged(Status::Held)
        }));
    }
    let work = Work::new(shared, id, template, changes, reflects, definition)?;
    if let Some(Record {
        error: Some(RecordError::Failed { windows, .. }),
        ..
    }) = record
        && !work.due(windows, shared.base)?
    {
        return Ok(Begun::Done(unchanged(Status::Kept)));
    }
    work.bring()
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

struct Stop {
    kind: &'static str,
    message: String,
    windows: IntervalSet,
    /// Whether the function named the windows it failed on.
    named: bool,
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
    /// When refreshing: the staged refresh so far.
    stage: Option<Stage>,
}

/// A refresh's progress, staged after each run.
pub(crate) struct Stage {
    pub pinned: Number,
    pub definition: String,
    /// Every window before this anchor is finished.
    pub finished: Time,
    pub region: IntervalSet,
    /// A staged refresh to resume: its rows, which replace the output in
    /// `region`.
    pub resume: Option<Vec<Reading>>,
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

fn to_exec(value: &Value) -> escapement_exec::Value {
    match value {
        Value::Number(x) => escapement_exec::Value::Number(*x),
        Value::Text(t) => escapement_exec::Value::Text(t.clone()),
    }
}

fn to_series(value: escapement_exec::Value) -> Value {
    match value {
        escapement_exec::Value::Number(x) => Value::Number(x),
        escapement_exec::Value::Text(t) => Value::Text(t),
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
        self.shared.store
    }

    fn context(&self) -> &'a Context {
        self.shared.context(&self.id.template)
    }

    fn cut_definition(&self) -> String {
        self.definition
            .clone()
            .unwrap_or_else(|| self.shared.base_plan.digest(self.id).unwrap_or_default())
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
            error: None,
        };
        let record = match record {
            Some(r) => {
                let due = match &r.error {
                    None => false,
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
            definition: self.shared.plan.digest(self.id).unwrap_or_default(),
            reflects: pinned,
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
            for e in extent_rows(&found)? {
                let readings = interval(e.first as i128, e.last as i128 + 1);
                hull.insert(self.window.readers(&b.geometry, readings));
            }
        }
        Ok(Some(hull))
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
            let mut requests = Vec::new();
            for b in self.bound.iter().filter(|b| b.geometry.driving) {
                for i in scope.intersect(&b.span.into()).iter() {
                    requests.push((b.id, *i));
                }
            }
            if requests.is_empty() {
                return Ok(Vec::new());
            }
            let found = view::range(self.store(), &building(&self.changes), &requests)?;
            let mut times: Vec<Time> = Vec::new();
            for r in readings_rows(&found)? {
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

    /// The readings `anchors` read, by binding: every reading a `Span`
    /// binding covers, and the latest each window's `Latest` binding covers.
    fn read(&self, anchors: &[Time]) -> Result<Rows> {
        let clock = self.shared.clock;
        clock.time(Part::Reads, || {
            let mut rows: Rows = vec![Vec::new(); self.bound.len()];
            if anchors.is_empty() {
                return Ok(rows);
            }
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
                let found = readings_rows(&view::range(self.store(), &view, &requests)?)?;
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
                for row in edges_rows(&found, &edges)? {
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
            value: to_exec(value),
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
                            for r in readings_rows(&view::range(
                                self.store(),
                                &view,
                                &[(*stream, span)],
                            )?)? {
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
                            kept.extend(
                                edges_rows(&found, &[next])?.iter().map(|r| r.reading.time),
                            );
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
                        Reach::Span { .. } => readings_rows(&view::range(
                            self.store(),
                            &view,
                            &[(*stream, Interval::new(reads.start, end))],
                        )?)?,
                        Reach::Latest { .. } => {
                            let mut found = readings_rows(&view::range(
                                self.store(),
                                &view,
                                &[(*stream, Interval::new(first, end))],
                            )?)?;
                            let before = Edge {
                                stream: *stream,
                                interval: reads,
                                limit: 1,
                                end: End::Newest,
                            };
                            let latest = view::edges(self.store(), &view, &[before])?;
                            found.extend(
                                edges_rows(&latest, &[before])?
                                    .into_iter()
                                    .map(|r| r.reading),
                            );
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
                        &escapement_series::view::View::published(self.shared.base),
                        &requests,
                    )?;
                    for r in readings_rows(&base)? {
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
                    value: to_exec(&value),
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
            let result = (self.shared.clock)
                .time(Part::Executor, || escapement_exec::run(executor, &run))?;
            let outcome = result.instances.get(&self.id.key);
            if let Some(step) = self.answer(outcome, result.rows(), rows.len())? {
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
                // Only a per-window function's raise or invalid output
                // names its windows; a vectorized call's names the run.
                let per_window = self.template.function.mode == escapement_plan::Mode::PerWindow
                    && matches!(failure.kind, FailureKind::Raised | FailureKind::Invalid);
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

    /// Brings the instance from its cut to the epoch being built, or, when
    /// its dirty windows fit in one run, as far as that run, for the
    /// scheduler to share with others of its template.
    fn bring(mut self) -> Result<Begun<'a>> {
        let dirty = self.dirty(self.reflects)?;
        let whole = dirty.is_none();
        let dirty = dirty.unwrap_or_else(|| Interval::ALL.into());
        if dirty.is_empty() {
            return Ok(Begun::Done(Visited::unchanged(None, Status::Current)));
        }
        let prepared = match self.prepare(whole, &dirty)? {
            Ok(p) => p,
            Err(stop) => return Ok(Begun::Done(self.finish(Err(stop), dirty)?)),
        };
        let Some(start) = prepared.next(prepared.start) else {
            let stopped = self.conclude(None)?;
            return Ok(Begun::Done(self.finish(stopped, dirty)?));
        };
        let (end, input) = self.take(&prepared.exists, start, &prepared.rows);
        let windows = self.windows(&prepared.exists[start..end], &prepared.pending);
        if prepared.next(end).is_none() {
            let stored = self.stored(&windows)?;
            return Ok(Begun::Run(Pending {
                work: self,
                rows: input.len(),
                input,
                stored,
                windows,
                prepared,
                start,
                end,
                dirty,
            }));
        }
        // More than one run: evaluate the first run already taken, then
        // continue alone without rebuilding it.
        let Prepared {
            exists,
            rows,
            mut pending,
            ..
        } = prepared;
        let step = self.evaluate(windows, &input)?;
        let mut raised = None;
        let stopped = match self.absorb(&exists, end, step, &mut raised, &mut pending)? {
            Some(stop) => Err(stop),
            None => self.runs_from(&exists, &rows, end, &mut pending, raised)?,
        };
        Ok(Begun::Done(self.finish(stopped, dirty)?))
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
                    Some(r) => Record {
                        error: Some(error),
                        ..r
                    },
                    None => Record {
                        definition: self.cut_definition(),
                        reflects: self.reflects,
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

    /// Computes the refresh `stage` begins, or resumes, staging each run's
    /// output as it finishes: the error to record if the function fails.
    pub fn refresh(mut self, stage: Stage) -> Result<(InstanceReport, Option<RecordError>)> {
        self.stage = Some(stage);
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
        if error.is_some() {
            self.report.status = Status::Failed;
            self.report.evaluated.clear();
        }
        Ok((self.report, error))
    }

    /// Stages `rows`, with the progress so far.
    fn staged(&self, rows: &[Reading]) -> Result<()> {
        let stage = self.stage.as_ref().expect("a refresh");
        let staging = Staging {
            pinned: stage.pinned,
            definition: stage.definition.clone(),
            finished: Interval::new(UNBOUNDED_START, stage.finished).into(),
            region: stage.region.clone(),
        };
        self.store().stage(self.id, &staging, rows)?;
        Ok(())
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
        let mut start = 0;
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
        let resume = self
            .stage
            .as_mut()
            .and_then(|stage| Some((stage.finished, stage.region.clone(), stage.resume.take()?)));
        if let Some((finished, region, rows)) = resume {
            // Resumed: the staged rows replace the output in their region,
            // as they did when they were staged.
            start = exists.partition_point(|t| *t < finished);
            let ops = self.replace(&region, rows);
            self.apply(&ops)?;
        }
        let mut pending = dirty.clone();
        if own && !whole {
            pending = pending.union(&self.carry(UNBOUNDED_START)?);
        }
        Ok(Ok(Prepared {
            exists,
            rows,
            start,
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

    /// Every run, one after another, from `prepared`'s start.
    fn runs(&mut self, prepared: Prepared) -> Result<Stopped<()>> {
        let Prepared {
            exists,
            rows,
            start,
            mut pending,
        } = prepared;
        self.runs_from(&exists, &rows, start, &mut pending, None)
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
    /// epoch: its output applied, and staged when refreshing. `Some` when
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
                value: to_series(row.value),
            })
            .collect();
        let staged = self.stage.is_some().then(|| rows.clone());
        let ops = self.replace(&bodies, rows);
        self.apply(&ops)?;
        if let (Some(stage), Some(rows)) = (&mut self.stage, staged) {
            stage.region = stage.region.union(&bodies);
            stage.finished = exists[end - 1].saturating_add(1);
            self.staged(&rows)?;
        }
        self.report.evaluated.extend(evaluated);
        if own {
            let last = exists[end - 1];
            *pending = pending.union(&self.carry(last)?);
        }
        Ok(None)
    }

    /// After the last run: the first raise, the output limit, and a
    /// refresh's progress staged as finished.
    fn conclude(&mut self, raised: Option<Stop>) -> Result<Stopped<()>> {
        if let Some(stop) = raised {
            return Ok(Err(stop));
        }
        let limits = self.shared.settings.limits;
        if self.report.output_rows > limits.output_rows {
            return Ok(Err(self.limit("output_rows", limits.output_rows)));
        }
        if let Some(stage) = &mut self.stage {
            stage.finished = UNBOUNDED_END;
            self.staged(&[])?;
        }
        Ok(Ok(()))
    }
}

/// One run's step for an instance: the anchors evaluated and the output
/// rows, or why the instance stops.
type Step = Stopped<(Vec<Time>, Vec<OutputRow>)>;

/// An instance's windows that exist and the rows they read, ready for its
/// runs: those from `start` of the windows in `pending`.
struct Prepared {
    exists: Vec<Time>,
    rows: Rows,
    start: usize,
    pending: IntervalSet,
}

impl Prepared {
    /// The first window at or after `i` that a run evaluates.
    fn next(&self, i: usize) -> Option<usize> {
        next(&self.exists, &self.pending, i)
    }
}

/// The first of `exists` at or after `i` in `pending`.
fn next(exists: &[Time], pending: &IntervalSet, i: usize) -> Option<usize> {
    (i..exists.len()).find(|&j| pending.contains(exists[j]))
}

/// How far an instance's turn got.
// Each lives only until its group's runs are made.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Begun<'a> {
    Done(Visited),
    /// Waiting for its one run, which the scheduler may share.
    Run(Pending<'a>),
}

/// An instance waiting for its one run.
pub(crate) struct Pending<'a> {
    work: Work<'a>,
    prepared: Prepared,
    start: usize,
    end: usize,
    windows: Vec<WindowRef>,
    input: Vec<InputRow>,
    /// For an instance that reads its own output, the stored rows the run
    /// needs of it.
    stored: Vec<OutputRow>,
    /// How many input rows the run has of the instance's.
    rows: usize,
    dirty: IntervalSet,
}

impl<'a> Pending<'a> {
    pub fn context(&self) -> &'a Context {
        self.work.context()
    }

    pub fn key(&self) -> &str {
        &self.work.id.key
    }

    /// How many input rows the run has of the instance's.
    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn windows(&self) -> &[WindowRef] {
        &self.windows
    }

    /// The run's input rows and stored rows of the instance's, which are
    /// left out of it.
    pub fn take_input(&mut self) -> (Vec<InputRow>, Vec<OutputRow>) {
        (
            std::mem::take(&mut self.input),
            std::mem::take(&mut self.stored),
        )
    }

    /// The instance's turn, from the `outcome` of the run it was in and its
    /// `output` rows. A crash or a timeout is tried again in a run alone,
    /// and an instance that reads its own output and carries a change past
    /// the run's windows goes on alone.
    pub fn finish(self, outcome: Option<&Outcome>, output: Vec<OutputRow>) -> Result<Visited> {
        let Self {
            mut work,
            prepared,
            start,
            end,
            windows,
            rows,
            dirty,
            ..
        } = self;
        let step = match work.answer(outcome, output, rows)? {
            Some(step) => step,
            None => {
                let (_, input) = work.take(&prepared.exists, start, &prepared.rows);
                work.evaluate(windows, &input)?
            }
        };
        let Prepared {
            exists,
            rows,
            mut pending,
            ..
        } = prepared;
        let mut raised = None;
        let stopped = match work.absorb(&exists, end, step, &mut raised, &mut pending)? {
            Some(stop) => Err(stop),
            None => work.runs_from(&exists, &rows, end, &mut pending, raised)?,
        };
        work.finish(stopped, dirty)
    }
}
