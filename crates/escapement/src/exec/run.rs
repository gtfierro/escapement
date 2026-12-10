//! A run and what it returns.

use crate::exec::context::Context;
use crate::exec::{Result, invalid};
use crate::geometry::{Interval, Time};
use crate::series::Value;
use std::collections::BTreeMap;
use std::fmt;

/// A reading that a run's windows read through a bound role.
#[derive(Clone, Debug, PartialEq)]
pub struct InputRow {
    /// The instance key.
    pub instance: String,
    /// The bound role it is read in.
    pub role: String,
    /// The stream's name.
    pub stream: String,
    /// Event time.
    pub time: Time,
    /// The reading.
    pub value: Value,
}

/// A row of an instance's output, stored or returned.
#[derive(Clone, Debug, PartialEq)]
pub struct OutputRow {
    /// The instance key.
    pub instance: String,
    /// The template's port.
    pub port: String,
    /// Event time.
    pub time: Time,
    /// The value.
    pub value: Value,
}

/// One window to evaluate.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct WindowRef {
    /// The instance key.
    pub instance: String,
    /// The window's anchor.
    pub anchor: Time,
    /// Dirty from outside this run: a changed input from another instance,
    /// a binding or definition change, or a change to the instance's own
    /// output made by an earlier run. Only a template with an own-ports
    /// role may say false; such a window is evaluated only when what its
    /// own-ports roles read changes within the run.
    ///
    /// A run looks no further than its own windows. When an evaluated
    /// window near the end of a run changes, later windows of the instance
    /// may read the change: the caller finds them with the dirty rule and
    /// runs them next.
    pub direct: bool,
}

impl WindowRef {
    /// A window dirty from outside the run.
    pub fn new(instance: impl Into<String>, anchor: Time) -> Self {
        Self {
            instance: instance.into(),
            anchor,
            direct: true,
        }
    }
}

/// Many windows of a template, in one call.
#[derive(Clone, Debug)]
pub struct Run<'a> {
    /// The template, and its instances' parameters, outputs and bindings.
    pub context: &'a Context,
    /// In any order. No window twice.
    pub windows: Vec<WindowRef>,
    /// Every reading the windows read through bound roles, once each. Each
    /// row lies in what some window of its instance reads through a binding
    /// of its stream in its role.
    pub rows: Vec<InputRow>,
    /// For a template with own-ports roles, the instance's stored output
    /// those roles read and the run compares with. Empty for other templates.
    pub stored: Vec<OutputRow>,
}

impl<'a> Run<'a> {
    /// A run of `windows` with `rows` and `stored`.
    pub fn new(
        context: &'a Context,
        windows: Vec<WindowRef>,
        rows: &[InputRow],
        stored: &[OutputRow],
    ) -> Self {
        Self {
            context,
            windows,
            rows: rows.to_vec(),
            stored: stored.to_vec(),
        }
    }
}

/// What a run returned, after every failure has been isolated.
#[derive(Clone, Debug)]
pub struct RunResult {
    /// The output of every instance that finished, ordered by
    /// `(instance, port, time)`. Failed instances have no rows here.
    pub outputs: Vec<OutputRow>,
    /// One entry for every instance that had a window in the run.
    pub instances: BTreeMap<String, Outcome>,
}

impl RunResult {
    /// The output rows.
    pub fn rows(&self) -> &[OutputRow] {
        &self.outputs
    }
}

/// What happened to one instance in a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Every window of the instance that needed evaluation succeeded.
    Done {
        /// The anchors evaluated, in order. For a template that reads its
        /// own output, windows that were not direct and saw no change are
        /// omitted; for any other template, this is every window the
        /// instance had in the run.
        evaluated: Vec<Time>,
    },
    /// The instance failed; it has no rows in [`RunResult::outputs`].
    Failed {
        /// What failed.
        failure: Failure,
        /// The anchors that failed, in order. Every window the instance had
        /// in the run when the failure cannot be pinned on a single window.
        windows: Vec<Time>,
    },
}

/// Why a function failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// The kind of failure.
    pub kind: FailureKind,
    /// Human-readable detail, such as a Python traceback or what a check
    /// refused.
    pub message: String,
}

impl Failure {
    /// A failure of `kind` with `message`.
    pub fn new(kind: FailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

/// Kinds of function failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FailureKind {
    /// The function raised an exception.
    Raised,
    /// What it returned broke the output rules.
    Invalid,
    /// Its module did not import, or had no such function, or the file
    /// had changed since the plan named its digest.
    Load,
    /// The worker exited, or broke the protocol.
    Crashed,
    /// The run took longer than its allowance.
    TimedOut,
    /// The worker sent more bytes than its limit.
    OutputLimit,
}

impl fmt::Display for FailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Raised => "raised",
            Self::Invalid => "invalid",
            Self::Load => "load",
            Self::Crashed => "crashed",
            Self::TimedOut => "timed out",
            Self::OutputLimit => "output limit",
        })
    }
}

/// One evaluation of a run.
#[derive(Clone, Debug)]
pub enum Attempt {
    /// The run finished; each instance has its own [`Outcome`].
    Finished(RunResult),
    /// The whole run failed (a crash, a timeout, the output limit, or a
    /// module that did not load).
    Failed(Failure),
}

/// Evaluates runs.
pub trait Executor: Send + Sync {
    /// Evaluates `run` once: [`crate::exec::run`] converts a whole-run
    /// failure into per-instance [`Outcome::Failed`].
    fn evaluate(&self, run: &Run) -> Result<Attempt>;

    /// How many runs it evaluates at once. The repair scheduler packs the
    /// runs of many instances into at least this many runs, when there are
    /// as many instances, so that none of its workers sits idle.
    ///
    /// Unbounded by default: an executor that does not say gets one run
    /// for each instance, as it always has, never a run of several.
    fn parallelism(&self) -> usize {
        usize::MAX
    }
}

type StreamRows = BTreeMap<String, BTreeMap<Time, Value>>;
type RoleRows = BTreeMap<String, StreamRows>;

/// A run, checked and indexed.
pub(crate) struct Prepared<'a> {
    pub context: &'a Context,
    /// Each instance's windows, by anchor, with `direct`.
    pub windows: BTreeMap<String, BTreeMap<Time, bool>>,
    /// Readings nested by instance -> role -> stream -> time, so lookups borrow
    /// `&str` without allocating keys.
    pub rows: BTreeMap<String, RoleRows>,
    /// Stored output by instance and port, by time.
    pub stored: BTreeMap<(String, String), BTreeMap<Time, Value>>,
}

impl Context {
    /// Of `windows`, those that exist, and of `rows`, those they read: what
    /// a run of them may hold. A window exists when a driving role has a
    /// reading in what it reads, or, at instant anchors, at its anchor, so
    /// `rows` should hold every reading the windows' driving roles read.
    ///
    /// Refuses what a run refuses of its windows and rows, except a window
    /// that does not exist and a row no window reads.
    pub fn existing(
        &self,
        windows: &[WindowRef],
        rows: Vec<InputRow>,
    ) -> Result<(Vec<WindowRef>, Vec<InputRow>)> {
        if windows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut prepared = Prepared {
            context: self,
            windows: Prepared::windows(self, windows)?,
            rows: BTreeMap::new(),
            stored: BTreeMap::new(),
        };
        for row in &rows {
            if !row.value.is_finite() {
                return Err(invalid("a number that is not finite"));
            }
            prepared.read(row)?;
            prepared.insert(row.clone())?;
        }
        let exists: Vec<WindowRef> = windows
            .iter()
            .filter(|w| crate::exec::window::exists(&prepared, &w.instance, w.anchor))
            .cloned()
            .collect();
        prepared.windows.clear();
        for w in &exists {
            prepared
                .windows
                .entry(w.instance.clone())
                .or_default()
                .insert(w.anchor, w.direct);
        }
        let rows = rows
            .into_iter()
            .filter(|r| prepared.read(r).unwrap_or(false))
            .collect();
        Ok((exists, rows))
    }
}

impl<'a> Prepared<'a> {
    /// Checks `run` against the rules of a run, and indexes it.
    pub fn new(run: &Run<'a>) -> Result<Self> {
        let context = run.context;
        let mut prepared = Self {
            context,
            windows: Self::windows(context, &run.windows)?,
            rows: BTreeMap::new(),
            stored: BTreeMap::new(),
        };
        for row in &run.rows {
            if !row.value.is_finite() {
                return Err(invalid("a number that is not finite"));
            }
            prepared.check_row(row)?;
            prepared.insert(row.clone())?;
        }
        let read_ports = context.read_ports();
        for row in &run.stored {
            if !row.value.is_finite() {
                return Err(invalid("a number that is not finite"));
            }
            if !prepared.windows.contains_key(&row.instance) {
                return Err(invalid(format!(
                    "stored output of {:?}, which has no window in the run",
                    row.instance
                )));
            }
            if !read_ports.contains(&row.port) {
                return Err(invalid(format!(
                    "stored output on port {:?}, which no own-ports role reads",
                    row.port
                )));
            }
            if prepared
                .stored
                .entry((row.instance.clone(), row.port.clone()))
                .or_default()
                .insert(row.time, row.value.clone())
                .is_some()
            {
                return Err(invalid(format!(
                    "two stored rows of {}/{} at {}",
                    row.instance, row.port, row.time
                )));
            }
        }
        prepared.check_existence()?;
        Ok(prepared)
    }

    /// A run's windows, checked and indexed: each of an instance of the
    /// context, at an anchor of the template, once, and direct unless the
    /// template reads its own output.
    fn windows(
        context: &Context,
        refs: &[WindowRef],
    ) -> Result<BTreeMap<String, BTreeMap<Time, bool>>> {
        let window = &context.template().window;
        if refs.is_empty() {
            return Err(invalid("a run needs at least one window"));
        }
        let own = context.own_roles().next().is_some();
        let mut windows: BTreeMap<String, BTreeMap<Time, bool>> = BTreeMap::new();
        for w in refs {
            if context.instance(&w.instance).is_none() {
                return Err(invalid(format!("no instance {:?}", w.instance)));
            }
            let allowed = match window.anchors_in(Interval::point(w.anchor)) {
                Some(range) => range.contains(w.anchor),
                None => w.anchor != Time::MIN && w.anchor != Time::MAX,
            };
            if !allowed {
                return Err(invalid(format!(
                    "{} is not an anchor of the template's windows",
                    w.anchor
                )));
            }
            if !w.direct && !own {
                return Err(invalid(
                    "only a template with an own-ports role may have windows that are not direct",
                ));
            }
            let anchors = windows.entry(w.instance.clone()).or_default();
            if anchors.insert(w.anchor, w.direct).is_some() {
                return Err(invalid(format!(
                    "window {}/{} appears twice",
                    w.instance, w.anchor
                )));
            }
        }
        Ok(windows)
    }

    /// Indexes a row, refusing a second reading of one key.
    fn insert(&mut self, row: InputRow) -> Result<()> {
        let times = self
            .rows
            .entry(row.instance.clone())
            .or_default()
            .entry(row.role.clone())
            .or_default()
            .entry(row.stream.clone())
            .or_default();
        if times.insert(row.time, row.value).is_some() {
            return Err(invalid(format!(
                "two readings of {} in role {} for instance {} at {}",
                row.stream, row.role, row.instance, row.time
            )));
        }
        Ok(())
    }

    /// A row must name an instance of the run, one of its bound roles and a
    /// stream bound to it in that role, and lie in what some window of the
    /// instance reads through such a binding.
    fn check_row(&self, row: &InputRow) -> Result<()> {
        if self.read(row)? {
            Ok(())
        } else {
            Err(invalid(format!(
                "the reading of {} at {} for {}/{} is read by no window of the run",
                row.stream, row.time, row.instance, row.role
            )))
        }
    }

    /// Whether some window reads `row`. Refuses a row for an instance with
    /// no window, a role that is not bound, or a stream not bound to the
    /// instance in that role.
    fn read(&self, row: &InputRow) -> Result<bool> {
        let context = self.context;
        let Some(anchors) = self.windows.get(&row.instance) else {
            return Err(invalid(format!(
                "a reading for {:?}, which has no window in the run",
                row.instance
            )));
        };
        let Some(role) = context.bound_role(&row.role) else {
            return Err(invalid(format!("{:?} is not a bound role", row.role)));
        };
        let instance = context
            .instance(&row.instance)
            .expect("an instance of the run");
        // `instance.bindings` comes from `Plan::bindings_of`, which is sorted
        // by `(role, stream, span)`, so the bindings for `(row.role, row.stream)`
        // form a contiguous slice.
        let bindings = &instance.bindings;
        let lo = bindings
            .partition_point(|b| (b.role.as_str(), b.stream.as_str()) < (&row.role, &row.stream));
        let hi =
            lo + bindings[lo..].partition_point(|b| b.role == row.role && b.stream == row.stream);
        let slice = &bindings[lo..hi];
        if slice.is_empty() {
            return Err(invalid(format!(
                "{} is not bound to {} in role {}",
                row.stream, row.instance, row.role
            )));
        }
        for b in slice {
            if !b.span.contains(row.time) {
                continue;
            }
            // The anchors whose reads hold the row's time: the readers of
            // its instant.
            let readers = context
                .template()
                .window
                .readers(&role, Interval::point(row.time));
            if anchors.range(readers.start..readers.end).next().is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Every window must exist: a driving role has a reading in what it
    /// reads, or, at instant anchors, at its anchor.
    fn check_existence(&self) -> Result<()> {
        for (instance, anchors) in &self.windows {
            for &t in anchors.keys() {
                if !crate::exec::window::exists(self, instance, t) {
                    return Err(invalid(format!(
                        "window {instance}/{t} does not exist: no driving reading creates it"
                    )));
                }
            }
        }
        Ok(())
    }
}
