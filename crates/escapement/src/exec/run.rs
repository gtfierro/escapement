//! A run, what it returns, and its rows as record batches.

use crate::exec::context::Context;
use crate::exec::{Result, invalid};
use crate::geometry::{Interval, Time};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, OnceLock};

/// A reading's value: a finite number, or text.
#[derive(Clone, Debug)]
pub enum Value {
    /// A finite number.
    Number(f64),
    /// Text.
    Text(String),
}

/// Numbers are equal by `==`, as the store compares a write with the
/// stored value: `-0.0` equals `0.0`. Values are finite, so equality is an
/// equivalence.
impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => a == b,
            (Self::Text(a), Self::Text(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Value {
    /// Whether the value may be stored: text, or a finite number.
    pub fn is_finite(&self) -> bool {
        match self {
            Self::Number(x) => x.is_finite(),
            Self::Text(_) => true,
        }
    }

    /// The number, if it is one.
    pub fn number(&self) -> Option<f64> {
        match self {
            Self::Number(x) => Some(*x),
            Self::Text(_) => None,
        }
    }

    /// The text, if it is text.
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Number(_) => None,
            Self::Text(t) => Some(t),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(x) => write!(f, "{x}"),
            Self::Text(t) => write!(f, "{t:?}"),
        }
    }
}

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

/// Many windows, across instances of one template, in one call.
#[derive(Clone, Debug)]
pub struct Run<'a> {
    /// The template, and its instances' parameters, outputs and bindings.
    pub context: &'a Context,
    /// In any order. No window twice.
    pub windows: Vec<WindowRef>,
    /// Every reading the windows read through bound roles, once each, in
    /// the columns of [`input_schema`]. Each row lies in what some window of
    /// its instance reads through a binding of its stream in its role.
    pub rows: RecordBatch,
    /// For a template with own-ports roles, the instance's stored output
    /// those roles read and the run compares with, in the columns of
    /// [`output_schema`]. For every port an own-ports role reads, it must
    /// hold: for a `Span` role, every stored row in the windows' read
    /// intervals and bodies; for a `Latest` role, every stored row from the
    /// first window's anchor to the last window's body end, and the latest
    /// stored row before the first anchor within `max_age`. Nothing can
    /// check that here. Empty for other templates.
    pub stored: RecordBatch,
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
            rows: input_batch(rows),
            stored: output_batch(stored),
        }
    }
}

/// What a run returns.
#[derive(Clone, Debug, PartialEq)]
pub struct RunResult {
    /// The output of the instances that succeeded, in the columns of
    /// [`output_schema`], sorted by instance, port and time.
    pub outputs: RecordBatch,
    /// Every instance of the run.
    pub instances: BTreeMap<String, Outcome>,
}

impl RunResult {
    /// The output rows.
    pub fn rows(&self) -> Vec<OutputRow> {
        output_rows(&self.outputs).expect("a result's own batch")
    }
}

/// How one instance of a run fared.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// The windows evaluated, in anchor order. Their bodies are what the
    /// output replaces: every window of the run, unless early cutoff
    /// skipped some.
    Done {
        /// Anchors.
        evaluated: Vec<Time>,
    },
    /// The instance failed. None of its output is returned.
    Failed {
        /// Why.
        failure: Failure,
        /// The windows it failed on, in anchor order.
        windows: Vec<Time>,
    },
}

/// Why an instance, or a whole run, failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// The kind.
    pub kind: FailureKind,
    /// What the function or the worker said.
    pub message: String,
}

impl Failure {
    /// A failure of `kind`.
    pub fn new(kind: FailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

/// The kinds of failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FailureKind {
    /// The function raised.
    Raised,
    /// The function returned something the checks refuse.
    Invalid,
    /// The module could not be found or imported, its function is missing,
    /// or it no longer has the plan's digest.
    Load,
    /// The worker died, hit its memory ceiling or broke the protocol.
    Crashed,
    /// The run took longer than its allowance.
    TimedOut,
    /// The run returned more than the output limit.
    OutputLimit,
}

impl fmt::Display for FailureKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Raised => "raised",
            Self::Invalid => "invalid output",
            Self::Load => "could not load",
            Self::Crashed => "crashed",
            Self::TimedOut => "timed out",
            Self::OutputLimit => "output limit",
        })
    }
}

/// One evaluation of a run.
#[derive(Clone, Debug, PartialEq)]
pub enum Attempt {
    /// Each instance's outcome.
    Finished(RunResult),
    /// The run failed whole, and no instance can be blamed: a crash, a
    /// timeout, the output limit, or a vectorized call that raised.
    Failed(Failure),
}

/// Anything that evaluates runs: the Python pool, or the reference.
pub trait Executor: Send + Sync {
    /// Evaluates `run` once, without isolating failures: [`crate::exec::run`]
    /// does that.
    fn evaluate(&self, run: &Run) -> Result<Attempt>;
}

fn string_field(name: &str) -> Field {
    Field::new(name, DataType::Utf8, false)
}

/// The columns of [`Run::rows`]: instance, role, stream, time, value, text.
/// Exactly one of value and text is set.
pub fn input_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                string_field("instance"),
                string_field("role"),
                string_field("stream"),
                Field::new("time", DataType::Int64, false),
                Field::new("value", DataType::Float64, true),
                Field::new("text", DataType::Utf8, true),
            ]))
        })
        .clone()
}

/// The columns of [`Run::stored`] and [`RunResult::outputs`]: instance,
/// port, time, value, text.
pub fn output_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                string_field("instance"),
                string_field("port"),
                Field::new("time", DataType::Int64, false),
                Field::new("value", DataType::Float64, true),
                Field::new("text", DataType::Utf8, true),
            ]))
        })
        .clone()
}

fn value_columns<'a>(values: impl Iterator<Item = &'a Value>) -> (Float64Array, StringArray) {
    let (numbers, texts): (Vec<_>, Vec<_>) = values.map(|v| (v.number(), v.text())).unzip();
    (Float64Array::from(numbers), StringArray::from(texts))
}

/// `rows` as a batch of [`input_schema`].
pub fn input_batch(rows: &[InputRow]) -> RecordBatch {
    let strings = |f: fn(&InputRow) -> &str| -> Arc<dyn Array> {
        Arc::new(StringArray::from_iter_values(rows.iter().map(f)))
    };
    let (value, text) = value_columns(rows.iter().map(|r| &r.value));
    RecordBatch::try_new(
        input_schema(),
        vec![
            strings(|r| &r.instance),
            strings(|r| &r.role),
            strings(|r| &r.stream),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.time))),
            Arc::new(value),
            Arc::new(text),
        ],
    )
    .expect("columns of the schema")
}

/// `rows` as a batch of [`output_schema`].
pub fn output_batch(rows: &[OutputRow]) -> RecordBatch {
    let strings = |f: fn(&OutputRow) -> &str| -> Arc<dyn Array> {
        Arc::new(StringArray::from_iter_values(rows.iter().map(f)))
    };
    let (value, text) = value_columns(rows.iter().map(|r| &r.value));
    RecordBatch::try_new(
        output_schema(),
        vec![
            strings(|r| &r.instance),
            strings(|r| &r.port),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.time))),
            Arc::new(value),
            Arc::new(text),
        ],
    )
    .expect("columns of the schema")
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    let column = batch
        .column_by_name(name)
        .ok_or_else(|| invalid(format!("no column {name:?}")))?;
    column
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| invalid(format!("column {name:?} has type {}", column.data_type())))
}

fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let column: &StringArray = column(batch, name)?;
    if column.null_count() > 0 {
        return Err(invalid(format!("column {name:?} has nulls")));
    }
    Ok(column)
}

/// The values of a batch's value and text columns: exactly one set, and a
/// number finite.
fn values(batch: &RecordBatch) -> Result<(&Int64Array, Vec<Value>)> {
    let time: &Int64Array = column(batch, "time")?;
    let value: &Float64Array = column(batch, "value")?;
    let text: &StringArray = column(batch, "text")?;
    if time.null_count() > 0 {
        return Err(invalid("column \"time\" has nulls"));
    }
    let values = (0..batch.num_rows())
        .map(|i| match (value.is_valid(i), text.is_valid(i)) {
            (true, false) if value.value(i).is_finite() => Ok(Value::Number(value.value(i))),
            (true, false) => Err(invalid(format!(
                "row {i}: {} is not finite",
                value.value(i)
            ))),
            (false, true) => Ok(Value::Text(text.value(i).to_owned())),
            _ => Err(invalid(format!(
                "row {i}: needs exactly one of value and text"
            ))),
        })
        .collect::<Result<_>>()?;
    Ok((time, values))
}

fn check_schema(batch: &RecordBatch, expected: &SchemaRef) -> Result<()> {
    let names =
        |s: &Schema| -> Vec<String> { s.fields().iter().map(|f| f.name().clone()).collect() };
    if names(&batch.schema()) != names(expected) {
        return Err(invalid(format!(
            "expected the columns {:?}, got {:?}",
            names(expected),
            names(&batch.schema())
        )));
    }
    Ok(())
}

/// The rows of a batch of [`input_schema`], refusing nulls where they are
/// not allowed and numbers that are not finite.
pub fn input_rows(batch: &RecordBatch) -> Result<Vec<InputRow>> {
    check_schema(batch, &input_schema())?;
    let (instance, role, stream) = (
        strings(batch, "instance")?,
        strings(batch, "role")?,
        strings(batch, "stream")?,
    );
    let (time, values) = values(batch)?;
    Ok(values
        .into_iter()
        .enumerate()
        .map(|(i, value)| InputRow {
            instance: instance.value(i).to_owned(),
            role: role.value(i).to_owned(),
            stream: stream.value(i).to_owned(),
            time: time.value(i),
            value,
        })
        .collect())
}

/// The rows of a batch of [`output_schema`], refusing nulls where they are
/// not allowed and numbers that are not finite.
pub fn output_rows(batch: &RecordBatch) -> Result<Vec<OutputRow>> {
    check_schema(batch, &output_schema())?;
    let (instance, port) = (strings(batch, "instance")?, strings(batch, "port")?);
    let (time, values) = values(batch)?;
    Ok(values
        .into_iter()
        .enumerate()
        .map(|(i, value)| OutputRow {
            instance: instance.value(i).to_owned(),
            port: port.value(i).to_owned(),
            time: time.value(i),
            value,
        })
        .collect())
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
        for row in input_rows(&run.rows)? {
            prepared.check_row(&row)?;
            prepared.insert(row)?;
        }
        let read_ports = context.read_ports();
        for row in output_rows(&run.stored)? {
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
                .insert(row.time, row.value)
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
