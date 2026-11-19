use crate::{
    Result, invalid,
    plan::{CompiledPlan, compile},
};
use duckdb::arrow::{
    array::{ArrayRef, Float64Array, Int64Array, StringArray, UInt32Array},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::Arc,
};

/// Signed UTC nanoseconds, with deterministic sample identity within a timestamp.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Key {
    pub stream: String,
    pub time: i64,
    #[serde(default)]
    pub sample: i64,
}

impl Key {
    pub(crate) fn at(stream: impl Into<String>, (time, sample): (i64, i64)) -> Self {
        Self {
            stream: stream.into(),
            time,
            sample,
        }
    }

    pub fn new(stream: impl Into<String>, time: i64) -> Self {
        Self {
            stream: stream.into(),
            time,
            sample: 0,
        }
    }
}

/// A reading is a finite number or text. Any stream may hold either, so a
/// numeric sensor's fault code ("Bad") is kept rather than dropped; what a
/// stream is declared to hold is the integrator's metadata, not the core's.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Scalar {
    Number(f64),
    Text(String),
}

impl Scalar {
    pub fn number(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Text(_) => None,
        }
    }

    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Number(_) => None,
            Self::Text(value) => Some(value),
        }
    }

    pub fn is_finite(&self) -> bool {
        self.number().is_none_or(f64::is_finite)
    }
}

impl PartialEq<f64> for Scalar {
    fn eq(&self, other: &f64) -> bool {
        self.number() == Some(*other)
    }
}

impl std::fmt::Display for Scalar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(value) => write!(f, "{value}"),
            Self::Text(value) => write!(f, "{value:?}"),
        }
    }
}

impl From<f64> for Scalar {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl From<String> for Scalar {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&str> for Scalar {
    fn from(value: &str) -> Self {
        Self::Text(value.into())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Value {
    pub value: Scalar,
    #[serde(default)]
    pub quality: u32,
}

impl Value {
    pub fn new(value: impl Into<Scalar>) -> Self {
        Self {
            value: value.into(),
            quality: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Reading {
    pub key: Key,
    pub data: Value,
    /// Inbox sequence for sources, publication epoch for derived streams.
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Mutation {
    Put {
        key: Key,
        data: Value,
    },
    Delete {
        key: Key,
    },
    /// Deletes every reading of `stream` with event time in [start, end);
    /// an omitted bound is unbounded.
    DeleteRange {
        stream: String,
        #[serde(default)]
        start: Option<i64>,
        #[serde(default)]
        end: Option<i64>,
    },
}

impl Mutation {
    /// The single key a point mutation writes; None for a range.
    pub fn key(&self) -> Option<&Key> {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => Some(key),
            Self::DeleteRange { .. } => None,
        }
    }

    pub fn stream(&self) -> &str {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => &key.stream,
            Self::DeleteRange { stream, .. } => stream,
        }
    }
}

/// One input stream of an operator: the stream, the role its readings take in
/// the operator's function, and the event-time interval over which it is an
/// input. The core never evaluates the query that produced the list; an
/// integrator builds it and activates a plan with a new list when it changes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Input {
    pub stream: String,
    pub role: String,
    /// Inclusive start; omitted means unbounded.
    #[serde(default = "unbounded")]
    pub valid_from: i64,
    /// Exclusive end; None means open-ended.
    #[serde(default)]
    pub valid_to: Option<i64>,
    #[serde(default)]
    pub context: BTreeMap<String, String>,
}

fn unbounded() -> i64 {
    i64::MIN
}

impl Input {
    pub fn new(stream: impl Into<String>, role: impl Into<String>) -> Self {
        Self {
            stream: stream.into(),
            role: role.into(),
            valid_from: i64::MIN,
            valid_to: None,
            context: BTreeMap::new(),
        }
    }
    pub fn contains(&self, t: i64) -> bool {
        t >= self.valid_from && self.valid_to.is_none_or(|end| t < end)
    }
    /// Whether the half-open validity overlaps the inclusive range [start, end].
    pub fn overlaps(&self, start: i64, end: i64) -> bool {
        self.valid_from <= end && self.valid_to.is_none_or(|to| start < to)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Window {
    Pointwise,
    Fixed {
        width_ns: i64,
        origin_ns: i64,
    },
    /// Emits on the grid `origin + k·step`; the group at `t` reads the
    /// inclusive span `[t − lookback, t + lookahead]`, so groups overlap.
    Rolling {
        step_ns: i64,
        origin_ns: i64,
        lookback_ns: i64,
        lookahead_ns: i64,
    },
}

/// The groups `first, first + step, …`, `count` of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Groups {
    first: i64,
    step: i64,
    count: u64,
}

impl Iterator for Groups {
    type Item = i64;
    fn next(&mut self) -> Option<i64> {
        if self.count == 0 {
            return None;
        }
        let group = self.first;
        self.count -= 1;
        // Window::groups checked that the last group fits.
        self.first = self.first.wrapping_add(self.step);
        Some(group)
    }
}

impl Window {
    pub fn validate(&self) -> Result<()> {
        match *self {
            Self::Pointwise => Ok(()),
            Self::Fixed { width_ns, .. } if width_ns <= 0 => {
                Err(invalid("bucket width must be positive"))
            }
            Self::Fixed { .. } => Ok(()),
            Self::Rolling { step_ns, .. } if step_ns <= 0 => {
                Err(invalid("rolling step must be positive"))
            }
            Self::Rolling {
                lookback_ns,
                lookahead_ns,
                ..
            } if lookback_ns < 0 || lookahead_ns < 0 => Err(invalid(
                "rolling lookback and lookahead must not be negative",
            )),
            Self::Rolling { .. } => Ok(()),
        }
    }

    /// The groups whose span holds event time `t`: one for pointwise and fixed
    /// windows; for rolling ones every grid point in `[t − lookahead,
    /// t + lookback]`, none when `t` falls in a gap between spans.
    pub fn groups(&self, t: i64) -> Result<Groups> {
        self.validate()?;
        let single = |first| Groups {
            first,
            step: 1,
            count: 1,
        };
        match *self {
            Self::Pointwise => Ok(single(t)),
            Self::Fixed {
                width_ns,
                origin_ns,
            } => {
                let bucket = i128::from(origin_ns)
                    + (i128::from(t) - i128::from(origin_ns)).div_euclid(i128::from(width_ns))
                        * i128::from(width_ns);
                let start = i64::try_from(bucket).map_err(|_| invalid("bucket start overflow"))?;
                start
                    .checked_add(width_ns)
                    .ok_or_else(|| invalid("bucket end overflow"))?;
                Ok(single(start))
            }
            Self::Rolling {
                step_ns,
                origin_ns,
                lookback_ns,
                lookahead_ns,
            } => {
                let (step, origin) = (i128::from(step_ns), i128::from(origin_ns));
                let low = i128::from(t) - i128::from(lookahead_ns) - origin;
                let high = i128::from(t) + i128::from(lookback_ns) - origin;
                // Grid indexes: the first at or after `low`, the last at or before `high`.
                let first = -(-low).div_euclid(step);
                let last = high.div_euclid(step);
                if last < first {
                    return Ok(Groups {
                        first: 0,
                        step: step_ns,
                        count: 0,
                    });
                }
                let at = |k: i128| i64::try_from(origin + k * step).ok();
                let (Some(start), Some(_)) = (at(first), at(last)) else {
                    return Err(invalid("rolling group overflow"));
                };
                Ok(Groups {
                    first: start,
                    step: step_ns,
                    count: u64::try_from(last - first + 1).expect("nonnegative count"),
                })
            }
        }
    }

    /// The group an output row at `t` belongs to. Outputs are anchored at
    /// their group, but rows written under an older geometry may not be: a
    /// fixed window snaps them to their bucket, and a rolling window has no
    /// group for a time off its grid.
    pub fn anchor(&self, t: i64) -> Result<Option<i64>> {
        match *self {
            Self::Rolling {
                step_ns, origin_ns, ..
            } => Ok(
                ((i128::from(t) - i128::from(origin_ns)) % i128::from(step_ns) == 0).then_some(t),
            ),
            _ => Ok(self.groups(t)?.next()),
        }
    }

    /// Inclusive event-time span of a group's inputs. Rolling spans saturate
    /// at the ends of time, where there are no readings to miss.
    pub fn span(&self, group: i64) -> (i64, i64) {
        match *self {
            Self::Pointwise => (group, group),
            // Window::groups checked the end fits.
            Self::Fixed { width_ns, .. } => (group, group + (width_ns - 1)),
            Self::Rolling {
                lookback_ns,
                lookahead_ns,
                ..
            } => (
                group.saturating_sub(lookback_ns),
                group.saturating_add(lookahead_ns),
            ),
        }
    }
}

/// Restarts a sequential function's state at every `origin + k·width`, so a
/// repair reaches no further than the next boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reset {
    pub width_ns: i64,
    #[serde(default)]
    pub origin_ns: i64,
}

impl Reset {
    /// Start of the period holding `t`, saturating at the start of time.
    pub fn period(&self, t: i64) -> i64 {
        let width = i128::from(self.width_ns);
        let start = i128::from(self.origin_ns)
            + (i128::from(t) - i128::from(self.origin_ns)).div_euclid(width) * width;
        i64::try_from(start).unwrap_or(i64::MIN)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Function {
    Mean {
        port: String,
        per_stream: bool,
    },
    Sum {
        port: String,
    },
    Max {
        port: String,
    },
    Min {
        port: String,
    },
    /// Number of input rows in the window; nothing for a window with none.
    Count {
        port: String,
    },
    Threshold {
        port: String,
        above: f64,
    },
    /// The running total of every number up to and including the window:
    /// the previous total plus the window's sum. Nothing for a window
    /// without numbers. Sequential.
    CumulativeSum {
        port: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reset: Option<Reset>,
    },
    /// The running trapezoidal integral over event time of one number per
    /// pointwise window, divided by `per_ns`: a rate per hour integrates to an
    /// amount with `per_ns` one hour. Zero at the first reading; nothing for a
    /// window without a number. A step longer than `max_gap_ns` adds nothing,
    /// and a step across a `reset` boundary counts in the period it ends in,
    /// so period totals add up to the whole integral. Sequential.
    Integral {
        port: String,
        per_ns: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reset: Option<Reset>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_gap_ns: Option<i64>,
    },
    /// Content digest covers the exact module bytes; no implicit live code reload.
    Python {
        path: String,
        sha256: String,
        entrypoint: String,
        /// Call the entrypoint once per job with every affected window's rows,
        /// tagged by a `window_ns` column, instead of once per window. Omitted
        /// when false, so existing declarations keep their serialized form.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        batch: bool,
        /// Evaluate windows one at a time in event-time order, handing each
        /// call the latest earlier window with outputs as `context.previous`.
        /// Omitted when false.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        sequential: bool,
    },
}

impl Function {
    /// Whether each window's result depends on the windows before it. A
    /// sequential function sees the latest earlier window with outputs as
    /// `GroupInput::previous`, and its windows are evaluated in time order.
    pub fn is_sequential(&self) -> bool {
        matches!(
            self,
            Self::CumulativeSum { .. }
                | Self::Integral { .. }
                | Self::Python {
                    sequential: true,
                    ..
                }
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Operator {
    pub id: String,
    /// Names the definition: window, function and outputs. Inputs are not part
    /// of it, so a plan can rebind an unchanged operator to new inputs.
    pub version: String,
    pub inputs: Vec<Input>,
    /// Port name -> uniquely owned, stable stream ID.
    pub outputs: BTreeMap<String, String>,
    pub window: Window,
    pub function: Function,
    /// Values handed to the function as `context["parameters"]`. Part of the
    /// definition: changing one rebuilds the operator's history. Omitted when
    /// empty, so existing declarations keep their serialized form.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, serde_json::Value>,
    /// Roles read as of each group's timestamp instead of within its span.
    /// Part of the definition; omitted when empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub as_of: BTreeMap<String, AsOf>,
}

/// How an as-of role is read: each of its inputs contributes its latest
/// reading at or before the group's timestamp, no older than `max_age_ns`,
/// with every sample at that time. An as-of role creates no groups, and a
/// group with no other rows reads none.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsOf {
    pub max_age_ns: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub id: String,
    pub operators: Vec<Operator>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Request {
    Mutations { mutations: Vec<Mutation> },
    Activate { plan: Plan },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub sequence: u64,
}

/// A reading without its key: partitions are keyed by stream and (time,
/// sample), so storing the stream name in every row would repeat it per row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Row {
    pub data: Value,
    pub revision: u64,
}

impl Row {
    pub(crate) fn into_reading(self, stream: &str, (time, sample): (i64, i64)) -> Reading {
        Reading {
            key: Key::at(stream, (time, sample)),
            data: self.data,
            revision: self.revision,
        }
    }
}

pub(crate) type Slot = (i64, i64);
type Run = Arc<Vec<(Slot, RowHistory)>>;

#[derive(Clone, Debug)]
pub(crate) struct RowVersion {
    pub since: u64,
    pub row: Option<Row>,
}

/// A key's versions. Most keys are written once and need only the inline row.
#[derive(Clone, Debug)]
pub(crate) struct RowHistory {
    latest: RowVersion,
    earlier: Option<Arc<imbl::Vector<RowVersion>>>,
}

impl RowHistory {
    pub(crate) fn new(since: u64, row: Option<Row>) -> Self {
        Self {
            latest: RowVersion { since, row },
            earlier: None,
        }
    }

    pub(crate) fn write(&mut self, since: u64, row: Option<Row>) {
        debug_assert!(since >= self.latest.since);
        let previous = std::mem::replace(&mut self.latest, RowVersion { since, row });
        if since != previous.since {
            Arc::make_mut(self.earlier.get_or_insert_with(Default::default)).push_back(previous);
        }
    }

    fn row_at(&self, epoch: u64) -> Option<&Row> {
        if epoch >= self.latest.since {
            return self.latest.row.as_ref();
        }
        let earlier = self.earlier.as_ref()?;
        let index = match earlier.binary_search_by_key(&epoch, |version| version.since) {
            Ok(index) => index,
            Err(index) => index.checked_sub(1)?,
        };
        earlier[index].row.as_ref()
    }

    fn versions(&self) -> impl Iterator<Item = (&RowVersion, Option<u64>)> {
        let versions = || {
            self.earlier
                .iter()
                .flat_map(|earlier| earlier.iter())
                .chain(std::iter::once(&self.latest))
        };
        versions().zip(
            versions()
                .skip(1)
                .map(|version| Some(version.since))
                .chain([None]),
        )
    }
}

const DAY_NS: i64 = 86_400_000_000_000;

pub(crate) fn bucket(slot: Slot) -> i64 {
    slot.0.div_euclid(DAY_NS)
}

/// A stream's open blocks, aligned to UTC days and indexed by day number.
/// Use day numbers so the bucket containing i64::MIN has no arithmetic
/// overflow even though its aligned start is outside the timestamp domain.
#[derive(Clone, Debug, Default)]
pub(crate) struct Partition {
    blocks: imbl::OrdMap<i64, OpenBlock>,
    len: usize,
}

impl Partition {
    pub(crate) fn from_sorted(rows: impl IntoIterator<Item = (Slot, RowHistory)>) -> Self {
        let mut blocks = imbl::OrdMap::new();
        let mut block = Vec::new();
        let mut day = None;
        for (slot, row) in rows {
            let current = bucket(slot);
            if let Some(previous) = day
                && previous != current
            {
                blocks.insert(previous, OpenBlock::from_sorted(std::mem::take(&mut block)));
            }
            day = Some(current);
            block.push((slot, row));
        }
        if let Some(day) = day {
            blocks.insert(day, OpenBlock::from_sorted(block));
        }
        let len = blocks.values().map(OpenBlock::len).sum();
        Self { blocks, len }
    }

    pub(crate) fn get(&self, slot: &Slot, epoch: u64) -> Option<&Row> {
        self.blocks
            .get(&bucket(*slot))?
            .history(slot)?
            .row_at(epoch)
    }

    pub(crate) fn insert(&mut self, slot: Slot, epoch: u64, row: Row) {
        self.len += usize::from(
            self.blocks
                .entry(bucket(slot))
                .or_default()
                .insert(slot, epoch, row),
        );
    }

    pub(crate) fn remove(&mut self, slot: &Slot, epoch: u64) -> bool {
        let day = bucket(*slot);
        let Some(block) = self.blocks.get_mut(&day) else {
            return false;
        };
        if !block.remove(slot, epoch) {
            return false;
        }
        self.len -= 1;
        true
    }

    fn histories(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
    ) -> impl DoubleEndedIterator<Item = (&Slot, &RowHistory)> {
        let covering_day = |bound| match bound {
            Bound::Included(slot) | Bound::Excluded(slot) => Bound::Included(bucket(slot)),
            Bound::Unbounded => Bound::Unbounded,
        };
        self.blocks
            .range((covering_day(bounds.0), covering_day(bounds.1)))
            .flat_map(move |(_, block)| block.histories(bounds))
    }

    fn range(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
        epoch: u64,
    ) -> impl DoubleEndedIterator<Item = (&Slot, &Row)> {
        self.histories(bounds)
            .filter_map(move |(slot, history)| Some((slot, history.row_at(epoch)?)))
    }

    fn iter(&self, epoch: u64) -> impl DoubleEndedIterator<Item = (&Slot, &Row)> {
        self.range((Bound::Unbounded, Bound::Unbounded), epoch)
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &Slot> {
        self.iter(u64::MAX).map(|(slot, _)| slot)
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn block_versions(&self, day: i64) -> impl Iterator<Item = crate::chunk::Version> {
        self.blocks
            .get(&day)
            .into_iter()
            .flat_map(|block| block.histories((Bound::Unbounded, Bound::Unbounded)))
            .flat_map(|(slot, history)| {
                history
                    .versions()
                    .map(move |(version, _)| crate::chunk::Version {
                        slot: *slot,
                        since: version.since,
                        row: version.row.clone(),
                    })
            })
    }
}

/// Appends to a block move from its overlay to a new run once they
/// number its base divided by this, within `RUN_MIN..=RUN_MAX`.
const RUN_FRACTION: usize = 8;
const RUN_MIN: usize = 256;
const RUN_MAX: usize = 16_384;
/// A block's other overlay entries are folded into one run when they
/// number more than its base divided by this, and more than `FOLD_MIN`.
const FOLD_FRACTION: usize = 4;
const FOLD_MIN: usize = 4096;

/// One day of a stream's rows by (time, sample). The base is a sequence of sorted
/// runs, each after the one before it, shared by every snapshot and never
/// modified; opening the engine loads one run per block. Later writes go to
/// a persistent map over the base, with tombstones for deletions. Clones are O(1)
/// and writes copy only the path to the changed key, so snapshots share
/// history.
///
/// A persistent map's leaves fill only half way when built in order, so the
/// map is kept small. Writes after the last run are appends: once they reach
/// an eighth of the base, but at most `RUN_MAX`, they move to a new run,
/// copying each row once and no older ones. Corrections and deletes inside
/// the base stay in the map until they outgrow a quarter of the base, when
/// every row is folded into one run.
#[derive(Clone, Debug, Default)]
struct OpenBlock {
    runs: Arc<Vec<Run>>,
    /// Rows in `runs`.
    base_len: usize,
    overlay: imbl::OrdMap<Slot, RowHistory>,
    /// Overlay entries after the last run's last row.
    appended: usize,
    /// Current rows, kept on every write so counting never scans.
    len: usize,
}

impl OpenBlock {
    /// `base` must be sorted by slot without duplicates.
    fn from_sorted(base: Vec<(Slot, RowHistory)>) -> Self {
        debug_assert!(base.windows(2).all(|w| w[0].0 < w[1].0));
        Self {
            len: base
                .iter()
                .filter(|(_, history)| history.latest.row.is_some())
                .count(),
            base_len: base.len(),
            runs: Arc::new(if base.is_empty() {
                Vec::new()
            } else {
                vec![Arc::new(base)]
            }),
            overlay: imbl::OrdMap::new(),
            appended: 0,
        }
    }
    /// Whether `slot` falls after every row of the base.
    fn after_base(&self, slot: &Slot) -> bool {
        self.runs
            .last()
            .and_then(|run| run.last())
            .is_none_or(|(last, _)| last < slot)
    }
    fn base_get(&self, slot: &Slot) -> Option<&RowHistory> {
        let run = &self.runs[self
            .runs
            .partition_point(|run| run[run.len() - 1].0 < *slot)..];
        let run = run.first()?;
        let i = run.binary_search_by(|(s, _)| s.cmp(slot)).ok()?;
        Some(&run[i].1)
    }
    fn history(&self, slot: &Slot) -> Option<&RowHistory> {
        self.overlay.get(slot).or_else(|| self.base_get(slot))
    }
    fn insert(&mut self, slot: Slot, epoch: u64, row: Row) -> bool {
        let added = self
            .history(&slot)
            .is_none_or(|history| history.latest.row.is_none());
        if added {
            self.len += 1;
        }
        self.write(slot, epoch, Some(row));
        added
    }
    fn remove(&mut self, slot: &Slot, epoch: u64) -> bool {
        if self
            .history(slot)
            .is_none_or(|history| history.latest.row.is_none())
        {
            return false;
        }
        self.len -= 1;
        self.write(*slot, epoch, None);
        true
    }
    fn write(&mut self, slot: Slot, epoch: u64, row: Option<Row>) {
        if let Some(history) = self.overlay.get_mut(&slot) {
            history.write(epoch, row);
        } else {
            let history = match self.base_get(&slot).cloned() {
                Some(mut history) => {
                    history.write(epoch, row);
                    history
                }
                None => RowHistory::new(epoch, row),
            };
            if self.after_base(&slot) {
                self.appended += 1;
            }
            self.overlay.insert(slot, history);
        }
        self.pack_if_large();
    }
    /// Moves the appends to a new run once they reach `run_rows`, or folds
    /// every row into one run once the other overlay entries outgrow their
    /// limit. A fold copies every row, but needs as many corrections inside
    /// the base as a quarter of it. Snapshots holding the old runs keep them
    /// until they are dropped.
    fn pack_if_large(&mut self) {
        if self.overlay.len() - self.appended > FOLD_MIN.max(self.base_len / FOLD_FRACTION) {
            let mut rows = Vec::with_capacity(self.base_len + self.appended);
            rows.extend(
                self.histories((Bound::Unbounded, Bound::Unbounded))
                    .map(|(slot, history)| (*slot, history.clone())),
            );
            *self = Self::from_sorted(rows);
        } else if self.appended >= self.run_rows() {
            let last = self
                .runs
                .last()
                .and_then(|run| run.last())
                .map(|(slot, _)| *slot);
            let after = match last {
                Some(last) => (Bound::Excluded(last), Bound::Unbounded),
                None => (Bound::Unbounded, Bound::Unbounded),
            };
            let mut run = Vec::with_capacity(self.appended);
            run.extend(
                self.overlay
                    .range(after)
                    .map(|(slot, history)| (*slot, history.clone())),
            );
            for (slot, _) in &run {
                self.overlay.remove(slot);
            }
            self.base_len += run.len();
            let mut runs = Vec::with_capacity(self.runs.len() + 1);
            runs.extend(self.runs.iter().cloned());
            runs.push(Arc::new(run));
            self.runs = Arc::new(runs);
            self.appended = 0;
        }
    }
    fn run_rows(&self) -> usize {
        (self.base_len / RUN_FRACTION).clamp(RUN_MIN, RUN_MAX)
    }
    /// The position of the first base row not matching `before`, which must
    /// hold for a prefix of the base: (run, offset), or (runs, 0) past the end.
    fn position(&self, before: impl Fn(&Slot) -> bool) -> (usize, usize) {
        let run = self
            .runs
            .partition_point(|run| before(&run[run.len() - 1].0));
        match self.runs.get(run) {
            Some(rows) => (run, rows.partition_point(|(slot, _)| before(slot))),
            None => (run, 0),
        }
    }
    fn histories(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
    ) -> impl DoubleEndedIterator<Item = (&Slot, &RowHistory)> {
        let start = match bounds.0 {
            Bound::Included(s) => self.position(|k| *k < s),
            Bound::Excluded(s) => self.position(|k| *k <= s),
            Bound::Unbounded => (0, 0),
        };
        let end = match bounds.1 {
            Bound::Included(s) => self.position(|k| *k <= s),
            Bound::Excluded(s) => self.position(|k| *k < s),
            Bound::Unbounded => (self.runs.len(), 0),
        };
        Merge {
            base: Base::between(&self.runs, start, end.max(start)),
            overlay: self.overlay.range(bounds),
            front: None,
            back: None,
        }
    }
    fn len(&self) -> usize {
        self.len
    }
}

/// Base rows between two positions, taken from either end like a slice.
#[derive(Clone, Copy)]
struct Base<'a> {
    front: &'a [(Slot, RowHistory)],
    middle: &'a [Run],
    back: &'a [(Slot, RowHistory)],
}

impl<'a> Base<'a> {
    fn between(
        runs: &'a [Run],
        (run, offset): (usize, usize),
        (end, end_offset): (usize, usize),
    ) -> Self {
        let rows = |run: usize| runs.get(run).map_or(&[][..], |rows| &rows[..]);
        if run == end {
            return Self {
                front: &rows(run)[offset..end_offset],
                middle: &[],
                back: &[],
            };
        }
        Self {
            front: &rows(run)[offset..],
            middle: &runs[run + 1..end],
            back: &rows(end)[..end_offset],
        }
    }
    fn split_first(mut self) -> Option<(&'a (Slot, RowHistory), Self)> {
        while self.front.is_empty() {
            match self.middle.split_first() {
                Some((run, rest)) => (self.front, self.middle) = (&run[..], rest),
                None => (self.front, self.back) = (std::mem::take(&mut self.back), &[]),
            }
            if self.front.is_empty() && self.middle.is_empty() && self.back.is_empty() {
                return None;
            }
        }
        let (first, rest) = self.front.split_first()?;
        self.front = rest;
        Some((first, self))
    }
    fn split_last(mut self) -> Option<(&'a (Slot, RowHistory), Self)> {
        while self.back.is_empty() {
            match self.middle.split_last() {
                Some((run, rest)) => (self.back, self.middle) = (&run[..], rest),
                None => (self.back, self.front) = (std::mem::take(&mut self.front), &[]),
            }
            if self.front.is_empty() && self.middle.is_empty() && self.back.is_empty() {
                return None;
            }
        }
        let (last, rest) = self.back.split_last()?;
        self.back = rest;
        Some((last, self))
    }
}

/// A block's histories in slot order from both ends. Overlay histories
/// replace those in the base at the same slot.
struct Merge<'a, I> {
    base: Base<'a>,
    overlay: I,
    // An overlay entry taken from one end but not yet yielded.
    front: Option<(&'a Slot, &'a RowHistory)>,
    back: Option<(&'a Slot, &'a RowHistory)>,
}

impl<'a, I> Iterator for Merge<'a, I>
where
    I: DoubleEndedIterator<Item = (&'a Slot, &'a RowHistory)>,
{
    type Item = (&'a Slot, &'a RowHistory);

    fn next(&mut self) -> Option<Self::Item> {
        let entry = self
            .front
            .take()
            .or_else(|| self.overlay.next())
            .or_else(|| self.back.take());
        if let Some(((first, history), rest)) = self.base.split_first() {
            match entry {
                Some((slot, _)) if first > slot => {}
                Some((slot, _)) if first == slot => self.base = rest,
                _ => {
                    self.base = rest;
                    self.front = entry;
                    return Some((first, history));
                }
            }
        }
        entry
    }
}

impl<'a, I> DoubleEndedIterator for Merge<'a, I>
where
    I: DoubleEndedIterator<Item = (&'a Slot, &'a RowHistory)>,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        let entry = self
            .back
            .take()
            .or_else(|| self.overlay.next_back())
            .or_else(|| self.front.take());
        if let Some(((last, history), rest)) = self.base.split_last() {
            match entry {
                Some((slot, _)) if last < slot => {}
                Some((slot, _)) if last == slot => self.base = rest,
                _ => {
                    self.base = rest;
                    self.back = entry;
                    return Some((last, history));
                }
            }
        }
        entry
    }
}

/// A stream's size and extent in one snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamStats {
    pub count: usize,
    /// Earliest event time, UTC nanoseconds.
    pub first: i64,
    /// Latest event time, UTC nanoseconds.
    pub last: i64,
}

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub epoch: u64,
    pub applied: u64,
    /// Failed operators and consumers retaining their last successful outputs.
    pub failures: BTreeMap<String, OperatorFailure>,
    /// Shared: snapshots are cloned per task and per read.
    pub plan: Option<Arc<Plan>>,
    /// Scheduling structures derived once from `plan` when it is activated.
    pub(crate) compiled: Option<Arc<CompiledPlan>>,
    pub(crate) streams: Streams,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorFailure {
    /// Set on the operator whose evaluation failed; absent on blocked consumers.
    pub error: Option<String>,
    /// Failed ancestors, or this operator itself for an evaluation failure.
    pub blocked_by: BTreeSet<String>,
    /// First epoch since these outputs stopped being maintained.
    pub since_epoch: u64,
}

/// Each stream's rows. Persistent, so that a snapshot copy, made per task and
/// per read, costs the same however many streams there are.
pub(crate) type Streams = imbl::OrdMap<String, Partition>;

impl Snapshot {
    /// Half-open event-time range, ordered by (timestamp, sample key).
    /// A bounded query reads only the selected stream's ordered partition.
    pub fn query(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
        limit: usize,
        descending: bool,
    ) -> Result<Vec<Reading>> {
        Range::check(start, end)?;
        let range = self.range(stream, start, end);
        if descending {
            range.rev().take(limit).collect()
        } else {
            range.take(limit).collect()
        }
    }

    /// `query` as one Arrow batch (see `readings_batch`), built from the
    /// stored rows without materializing a `Reading` for each.
    pub fn query_batch(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
        limit: usize,
        descending: bool,
    ) -> Result<RecordBatch> {
        Range::check(start, end)?;
        let rows = self
            .rows(stream, start, end)
            .map(|row| row.map(|(slot, row)| (slot, row.data)));
        if descending {
            readings_batch(rows.rev().take(limit))
        } else {
            readings_batch(rows.take(limit))
        }
    }

    /// Readings of one stream with event time in [start, end), in key order.
    /// A read that fails yields an error, never a shorter series.
    pub fn range(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = Result<Reading>> {
        self.rows(stream, start, end)
            .map(move |row| row.map(|(slot, row)| row.into_reading(stream, slot)))
    }
    /// Like `range`, without materializing each row's key.
    pub(crate) fn rows(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = Result<(Slot, Row)>> {
        self.partition_range(stream, start, end)
            .map(|(slot, row)| Ok((*slot, row.clone())))
    }
    /// Like `rows`, with only each row's slot.
    pub(crate) fn slots(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = Result<Slot>> {
        self.partition_range(stream, start, end)
            .map(|(slot, _)| Ok(*slot))
    }
    fn partition_range(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = (&Slot, &Row)> {
        let lower = start.map_or(Bound::Unbounded, |t| Bound::Included((t, i64::MIN)));
        let upper = end.map_or(Bound::Unbounded, |t| Bound::Excluded((t, i64::MIN)));
        self.streams
            .get(stream)
            .into_iter()
            .flat_map(move |rows| rows.range((lower, upper), self.epoch))
    }
    /// A stream's reading count and earliest and latest event times, without
    /// reading its rows. None for a stream with no readings.
    pub fn stats(&self, stream: &str) -> Result<Option<StreamStats>> {
        let Some(rows) = self.streams.get(stream).filter(|rows| rows.len() != 0) else {
            return Ok(None);
        };
        let mut iter = rows.iter(self.epoch);
        let Some((&(first, _), _)) = iter.next() else {
            return Ok(None);
        };
        let last = iter.next_back().map_or(first, |(slot, _)| slot.0);
        Ok(Some(StreamStats {
            count: rows.len(),
            first,
            last,
        }))
    }
    pub fn readings(&self, stream: &str) -> Result<Vec<Reading>> {
        self.range(stream, None, None).collect()
    }
    pub fn all_readings(&self) -> impl Iterator<Item = Result<Reading>> {
        self.streams
            .keys()
            .flat_map(|stream| self.range(stream, None, None))
    }
    pub fn get(&self, key: &Key) -> Result<Option<Reading>> {
        Ok(self
            .row(key)?
            .map(|row| row.into_reading(&key.stream, (key.time, key.sample))))
    }
    pub(crate) fn row(&self, key: &Key) -> Result<Option<Row>> {
        self.row_at(&key.stream, (key.time, key.sample), self.epoch)
    }
    pub(crate) fn row_at(&self, stream: &str, slot: Slot, epoch: u64) -> Result<Option<Row>> {
        Ok(self
            .streams
            .get(stream)
            .and_then(|rows| rows.get(&slot, epoch))
            .cloned())
    }
    pub(crate) fn put(&mut self, reading: Reading) -> Result<()> {
        let slot = (reading.key.time, reading.key.sample);
        let row = Row {
            data: reading.data,
            revision: reading.revision,
        };
        match self.streams.get_mut(&reading.key.stream) {
            Some(rows) => rows.insert(slot, self.epoch, row),
            None => self
                .streams
                .entry(reading.key.stream)
                .or_default()
                .insert(slot, self.epoch, row),
        }
        Ok(())
    }
    /// Whether `key` had a reading to delete.
    pub(crate) fn delete(&mut self, key: &Key) -> Result<bool> {
        Ok(self
            .streams
            .get_mut(&key.stream)
            .is_some_and(|rows| rows.remove(&(key.time, key.sample), self.epoch)))
    }
    /// Removes `stream`'s readings with event time in [start, end) and
    /// returns their keys.
    pub(crate) fn delete_range(
        &mut self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<Vec<Key>> {
        let slots = self
            .slots(stream, start, end)
            .collect::<Result<Vec<Slot>>>()?;
        if let Some(rows) = self.streams.get_mut(stream) {
            for slot in &slots {
                rows.remove(slot, self.epoch);
            }
        }
        Ok(slots
            .into_iter()
            .map(|slot| Key::at(stream, slot))
            .collect())
    }
    /// Activates `plan`, compiling its scheduling structures once.
    pub(crate) fn set_plan(&mut self, plan: Arc<Plan>) -> Result<()> {
        self.compiled = Some(Arc::new(compile(&plan)?));
        self.plan = Some(plan);
        Ok(())
    }

    /// Only the final value of a key in an epoch belongs in its history.
    /// Build the published streams from the old ones and the net changes.
    pub(crate) fn publish_versions(&mut self, old: &Self, changes: &[Change]) -> Result<()> {
        self.streams = old.streams.clone();
        for key_changes in changes.chunk_by(|a, b| a.row.key == b.row.key) {
            let last = key_changes.last().expect("one or more changes");
            if last.weight == 1 {
                self.put(last.row.clone())?;
            } else {
                self.delete(&last.row.key)?;
            }
        }
        Ok(())
    }

    pub(crate) fn versions(&self, stream: &str, range: Range) -> impl Iterator<Item = Version> {
        let lower = range
            .start
            .map_or(Bound::Unbounded, |time| Bound::Included((time, i64::MIN)));
        let upper = range
            .end
            .map_or(Bound::Unbounded, |time| Bound::Excluded((time, i64::MIN)));
        let histories = || {
            self.streams
                .get(stream)
                .into_iter()
                .flat_map(move |partition| partition.histories((lower, upper)))
        };
        let mut forward = histories();
        let mut backward = histories().rev();
        let histories = std::iter::from_fn(move || {
            if range.descending {
                backward.next()
            } else {
                forward.next()
            }
        });
        histories
            .flat_map(move |(slot, history)| {
                history
                    .versions()
                    .filter_map(move |(version, until_epoch)| {
                        let row = version.row.clone()?;
                        Some(Version {
                            reading: row.into_reading(stream, *slot),
                            since_epoch: version.since,
                            until_epoch,
                        })
                    })
            })
            .take(range.limit)
    }
}

/// A half-open event-time range [start, end) of one or more streams, with the
/// order and maximum number of results. Unbounded ends read all of history.
#[derive(Clone, Copy, Debug)]
pub struct Range {
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub limit: usize,
    pub descending: bool,
}

impl Range {
    /// Rejects a start after the end.
    pub(crate) fn check(start: Option<i64>, end: Option<i64>) -> Result<()> {
        if start.zip(end).is_some_and(|(start, end)| start > end) {
            return Err(invalid("query start must not exceed end"));
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        Self::check(self.start, self.end)
    }
}

impl Default for Range {
    fn default() -> Self {
        Self {
            start: None,
            end: None,
            limit: usize::MAX,
            descending: false,
        }
    }
}

/// One version of a reading: current from `since_epoch` until `until_epoch`
/// (exclusive), or still current when `until_epoch` is None. A correction ends
/// one version and begins the next in the same epoch; a deletion only ends one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Version {
    pub reading: Reading,
    pub since_epoch: u64,
    pub until_epoch: Option<u64>,
}

/// Complete row retractions/insertions, never ambiguous value-only updates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Change {
    pub epoch: u64,
    pub ordinal: u64,
    pub weight: i8,
    pub row: Reading,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InputRow {
    pub role: String,
    pub reading: Reading,
    pub context: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GroupInput {
    pub epoch: u64,
    pub applied_through: u64,
    pub plan_id: String,
    pub group: i64,
    pub rows: Vec<InputRow>,
    /// The operator's inputs valid in this group, including streams with no
    /// readings in it.
    pub inputs: Vec<Input>,
    /// For a sequential function, the latest earlier group with outputs: its
    /// state. None for other functions and for the first group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<Previous>,
}

/// A sequential function's state: the latest earlier group that wrote
/// outputs, with the rows it read and the outputs it wrote. The state is the
/// outputs themselves, so it is versioned, recovered and read like them.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Previous {
    pub group: i64,
    pub rows: Vec<InputRow>,
    pub outputs: Output,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutputRow {
    pub time: i64,
    pub sample: i64,
    pub data: Value,
}

pub type Output = BTreeMap<String, Vec<OutputRow>>;

/// One operator's work in an epoch. Row-level inputs are recomputed on demand
/// by `Engine::explain`; declared reads and writes are in the plan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Execution {
    pub operator: String,
    pub version: String,
    /// Groups whose function was invoked.
    pub groups: usize,
    /// Output rows inserted or retracted.
    pub changed_rows: usize,
}

/// A plan as activated, with the core's canonical digest of its declaration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Activation {
    pub digest: String,
    pub plan: Plan,
}

/// The durable provenance of one published epoch, in the core's own terms.
/// Records are immutable, so a consumer mirroring them elsewhere can replay
/// from its last stored epoch and write the same thing again.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EpochRecord {
    pub epoch: u64,
    /// Last request sequence applied by this epoch.
    pub applied_through: u64,
    /// Present when this epoch activated a plan.
    pub activated: Option<Activation>,
    /// Operators that invoked their function, by operator ID.
    pub executions: Vec<Execution>,
}

/// Why a reading held its value at an epoch; see `Engine::explain`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Explanation {
    pub epoch: u64,
    /// A retained reading's derivation uses the inputs before this epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_since_epoch: Option<u64>,
    pub reading: Reading,
    /// None for source readings, which a request wrote directly.
    pub derivation: Option<Derivation>,
}

/// The operator group evaluation that produces a derived reading. `rows` and
/// `inputs` equal the GroupInput its function last received.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Derivation {
    pub plan_id: String,
    pub operator: String,
    pub version: String,
    pub group: i64,
    pub rows: Vec<InputRow>,
    pub inputs: Vec<Input>,
    /// The state a sequential function received; see `GroupInput::previous`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<Previous>,
}

#[derive(Clone, Debug, Serialize)]
pub struct EpochReport {
    pub epoch: u64,
    pub applied: u64,
    pub changes: usize,
    pub peak_workers: usize,
    pub requests: usize,
    pub source_mutations: usize,
    pub timings: EpochTimings,
    /// Per-operator work, including input selection/diff; excludes dependency wait.
    pub operator_ms: BTreeMap<String, f64>,
    /// Input rows each operator handed its function, summed over its groups.
    pub operator_input_rows: BTreeMap<String, usize>,
    /// Every operator of the active plan, including those with nothing to do.
    pub executions: Vec<Execution>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct EpochTimings {
    pub prepare_ms: f64,
    pub compute_ms: f64,
    pub publish_ms: f64,
    pub total_ms: f64,
}

/// What activating a plan would do to the operators of the published
/// snapshot, computed without running any function.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PlanPreview {
    pub plan_id: String,
    /// The published epoch the preview read. Requests accepted but not yet
    /// applied, including other activations, are not included.
    pub epoch: u64,
    /// Every operator of the plan, in dependency order.
    pub operators: Vec<OperatorPreview>,
    /// Operators of the active plan that the plan drops.
    pub removed: Vec<RemovedOperator>,
    /// Whether every operator's direct work fits `max_groups_per_operator`
    /// and `max_input_rows`. Downstream work may still exceed them.
    pub within_limits: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorChange {
    /// Not in the active plan.
    New,
    /// A different definition under its ID: its history is rebuilt.
    Redefined,
    /// The same definition with different inputs: only the groups the change
    /// touches are recomputed.
    Rebound,
    Unchanged,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct OperatorPreview {
    pub id: String,
    pub change: OperatorChange,
    /// Groups the activation re-evaluates: those its own change affects, and
    /// those reading rows a redefined or removed upstream operator clears.
    pub groups: usize,
    /// Input rows those groups read, counted from the published rows.
    pub input_rows: usize,
    /// Current output rows cleared and recomputed; identical recomputed rows
    /// publish no change.
    pub cleared_rows: usize,
    /// Reads an operator that is re-evaluated or cleared. It also repairs any
    /// other group whose inputs that recomputation changes, which is not counted.
    pub downstream: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RemovedOperator {
    pub id: String,
    /// Current output rows the activation retracts.
    pub retracted_rows: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EngineStatus {
    pub epoch: u64,
    pub accepted: u64,
    pub applied: u64,
    pub pending_requests: u64,
    /// Age of the oldest pending request accepted by this engine process.
    /// Absent when the inbox is empty or its oldest request predates open.
    #[serde(default)]
    pub oldest_pending_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_epoch: Option<ActiveEpoch>,
    #[serde(default)]
    pub failures: BTreeMap<String, OperatorFailure>,
    /// Since the engine opened: admission transactions committed, and the
    /// requests they admitted. Concurrent submissions share a transaction.
    #[serde(default)]
    pub admission_commits: u64,
    #[serde(default)]
    pub admitted_requests: u64,
}

/// Process-local progress. Query results still reflect the last committed epoch.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActiveEpoch {
    pub epoch: u64,
    pub elapsed_ms: u64,
    pub operators: BTreeMap<String, OperatorProgress>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorPhase {
    Waiting,
    Running,
    Done,
    Failed,
    Blocked,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OperatorProgress {
    pub phase: OperatorPhase,
    pub groups_found: usize,
    pub groups_evaluated: usize,
    pub last_group: Option<i64>,
}

/// One stream's readings as Arrow, in the order given: `event_time_ns` and
/// `sample_key` (Int64), `value` (Float64) and `text` (Utf8), exactly one of
/// which is set on each row, and `quality` (UInt32).
pub(crate) fn readings_batch<V: std::borrow::Borrow<Value>>(
    rows: impl Iterator<Item = Result<((i64, i64), V)>>,
) -> Result<RecordBatch> {
    let (mut times, mut samples, mut values, mut texts, mut qualities) =
        (vec![], vec![], vec![], vec![], vec![]);
    for row in rows {
        let ((time, sample), data) = row?;
        let data = data.borrow();
        times.push(time);
        samples.push(sample);
        values.push(data.value.number());
        texts.push(data.value.text().map(str::to_owned));
        qualities.push(data.quality);
    }
    let schema = Schema::new(vec![
        Field::new("event_time_ns", DataType::Int64, false),
        Field::new("sample_key", DataType::Int64, false),
        Field::new("value", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
        Field::new("quality", DataType::UInt32, false),
    ]);
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(times)),
        Arc::new(Int64Array::from(samples)),
        Arc::new(Float64Array::from(values)),
        Arc::new(StringArray::from(texts)),
        Arc::new(UInt32Array::from(qualities)),
    ];
    Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
}

/// A batch as an Arrow IPC stream, for handing to another Arrow runtime.
pub fn ipc_stream(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &batch.schema())?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(revision: u64) -> Row {
        Row {
            data: Value::new(revision as f64),
            revision,
        }
    }

    fn live(
        block: &OpenBlock,
        bounds: (Bound<Slot>, Bound<Slot>),
    ) -> impl DoubleEndedIterator<Item = (&Slot, &Row)> {
        block
            .histories(bounds)
            .filter_map(|(slot, history)| Some((slot, history.latest.row.as_ref()?)))
    }

    const ALL: (Bound<Slot>, Bound<Slot>) = (Bound::Unbounded, Bound::Unbounded);

    #[test]
    fn partition_reads_across_days_and_keeps_pinned_blocks() {
        let slots = [i64::MIN, -DAY_NS, -1, 0, DAY_NS, i64::MAX].map(|time| (time, 0));
        let mut partition = Partition::from_sorted(
            slots
                .into_iter()
                .enumerate()
                .map(|(i, slot)| (slot, RowHistory::new(1, Some(row(i as u64))))),
        );
        let pinned = partition.clone();
        partition.remove(&(0, 0), 2);
        partition.insert((-1, 0), 2, row(10));
        partition.insert((DAY_NS, 1), 2, row(11));
        assert_eq!(partition.len(), slots.len());
        assert_eq!(pinned.get(&(-1, 0), 1), Some(&row(2)));
        assert_eq!(partition.get(&(-1, 0), 2), Some(&row(10)));
        assert!(pinned.keys().copied().eq(slots));
        let mut range = partition.range(
            (Bound::Included((-DAY_NS, 0)), Bound::Excluded((DAY_NS, 1))),
            2,
        );
        assert_eq!(range.next().map(|(slot, _)| *slot), Some((-DAY_NS, 0)));
        assert_eq!(range.next_back().map(|(slot, _)| *slot), Some((DAY_NS, 0)));
        assert_eq!(range.next().map(|(slot, _)| *slot), Some((-1, 0)));
        assert!(range.next_back().is_none());
    }

    /// Appends, corrections and deletes past the packing threshold read the
    /// same as one ordered map, keep the overlay and the number of runs
    /// bounded, and leave clones taken before a pack reading their own rows.
    #[test]
    fn open_block_folds_its_overlay_into_the_base() {
        let mut partition = OpenBlock::default();
        let mut expected = BTreeMap::new();
        let mut kept = Vec::new();
        let mut seed = 11u64;
        for step in 0..60_000u64 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let slot = match seed >> 61 {
                // Mostly appends in time order, as readings arrive.
                0..=5 => (step as i64, 0),
                // A correction or delete anywhere in the history so far.
                _ => (((seed >> 20) % (step + 1)) as i64, 0),
            };
            if seed >> 61 == 7 {
                assert_eq!(
                    partition.remove(&slot, step + 1),
                    expected.remove(&slot).is_some()
                );
            } else {
                partition.insert(slot, step + 1, row(step));
                expected.insert(slot, row(step));
            }
            assert!(partition.appended < partition.run_rows());
            assert!(
                partition.overlay.len() - partition.appended
                    <= FOLD_MIN.max(partition.base_len / FOLD_FRACTION)
            );
            assert_eq!(
                partition.base_len,
                partition.runs.iter().map(|run| run.len()).sum::<usize>()
            );
            if step % 9_999 == 0 {
                kept.push((partition.clone(), expected.clone()));
            }
        }
        // About 45,000 appends, in runs that grow with the base.
        let sizes: Vec<usize> = partition.runs.iter().map(|run| run.len()).collect();
        assert!(sizes.len() > 8 && sizes.windows(2).all(|w| w[0] <= w[1]));
        assert!(sizes.iter().all(|size| (RUN_MIN..=RUN_MAX).contains(size)));
        assert_eq!(partition.len(), expected.len());
        assert!(live(&partition, ALL).eq(expected.iter()));
        for (clone, rows) in &kept {
            assert_eq!(clone.len(), rows.len());
            assert!(live(clone, ALL).eq(rows.iter()));
            assert!(live(clone, ALL).rev().eq(rows.iter().rev()));
        }
        // A delete marker over a base row also counts toward a fold.
        let mut deletes = OpenBlock::from_sorted(
            (0..20_000)
                .map(|t| ((t, 0), RowHistory::new(0, Some(row(0)))))
                .collect(),
        );
        for t in 0..10_000 {
            assert!(deletes.remove(&(t, 0), 1));
        }
        assert!(deletes.overlay.len() <= FOLD_MIN.max(deletes.base_len / FOLD_FRACTION));
        assert_eq!(deletes.runs.len(), 1);
        assert!(
            live(&deletes, ALL)
                .map(|(slot, _)| *slot)
                .eq((10_000..20_000).map(|t| (t, 0)))
        );
    }

    /// Overlay writes over a loaded base read the same as one ordered map,
    /// from either end and interleaved, over every bound.
    #[test]
    fn open_block_merges_base_and_overlay() {
        // The base as one run, two, and four, one of a single row.
        for cuts in [&[][..], &[10], &[3, 4, 12]] {
            merges_base_and_overlay(cuts);
        }
    }

    fn merges_base_and_overlay(cuts: &[usize]) {
        let mut expected = BTreeMap::new();
        let base: Vec<_> = (0..40)
            .step_by(2)
            .map(|t| ((t, 0), row(t as u64)))
            .collect();
        expected.extend(base.iter().cloned());
        let base: Vec<_> = base
            .into_iter()
            .map(|(slot, row)| (slot, RowHistory::new(0, Some(row))))
            .collect();
        let mut partition = OpenBlock::from_sorted(base.clone());
        let bounds: Vec<usize> = [0]
            .into_iter()
            .chain(cuts.iter().copied())
            .chain([base.len()])
            .collect();
        partition.runs = Arc::new(
            bounds
                .windows(2)
                .map(|w| Arc::new(base[w[0]..w[1]].to_vec()))
                .collect(),
        );
        let mut seed = 7u64;
        for step in 0..200 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let slot = (((seed >> 33) % 44) as i64 - 2, 0);
            if seed.is_multiple_of(3) {
                assert_eq!(
                    partition.remove(&slot, step + 1),
                    expected.remove(&slot).is_some()
                );
            } else {
                partition.insert(slot, step + 1, row(100 + step));
                expected.insert(slot, row(100 + step));
            }
            assert_eq!(partition.len(), expected.len());
        }
        let bounds = |t: i64| {
            [
                Bound::Included((t, 0)),
                Bound::Excluded((t, 0)),
                Bound::Unbounded,
            ]
        };
        for lower in -3..45 {
            for upper in lower..46 {
                for range in bounds(lower)
                    .into_iter()
                    .flat_map(|l| bounds(upper).map(move |u| (l, u)))
                {
                    // BTreeMap rejects this empty range; Snapshot never forms it.
                    if matches!(range, (Bound::Excluded(l), Bound::Excluded(u)) if l == u) {
                        continue;
                    }
                    let want: Vec<_> = expected.range(range).collect();
                    let forward: Vec<_> = live(&partition, range).collect();
                    assert_eq!(forward, want);
                    let mut backward: Vec<_> = live(&partition, range).rev().collect();
                    backward.reverse();
                    assert_eq!(backward, want);
                    // Alternate ends: front, back, front, ...
                    let mut it = live(&partition, range);
                    let (mut front, mut back) = (Vec::new(), Vec::new());
                    for i in 0.. {
                        let next = if i % 2 == 0 {
                            it.next()
                        } else {
                            it.next_back()
                        };
                        match next {
                            Some(item) if i % 2 == 0 => front.push(item),
                            Some(item) => back.push(item),
                            None => break,
                        }
                    }
                    front.extend(back.into_iter().rev());
                    assert_eq!(front, want);
                }
            }
        }
    }
}
