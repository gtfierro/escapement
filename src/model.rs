use crate::store::archive::{BlockRows, SealedBlock};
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached: Option<Cached>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cached {
    /// Minimum time between runs of this generation, in milliseconds.
    pub every_ms: u64,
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
    Mutations {
        mutations: Vec<Mutation>,
    },
    Activate {
        plan: Plan,
    },
    #[doc(hidden)]
    ApplyRefresh {
        id: String,
    },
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

    pub(crate) fn row_at(&self, epoch: u64) -> Option<&Row> {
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

    pub(crate) fn allocated_bytes(&self) -> usize {
        self.versions()
            .map(|(version, _)| {
                version
                    .row
                    .as_ref()
                    .and_then(|row| row.data.value.text())
                    .map_or(0, str::len)
            })
            .sum::<usize>()
            .saturating_add(self.earlier.as_ref().map_or(0, |earlier| {
                earlier
                    .len()
                    .saturating_mul(std::mem::size_of::<RowVersion>() * 2)
            }))
    }

    pub(crate) fn into_versions(self) -> impl Iterator<Item = (RowVersion, Option<u64>)> {
        let mut index = 0;
        std::iter::from_fn(move || {
            let earlier = self.earlier.as_deref();
            let prior = earlier.map_or(0, |earlier| earlier.len());
            let at = |index| {
                if index == prior {
                    Some(&self.latest)
                } else {
                    earlier?.get(index)
                }
            };
            let version = at(index)?.clone();
            index += 1;
            Some((version, at(index).map(|version| version.since)))
        })
    }

    pub(crate) fn versions(&self) -> impl Iterator<Item = (&RowVersion, Option<u64>)> {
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

/// A stream's UTC-day blocks. Sealed blocks keep a descriptor until read.
#[derive(Clone, Debug, Default)]
pub(crate) struct Partition {
    blocks: imbl::OrdMap<i64, Block>,
    len: usize,
}

#[derive(Clone, Debug)]
enum Block {
    Open(OpenBlock),
    Sealed(SealedDay),
}

#[derive(Clone, Debug)]
struct SealedDay {
    base: SealedBlock,
    // A changed key owns its complete history; its earlier versions share
    // storage with the decoded row where possible.
    overlay: imbl::OrdMap<Slot, RowHistory>,
    len: usize,
}

impl SealedDay {
    fn new(base: SealedBlock) -> Self {
        Self {
            len: base.len(),
            base,
            overlay: imbl::OrdMap::new(),
        }
    }

    fn base_history(&self, slot: Slot) -> Result<Option<RowHistory>> {
        let Some(group) = self.base.group_for(slot) else {
            return Ok(None);
        };
        let rows = self.base.load_group(group)?;
        Ok(rows
            .binary_search_by_key(&slot, |(key, _)| *key)
            .ok()
            .map(|index| rows[index].1.clone()))
    }

    fn write(&mut self, slot: Slot, epoch: u64, row: Option<Row>) -> Result<bool> {
        let present = row.is_some();
        let history = match self.overlay.get(&slot) {
            Some(history) => Some(history.clone()),
            None => self.base_history(slot)?,
        };
        let existed = history
            .as_ref()
            .is_some_and(|history| history.latest.row.is_some());
        if !present && !existed {
            return Ok(false);
        }
        self.overlay.insert(
            slot,
            match history {
                Some(mut history) => {
                    history.write(epoch, row);
                    history
                }
                None => RowHistory::new(epoch, row),
            },
        );
        self.len = self.len + usize::from(present) - usize::from(existed);
        Ok(present != existed)
    }
}

type HistoryItem = Result<(Slot, RowHistory)>;
type Histories<'a> = Box<dyn DoubleEndedIterator<Item = HistoryItem> + 'a>;
type BlockRead<'a> = Box<dyn DoubleEndedIterator<Item = Result<(Slot, Row)>> + 'a>;

impl Block {
    fn len(&self) -> usize {
        match self {
            Self::Open(block) => block.len(),
            Self::Sealed(block) => block.len,
        }
    }

    fn changed_history(&self, slot: &Slot) -> Option<&RowHistory> {
        match self {
            Self::Open(block) => block.history(slot),
            Self::Sealed(block) => block.overlay.get(slot),
        }
    }

    fn insert(&mut self, slot: Slot, epoch: u64, row: Row) -> Result<bool> {
        match self {
            Self::Open(block) => Ok(block.insert(slot, epoch, row)),
            Self::Sealed(block) => block.write(slot, epoch, Some(row)),
        }
    }

    fn remove(&mut self, slot: Slot, epoch: u64) -> Result<bool> {
        match self {
            Self::Open(block) => Ok(block.remove(&slot, epoch)),
            Self::Sealed(block) => block.write(slot, epoch, None),
        }
    }

    fn row_at(&self, slot: &Slot, epoch: u64) -> Result<Option<Row>> {
        match self {
            Self::Open(block) => Ok(block
                .history(slot)
                .and_then(|history| history.row_at(epoch))
                .cloned()),
            Self::Sealed(block) => {
                if let Some(history) = block.overlay.get(slot) {
                    return Ok(history.row_at(epoch).cloned());
                }
                if epoch < block.base.epochs().0 {
                    return Ok(None);
                }
                Ok(block
                    .base_history(*slot)?
                    .and_then(|history| history.row_at(epoch).cloned()))
            }
        }
    }

    fn histories(&self, bounds: (Bound<Slot>, Bound<Slot>)) -> Histories<'_> {
        match self {
            Self::Open(block) => Box::new(
                block
                    .histories(bounds)
                    .map(|(slot, row)| Ok((*slot, row.clone()))),
            ),
            Self::Sealed(block) => {
                let base = block
                    .base
                    .covering_groups(bounds)
                    .flat_map(move |group| SealedRange {
                        block: &block.base,
                        group,
                        bounds,
                        range: None,
                        exhausted: false,
                    });
                if block.overlay.is_empty() {
                    return Box::new(base);
                }
                let overlay = block
                    .overlay
                    .range(bounds)
                    .map(|(slot, row)| Ok((*slot, row.clone())));
                Box::new(OverlayMerge {
                    base: Ends::new(base),
                    overlay: Ends::new(overlay),
                    extent: block.base.extent(),
                })
            }
        }
    }

    fn rows(&self, bounds: (Bound<Slot>, Bound<Slot>), epoch: u64) -> BlockRead<'_> {
        match self {
            Self::Open(block) => {
                Box::new(block.histories(bounds).filter_map(move |(slot, history)| {
                    Some(Ok((*slot, history.row_at(epoch)?.clone())))
                }))
            }
            Self::Sealed(block) if block.overlay.is_empty() && epoch < block.base.epochs().0 => {
                Box::new(std::iter::empty())
            }
            Self::Sealed(_) => {
                Box::new(self.histories(bounds).filter_map(move |item| match item {
                    Ok((slot, history)) => Some(Ok((slot, history.row_at(epoch)?.clone()))),
                    Err(error) => Some(Err(error)),
                }))
            }
        }
    }

    fn slots(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
        epoch: u64,
    ) -> Box<dyn DoubleEndedIterator<Item = Result<Slot>> + '_> {
        match self {
            Self::Open(block) => Box::new(
                block
                    .histories(bounds)
                    .filter_map(move |(slot, history)| history.row_at(epoch).map(|_| Ok(*slot))),
            ),
            Self::Sealed(_) => Box::new(
                self.rows(bounds, epoch)
                    .map(|row| row.map(|(slot, _)| slot)),
            ),
        }
    }
}

/// Owns a decoded row group for as long as either end of the iterator is on it.
struct SealedRange<'a> {
    block: &'a SealedBlock,
    group: usize,
    bounds: (Bound<Slot>, Bound<Slot>),
    range: Option<(Arc<BlockRows>, std::ops::Range<usize>)>,
    exhausted: bool,
}

impl SealedRange<'_> {
    fn take(&mut self, descending: bool) -> Option<Result<(Slot, RowHistory)>> {
        if self.exhausted {
            return None;
        }
        if self.range.is_none() {
            let rows = match self.block.load_group(self.group) {
                Ok(rows) => rows,
                Err(error) => {
                    self.exhausted = true;
                    return Some(Err(error));
                }
            };
            let start = rows.partition_point(|(slot, _)| match self.bounds.0 {
                Bound::Included(from) => *slot < from,
                Bound::Excluded(from) => *slot <= from,
                Bound::Unbounded => false,
            });
            let end = rows.partition_point(|(slot, _)| match self.bounds.1 {
                Bound::Included(through) => *slot <= through,
                Bound::Excluded(through) => *slot < through,
                Bound::Unbounded => true,
            });
            self.range = Some((rows, start..end));
        }
        let (rows, indices) = self.range.as_mut().expect("loaded range");
        let index = if descending {
            indices.next_back()
        } else {
            indices.next()
        };
        index.map(|index| Ok(rows[index].clone()))
    }
}

impl Iterator for SealedRange<'_> {
    type Item = Result<(Slot, RowHistory)>;
    fn next(&mut self) -> Option<Self::Item> {
        self.take(false)
    }
}

impl DoubleEndedIterator for SealedRange<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.take(true)
    }
}

struct Ends<I> {
    source: I,
    pending: [Option<HistoryItem>; 2],
}

impl<I: DoubleEndedIterator<Item = HistoryItem>> Ends<I> {
    fn new(source: I) -> Self {
        Self {
            source,
            pending: [None, None],
        }
    }

    fn peek(&mut self, back: bool) -> Option<&HistoryItem> {
        let side = usize::from(back);
        if self.pending[side].is_none() {
            let next = if back {
                self.source.next_back()
            } else {
                self.source.next()
            };
            self.pending[side] = next.or_else(|| self.pending[1 - side].take());
        }
        self.pending[side].as_ref()
    }

    fn pop(&mut self, back: bool) -> Option<HistoryItem> {
        self.pending[usize::from(back)].take()
    }
}

/// Merge the disk histories and corrections in key order. An overlay entry
/// replaces the whole history at that key, including a deleted row.
struct OverlayMerge<B, O> {
    base: Ends<B>,
    overlay: Ends<O>,
    extent: (Slot, Slot),
}

impl<B, O> OverlayMerge<B, O>
where
    B: DoubleEndedIterator<Item = HistoryItem>,
    O: DoubleEndedIterator<Item = HistoryItem>,
{
    fn take(&mut self, back: bool) -> Option<HistoryItem> {
        use std::cmp::Ordering;
        if let Some(Ok((slot, _))) = self.overlay.peek(back)
            && ((!back && *slot < self.extent.0) || (back && *slot > self.extent.1))
        {
            return self.overlay.pop(back);
        }
        match (self.base.peek(back), self.overlay.peek(back)) {
            (Some(Err(_)), _) | (Some(Ok(_)), None) => self.base.pop(back),
            (None, _) | (_, Some(Err(_))) => self.overlay.pop(back),
            (Some(Ok((base, _))), Some(Ok((overlay, _)))) => {
                let order = if back {
                    overlay.cmp(base)
                } else {
                    base.cmp(overlay)
                };
                match order {
                    Ordering::Less => self.base.pop(back),
                    Ordering::Greater => self.overlay.pop(back),
                    Ordering::Equal => {
                        self.base.pop(back);
                        self.overlay.pop(back)
                    }
                }
            }
        }
    }
}

impl<B, O> Iterator for OverlayMerge<B, O>
where
    B: DoubleEndedIterator<Item = HistoryItem>,
    O: DoubleEndedIterator<Item = HistoryItem>,
{
    type Item = HistoryItem;
    fn next(&mut self) -> Option<Self::Item> {
        self.take(false)
    }
}

impl<B, O> DoubleEndedIterator for OverlayMerge<B, O>
where
    B: DoubleEndedIterator<Item = HistoryItem>,
    O: DoubleEndedIterator<Item = HistoryItem>,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        self.take(true)
    }
}

impl Partition {
    pub(crate) fn from_sorted(rows: impl IntoIterator<Item = (Slot, RowHistory)>) -> Self {
        let mut partition = Self::default();
        let mut block = Vec::new();
        let mut day = None;
        for (slot, row) in rows {
            let current = bucket(slot);
            if let Some(previous) = day
                && previous != current
            {
                partition.replace(
                    previous,
                    Block::Open(OpenBlock::from_sorted(std::mem::take(&mut block))),
                );
            }
            day = Some(current);
            block.push((slot, row));
        }
        if let Some(day) = day {
            partition.replace(day, Block::Open(OpenBlock::from_sorted(block)));
        }
        partition
    }

    fn replace(&mut self, day: i64, block: Block) {
        self.len += block.len();
        if let Some(previous) = self.blocks.insert(day, block) {
            self.len -= previous.len();
        }
    }

    pub(crate) fn add_sealed(&mut self, day: i64, block: SealedBlock) {
        self.replace(day, Block::Sealed(SealedDay::new(block)));
    }

    /// Install a sealed cut and retain only keys changed after that cut.
    pub(crate) fn rebase_sealed(&mut self, day: i64, base: SealedBlock, newer: &BTreeSet<Slot>) {
        let previous = self.blocks.get(&day).expect("sealed day still exists");
        let overlay = newer
            .iter()
            .map(|slot| {
                let history = previous
                    .changed_history(slot)
                    .expect("newer key has a material history");
                (*slot, history.clone())
            })
            .collect();
        self.replace(
            day,
            Block::Sealed(SealedDay {
                base,
                overlay,
                len: previous.len(),
            }),
        );
    }

    pub(crate) fn get(&self, slot: &Slot, epoch: u64) -> Result<Option<Row>> {
        self.blocks
            .get(&bucket(*slot))
            .map_or(Ok(None), |block| block.row_at(slot, epoch))
    }

    pub(crate) fn insert(&mut self, slot: Slot, epoch: u64, row: Row) -> Result<()> {
        let block = self
            .blocks
            .entry(bucket(slot))
            .or_insert_with(|| Block::Open(OpenBlock::default()));
        self.len += usize::from(block.insert(slot, epoch, row)?);
        Ok(())
    }

    pub(crate) fn remove(&mut self, slot: &Slot, epoch: u64) -> Result<bool> {
        let Some(block) = self.blocks.get_mut(&bucket(*slot)) else {
            return Ok(false);
        };
        let removed = block.remove(*slot, epoch)?;
        self.len -= usize::from(removed);
        Ok(removed)
    }

    fn covering_blocks(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
    ) -> impl DoubleEndedIterator<Item = &Block> {
        let covering_day = |bound| match bound {
            Bound::Included(slot) | Bound::Excluded(slot) => Bound::Included(bucket(slot)),
            Bound::Unbounded => Bound::Unbounded,
        };
        self.blocks
            .range((covering_day(bounds.0), covering_day(bounds.1)))
            .map(|(_, block)| block)
            .filter(move |_| !matches!(bounds, (Bound::Included(from), Bound::Excluded(to)) if from >= to))
    }

    pub(crate) fn histories(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
    ) -> impl DoubleEndedIterator<Item = Result<(Slot, RowHistory)>> {
        self.covering_blocks(bounds)
            .flat_map(move |block| block.histories(bounds))
    }

    fn range(
        &self,
        bounds: (Bound<Slot>, Bound<Slot>),
        epoch: u64,
    ) -> impl DoubleEndedIterator<Item = Result<(Slot, Row)>> {
        self.covering_blocks(bounds)
            .flat_map(move |block| block.rows(bounds, epoch))
    }

    fn iter(&self, epoch: u64) -> impl DoubleEndedIterator<Item = Result<(Slot, Row)>> {
        self.range((Bound::Unbounded, Bound::Unbounded), epoch)
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = Result<Slot>> {
        self.iter(u64::MAX).map(|row| row.map(|(slot, _)| slot))
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn block_versions(
        &self,
        day: i64,
    ) -> impl Iterator<Item = Result<crate::chunk::Version>> {
        self.blocks
            .get(&day)
            .into_iter()
            .flat_map(|block| block.histories((Bound::Unbounded, Bound::Unbounded)))
            .flat_map(|item| {
                let (history, error) = match item {
                    Ok(item) => (Some(item), None),
                    Err(error) => (None, Some(Err(error))),
                };
                error
                    .into_iter()
                    .chain(history.into_iter().flat_map(|(slot, history)| {
                        history.into_versions().map(move |(version, _)| {
                            Ok(crate::chunk::Version {
                                slot,
                                since: version.since,
                                row: version.row,
                            })
                        })
                    }))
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
        let len = base
            .iter()
            .filter(|(_, history)| history.latest.row.is_some())
            .count();
        Self::from_shared(Arc::new(base), len)
    }

    fn from_shared(base: Arc<BlockRows>, len: usize) -> Self {
        Self {
            len,
            base_len: base.len(),
            runs: Arc::new(if base.is_empty() {
                Vec::new()
            } else {
                vec![base]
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
    pub(crate) sealed_through: u64,
    /// Failed operators and consumers retaining their last successful outputs.
    pub failures: BTreeMap<String, OperatorFailure>,
    pub cached: BTreeMap<String, CachedState>,
    /// Shared: snapshots are cloned per task and per read.
    pub plan: Option<Arc<Plan>>,
    /// Scheduling structures derived once from `plan` when it is activated.
    pub(crate) compiled: Option<Arc<CompiledPlan>>,
    pub(crate) streams: Streams,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedState {
    /// Epoch in which the effective operator definition and bindings activated.
    pub generation: u64,
    pub published: Option<CachedPublication>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedPublication {
    pub generation: u64,
    pub input_epoch: u64,
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedRun {
    pub operator: String,
    pub generation: u64,
    pub input_epoch: u64,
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
    }
    /// Like `rows`, with only each row's slot.
    pub(crate) fn slots(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = Result<Slot>> {
        let bounds = slot_bounds(start, end);
        self.streams
            .get(stream)
            .into_iter()
            .flat_map(move |rows| rows.covering_blocks(bounds))
            .flat_map(move |block| block.slots(bounds, self.epoch))
    }
    fn partition_range(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = Result<(Slot, Row)>> {
        let bounds = slot_bounds(start, end);
        self.streams
            .get(stream)
            .into_iter()
            .flat_map(move |rows| rows.range(bounds, self.epoch))
    }
    /// A stream's reading count and earliest and latest event times.
    pub fn stats(&self, stream: &str) -> Result<Option<StreamStats>> {
        let Some(rows) = self.streams.get(stream).filter(|rows| rows.len() != 0) else {
            return Ok(None);
        };
        let mut iter = rows.iter(self.epoch);
        let Some(((first, _), _)) = iter.next().transpose()? else {
            return Ok(None);
        };
        let last = iter
            .next_back()
            .transpose()?
            .map_or(first, |(slot, _)| slot.0);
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
        self.streams
            .get(stream)
            .map_or(Ok(None), |rows| rows.get(&slot, epoch))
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
    }
    /// Whether `key` had a reading to delete.
    pub(crate) fn delete(&mut self, key: &Key) -> Result<bool> {
        self.streams.get_mut(&key.stream).map_or(Ok(false), |rows| {
            rows.remove(&(key.time, key.sample), self.epoch)
        })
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
                rows.remove(slot, self.epoch)?;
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
        self.sealed_through = old.sealed_through;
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

    pub(crate) fn versions(
        &self,
        stream: &str,
        range: Range,
    ) -> impl Iterator<Item = Result<Version>> {
        let bounds = slot_bounds(range.start, range.end);
        let histories = || {
            self.streams
                .get(stream)
                .into_iter()
                .flat_map(move |partition| partition.histories(bounds))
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
            .flat_map(move |item| {
                let (history, error) = match item {
                    Ok(item) => (Some(item), None),
                    Err(error) => (None, Some(Err(error))),
                };
                error
                    .into_iter()
                    .chain(history.into_iter().flat_map(move |(slot, history)| {
                        history
                            .into_versions()
                            .filter_map(move |(version, until_epoch)| {
                                let row = version.row?;
                                Some(Ok(Version {
                                    reading: row.into_reading(stream, slot),
                                    since_epoch: version.since,
                                    until_epoch,
                                }))
                            })
                    }))
            })
            .take(range.limit)
    }
}

fn slot_bounds(start: Option<i64>, end: Option<i64>) -> (Bound<Slot>, Bound<Slot>) {
    (
        start.map_or(Bound::Unbounded, |time| Bound::Included((time, i64::MIN))),
        end.map_or(Bound::Unbounded, |time| Bound::Excluded((time, i64::MIN))),
    )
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
    /// Parquet blocks committed by staged operators in this epoch.
    pub staged_blocks: usize,
    pub peak_workers: usize,
    pub requests: usize,
    pub source_mutations: usize,
    pub timings: EpochTimings,
    /// Per-operator work, including input selection/diff; excludes dependency wait.
    pub operator_ms: BTreeMap<String, f64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub operator_timings: BTreeMap<String, OperatorTimings>,
    /// Input rows each operator handed its function, summed over its groups.
    pub operator_input_rows: BTreeMap<String, usize>,
    /// Every operator of the active plan, including those with nothing to do.
    pub executions: Vec<Execution>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct OperatorTimings {
    pub window_discovery_ms: f64,
    pub input_preparation_ms: f64,
    pub executor_ms: f64,
    pub output_application_ms: f64,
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
    /// Whether the estimated direct work fits the group and input-row limits
    /// for its evaluation path. Downstream work may still exceed them.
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
    #[serde(default)]
    pub cached: BTreeMap<String, CachedState>,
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
    fn sealed_overlay_merge_can_resume_from_either_end() {
        let histories = |times: &[i64], version| {
            times
                .iter()
                .map(|&time| Ok(((time, 0), RowHistory::new(version, Some(row(version))))))
                .collect::<Vec<HistoryItem>>()
                .into_iter()
        };
        let mut merged = OverlayMerge {
            base: Ends::new(histories(&[1, 3, 4, 6], 1)),
            overlay: Ends::new(histories(&[0, 1, 2, 4, 5, 7], 2)),
            extent: ((1, 0), (6, 0)),
        };
        let reading = |item: Option<HistoryItem>| {
            let ((time, _), history) = item.unwrap().unwrap();
            (time, history.latest.since)
        };
        assert_eq!(reading(merged.next()), (0, 2));
        assert_eq!(reading(merged.next_back()), (7, 2));
        assert_eq!(reading(merged.next()), (1, 2));
        assert_eq!(reading(merged.next_back()), (6, 1));
        assert_eq!(reading(merged.next_back()), (5, 2));
        assert_eq!(reading(merged.next()), (2, 2));
        assert_eq!(reading(merged.next_back()), (4, 2));
        assert_eq!(reading(merged.next()), (3, 1));
        assert!(merged.next_back().is_none());
    }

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
        partition.remove(&(0, 0), 2).unwrap();
        partition.insert((-1, 0), 2, row(10)).unwrap();
        partition.insert((DAY_NS, 1), 2, row(11)).unwrap();
        assert_eq!(partition.len(), slots.len());
        assert_eq!(pinned.get(&(-1, 0), 1).unwrap(), Some(row(2)));
        assert_eq!(partition.get(&(-1, 0), 2).unwrap(), Some(row(10)));
        assert!(pinned.keys().map(Result::unwrap).eq(slots));
        let mut range = partition.range(
            (Bound::Included((-DAY_NS, 0)), Bound::Excluded((DAY_NS, 1))),
            2,
        );
        let slot = |row: Result<(Slot, Row)>| row.unwrap().0;
        assert_eq!(range.next().map(slot), Some((-DAY_NS, 0)));
        assert_eq!(range.next_back().map(slot), Some((DAY_NS, 0)));
        assert_eq!(range.next().map(slot), Some((-1, 0)));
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
