use crate::{
    Result, invalid,
    plan::{CompiledPlan, compile},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, ops::Bound, sync::Arc};

/// Signed UTC nanoseconds, with deterministic sample identity within a timestamp.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Key {
    pub stream: String,
    pub time: i64,
    #[serde(default)]
    pub sample: i64,
}

impl Key {
    pub fn new(stream: impl Into<String>, time: i64) -> Self {
        Self {
            stream: stream.into(),
            time,
            sample: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Value {
    pub value: f64,
    #[serde(default)]
    pub quality: u32,
}

impl Value {
    pub fn new(value: f64) -> Self {
        Self { value, quality: 0 }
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
    Put { key: Key, data: Value },
    Delete { key: Key },
}

impl Mutation {
    pub fn key(&self) -> &Key {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Membership {
    pub selection: String,
    pub stream: String,
    pub group: String,
    pub role: String,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
    #[serde(default)]
    pub context: BTreeMap<String, String>,
}

impl Membership {
    pub fn contains(&self, t: i64) -> bool {
        t >= self.valid_from && self.valid_to.is_none_or(|end| t < end)
    }
    /// Whether the half-open validity overlaps the inclusive range [start, end].
    pub fn overlaps(&self, start: i64, end: i64) -> bool {
        self.valid_from <= end && self.valid_to.is_none_or(|to| start < to)
    }
}

/// Stream sets resolved outside the core, by selection handle. The core never
/// evaluates the declarative query behind a selection: the integrator resolves
/// it into memberships and activates a plan with new ones when it changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Bindings {
    /// Selection handle -> integrator revision of its current resolution. A
    /// handle is declared even while it currently matches no streams.
    pub selections: BTreeMap<String, String>,
    pub memberships: Vec<Membership>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Input {
    Streams {
        role: String,
        streams: Vec<String>,
    },
    Selection {
        selection: String,
        group: String,
        role: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Window {
    Pointwise,
    Fixed { width_ns: i64, origin_ns: i64 },
}

impl Window {
    pub fn group(&self, t: i64) -> Result<i64> {
        match *self {
            Self::Pointwise => Ok(t),
            Self::Fixed {
                width_ns,
                origin_ns,
            } => {
                if width_ns <= 0 {
                    return Err(invalid("bucket width must be positive"));
                }
                let bucket = i128::from(origin_ns)
                    + (i128::from(t) - i128::from(origin_ns)).div_euclid(i128::from(width_ns))
                        * i128::from(width_ns);
                let start = i64::try_from(bucket).map_err(|_| invalid("bucket start overflow"))?;
                start
                    .checked_add(width_ns)
                    .ok_or_else(|| invalid("bucket end overflow"))?;
                Ok(start)
            }
        }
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
    Threshold {
        port: String,
        above: f64,
    },
    /// Content digest covers the exact module bytes; no implicit live code reload.
    Python {
        path: String,
        sha256: String,
        entrypoint: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Operator {
    pub id: String,
    pub version: String,
    pub inputs: Vec<Input>,
    /// Port name -> uniquely owned, stable stream ID.
    pub outputs: BTreeMap<String, String>,
    pub window: Window,
    pub function: Function,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub id: String,
    pub bindings: Bindings,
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

/// One stream's rows by (time, sample). A persistent map: clones are O(1) and
/// writes copy only the path to the changed key, so snapshots share history.
type Partition = imbl::OrdMap<(i64, i64), Reading>;

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub epoch: u64,
    pub applied: u64,
    /// Shared: snapshots are cloned per task and per read.
    pub plan: Option<Arc<Plan>>,
    /// Scheduling structures derived once from `plan` when it is activated.
    pub(crate) compiled: Option<Arc<CompiledPlan>>,
    pub(crate) streams: BTreeMap<String, Partition>,
}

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
        if start.zip(end).is_some_and(|(start, end)| start > end) {
            return Err(invalid("query start must not exceed end"));
        }
        let range = self.range(stream, start, end);
        Ok(if descending {
            range.rev().take(limit).cloned().collect()
        } else {
            range.take(limit).cloned().collect()
        })
    }

    /// Readings of one stream with event time in [start, end), in key order.
    pub fn range(
        &self,
        stream: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> impl DoubleEndedIterator<Item = &Reading> {
        let lower = start.map_or(Bound::Unbounded, |t| Bound::Included((t, i64::MIN)));
        let upper = end.map_or(Bound::Unbounded, |t| Bound::Excluded((t, i64::MIN)));
        self.streams
            .get(stream)
            .into_iter()
            .flat_map(move |rows| rows.range((lower, upper)).map(|(_, row)| row))
    }
    pub fn readings(&self, stream: &str) -> Vec<Reading> {
        self.range(stream, None, None).cloned().collect()
    }
    pub fn all_readings(&self) -> impl Iterator<Item = &Reading> {
        self.streams.values().flat_map(|rows| rows.values())
    }
    pub fn get(&self, key: &Key) -> Option<&Reading> {
        self.streams.get(&key.stream)?.get(&(key.time, key.sample))
    }
    pub(crate) fn put(&mut self, reading: Reading) {
        let slot = (reading.key.time, reading.key.sample);
        match self.streams.get_mut(&reading.key.stream) {
            Some(rows) => rows.insert(slot, reading),
            None => self
                .streams
                .entry(reading.key.stream.clone())
                .or_default()
                .insert(slot, reading),
        };
    }
    pub(crate) fn delete(&mut self, key: &Key) -> bool {
        self.streams
            .get_mut(&key.stream)
            .and_then(|rows| rows.remove(&(key.time, key.sample)))
            .is_some()
    }
    /// Activates `plan`, compiling its scheduling structures once.
    pub(crate) fn set_plan(&mut self, plan: Arc<Plan>) -> Result<()> {
        self.compiled = Some(Arc::new(compile(&plan)?));
        self.plan = Some(plan);
        Ok(())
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
    /// Includes selected streams with no readings in this group.
    pub memberships: Vec<Membership>,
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
    pub reading: Reading,
    /// None for source readings, which a request wrote directly.
    pub derivation: Option<Derivation>,
}

/// The operator group evaluation that produces a derived reading. `rows` and
/// `memberships` equal the GroupInput its function last received.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Derivation {
    pub plan_id: String,
    pub operator: String,
    pub version: String,
    pub group: i64,
    pub rows: Vec<InputRow>,
    pub memberships: Vec<Membership>,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EngineStatus {
    pub epoch: u64,
    pub accepted: u64,
    pub applied: u64,
    pub pending_requests: u64,
}
