use crate::{Result, invalid};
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
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct GraphSnapshot {
    pub revision: String,
    /// Named selector text is retained even if it currently matches no streams.
    pub selectors: BTreeMap<String, String>,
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
    pub graph: GraphSnapshot,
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

type StreamPartition = Arc<BTreeMap<(i64, i64), Reading>>;

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub epoch: u64,
    pub applied: u64,
    pub plan: Option<Plan>,
    /// Copy-on-write per-stream partitions. Worker snapshots share unchanged data.
    pub(crate) streams: BTreeMap<String, StreamPartition>,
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
        let Some(rows) = self.streams.get(stream) else {
            return Ok(Vec::new());
        };
        let lower = start.map_or(Bound::Unbounded, |t| Bound::Included((t, i64::MIN)));
        let upper = end.map_or(Bound::Unbounded, |t| Bound::Excluded((t, i64::MIN)));
        let range = rows.range((lower, upper));
        Ok(if descending {
            range
                .rev()
                .take(limit)
                .map(|(_, row)| row.clone())
                .collect()
        } else {
            range.take(limit).map(|(_, row)| row.clone()).collect()
        })
    }

    pub fn readings(&self, stream: &str) -> Vec<Reading> {
        self.streams
            .get(stream)
            .map(|rows| rows.values().cloned().collect())
            .unwrap_or_default()
    }
    pub fn all_readings(&self) -> impl Iterator<Item = &Reading> {
        self.streams.values().flat_map(|rows| rows.values())
    }
    pub fn get(&self, key: &Key) -> Option<&Reading> {
        self.streams.get(&key.stream)?.get(&(key.time, key.sample))
    }
    pub(crate) fn put(&mut self, reading: Reading) {
        let rows = self.streams.entry(reading.key.stream.clone()).or_default();
        Arc::make_mut(rows).insert((reading.key.time, reading.key.sample), reading);
    }
    pub(crate) fn delete(&mut self, key: &Key) {
        if let Some(rows) = self.streams.get_mut(&key.stream) {
            Arc::make_mut(rows).remove(&(key.time, key.sample));
        }
    }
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
    pub graph_revision: String,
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

/// Stream-level summary of one operator execution. It is reported, not stored:
/// row-level inputs can be recomputed from the plan and the change feed.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Lineage {
    pub epoch: u64,
    pub plan_id: String,
    pub operator: String,
    pub version: String,
    pub input_epoch: u64,
    pub applied_through: u64,
    pub groups: usize,
    pub input_streams: Vec<String>,
    pub changed_rows: usize,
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
    pub graph_revision: String,
    pub operator: String,
    pub version: String,
    pub group: i64,
    pub rows: Vec<InputRow>,
    pub memberships: Vec<Membership>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EpochReport {
    pub epoch: u64,
    pub applied: u64,
    pub changes: usize,
    pub evaluated_groups: BTreeMap<String, usize>,
    pub peak_workers: usize,
    #[serde(default)]
    pub requests: usize,
    #[serde(default)]
    pub source_mutations: usize,
    #[serde(default)]
    pub timings: EpochTimings,
    /// Per-operator work, including input selection/diff; excludes dependency wait.
    #[serde(default)]
    pub operator_ms: BTreeMap<String, f64>,
    #[serde(default)]
    pub lineage: Vec<Lineage>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProvenanceRecord {
    pub id: u64,
    pub epoch: u64,
    pub triples: String,
}
