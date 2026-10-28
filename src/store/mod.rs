use crate::{
    model::{self, Partition},
    plan::{CompiledPlan, compile, digest},
    *,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::Arc,
};

mod duckdb;
#[cfg(feature = "postgres")]
mod postgres;

// Current readings are not stored separately: the `versions` and `readings`
// views derive every version, and the current one, from the append-only
// `changes` feed. Open replays `changes`; historical reads query `versions`.
// Retry identities are bounded by rotating between two tables and emptying
// the older one. The SQL lives in a backend: DuckDB, or PostgreSQL with the
// `postgres` feature. Both hold the same tables and views.
// 7: plans carry per-operator inputs instead of shared bindings.
// 8: readings are numbers or text, in the value and text columns.
const SCHEMA_VERSION: u32 = 8;

/// A stored reading from its value and text columns, exactly one of them set.
fn scalar(value: Option<f64>, text: Option<String>) -> Result<Scalar> {
    match (value, text) {
        (Some(value), None) => Ok(Scalar::Number(value)),
        (None, Some(text)) => Ok(Scalar::Text(text)),
        _ => Err(invalid(
            "a stored reading needs exactly one of value and text",
        )),
    }
}

/// 128 bits of SHA-256: ample to tell a genuine retry from a reused ID.
pub(crate) fn request_digest(payload: &[u8]) -> [u8; 16] {
    Sha256::digest(payload)[..16]
        .try_into()
        .expect("SHA-256 has 32 bytes")
}

/// One retry generation in memory: source -> request ID -> (sequence, digest).
/// Lookups never touch the database; the tables only make it durable.
type RetryIndex = HashMap<String, HashMap<String, (u64, [u8; 16])>>;

/// A `retries_*` row: source, request ID, sequence, digest.
type RetryRow = (String, String, u64, Vec<u8>);

/// The `state` row.
struct State {
    schema_version: u32,
    epoch: u64,
    applied: u64,
    next_seq: u64,
    retry_generation: u64,
}

/// A digest recorded under `key` in `table` and then immutable: a different
/// later one is rejected with `message`.
struct Immutable {
    table: &'static str,
    key: Vec<String>,
    digest: String,
    message: &'static str,
}

/// Plan IDs and operator definitions are immutable.
fn immutables(plan: &Plan) -> Result<Vec<Immutable>> {
    let mut result = vec![Immutable {
        table: "plans",
        key: vec![plan.id.clone()],
        digest: digest(&serde_json::to_vec(plan)?),
        message: "plan ID is immutable; use a new ID",
    }];
    for operator in &plan.operators {
        result.push(Immutable {
            table: "definitions",
            key: vec![operator.id.clone(), operator.version.clone()],
            // Inputs may change under one version; see plan::definition.
            digest: digest(&serde_json::to_vec(&crate::plan::definition(operator))?),
            message: "operator version is immutable; use a new version",
        });
    }
    Ok(result)
}

/// One accepted request, written in one transaction.
struct Admission<'a> {
    immutables: &'a [Immutable],
    /// Streams first seen in this request.
    kinds: &'a HashMap<String, &'static str>,
    /// The retry generation written to. When `rotated`, it is a new
    /// generation and its table is emptied first.
    generation: u64,
    rotated: bool,
    sequence: u64,
    source: &'a str,
    request_id: &'a str,
    hash: [u8; 16],
    payload: &'a str,
}

/// One epoch's writes, committed in one transaction.
struct Publication<'a> {
    epoch: u64,
    applied: u64,
    changes: &'a [Change],
    /// Operators that evaluated at least one group.
    executions: Vec<&'a Execution>,
    /// The activated plan's JSON.
    activated: Option<String>,
}

/// The SQL behind a Store. Readers take `&self`; the Store is the single
/// writer, so writes take `&mut self`.
trait Backend: Send {
    /// Creates missing tables and views and reads the state row.
    fn state(&mut self) -> Result<State>;
    fn retries(&self, table: u64) -> Result<Vec<RetryRow>>;
    fn kinds(&self) -> Result<Vec<(String, String)>>;
    /// JSON of the plan active after `epoch` was published.
    fn plan(&self, epoch: u64) -> Result<Option<String>>;
    /// Current rows, from the change feed.
    fn replay(&self) -> Result<BTreeMap<String, Partition>>;
    /// Checks `immutables` against the recorded digests, then rolls back.
    fn check(&mut self, immutables: &[Immutable]) -> Result<()>;
    /// Records `immutables`, new stream kinds, the retry identity and the
    /// pending payload, and advances `next_seq`.
    fn admit(&mut self, admission: &Admission<'_>) -> Result<()>;
    /// Pending payloads after sequence `after`, in order.
    fn pending(&self, after: u64, limit: usize) -> Result<Vec<(u64, String)>>;
    /// Appends the changes and provenance, deletes applied payloads and
    /// advances the state row; calls `before_commit` last.
    fn publish(
        &mut self,
        publication: &Publication<'_>,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()>;
    fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>>;
    /// `epochs` rows after `after`: epoch and applied frontier.
    fn epochs(&self, after: u64, limit: usize) -> Result<Vec<(u64, u64)>>;
    /// The first published epoch whose applied frontier reaches `sequence`.
    fn epoch_of(&self, sequence: u64) -> Result<Option<u64>>;
    fn activations(&self, first: u64, last: u64) -> Result<Vec<(u64, String)>>;
    /// By epoch, then operator.
    fn executions(&self, first: u64, last: u64) -> Result<Vec<(u64, Execution)>>;
    /// See `Store::versions`; `streams` is nonempty.
    fn versions(&self, streams: &[&str], range: Range, at: Option<u64>) -> Result<Vec<Version>>;
}

type Feed = Vec<((i64, i64), Option<model::Row>)>;

/// Each stream's change feed rows, collected in feed order by a backend's replay.
#[derive(Default)]
struct Replay {
    // None deletes. Sized up front so that history is not held at up to
    // twice its size while it grows.
    streams: HashMap<String, Feed>,
    last: Option<(u64, u64)>,
}

impl Replay {
    fn reserve(&mut self, stream: String, rows: usize) {
        self.streams.insert(stream, Vec::with_capacity(rows));
    }

    /// Whether (epoch, ordinal) follows the previous row's position.
    fn advance(&mut self, epoch: u64, ordinal: u64) -> bool {
        if self.last.is_some_and(|last| last >= (epoch, ordinal)) {
            return false;
        }
        self.last = Some((epoch, ordinal));
        true
    }

    fn rows(&mut self, stream: &str) -> Result<&mut Feed> {
        self.streams
            .get_mut(stream)
            .ok_or_else(|| invalid("change feed changed while opening"))
    }

    fn finish(self) -> BTreeMap<String, Partition> {
        let mut partitions = BTreeMap::new();
        for (stream, mut feed) in self.streams {
            // Stable, so each slot's rows stay in feed order and the last is current.
            feed.sort_by_key(|(slot, _)| *slot);
            let mut base = Vec::with_capacity(feed.len());
            let mut feed = feed.into_iter().peekable();
            while let Some((slot, row)) = feed.next() {
                if feed.peek().is_some_and(|(next, _)| *next == slot) {
                    continue;
                }
                if let Some(row) = row {
                    base.push((slot, row));
                }
            }
            // Streams whose every reading was deleted have no partition in memory.
            if !base.is_empty() {
                base.shrink_to_fit();
                partitions.insert(stream, Partition::from_sorted(base));
            }
        }
        partitions
    }
}

/// A `postgres://` or `postgresql://` URL names a PostgreSQL database.
fn postgres_url(path: &Path) -> Option<&str> {
    path.to_str()
        .filter(|url| url.starts_with("postgres://") || url.starts_with("postgresql://"))
}

pub(crate) struct Store {
    backend: Box<dyn Backend>,
    pub snapshot: Snapshot,
    // Committed stream_kinds rows. Admission checks ownership here instead of
    // issuing a lookup per mutation; only this Store writes the table.
    kinds: HashMap<String, &'static str>,
    /// The next request sequence; requests through `next_seq - 1` are accepted.
    pub next_seq: u64,
    retry_generation: u64,
    /// Generation `g` is `retries[g % 2]`, mirroring table `retries_{g % 2}`.
    retries: [RetryIndex; 2],
    retry_count: usize,
}

impl Store {
    /// Opens a DuckDB file, `:memory:`, or a PostgreSQL URL.
    pub fn open(path: &Path) -> Result<Self> {
        let mut backend: Box<dyn Backend> = match postgres_url(path) {
            #[cfg(feature = "postgres")]
            Some(url) => Box::new(postgres::Postgres::open(url)?),
            #[cfg(not(feature = "postgres"))]
            Some(_) => {
                return Err(invalid(
                    "this build has no PostgreSQL support; enable the postgres feature",
                ));
            }
            None => Box::new(duckdb::DuckDb::open(path)?),
        };
        let state = backend.state()?;
        if state.schema_version != SCHEMA_VERSION {
            return Err(invalid("unsupported database schema"));
        }
        let mut retries = [RetryIndex::new(), RetryIndex::new()];
        let mut retry_count = 0;
        for (table, index) in retries.iter_mut().enumerate() {
            for (source, request_id, seq, digest) in backend.retries(table as u64)? {
                let digest = digest
                    .try_into()
                    .map_err(|_| invalid("retry digest must be 16 bytes"))?;
                index
                    .entry(source)
                    .or_default()
                    .insert(request_id, (seq, digest));
                if table as u64 == state.retry_generation % 2 {
                    retry_count += 1;
                }
            }
        }
        let mut snapshot = Snapshot {
            epoch: state.epoch,
            applied: state.applied,
            ..Snapshot::default()
        };
        if let Some(plan) = backend.plan(state.epoch)? {
            snapshot.set_plan(Arc::new(serde_json::from_str(&plan)?))?;
        }
        snapshot.streams = backend.replay()?;
        let mut kinds = HashMap::new();
        for (stream, kind) in backend.kinds()? {
            let kind = match kind.as_str() {
                "source" => "source",
                "derived" => "derived",
                other => return Err(invalid(format!("unknown stream kind {other}"))),
            };
            kinds.insert(stream, kind);
        }
        Ok(Self {
            backend,
            snapshot,
            kinds,
            next_seq: state.next_seq,
            retry_generation: state.retry_generation,
            retries,
            retry_count,
        })
    }

    /// The checks `submit` makes before accepting `plan`, rolled back.
    pub fn check_activation(&mut self, plan: &Plan) -> Result<()> {
        let immutables = immutables(plan)?;
        reserve_outputs(&self.kinds, &mut HashMap::new(), plan)?;
        self.backend.check(&immutables)
    }

    /// `payload` is the request's JSON and `hash` its `request_digest`, both
    /// computed by the caller outside the store lock.
    pub fn submit(
        &mut self,
        source: &str,
        request_id: &str,
        request: &Request,
        payload: &str,
        hash: [u8; 16],
        limits: &Limits,
    ) -> Result<Receipt> {
        let previous = self
            .retries
            .iter()
            .find_map(|index| index.get(source)?.get(request_id).copied());
        if let Some((sequence, previous)) = previous {
            return if previous == hash {
                Ok(Receipt { sequence })
            } else {
                Err(Error::RetryConflict)
            };
        }
        if payload.len() > limits.max_request_bytes {
            return Err(invalid("request is larger than max_request_bytes"));
        }
        let sequence = self.next_seq;
        if sequence - self.snapshot.applied > limits.max_pending_requests as u64 {
            return Err(Error::Capacity("pending requests".into()));
        }
        let next = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("inbox sequence overflow"))?;
        // Streams first seen in this request; cached only after commit.
        let mut reserved = HashMap::new();
        let immutables = match request {
            Request::Mutations { mutations } => {
                for mutation in mutations {
                    reserve(&self.kinds, &mut reserved, &mutation.key().stream, "source")?;
                }
                Vec::new()
            }
            Request::Activate { plan } => {
                reserve_outputs(&self.kinds, &mut reserved, plan)?;
                immutables(plan)?
            }
        };
        let (mut generation, mut count) = (self.retry_generation, self.retry_count);
        let rotated = count >= limits.retry_window;
        if rotated {
            generation += 1;
            count = 0;
        }
        self.backend.admit(&Admission {
            immutables: &immutables,
            kinds: &reserved,
            generation,
            rotated,
            sequence,
            source,
            request_id,
            hash,
            payload,
        })?;
        self.kinds.extend(reserved);
        self.next_seq = next;
        let index = &mut self.retries[(generation % 2) as usize];
        if rotated {
            index.clear();
        }
        index
            .entry(source.to_owned())
            .or_default()
            .insert(request_id.to_owned(), (sequence, hash));
        (self.retry_generation, self.retry_count) = (generation, count + 1);
        Ok(Receipt { sequence })
    }

    pub fn prefix(&self, limit: usize) -> Result<Vec<(u64, Request)>> {
        self.backend
            .pending(self.snapshot.applied, limit)?
            .into_iter()
            .map(|(seq, payload)| Ok((seq, serde_json::from_str(&payload)?)))
            .collect()
    }

    pub fn publish(
        &mut self,
        snapshot: Snapshot,
        changes: &[Change],
        executions: &[Execution],
        activated: bool,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let activated = match &snapshot.plan {
            Some(plan) if activated => Some(serde_json::to_string(plan)?),
            _ => None,
        };
        let publication = Publication {
            epoch: snapshot.epoch,
            applied: snapshot.applied,
            changes,
            // Operators with nothing to evaluate add no history.
            executions: executions.iter().filter(|e| e.groups > 0).collect(),
            activated,
        };
        // Used by recovery tests at the actual transaction boundary, after writes.
        let mut before_commit = Some(before_commit);
        self.backend.publish(&publication, &mut || {
            before_commit.take().map_or(Ok(()), |hook| hook())
        })?;
        self.snapshot = snapshot;
        Ok(())
    }

    pub fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>> {
        self.backend.changes(epoch, ordinal, limit)
    }

    /// The epoch that published each request sequence; None until one has.
    pub fn epochs_of(&self, sequences: &[u64]) -> Result<Vec<Option<u64>>> {
        sequences
            .iter()
            .map(|&sequence| match sequence {
                0 => Ok(Some(0)),
                _ if sequence > self.snapshot.applied => Ok(None),
                _ => self.backend.epoch_of(sequence),
            })
            .collect()
    }

    pub fn epochs(&self, after: u64, limit: usize) -> Result<Vec<EpochRecord>> {
        let mut records: Vec<_> = self
            .backend
            .epochs(after, limit)?
            .into_iter()
            .map(|(epoch, applied_through)| EpochRecord {
                epoch,
                applied_through,
                activated: None,
                executions: Vec::new(),
            })
            .collect();
        let Some(last) = records.last().map(|record| record.epoch) else {
            return Ok(records);
        };
        // Epochs are contiguous from 1, so a record's index follows from its epoch.
        let first = records[0].epoch;
        let index = |epoch: u64| (epoch - first) as usize;
        for (epoch, plan) in self.backend.activations(first, last)? {
            records[index(epoch)].activated = Some(Activation {
                digest: digest(plan.as_bytes()),
                plan: serde_json::from_str(&plan)?,
            });
        }
        for (epoch, execution) in self.backend.executions(first, last)? {
            records[index(epoch)].executions.push(execution);
        }
        Ok(records)
    }

    /// The plan active after `epoch` was published, with its compiled form.
    pub fn plan_at(&self, epoch: u64) -> Result<Option<(Arc<Plan>, Arc<CompiledPlan>)>> {
        if epoch == self.snapshot.epoch {
            return Ok(self
                .snapshot
                .plan
                .clone()
                .zip(self.snapshot.compiled.clone()));
        }
        let Some(plan) = self.backend.plan(epoch)? else {
            return Ok(None);
        };
        let plan: Plan = serde_json::from_str(&plan)?;
        let compiled = compile(&plan)?;
        Ok(Some((Arc::new(plan), Arc::new(compiled))))
    }

    /// Versions of `streams` with event time in [start, end), by key then
    /// age. With `at`, only each key's version current after that epoch.
    pub fn versions(
        &self,
        streams: &[&str],
        range: Range,
        at: Option<u64>,
    ) -> Result<Vec<Version>> {
        if streams.is_empty() {
            return Ok(Vec::new());
        }
        self.backend.versions(streams, range, at)
    }

    /// Readings including those of `streams` with event time in [start, end]
    /// as published by `epoch`. The latest epoch is in memory.
    pub fn readings_as_of(
        &self,
        streams: &[&str],
        start: i64,
        end: i64,
        epoch: u64,
    ) -> Result<Snapshot> {
        if epoch == self.snapshot.epoch {
            return Ok(self.snapshot.clone());
        }
        let range = Range {
            start: Some(start),
            end: end.checked_add(1),
            ..Range::default()
        };
        let mut snapshot = Snapshot::default();
        for version in self.versions(streams, range, Some(epoch))? {
            snapshot.put(version.reading);
        }
        Ok(snapshot)
    }
}

/// Records `stream` in `reserved` as `kind` unless `kinds` already holds it,
/// rejecting a stream owned the other way.
fn reserve(
    kinds: &HashMap<String, &'static str>,
    reserved: &mut HashMap<String, &'static str>,
    stream: &str,
    kind: &'static str,
) -> Result<()> {
    match reserved.get(stream).or_else(|| kinds.get(stream)) {
        Some(previous) if *previous != kind => Err(invalid(format!(
            "stream {stream} has conflicting source/derived ownership"
        ))),
        Some(_) => Ok(()),
        None => {
            reserved.insert(stream.to_owned(), kind);
            Ok(())
        }
    }
}

/// Plan outputs are derived streams; they must not be source streams.
fn reserve_outputs(
    kinds: &HashMap<String, &'static str>,
    reserved: &mut HashMap<String, &'static str>,
    plan: &Plan,
) -> Result<()> {
    for operator in &plan.operators {
        for stream in operator.outputs.values() {
            reserve(kinds, reserved, stream, "derived")?;
        }
    }
    Ok(())
}
