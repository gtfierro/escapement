use crate::{
    model::{self, Partition, RowHistory, Slot, Streams},
    plan::{CompiledPlan, compile, digest},
    *,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    path::Path,
    sync::Arc,
    time::Instant,
};

pub(crate) mod archive;
pub(crate) mod cached;
mod duckdb;
#[cfg(feature = "postgres")]
mod postgres;
mod seal;
#[cfg(test)]
mod sqlite_experiment;
pub(crate) mod stage;
use archive::Archive;
use seal::{PreparedSeal, SealPlan};
use stage::{StagedBlock, Staging};

// Replay the durable changes into versioned day partitions. Live and
// historical reads select the visible version from the same partitions.
// Retry identities are bounded by rotating between two tables and emptying
// the older one. The SQL lives in a backend: DuckDB, or PostgreSQL with the
// `postgres` feature.
// 7: plans carry per-operator inputs instead of shared bindings.
// 8: readings are numbers or text, in the value and text columns.
// 9: durable operator failures. Version 8 migrates on open; older engines must
// not open this state and treat retained stale outputs as current.
#[cfg(feature = "postgres")]
const POSTGRES_SCHEMA_VERSION: u32 = 9;
// DuckDB replays source requests and derived versions after the last seal.
const DUCKDB_SCHEMA_VERSION: u32 = 13;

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

/// A row limit as a BIGINT; larger limits read everything anyway.
fn limit(rows: usize) -> i64 {
    i64::try_from(rows).unwrap_or(i64::MAX)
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

/// A request ready for admission. `payload` is its JSON and `hash` its
/// `request_digest`, both computed by the caller outside the store lock.
pub(crate) struct Submission {
    pub source: String,
    pub request_id: String,
    pub request: Request,
    pub payload: String,
    pub hash: [u8; 16],
}

/// One accepted request; several are written in one transaction.
struct Admission<'a> {
    immutables: Vec<Immutable>,
    /// Streams first seen in this request.
    kinds: HashMap<String, &'static str>,
    /// The retry generation written to. When `rotated`, it is a new
    /// generation and its table is emptied first.
    generation: u64,
    rotated: bool,
    sequence: u64,
    source: &'a str,
    request_id: &'a str,
    hash: [u8; 16],
    payload: &'a str,
    request: &'a Request,
}

pub(crate) struct LoggedRequest {
    pub sequence: u64,
    pub request: Request,
    pub bytes: usize,
}

/// One epoch's writes, committed in one transaction.
struct Publication<'a> {
    epoch: u64,
    applied: u64,
    changes: &'a [Change],
    kinds: &'a HashMap<String, &'static str>,
    staged: &'a mut [StagedBlock],
    /// Operators that evaluated at least one group.
    executions: Vec<&'a Execution>,
    /// The activated plan's JSON.
    activated: Option<String>,
    /// A changed failure map, including an empty map on recovery.
    failures: Option<String>,
    cached: Option<String>,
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
    fn failures(&self, epoch: u64) -> Result<Option<String>>;
    fn cached(&self, _epoch: u64) -> Result<Option<String>> {
        Ok(None)
    }
    fn pending_refresh(&self, _applied: u64) -> Result<Option<(u64, String)>> {
        Ok(None)
    }
    /// Material versions and per-epoch keys, recovered from the durable changes.
    fn replay(&self) -> Result<Replayed>;
    /// Checks `immutables` against the recorded digests, then rolls back.
    fn check(&mut self, immutables: &[Immutable]) -> Result<()>;
    /// Records each admission's `immutables`, new stream kinds, retry
    /// identity and pending payload, in order, and advances `next_seq` past
    /// the last; all in one transaction. `admissions` is nonempty.
    fn admit(&mut self, admissions: &[Admission<'_>]) -> Result<()>;
    /// Pending requests after sequence `after`, in order.
    fn pending(&self, after: u64, limit: usize) -> Result<Vec<LoggedRequest>>;
    /// The last pending plan activation after sequence `after`.
    fn last_activation(&self, after: u64) -> Result<Option<u64>>;
    /// Appends material results and provenance and advances the state row;
    /// calls `before_commit` last.
    fn publish(
        &mut self,
        publication: &mut Publication<'_>,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()>;
    /// `epochs` rows after `after`: epoch and applied frontier.
    fn epochs(&self, after: u64, limit: usize) -> Result<Vec<(u64, u64)>>;
    /// The first published epoch whose applied frontier reaches `sequence`.
    fn epoch_of(&self, sequence: u64) -> Result<Option<u64>>;
    fn activations(&self, first: u64, last: u64) -> Result<Vec<(u64, String)>>;
    /// By epoch, then operator.
    fn executions(&self, first: u64, last: u64) -> Result<Vec<(u64, Execution)>>;
    fn seal_directory(&self) -> Option<&Path> {
        None
    }
    fn sealed_epoch(&self) -> Result<u64> {
        Err(invalid("sealing requires a file-backed DuckDB store"))
    }
    fn install_seal(
        &mut self,
        _seal: &mut PreparedSeal,
        _before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Vec<String>> {
        Err(invalid("sealing requires a file-backed DuckDB store"))
    }
}

type Feed = Vec<(Slot, u64, Option<model::Row>)>;
/// Exactly the keys with a material version in an epoch, sorted in feed order.
type EpochKeys = BTreeMap<String, Vec<Slot>>;
type EpochIndex = imbl::OrdMap<u64, Arc<EpochKeys>>;

struct Replayed {
    streams: Streams,
    keys: BTreeMap<u64, EpochKeys>,
    archive: Archive,
    bytes: BTreeMap<u64, usize>,
}

/// Each stream's change feed rows, collected in feed order by a backend's replay.
#[derive(Default)]
struct Replay {
    // None deletes. Sized up front so that history is not held at up to
    // twice its size while it grows.
    streams: HashMap<String, Feed>,
    last: Option<(u64, u64)>,
    keys: BTreeMap<u64, EpochKeys>,
    archive: Archive,
    bytes: BTreeMap<u64, usize>,
}

impl Replay {
    fn reserve(&mut self, stream: String, rows: usize) {
        self.streams.entry(stream).or_default().reserve(rows);
    }

    /// Whether (epoch, ordinal) follows the previous row's position.
    fn advance(&mut self, epoch: u64, ordinal: u64) -> bool {
        if epoch == 0 || self.last.is_some_and(|last| last >= (epoch, ordinal)) {
            return false;
        }
        self.last = Some((epoch, ordinal));
        true
    }

    fn record(
        &mut self,
        stream: &str,
        slot: Slot,
        epoch: u64,
        row: Option<model::Row>,
    ) -> Result<()> {
        let rows = match self.streams.get_mut(stream) {
            Some(rows) => rows,
            None => self.streams.entry(stream.to_owned()).or_default(),
        };
        let bytes = self.bytes.entry(epoch).or_default();
        *bytes += version_bytes(row.as_ref().map(|row| &row.data));
        // A correction retracts and then inserts the same key in the same epoch.
        if let Some((last_slot, last_epoch, last_row)) = rows.last_mut()
            && *last_slot == slot
            && *last_epoch == epoch
        {
            *bytes -= version_bytes(last_row.as_ref().map(|row| &row.data));
            *last_row = row;
        } else {
            rows.push((slot, epoch, row));
            add_epoch_key(self.keys.entry(epoch).or_default(), stream, slot);
        }
        Ok(())
    }

    fn finish(self) -> Result<Replayed> {
        let mut partitions = Streams::new();
        for (stream, days) in &self.archive.streams {
            let mut partition = Partition::default();
            for (&day, block) in days {
                partition.add_sealed(day, block.clone());
            }
            partitions.insert(stream.clone(), partition);
        }
        for (stream, mut feed) in self.streams {
            feed.sort_unstable_by_key(|(slot, epoch, _)| (*slot, *epoch));
            if let Some(partition) = partitions.get_mut(&stream) {
                for (slot, epoch, row) in feed {
                    if let Some(row) = row {
                        partition.insert(slot, epoch, row)?;
                    } else {
                        partition.remove(&slot, epoch)?;
                    }
                }
                continue;
            }
            let mut feed = feed.into_iter().peekable();
            let histories = std::iter::from_fn(|| {
                let (slot, epoch, row) = feed.next()?;
                let mut history = RowHistory::new(epoch, row);
                while let Some((_, epoch, row)) = feed.next_if(|(next, _, _)| *next == slot) {
                    history.write(epoch, row);
                }
                Some((slot, history))
            });
            partitions.insert(stream, Partition::from_sorted(histories));
        }
        Ok(Replayed {
            streams: partitions,
            keys: self.keys,
            archive: self.archive,
            bytes: self.bytes,
        })
    }
}

fn version_bytes(data: Option<&Value>) -> usize {
    use std::mem::size_of;
    // Allow for a version entry, its changed-key index and tree allocations.
    2 * size_of::<(Slot, RowHistory)>()
        + data.and_then(|data| data.value.text()).map_or(0, str::len)
}

#[derive(Default)]
struct Unsealed {
    total_bytes: usize,
    epochs: VecDeque<(u64, usize, Option<Instant>)>,
}

impl Unsealed {
    fn add(&mut self, epoch: u64, bytes: usize, published: Option<Instant>) {
        if bytes != 0 {
            self.total_bytes += bytes;
            self.epochs.push_back((epoch, bytes, published));
        }
    }

    fn remove_through(&mut self, epoch: u64) {
        while self.epochs.front().is_some_and(|(at, _, _)| *at <= epoch) {
            self.total_bytes -= self.epochs.pop_front().expect("front exists").1;
        }
    }
}

fn add_epoch_key(keys: &mut EpochKeys, stream: &str, slot: Slot) {
    if let Some(stream_keys) = keys.get_mut(stream) {
        stream_keys.push(slot);
    } else {
        keys.insert(stream.to_owned(), vec![slot]);
    }
}

fn index_changes(keys: &mut EpochKeys, changes: &[Change]) -> usize {
    let mut bytes = 0;
    for key_changes in changes.chunk_by(|a, b| a.row.key == b.row.key) {
        let last = key_changes.last().expect("key has a net change");
        let key = &last.row.key;
        add_epoch_key(keys, &key.stream, (key.time, key.sample));
        bytes += version_bytes((last.weight > 0).then_some(&last.row.data));
    }
    bytes
}

/// A `postgres://` or `postgresql://` URL names a PostgreSQL database.
fn postgres_url(path: &Path) -> Option<&str> {
    path.to_str()
        .filter(|url| url.starts_with("postgres://") || url.starts_with("postgresql://"))
}

pub(crate) struct Store {
    backend: Box<dyn Backend>,
    pub snapshot: Snapshot,
    epoch_keys: EpochIndex,
    archive: Arc<Archive>,
    unsealed: Unsealed,
    // Committed stream_kinds rows. Admission checks ownership here instead of
    // issuing a lookup per mutation; only this Store writes the table.
    kinds: HashMap<String, &'static str>,
    /// The next request sequence; requests through `next_seq - 1` are accepted.
    pub next_seq: u64,
    pub(crate) pending_refresh: Option<(u64, String)>,
    retry_generation: u64,
    /// Generation `g` is `retries[g % 2]`, mirroring table `retries_{g % 2}`.
    retries: [RetryIndex; 2],
    retry_count: usize,
    /// Since open: admission transactions committed, and requests they held.
    pub admission_commits: u64,
    pub admitted_requests: u64,
    reopened_through: u64,
    pending_admissions: VecDeque<(u64, Instant)>,
    /// A test seam: fails the next admission transaction instead of writing it.
    pub fail_next_admission: bool,
}

/// Requests staged in memory for one admission transaction. Staging updates
/// the Store's caches as `submit_batch` goes, so that later requests see
/// earlier ones; a failed commit undoes them from `admissions`.
#[derive(Default)]
struct Run<'a> {
    admissions: Vec<Admission<'a>>,
    /// Batch positions whose result stands only if the run commits: those
    /// admitted, and retries of or conflicts with them.
    members: Vec<(usize, Result<Receipt>)>,
    /// Retry indexes emptied by each rotation, in order.
    cleared: Vec<RetryIndex>,
    /// `next_seq`, `retry_generation` and `retry_count` before the run.
    before: Option<(u64, u64, usize)>,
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
        if state.next_seq <= state.applied {
            return Err(invalid("applied frontier exceeds accepted requests"));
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
        let replayed = backend.replay()?;
        snapshot.streams = replayed.streams;
        snapshot.sealed_through = replayed.archive.sealed;
        snapshot.failures = backend
            .failures(state.epoch)?
            .map(|json| serde_json::from_str(&json))
            .transpose()?
            .unwrap_or_default();
        snapshot.cached = backend
            .cached(state.epoch)?
            .map(|json| serde_json::from_str(&json))
            .transpose()?
            .unwrap_or_default();
        let pending_refresh = backend.pending_refresh(state.applied)?;
        if let Some(directory) = backend.seal_directory() {
            cached::recover(
                directory,
                &snapshot,
                pending_refresh.as_ref().map(|(_, id)| id.as_str()),
            )?;
        }
        let mut kinds = HashMap::new();
        for (stream, kind) in backend.kinds()? {
            let kind = match kind.as_str() {
                "source" => "source",
                "derived" => "derived",
                other => return Err(invalid(format!("unknown stream kind {other}"))),
            };
            kinds.insert(stream, kind);
        }
        let mut unsealed = Unsealed::default();
        for (epoch, bytes) in replayed.bytes {
            unsealed.add(epoch, bytes, None);
        }
        Ok(Self {
            backend,
            snapshot,
            epoch_keys: replayed
                .keys
                .into_iter()
                .map(|(epoch, keys)| (epoch, Arc::new(keys)))
                .collect(),
            archive: Arc::new(replayed.archive),
            unsealed,
            kinds,
            next_seq: state.next_seq,
            pending_refresh,
            retry_generation: state.retry_generation,
            retries,
            retry_count,
            admission_commits: 0,
            admitted_requests: 0,
            reopened_through: state.next_seq - 1,
            pending_admissions: VecDeque::new(),
            fail_next_admission: false,
        })
    }

    /// The checks `submit` makes before accepting `plan`, rolled back.
    pub fn check_activation(&mut self, plan: &Plan) -> Result<()> {
        self.check_cached_plan(plan)?;
        let immutables = immutables(plan)?;
        reserve_outputs(&self.kinds, &mut HashMap::new(), plan)?;
        self.backend.check(&immutables)
    }

    fn check_cached_plan(&self, plan: &Plan) -> Result<()> {
        if !self.supports_sealing() && plan.operators.iter().any(|op| op.cached.is_some()) {
            return Err(invalid("cached operators require file-backed DuckDB"));
        }
        Ok(())
    }

    /// Admits `batch` in order, with the results submitting each alone would
    /// give, but writes each run of mutation requests in one transaction. An
    /// activation, which may fail inside its transaction, is written alone.
    /// When a transaction fails, every request in it fails and nothing of it
    /// is admitted. Results are in batch order.
    pub fn submit_batch(&mut self, batch: &[Submission], limits: &Limits) -> Vec<Result<Receipt>> {
        let mut results: Vec<Option<Result<Receipt>>> = batch.iter().map(|_| None).collect();
        let mut run = Run::default();
        for (index, submission) in batch.iter().enumerate() {
            let control = !matches!(submission.request, Request::Mutations { .. });
            if control {
                // Validated against what has committed, not a run that may not.
                self.commit(&mut run, &mut results);
            }
            let (result, staged) = self.stage(submission, limits, &mut run);
            if staged {
                run.members.push((index, result));
            } else {
                results[index] = Some(result);
            }
            if control {
                self.commit(&mut run, &mut results);
            }
        }
        self.commit(&mut run, &mut results);
        results
            .into_iter()
            .map(|result| result.expect("every request has a result"))
            .collect()
    }

    /// Checks one request against the caches, which hold the run's earlier
    /// requests, and stages it in `run` if it is new. Also returns whether
    /// the result stands only if the run commits.
    fn stage<'a>(
        &mut self,
        submission: &'a Submission,
        limits: &Limits,
        run: &mut Run<'a>,
    ) -> (Result<Receipt>, bool) {
        let Submission {
            source,
            request_id,
            request,
            payload,
            hash,
        } = submission;
        let previous = self
            .retries
            .iter()
            .find_map(|index| index.get(source)?.get(request_id).copied());
        if let Some((sequence, previous)) = previous {
            let staged = run
                .admissions
                .first()
                .is_some_and(|a| sequence >= a.sequence);
            return if previous == *hash {
                (Ok(Receipt { sequence }), staged)
            } else {
                (Err(Error::RetryConflict), staged)
            };
        }
        let checked = || -> Result<_> {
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
            // Streams first seen in this request.
            let mut reserved = HashMap::new();
            let immutables = match request {
                Request::Mutations { mutations } => {
                    for mutation in mutations {
                        reserve(&self.kinds, &mut reserved, mutation.stream(), "source")?;
                    }
                    Vec::new()
                }
                Request::Activate { plan } => {
                    self.check_cached_plan(plan)?;
                    reserve_outputs(&self.kinds, &mut reserved, plan)?;
                    immutables(plan)?
                }
                Request::ApplyRefresh { id } => {
                    if self.pending_refresh.is_some() {
                        return Err(Error::Capacity("pending refresh publications".into()));
                    }
                    if !self.supports_sealing() || !cached::managed_run(id) {
                        return Err(invalid("invalid cached refresh identity"));
                    }
                    Vec::new()
                }
            };
            Ok((sequence, next, reserved, immutables))
        };
        let (sequence, next, reserved, immutables) = match checked() {
            Ok(checked) => checked,
            Err(error) => return (Err(error), false),
        };
        run.before
            .get_or_insert((self.next_seq, self.retry_generation, self.retry_count));
        let (mut generation, mut count) = (self.retry_generation, self.retry_count);
        let rotated = count >= limits.retry_window;
        if rotated {
            generation += 1;
            count = 0;
        }
        let index = &mut self.retries[(generation % 2) as usize];
        if rotated {
            run.cleared.push(std::mem::take(index));
        }
        index
            .entry(source.clone())
            .or_default()
            .insert(request_id.clone(), (sequence, *hash));
        self.kinds
            .extend(reserved.iter().map(|(s, k)| (s.clone(), *k)));
        self.next_seq = next;
        (self.retry_generation, self.retry_count) = (generation, count + 1);
        run.admissions.push(Admission {
            immutables,
            kinds: reserved,
            generation,
            rotated,
            sequence,
            source,
            request_id,
            hash: *hash,
            payload,
            request,
        });
        (Ok(Receipt { sequence }), true)
    }

    /// Writes the staged run, if any, and settles its members' results. On
    /// failure, undoes the run in the caches and fails every member.
    fn commit(&mut self, run: &mut Run<'_>, results: &mut [Option<Result<Receipt>>]) {
        let Run {
            admissions,
            members,
            cleared,
            before,
        } = std::mem::take(run);
        if admissions.is_empty() {
            return;
        }
        let written = if std::mem::take(&mut self.fail_next_admission) {
            Err(Error::Storage("injected admission failure".into()))
        } else {
            self.backend.admit(&admissions)
        };
        let error = match written {
            Ok(()) => {
                for admission in &admissions {
                    if let Request::ApplyRefresh { id } = admission.request {
                        self.pending_refresh = Some((admission.sequence, id.clone()));
                    }
                }
                self.admission_commits += 1;
                self.admitted_requests += admissions.len() as u64;
                self.pending_admissions.push_back((
                    admissions.last().expect("nonempty admission").sequence,
                    Instant::now(),
                ));
                for (index, result) in members {
                    results[index] = Some(result);
                }
                return;
            }
            Err(error) => error,
        };
        let mut cleared = cleared.into_iter().rev();
        for admission in admissions.iter().rev() {
            let index = &mut self.retries[(admission.generation % 2) as usize];
            if let Some(ids) = index.get_mut(admission.source) {
                ids.remove(admission.request_id);
            }
            if admission.rotated {
                *index = cleared.next().expect("each rotation cleared an index");
            }
            for stream in admission.kinds.keys() {
                self.kinds.remove(stream);
            }
        }
        (self.next_seq, self.retry_generation, self.retry_count) =
            before.expect("a staged run records the state before it");
        // Error is not Clone; a lone request keeps the original.
        if let [(index, _)] = members[..] {
            results[index] = Some(Err(error));
        } else {
            let message = error.to_string();
            for (index, _) in members {
                results[index] = Some(Err(Error::Storage(message.clone())));
            }
        }
    }

    /// The next `limit` pending requests; with `through_activation`, also
    /// any after them up to and including the last pending plan activation.
    pub fn prefix(&self, limit: usize, through_activation: bool) -> Result<Vec<LoggedRequest>> {
        let applied = self.snapshot.applied;
        let queued = usize::try_from(self.next_seq - 1 - applied).unwrap_or(usize::MAX);
        if queued == 0 {
            return Ok(Vec::new());
        }
        let mut limit = limit;
        if through_activation && let Some(last) = self.backend.last_activation(applied)? {
            // Sequences are dense, so the activation is this far into the backlog.
            limit = limit.max(usize::try_from(last - applied).unwrap_or(usize::MAX));
        }
        self.backend.pending(applied, limit.min(queued))
    }

    pub fn publish(
        &mut self,
        evaluation: crate::scheduler::Evaluation,
        changes: &[Change],
        activated: bool,
        request_bytes: usize,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let crate::scheduler::Evaluation {
            mut snapshot,
            executions,
            mut staged,
            ..
        } = evaluation;
        if snapshot.sealed_through != self.snapshot.sealed_through {
            // An epoch may have started before a concurrent seal swapped its
            // base. Preserve that seal's storage changes in the new snapshot.
            snapshot.publish_versions(&self.snapshot, changes)?;
            for block in &staged {
                block.install(&mut snapshot);
            }
        }
        let activated = match &snapshot.plan {
            Some(plan) if activated => Some(serde_json::to_string(plan)?),
            _ => None,
        };
        let mut publication = Publication {
            epoch: snapshot.epoch,
            applied: snapshot.applied,
            changes,
            kinds: &self.kinds,
            staged: &mut staged,
            // Operators with nothing to evaluate add no history.
            executions: executions.iter().filter(|e| e.groups > 0).collect(),
            activated,
            failures: (snapshot.failures != self.snapshot.failures)
                .then(|| serde_json::to_string(&snapshot.failures))
                .transpose()?,
            cached: (snapshot.cached != self.snapshot.cached)
                .then(|| serde_json::to_string(&snapshot.cached))
                .transpose()?,
        };
        // Used by recovery tests at the actual transaction boundary, after writes.
        let mut before_commit = Some(before_commit);
        self.backend.publish(&mut publication, &mut || {
            before_commit.take().map_or(Ok(()), |hook| hook())
        })?;
        let mut keys = EpochKeys::new();
        let bytes = index_changes(&mut keys, changes).saturating_add(request_bytes);
        self.unsealed
            .add(snapshot.epoch, bytes, Some(Instant::now()));
        if !keys.is_empty() {
            self.epoch_keys.insert(snapshot.epoch, Arc::new(keys));
        }
        if !staged.is_empty() {
            let archive = Arc::make_mut(&mut self.archive);
            for block in staged {
                archive.add_staged(&block.stream, block.day, snapshot.epoch, block.block);
            }
        }
        self.snapshot = snapshot;
        if self
            .pending_refresh
            .as_ref()
            .is_some_and(|(sequence, _)| *sequence <= self.snapshot.applied)
        {
            self.pending_refresh = None;
        }
        while self
            .pending_admissions
            .front()
            .is_some_and(|(last, _)| *last <= self.snapshot.applied)
        {
            self.pending_admissions.pop_front();
        }
        Ok(())
    }

    pub fn oldest_pending_ms(&self) -> Option<u64> {
        if self.snapshot.applied < self.reopened_through {
            return None;
        }
        let (_, accepted) = self.pending_admissions.front()?;
        Some(
            accepted
                .elapsed()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
        )
    }

    pub fn pin_history(&self) -> HistoryRead {
        HistoryRead {
            snapshot: self.snapshot.clone(),
            epoch_keys: self.epoch_keys.clone(),
            archive: self.archive.clone(),
        }
    }

    pub fn plan_seal(&self) -> Result<Option<SealPlan>> {
        let directory = self
            .backend
            .seal_directory()
            .ok_or_else(|| invalid("sealing requires a file-backed DuckDB store"))?;
        let sealed = self.backend.sealed_epoch()?;
        if sealed == self.snapshot.epoch {
            return Ok(None);
        }
        Ok(Some(SealPlan {
            snapshot: self.snapshot.clone(),
            directory: directory.to_owned(),
            epoch_keys: self.epoch_keys.clone(),
            sealed,
            staged_days: self
                .archive
                .staged
                .iter()
                .flat_map(|(stream, days)| days.keys().map(|day| (stream.clone(), *day)))
                .collect(),
        }))
    }

    pub fn staging(&self) -> Option<Staging> {
        Some(Staging {
            directory: self.backend.seal_directory()?.to_owned(),
            cache: self.archive.cache.clone(),
        })
    }

    pub fn supports_sealing(&self) -> bool {
        self.backend.seal_directory().is_some()
    }

    pub fn seal_status(&self) -> Option<SealStatus> {
        self.supports_sealing().then_some(SealStatus {
            sealed_through: self.snapshot.sealed_through,
            unsealed_bytes: self.unsealed.total_bytes,
        })
    }

    pub fn seal_due(&self, policy: SealPolicy) -> bool {
        self.unsealed
            .epochs
            .front()
            .is_some_and(|(_, _, published)| {
                self.unsealed.total_bytes >= policy.max_bytes
                    || published.is_none_or(|time| time.elapsed() >= policy.max_age)
            })
    }

    pub fn install_seal(
        &mut self,
        seal: &mut PreparedSeal,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut before_commit = Some(before_commit);
        let retired = self.backend.install_seal(seal, &mut || {
            before_commit.take().expect("one seal commit")()
        })?;
        let mut newer_days = BTreeMap::<(&str, i64), BTreeSet<Slot>>::new();
        let range = (
            std::ops::Bound::Excluded(seal.epoch),
            std::ops::Bound::Unbounded,
        );
        for (_, keys) in self.epoch_keys.range(range) {
            for (stream, slots) in keys.iter() {
                for &slot in slots {
                    newer_days
                        .entry((stream, model::bucket(slot)))
                        .or_default()
                        .insert(slot);
                }
            }
        }
        let archive = Arc::make_mut(&mut self.archive);
        archive.sealed = seal.epoch;
        self.snapshot.sealed_through = seal.epoch;
        for (stream, day, file, summary) in &seal.files {
            if archive.staged_through(stream, *day) > seal.epoch {
                continue;
            }
            archive.clear_staged(stream, *day);
            let block = archive.add(stream, *day, file.to_path_buf(), summary.clone());
            let partition = self
                .snapshot
                .streams
                .get_mut(stream)
                .expect("sealed stream still exists");
            match newer_days.remove(&(stream.as_str(), *day)) {
                Some(keys) => partition.rebase_sealed(*day, block, &keys),
                None => partition.add_sealed(*day, block),
            }
        }
        self.epoch_keys = self
            .epoch_keys
            .range(range)
            .map(|(epoch, keys)| (*epoch, keys.clone()))
            .collect();
        self.unsealed.remove_through(seal.epoch);
        Ok(retired)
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

    pub fn failures_at(&self, epoch: u64) -> Result<BTreeMap<String, OperatorFailure>> {
        if epoch == self.snapshot.epoch {
            return Ok(self.snapshot.failures.clone());
        }
        Ok(self
            .backend
            .failures(epoch)?
            .map(|json| serde_json::from_str(&json))
            .transpose()?
            .unwrap_or_default())
    }

    pub fn cached_at(&self, epoch: u64) -> Result<BTreeMap<String, CachedState>> {
        if epoch == self.snapshot.epoch {
            return Ok(self.snapshot.cached.clone());
        }
        Ok(self
            .backend
            .cached(epoch)?
            .map(|json| serde_json::from_str(&json))
            .transpose()?
            .unwrap_or_default())
    }
}

pub(crate) struct HistoryRead {
    snapshot: Snapshot,
    epoch_keys: EpochIndex,
    archive: Arc<Archive>,
}

impl HistoryRead {
    pub fn input_changed(&self, input: &Input, after: u64) -> Result<bool> {
        use std::ops::Bound::{Excluded, Unbounded};
        if self
            .epoch_keys
            .range((Excluded(after), Unbounded))
            .any(|(_, keys)| {
                keys.get(&input.stream)
                    .is_some_and(|slots| slots.iter().any(|slot| input.contains(slot.0)))
            })
        {
            return Ok(true);
        }
        self.archive.input_changed(input, after)
    }

    pub fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>> {
        let mut changes = Vec::new();
        if limit == 0 {
            return Ok(changes);
        }
        let mut first = epoch.max(1);
        while first <= self.archive.sealed {
            let Some(candidate) = self.archive.next_candidate(first) else {
                break;
            };
            let through = candidate.saturating_add(63).min(self.archive.sealed);
            for (at, keys) in self.archive.keys(candidate, through, None)? {
                self.append_changes(
                    epoch_slots(&keys).map(Ok),
                    at,
                    (epoch, ordinal),
                    limit,
                    &mut changes,
                )?;
                if changes.len() == limit {
                    return Ok(changes);
                }
            }
            let Some(next) = through.checked_add(1) else {
                break;
            };
            first = next;
        }
        let mut next = epoch.max(self.archive.sealed.saturating_add(1));
        while next <= self.snapshot.epoch {
            let indexed = self.epoch_keys.range(next..).next().map(|(&at, _)| at);
            let staged = self.archive.next_staged_candidate(next);
            let Some(at) = indexed.into_iter().chain(staged).min() else {
                break;
            };
            let mut memory = self
                .epoch_keys
                .get(&at)
                .into_iter()
                .flat_map(|keys| epoch_slots(keys))
                .filter(|(stream, slot)| {
                    self.archive.staged_through(stream, model::bucket(*slot)) < at
                })
                .peekable();
            let mut files = self.archive.staged_slots(at).peekable();
            let keys = std::iter::from_fn(|| match (memory.peek(), files.peek()) {
                (_, Some(Err(_))) => files.next(),
                (Some(left), Some(Ok(right))) if left < right => memory.next().map(Ok),
                (_, Some(Ok(_))) => files.next(),
                (_, None) => memory.next().map(Ok),
            });
            self.append_changes(keys, at, (epoch, ordinal), limit, &mut changes)?;
            if changes.len() == limit {
                break;
            }
            let Some(after) = at.checked_add(1) else {
                break;
            };
            next = after;
        }
        Ok(changes)
    }

    fn append_changes<'a>(
        &self,
        keys: impl Iterator<Item = Result<(&'a str, Slot)>>,
        epoch: u64,
        cursor: (u64, u64),
        limit: usize,
        changes: &mut Vec<Change>,
    ) -> Result<()> {
        let mut ordinal = 0;
        for key in keys {
            let (stream, slot) = key?;
            let before = self.snapshot.row_at(stream, slot, epoch - 1)?;
            let after = self.snapshot.row_at(stream, slot, epoch)?;
            for (weight, row) in [(-1, before), (1, after)] {
                let Some(row) = row else { continue };
                if (epoch, ordinal) > cursor {
                    changes.push(Change {
                        epoch,
                        ordinal,
                        weight,
                        row: row.into_reading(stream, slot),
                    });
                    if changes.len() == limit {
                        return Ok(());
                    }
                }
                ordinal += 1;
            }
        }
        Ok(())
    }

    pub fn changed_times(&self, stream: &str, after: u64, through: u64) -> Result<Vec<i64>> {
        if after > through || through > self.snapshot.epoch {
            return Err(invalid(
                "changed-range bounds must be ordered published epochs",
            ));
        }
        if after == through {
            return Ok(Vec::new());
        }
        let mut times: BTreeSet<_> = self
            .epoch_keys
            .range((
                std::ops::Bound::Excluded(after),
                std::ops::Bound::Included(through),
            ))
            .filter_map(|(_, keys)| keys.get(stream))
            .flatten()
            .map(|slot| slot.0)
            .collect();
        if after < self.archive.sealed || !self.archive.staged.is_empty() {
            for (_, mut keys) in self.archive.keys(after + 1, through, Some(stream))? {
                if let Some(slots) = keys.remove(stream) {
                    times.extend(slots.into_iter().map(|slot| slot.0));
                }
            }
        }
        Ok(times.into_iter().collect())
    }
}

fn epoch_slots(keys: &EpochKeys) -> impl Iterator<Item = (&str, Slot)> {
    keys.iter()
        .flat_map(|(stream, slots)| slots.iter().map(move |slot| (stream.as_str(), *slot)))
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
