//! The Escapement storage interface on DuckDB and on PostgreSQL.
//!
//! DuckDB owns a directory whose catalog tracks the ordered change log,
//! retained history, native spans and immutable Parquet groups. Publication
//! writes one change per affected key. Maintenance replaces settled groups
//! under generation leases. PostgreSQL keeps its separate layout with
//! current and historical readings in ordinary or hypertable storage.
//!
//! The plan lives in `templates`, `instances` and `bindings`, each row with
//! the epoch that added it (`since`) and the one that ended it (`until`).
//! An epoch that activates a plan ends the rows the new plan lacks and adds
//! the rows the active plan lacks, in the same transaction as its readings.
//! Their JSON columns hold the plan module's canonical text, which both
//! databases keep exactly.
//!
//! Maintenance records live in `maintenance`, versioned by `since` and
//! `until` like the plan.
//!
//! `store_state` holds the published epoch and the cursor `G`
//! (`evaluated`), and each row of `epochs` the cursor as of its epoch: both
//! move in the publication's transaction, with the derived values they
//! describe. A store of another layout is refused on open; no build
//! upgrades one.
//!
//! All SQL in the engine lives in this module. The meaning of every call is
//! [`crate::series::Store`]'s; the contract suite checks both
//! implementations against the reference store.

mod current;
mod duck;
#[cfg(feature = "postgres")]
mod pg;
mod policy;
mod sql;

pub use duck::{DiskUsage, DuckStore, RepackReport};
#[cfg(feature = "postgres")]
pub use pg::PostgresStore;
pub use policy::{Hooks, PARTITION_ORIGIN, StoragePolicy};

use crate::geometry::{Interval, IntervalSet, Time};
use crate::plan::{Active, BindingRow, Canonical, InstanceRow, Json, Plan, Rows, TemplateRow};
use crate::series::{
    Changes, Dated, Entry, Epoch, EpochNote, EpochRecord, Error, Record, RecordError, Request,
    RequestId, Result, Sequence, Store, StreamId, StreamInfo, StreamKind, changed_from_touched,
    check_append,
};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// The DuckDB directory layout this build creates.
pub const LAYOUT: i32 = 10;

/// Layout 10 with instance activity bounds: two nullable `instances`
/// columns, `active_from` and `active_until`. A layout 10 store becomes
/// layout 11 in the transaction that first admits or publishes a bounded
/// plan (`DuckStore`'s `hold_bounds`), and never goes back.
///
/// The number is what keeps an older build from opening such a store: it
/// reads layout 10 only, and would otherwise evaluate every bounded
/// instance over all of history. A store that never holds bounds stays at
/// layout 10, readable by those builds.
pub const BOUNDED_LAYOUT: i32 = 11;

/// The PostgreSQL schema remains independent of the directory layout.
#[cfg(feature = "postgres")]
pub const POSTGRES_LAYOUT: i32 = 9;

/// Work committed since opening this store. Timings are cumulative wall
/// time in nanoseconds. A failed transaction and its orphaned files do
/// not count as published output. Use differences between two samples
/// from the same open store to compare phases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UpkeepStats {
    /// Complete settlement transactions, including empty prefixes.
    pub cuts: u64,
    /// Key transitions consumed across those transactions.
    pub settled_rows: u64,
    /// Largest committed prefix, including any single over-budget epoch.
    pub max_cut_rows: u64,
    /// Time choosing whole-epoch boundaries for oversized prefixes.
    pub cut_ns: u64,
    /// Settlement time including staging and swap, excluding cut selection.
    pub settle_ns: u64,
    /// Committed generation swaps, including pure seals and rewrites.
    pub swaps: u64,
    /// Time waiting for exclusive access to publish swaps.
    pub swap_wait_ns: u64,
    /// Time holding the exclusive gate, including the commit.
    pub swap_hold_ns: u64,
    /// Longest single exclusive hold by a committed swap.
    pub max_swap_hold_ns: u64,
    /// Rows in published Parquet files, counting replacements each time.
    pub parquet_rows: u64,
    /// Compressed file lengths for those same outputs.
    pub parquet_bytes: u64,
    /// Largest combined file length staged for one committed swap.
    pub max_swap_bytes: u64,
    /// Largest published group in rows, even if subsequently retired.
    pub max_group_rows: u64,
}

/// Durable layout counters and per-open work sampled by the maintenance writer.
#[derive(Clone, Copy, Debug, Default)]
pub struct Physical {
    /// Last complete epoch incorporated into spans.
    pub settled: Epoch,
    /// File and span manifest revision.
    pub generation: u64,
    /// Active immutable files, excluding pending retirement.
    pub sealed_files: u64,
    /// Replaced files still awaiting collection.
    pub retired_files: u64,
    /// Completed work through this sample.
    pub upkeep: UpkeepStats,
}

/// Physical maintenance is mandatory for DuckDB. The engine owns the
/// evaluation boundary, while the backend owns transactions and files.
pub trait Upkeep: Send + Sync {
    /// Recover physical progress without inferring it from an empty log.
    fn physical(&self) -> Result<Physical>;
    /// Pending key transitions and the soft trigger, without running SQL.
    fn backlog(&self) -> (u64, u64);
    /// Advance one whole-epoch prefix or seal one span or collect old files.
    /// Only the engine may supply a cut beyond G, after checking all pins.
    fn maintain_once(&self, through: Epoch, flush: bool) -> Result<bool>;
    /// Defer the first seal of overlapping spans until a loader releases them.
    fn begin_import(&self, kind: StreamKind, interval: Interval) -> Result<()>;
    /// Move the exclusive completion boundary forward, clearing it at the end.
    fn advance_import(&self, kind: StreamKind, through: Time) -> Result<()>;
    /// Durable remainder of the active import, including after a restart.
    fn pending_import(&self, kind: StreamKind) -> Result<Option<Interval>>;
    /// Last settled epoch old enough to prune, subject to engine leases.
    fn expired(&self) -> Result<Option<Epoch>>;
    /// Deterministically pause after registering a pass in test builds.
    fn pinned(&self, _build: bool) -> Result<()> {
        Ok(())
    }
}

/// Settings for opening a store.
#[derive(Clone, Debug)]
pub struct Options {
    /// DuckDB span routing, sealing and settlement configuration.
    pub storage: StoragePolicy,
    /// Age of committed epochs to keep in nanoseconds. None retains all.
    pub retention: Option<i64>,
    /// Per-store clock and phase controls for deterministic tests.
    pub hooks: Hooks,
    /// PostgreSQL only: the schema that holds the tables, created if
    /// missing. `None` uses the connection's current schema.
    pub schema: Option<String>,
    /// TimescaleDB only: the width of a chunk in event time, in nanoseconds.
    /// Seven days by default. Used when the tables are created.
    pub chunk_interval: i64,
    /// TimescaleDB only: before publishing an epoch, the store compresses
    /// the chunks whose event time ended more than this long before the
    /// engine's clock, in nanoseconds, and, at most once an hour, recompresses
    /// those that corrections have left partly compressed. The store's reads
    /// wait meanwhile. Seven days by default; `None` compresses only when
    /// `PostgresStore::compress` is called. No TimescaleDB policy is used.
    pub compress_after: Option<i64>,
    /// Replaced readings closer together than this, in event time, are moved
    /// to `history` by one statement covering them all. One hour by default.
    pub run_gap: i64,
    /// DuckDB only: upper bound on DuckDB's buffer manager memory, in bytes.
    /// `None` checks the `ESCAPEMENT_DUCKDB_MEMORY_LIMIT` environment variable
    /// and otherwise leaves DuckDB at its default (80% of host RAM).
    pub memory_limit: Option<u64>,
    /// DuckDB temporary spill budget, in positive bytes across all connections.
    /// None leaves DuckDB's default. Excludes Parquet, the catalog and WAL.
    pub spill_limit: Option<u64>,
    /// Free bytes required on the staging filesystem before and after each
    /// Parquet write. A single file can temporarily cross this threshold.
    /// None disables the check. Reopen with a different reserve to retry.
    pub staging_reserve: Option<u64>,
}

/// One day, in nanoseconds.
pub const DAY: i64 = 86_400_000_000_000;

impl Default for Options {
    fn default() -> Self {
        Self {
            storage: StoragePolicy::default(),
            retention: Some(30 * DAY),
            hooks: Hooks::default(),
            schema: None,
            chunk_interval: 7 * DAY,
            compress_after: Some(7 * DAY),
            run_gap: DAY / 24,
            memory_limit: None,
            spill_limit: None,
            staging_reserve: None,
        }
    }
}

/// Parses a positive byte size such as `"8GB"`, `"512MiB"`, or `"1048576"`.
pub fn parse_memory_limit(text: &str) -> Result<u64> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(Error::Invalid("memory_limit must not be empty".into()));
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, unit) = trimmed.split_at(split);
    if digits.is_empty() {
        return Err(Error::Invalid(format!("invalid memory_limit {text:?}")));
    }
    let count: u64 = digits
        .parse()
        .map_err(|_| Error::Invalid(format!("invalid memory_limit {text:?}")))?;
    let mult: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "m" | "mb" => 1_000_000,
        "g" | "gb" => 1_000_000_000,
        "t" | "tb" => 1_000_000_000_000,
        "kib" => 1 << 10,
        "mib" => 1 << 20,
        "gib" => 1 << 30,
        "tib" => 1 << 40,
        _ => return Err(Error::Invalid(format!("invalid memory_limit {text:?}"))),
    };
    let bytes = count
        .checked_mul(mult)
        .ok_or_else(|| Error::Invalid(format!("memory_limit overflows u64: {text:?}")))?;
    if bytes == 0 {
        return Err(Error::Invalid("memory_limit must be positive".into()));
    }
    Ok(bytes)
}

/// Opens a store: PostgreSQL for a `postgres://` or `postgresql://` URL,
/// otherwise the DuckDB directory at that path. Creates the tables in an empty
/// database.
pub fn open(target: &str, options: &Options) -> Result<Box<dyn Store>> {
    if target.starts_with("postgres://") || target.starts_with("postgresql://") {
        #[cfg(feature = "postgres")]
        return Ok(Box::new(PostgresStore::open(target, options)?));
        #[cfg(not(feature = "postgres"))]
        return Err(Error::Invalid(
            "this build has no PostgreSQL support".to_owned(),
        ));
    }
    Ok(Box::new(DuckStore::open(target.as_ref(), options)?))
}

/// Locks `m`, recovering it if a holder panicked: every value behind the
/// store's locks stays valid between statements.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The error for a publication that found the store at another epoch.
fn raced() -> Error {
    Error::Conflict("another publisher changed the store".to_owned())
}

/// The error for a publication whose ended keys do not match the stored
/// readings: its changes were worked out against another snapshot.
fn mismatched(moved: u64, changes: &Changes) -> Error {
    Error::Conflict(format!(
        "{moved} stored readings match the {} keys the epoch alters, where {} were expected",
        changes.len(),
        changes.ended().count()
    ))
}

/// [`Store::changed`]'s answer from the keys each stream had a version
/// begin or end at.
fn changed_sets(streams: &[StreamId], times: BTreeMap<StreamId, Vec<i64>>) -> Vec<IntervalSet> {
    let sets: BTreeMap<StreamId, IntervalSet> = times
        .into_iter()
        .map(|(s, t)| (s, changed_from_touched(t)))
        .collect();
    streams
        .iter()
        .map(|s| sets.get(s).cloned().unwrap_or_default())
        .collect()
}

/// Shared by readers, or held by one writer. Readers that arrive while a
/// writer waits queue behind it: with an `RwLock` alone, a reader that
/// reads in a loop can take the lock again each time it is released and
/// hold a writer off for seconds.
#[derive(Default)]
struct Gate {
    turnstile: Mutex<()>,
    lock: RwLock<()>,
}

/// A writer's hold on the [`Gate`].
struct Writing<'a> {
    _lock: RwLockWriteGuard<'a, ()>,
    _turnstile: MutexGuard<'a, ()>,
}

impl Gate {
    fn read(&self) -> RwLockReadGuard<'_, ()> {
        let _turnstile = lock(&self.turnstile);
        self.lock.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> Writing<'_> {
        let turnstile = lock(&self.turnstile);
        Writing {
            _lock: self.lock.write().unwrap_or_else(|e| e.into_inner()),
            _turnstile: turnstile,
        }
    }
}

/// The streams of a store by name and by id, for turning plan rows, which
/// name streams, into stored rows, which number them, and back.
struct Names {
    ids: BTreeMap<String, (StreamId, StreamKind)>,
    names: BTreeMap<StreamId, String>,
}

impl Names {
    fn new(streams: impl IntoIterator<Item = StreamInfo>) -> Self {
        let mut ids = BTreeMap::new();
        let mut names = BTreeMap::new();
        for s in streams {
            ids.insert(s.name.clone(), (s.id, s.kind));
            names.insert(s.id, s.name);
        }
        Self { ids, names }
    }

    /// Refuses a new stream whose id or name is taken. The new streams'
    /// own repeats are [`crate::series::check_publish`]'s to refuse.
    fn check_new(&self, streams: &[crate::series::NewStream]) -> Result<()> {
        match streams
            .iter()
            .find(|s| self.names.contains_key(&s.id) || self.ids.contains_key(&s.name))
        {
            Some(s) => Err(Error::StreamExists {
                id: s.id,
                name: s.name.clone(),
            }),
            None => Ok(()),
        }
    }

    fn kind(&self, name: &str) -> Option<StreamKind> {
        self.ids.get(name).map(|(_, kind)| *kind)
    }

    /// The id of a stream a checked plan names.
    fn id(&self, name: &str) -> Result<i32> {
        self.ids
            .get(name)
            .map(|(id, _)| id.0 as i32)
            .ok_or_else(|| Error::Invalid(format!("plan: stream {name:?} does not exist")))
    }

    fn name(&self, id: i32) -> Result<String> {
        self.names
            .get(&StreamId(id as u32))
            .cloned()
            .ok_or_else(|| Error::Invalid(format!("stored plan: no stream has id {id}")))
    }

    /// An instance row's outputs as stored: a JSON object of port to id.
    fn outputs_json(&self, outputs: &BTreeMap<String, String>) -> Result<String> {
        let object = outputs
            .iter()
            .map(|(port, stream)| Ok((port.clone(), Json::from(self.id(stream)?))))
            .collect::<Result<_>>()?;
        Ok(Canonical::new(&Json::Object(object)).as_str().to_owned())
    }

    /// Stored outputs back as port to stream name.
    fn outputs(&self, text: &str) -> Result<BTreeMap<String, String>> {
        let parsed: Json = serde_json::from_str(text)
            .map_err(|e| Error::Invalid(format!("stored plan: JSON text: {e}")))?;
        let Json::Object(object) = parsed else {
            return Err(Error::Invalid(
                "stored plan: outputs is not an object".into(),
            ));
        };
        object
            .into_iter()
            .map(|(port, id)| {
                let id = id
                    .as_i64()
                    .and_then(|id| i32::try_from(id).ok())
                    .ok_or_else(|| {
                        Error::Invalid(format!("stored plan: output {port:?} is not an id"))
                    })?;
                Ok((port, self.name(id)?))
            })
            .collect()
    }
}

/// Stored JSON text, in canonical form.
fn canonical(text: &str) -> Result<Canonical> {
    Canonical::parse(text).map_err(|e| Error::Invalid(format!("stored plan: {e}")))
}

/// The plan stored rows describe.
fn stored_plan(rows: &Rows) -> Result<Plan> {
    Plan::from_rows(rows).map_err(|e| Error::Invalid(format!("stored plan: {e}")))
}

/// A stored template row.
fn template_row(id: String, definition: &str, annotations: &str) -> Result<TemplateRow> {
    Ok(TemplateRow {
        id,
        definition: canonical(definition)?,
        annotations: canonical(annotations)?,
    })
}

/// A stored instance row, with its `(active_from, active_until)`.
fn instance_row(
    names: &Names,
    template: String,
    key: String,
    texts: [&str; 3],
    (active_from, active_until): (Option<Time>, Option<Time>),
) -> Result<InstanceRow> {
    let [parameters, outputs, annotations] = texts;
    Ok(InstanceRow {
        template,
        key,
        parameters: canonical(parameters)?,
        outputs: names.outputs(outputs)?,
        annotations: canonical(annotations)?,
        active_from,
        active_until,
    })
}

/// A stored binding row: (template, instance, role, stream id, valid_from,
/// valid_to, context).
type StoredBinding = (
    String,
    String,
    String,
    i32,
    Option<Time>,
    Option<Time>,
    String,
);

fn binding_row(names: &Names, stored: StoredBinding) -> Result<BindingRow> {
    let (template, instance, role, stream, valid_from, valid_to, context) = stored;
    Ok(BindingRow {
        template,
        instance,
        role,
        stream: names.name(stream)?,
        valid_from,
        valid_to,
        context,
    })
}

/// The rows a publication activating `plan` ends and adds, given the plan
/// active before it and the streams as they will be. Refuses a plan that
/// does not fit the streams.
///
/// Only rows are compared: which instances are new or redefined does not
/// matter to the tables, so no definition is digested. The active plan's
/// rows are the ones its [`Active`] keeps.
fn plan_changes(active: &Active, plan: &Plan, names: &Names) -> Result<(Rows, Rows)> {
    crate::series::check_plan(plan, |name| names.kind(name))?;
    let rows = plan.rows();
    Ok((
        active.rows().difference(&rows),
        rows.difference(active.rows()),
    ))
}

/// The error for ending a plan row that is not active: the tables do not
/// hold the plan they were read as holding.
fn plan_moved(table: &str) -> Error {
    Error::Conflict(format!(
        "an active row of {table} changed during the publication"
    ))
}

/// The condition selecting the plan rows active at `epoch`.
fn active_at(epoch: crate::series::Epoch) -> String {
    format!("since <= {epoch} AND (until IS NULL OR until > {epoch})")
}

/// The SQL condition on a plan row's epochs for `Store::plan_versions`.
fn seen_through(through: crate::series::Epoch, after: Option<crate::series::Epoch>) -> String {
    match after {
        None => format!("since <= {through}"),
        Some(a) => {
            format!("since <= {through} AND (since > {a} OR (until > {a} AND until <= {through}))")
        }
    }
}

/// A plan row with its stored epochs, as seen through `through`.
fn dated<T>(row: T, since: i64, until: Option<i64>, through: crate::series::Epoch) -> Dated<T> {
    Dated {
        row,
        since: since as u64,
        until: until.map(|u| u as u64).filter(|u| *u <= through),
    }
}

/// A stored record: its definition, the epoch it reflects, its frontier
/// (`NULL` for nothing built), and its error's JSON text, if any.
fn record_row(
    definition: String,
    reflects: i64,
    frontier: Option<i64>,
    error: Option<&str>,
) -> Result<Record> {
    Ok(Record {
        definition,
        reflects: epoch_of(reflects)?,
        frontier: frontier.unwrap_or(crate::geometry::UNBOUNDED_START),
        error: error.map(RecordError::from_text).transpose()?,
    })
}

/// How a store of another layout is refused on open: `what` names it,
/// and `expected` the layouts this build reads, such as "10 or 11".
fn wrong_layout(what: &str, layout: i32, expected: &str) -> Error {
    Error::Invalid(format!(
        "{what} is a store of layout {layout}; this build reads layout {expected} only and \
         does not upgrade older stores: copy the store's readings into a new store"
    ))
}

/// A stored epoch, refused if negative.
fn epoch_of(stored: i64) -> Result<Epoch> {
    Epoch::try_from(stored).map_err(|_| Error::Invalid(format!("stored epoch {stored}")))
}

/// An epoch as a BIGINT.
fn bigint(epoch: Epoch) -> Result<i64> {
    i64::try_from(epoch).map_err(|_| Error::Invalid("epoch exceeds BIGINT".to_owned()))
}

/// A row of `epochs`: (epoch, first_request, last_request, activated,
/// committed, report, evaluated).
type StoredEpoch = (
    i64,
    Option<i64>,
    Option<i64>,
    bool,
    Option<i64>,
    Option<String>,
    i64,
);

/// An epoch's record from its row.
fn epoch_row(row: StoredEpoch) -> Result<EpochRecord> {
    let (epoch, first, last, activated, committed, report, evaluated) = row;
    let sequence = |s: i64| epoch_of(s);
    let requests = match (first, last) {
        (Some(f), Some(l)) => Some((sequence(f)?, sequence(l)?)),
        (None, None) => None,
        _ => {
            return Err(Error::Invalid(
                "a stored epoch's requests are malformed".into(),
            ));
        }
    };
    let note = match (committed, report) {
        (Some(committed), Some(report)) => Some(EpochNote {
            committed,
            report: serde_json::from_str(&report)
                .map_err(|e| Error::Invalid(format!("stored epoch report: {e}")))?,
        }),
        (None, None) => None,
        _ => return Err(Error::Invalid("a stored epoch's note is malformed".into())),
    };
    Ok(EpochRecord {
        epoch: epoch_of(epoch)?,
        requests,
        activated,
        evaluated: epoch_of(evaluated)?,
        note,
    })
}

/// The columns of an epoch's row after `epoch`: (first_request,
/// last_request, committed, report).
type EpochColumns = (Option<i64>, Option<i64>, Option<i64>, Option<String>);

/// [`EpochColumns`] of `record`.
fn epoch_columns(record: &EpochRecord) -> Result<EpochColumns> {
    let (first, last) = match record.requests {
        Some((f, l)) => (Some(bigint(f)?), Some(bigint(l)?)),
        None => (None, None),
    };
    let (committed, report) = match &record.note {
        Some(n) => (
            Some(n.committed),
            Some(Canonical::new(&n.report).as_str().to_owned()),
        ),
        None => (None, None),
    };
    Ok((first, last, committed, report))
}

fn pending_row(sequence: i64, kind: &str, payload: &[u8]) -> Result<(Sequence, Request)> {
    let request = Request::decode_inbox(kind, payload)?;
    let request_kind = if matches!(kind, "group" | "group_acknowledged") {
        "write"
    } else {
        kind
    };
    if request.kind() != request_kind {
        return Err(Error::Invalid(format!(
            "invalid payload for request {sequence}"
        )));
    }
    Ok((epoch_of(sequence)?, request))
}

/// A row limit as a BIGINT; larger limits read everything anyway.
fn limit(rows: usize) -> i64 {
    i64::try_from(rows).unwrap_or(i64::MAX)
}

/// Check `entries` against the identities already held by the store in O(n).
fn check_append_identities(entries: &[Entry], held: &[Option<(Sequence, String)>]) -> Result<()> {
    let existing: HashSet<&RequestId> = entries
        .iter()
        .zip(held)
        .filter_map(|(entry, found)| found.as_ref().map(|_| entry.id()))
        .collect();
    check_append(entries, |id| existing.contains(id))
}

/// The last sequence whose identity an append keeps forgetting: applied
/// requests up to it are forgotten.
fn forgotten(accepted: i64, applied: i64, keep: u64) -> i64 {
    let keep = i64::try_from(keep).unwrap_or(i64::MAX);
    applied.min(accepted.saturating_sub(keep))
}

/// How a record's frontier is stored: `NULL` for `UNBOUNDED_START`, the
/// frontier of a record with nothing built, as the column's comment says.
pub(crate) fn frontier_column(frontier: crate::geometry::Time) -> Option<i64> {
    (frontier != crate::geometry::UNBOUNDED_START).then_some(frontier)
}
