use crate::{
    plan::{CompiledPlan, compile, digest},
    *,
};
use duckdb::{
    Connection, OptionalExt, Row, Transaction, params, params_from_iter, types::Value as Sql,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    path::Path,
    sync::Arc,
};

// Current readings are not stored separately: the `versions` and `readings`
// views derive every version, and the current one, from the append-only
// `changes` feed. Open loads `readings`; historical reads query `versions`. DuckDB reclaims
// deleted rows only in tables without an index, so `pending`, the one table
// that deletes rows, has none. Retry identities are bounded by rotating
// between two tables and dropping the older one.
// 7: plans carry per-operator inputs instead of shared bindings.
const SCHEMA_VERSION: u32 = 7;

/// Retry identities live in two generations, retries_0 and retries_1. When the
/// current one holds a full window the older one is dropped and reused, so at
/// least `retry_window` recent identities are kept. (source, request_id) is
/// unique because submit looks it up before inserting, under the store lock.
fn retries(generation: u64) -> String {
    format!(
        "retries_{} (seq UBIGINT NOT NULL, source VARCHAR NOT NULL, request_id VARCHAR NOT NULL,
            digest BLOB NOT NULL)",
        generation % 2
    )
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

/// Decodes stream, event_time, sample, value, quality, revision from `first`.
fn reading_at(row: &Row<'_>, first: usize) -> duckdb::Result<Reading> {
    Ok(Reading {
        key: Key {
            stream: row.get(first)?,
            time: row.get(first + 1)?,
            sample: row.get(first + 2)?,
        },
        data: Value {
            value: row.get(first + 3)?,
            quality: row.get(first + 4)?,
        },
        revision: row.get(first + 5)?,
    })
}

/// The plan active after `epoch` was published.
fn load_plan(db: &Connection, epoch: u64) -> Result<Option<Plan>> {
    let plan: Option<String> = db
        .prepare_cached("SELECT plan FROM activations WHERE epoch<=? ORDER BY epoch DESC LIMIT 1")?
        .query_row([epoch], |r| r.get(0))
        .optional()?;
    Ok(plan.map(|p| serde_json::from_str(&p)).transpose()?)
}

/// Records `digest` under `key` in `table`, rejecting a different earlier one.
fn ensure_immutable(
    tx: &Transaction<'_>,
    table: &str,
    key: &[&str],
    digest: &str,
    message: &str,
) -> Result<()> {
    let columns = ["id", "version"][..key.len()]
        .iter()
        .map(|c| format!("{c}=?"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let existing: Option<String> = tx
        .query_row(
            &format!("SELECT digest FROM {table} WHERE {columns}"),
            params_from_iter(key),
            |r| r.get(0),
        )
        .optional()?;
    match existing {
        Some(previous) if previous != digest => Err(invalid(message)),
        Some(_) => Ok(()),
        None => {
            let values = vec!["?"; key.len() + 1].join(", ");
            tx.execute(
                &format!("INSERT INTO {table} VALUES ({values})"),
                params_from_iter(key.iter().copied().chain([digest])),
            )?;
            Ok(())
        }
    }
}

pub(crate) struct Store {
    pub db: Connection,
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
    // A second Engine in the same process must not maintain a stale private cache.
    // DuckDB's own file lock already excludes other writer processes.
    _owner: Option<File>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let path = if path == Path::new(":memory:") {
            path.to_path_buf()
        } else if path.exists() {
            std::fs::canonicalize(path)?
        } else {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            std::fs::canonicalize(parent)?.join(
                path.file_name()
                    .ok_or_else(|| invalid("database path must name a file"))?,
            )
        };
        let owner = if path == Path::new(":memory:") {
            None
        } else {
            let mut lock_path = path.as_os_str().to_os_string();
            lock_path.push(".owner.lock");
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(lock_path)?;
            lock.try_lock()
                .map_err(|e| invalid(format!("database already owned or lock unavailable: {e}")))?;
            Some(lock)
        };
        let db = Connection::open(&path)?;
        db.execute_batch(&format!("CREATE TABLE IF NOT EXISTS state (
            singleton INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
            epoch UBIGINT NOT NULL, applied UBIGINT NOT NULL, next_seq UBIGINT NOT NULL,
            retry_generation UBIGINT NOT NULL);
            INSERT INTO state SELECT 1, {SCHEMA_VERSION}, 0, 0, 1, 0
                WHERE NOT EXISTS (SELECT 1 FROM state);
            CREATE TABLE IF NOT EXISTS {retries_0};
            CREATE TABLE IF NOT EXISTS {retries_1};
            -- Payloads are deleted once applied.
            CREATE TABLE IF NOT EXISTS pending (seq UBIGINT NOT NULL, payload VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS stream_kinds (stream VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS plans (id VARCHAR PRIMARY KEY, digest VARCHAR NOT NULL);
            -- Provenance, by epoch: the applied frontier, every activated plan,
            -- and each operator that invoked its function. Append-only.
            CREATE TABLE IF NOT EXISTS epochs (epoch UBIGINT NOT NULL, applied UBIGINT NOT NULL);
            CREATE TABLE IF NOT EXISTS activations (epoch UBIGINT NOT NULL, plan VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS executions (
                epoch UBIGINT NOT NULL, operator VARCHAR NOT NULL, version VARCHAR NOT NULL,
                groups UBIGINT NOT NULL, changed_rows UBIGINT NOT NULL);
            CREATE TABLE IF NOT EXISTS definitions (id VARCHAR, version VARCHAR, digest VARCHAR NOT NULL, PRIMARY KEY(id, version));
            -- Append-only in (epoch, ordinal) order by the single writer, so no key
            -- index is needed: zone maps prune cursor reads on the sorted epochs.
            CREATE TABLE IF NOT EXISTS changes (
                epoch UBIGINT NOT NULL, ordinal UBIGINT NOT NULL, weight TINYINT NOT NULL,
                stream VARCHAR NOT NULL, event_time BIGINT NOT NULL, sample BIGINT NOT NULL,
                value DOUBLE NOT NULL, quality UINTEGER NOT NULL, revision UBIGINT NOT NULL);
            -- Each version of a reading is current from since_epoch until until_epoch
            -- (exclusive; NULL while current): the key's next change ends it.
            CREATE OR REPLACE VIEW versions AS
            SELECT stream, event_time, sample, value, quality, revision, since_epoch, until_epoch
            FROM (SELECT *, epoch AS since_epoch, lead(epoch) OVER (
                    PARTITION BY stream, event_time, sample ORDER BY epoch, ordinal) AS until_epoch
                  FROM changes)
            WHERE weight = 1;
            CREATE OR REPLACE VIEW readings AS
            SELECT * EXCLUDE (until_epoch) FROM versions WHERE until_epoch IS NULL;",
            retries_0 = retries(0), retries_1 = retries(1)))?;
        let (version, epoch, applied, next_seq, retry_generation): (u32, u64, u64, u64, u64) = db
            .query_row(
            "SELECT schema_version, epoch, applied, next_seq, retry_generation
                 FROM state WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        if version != SCHEMA_VERSION {
            return Err(invalid("unsupported database schema"));
        }
        let mut retries = [RetryIndex::new(), RetryIndex::new()];
        let mut retry_count = 0;
        for (table, index) in retries.iter_mut().enumerate() {
            let mut statement = db.prepare(&format!(
                "SELECT source, request_id, seq, digest FROM retries_{table}"
            ))?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let digest: Vec<u8> = row.get(3)?;
                let digest = digest
                    .try_into()
                    .map_err(|_| invalid("retry digest must be 16 bytes"))?;
                index
                    .entry(row.get(0)?)
                    .or_default()
                    .insert(row.get(1)?, (row.get(2)?, digest));
                if table as u64 == retry_generation % 2 {
                    retry_count += 1;
                }
            }
        }
        let mut snapshot = Snapshot {
            epoch,
            applied,
            ..Snapshot::default()
        };
        if let Some(plan) = load_plan(&db, epoch)? {
            snapshot.set_plan(Arc::new(plan))?;
        }
        {
            let mut statement = db.prepare(
                "SELECT stream, event_time, sample, value, quality, revision FROM readings",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                snapshot.put(reading_at(row, 0)?);
            }
        }
        let mut kinds = HashMap::new();
        {
            let mut statement = db.prepare("SELECT stream, kind FROM stream_kinds")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let kind = match row.get::<_, String>(1)?.as_str() {
                    "source" => "source",
                    "derived" => "derived",
                    other => return Err(invalid(format!("unknown stream kind {other}"))),
                };
                kinds.insert(row.get(0)?, kind);
            }
        }
        Ok(Self {
            db,
            snapshot,
            kinds,
            next_seq,
            retry_generation,
            retries,
            retry_count,
            _owner: owner,
        })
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
            return Err(Error::Capacity("request bytes".into()));
        }
        let sequence = self.next_seq;
        if sequence - self.snapshot.applied > limits.max_pending_requests as u64 {
            return Err(Error::Capacity("pending requests".into()));
        }
        let next = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("inbox sequence overflow"))?;
        let tx = self.db.transaction()?;
        let kinds = &self.kinds;
        // Streams first seen in this request; cached only after commit.
        let mut reserved: HashMap<String, &'static str> = HashMap::new();
        let mut reserve = |stream: &str, kind: &'static str| -> Result<()> {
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
        };
        match request {
            Request::Mutations { mutations } => {
                for mutation in mutations {
                    reserve(&mutation.key().stream, "source")?;
                }
            }
            Request::Activate { plan } => {
                ensure_immutable(
                    &tx,
                    "plans",
                    &[&plan.id],
                    &digest(&serde_json::to_vec(plan)?),
                    "plan ID is immutable; use a new ID",
                )?;
                for operator in &plan.operators {
                    ensure_immutable(
                        &tx,
                        "definitions",
                        &[&operator.id, &operator.version],
                        // Inputs may change under one version; see plan::definition.
                        &digest(&serde_json::to_vec(&crate::plan::definition(operator))?),
                        "operator version is immutable; use a new version",
                    )?;
                    for stream in operator.outputs.values() {
                        reserve(stream, "derived")?;
                    }
                }
            }
        }
        if !reserved.is_empty() {
            let mut insert = tx.prepare("INSERT INTO stream_kinds VALUES (?, ?)")?;
            for (stream, kind) in &reserved {
                insert.execute(params![stream, kind])?;
            }
        }
        let (mut generation, mut count) = (self.retry_generation, self.retry_count);
        if count >= limits.retry_window {
            generation += 1;
            tx.execute_batch(&format!(
                "DROP TABLE retries_{}; CREATE TABLE {};",
                generation % 2,
                retries(generation)
            ))?;
            tx.execute(
                "UPDATE state SET retry_generation=? WHERE singleton=1",
                [generation],
            )?;
            count = 0;
        }
        tx.execute(
            &format!("INSERT INTO retries_{} VALUES (?, ?, ?, ?)", generation % 2),
            params![sequence, source, request_id, &hash[..]],
        )?;
        tx.execute(
            "INSERT INTO pending VALUES (?, ?)",
            params![sequence, payload],
        )?;
        tx.execute("UPDATE state SET next_seq=? WHERE singleton=1", [next])?;
        tx.commit()?;
        self.kinds.extend(reserved);
        self.next_seq = next;
        let index = &mut self.retries[(generation % 2) as usize];
        if generation != self.retry_generation {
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
        let mut statement = self
            .db
            .prepare_cached("SELECT seq, payload FROM pending WHERE seq>? ORDER BY seq LIMIT ?")?;
        let mut rows = statement.query(params![self.snapshot.applied, limit as u64])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            let payload: String = row.get(1)?;
            result.push((row.get(0)?, serde_json::from_str(&payload)?));
        }
        Ok(result)
    }

    pub fn publish(
        &mut self,
        snapshot: Snapshot,
        changes: &[Change],
        executions: &[Execution],
        activated: bool,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        // Rows are written in bulk: a statement per row dominated epoch time.
        let mut log = tx.appender("changes")?;
        for change in changes {
            let row = &change.row;
            log.append_row(params![
                change.epoch,
                change.ordinal,
                change.weight,
                row.key.stream,
                row.key.time,
                row.key.sample,
                row.data.value,
                row.data.quality,
                row.revision
            ])?;
        }
        log.flush()?;
        drop(log);
        tx.execute("DELETE FROM pending WHERE seq<=?", [snapshot.applied])?;
        tx.execute(
            "INSERT INTO epochs VALUES (?, ?)",
            params![snapshot.epoch, snapshot.applied],
        )?;
        if activated && let Some(plan) = &snapshot.plan {
            tx.execute(
                "INSERT INTO activations VALUES (?, ?)",
                params![snapshot.epoch, serde_json::to_string(plan)?],
            )?;
        }
        // Operators with nothing to evaluate add no history.
        let mut ran = tx.appender("executions")?;
        for execution in executions.iter().filter(|e| e.groups > 0) {
            ran.append_row(params![
                snapshot.epoch,
                execution.operator,
                execution.version,
                execution.groups as u64,
                execution.changed_rows as u64
            ])?;
        }
        ran.flush()?;
        drop(ran);
        tx.execute(
            "UPDATE state SET epoch=?, applied=? WHERE singleton=1",
            params![snapshot.epoch, snapshot.applied],
        )?;
        // Used by recovery tests at the actual transaction boundary, after writes.
        before_commit()?;
        tx.commit()?;
        self.snapshot = snapshot;
        Ok(())
    }

    pub fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>> {
        // The redundant epoch>=? conjunct lets zone maps skip earlier epochs.
        let mut statement = self.db.prepare_cached(
            "SELECT epoch, ordinal, weight, stream, event_time, sample, value, quality, revision
             FROM changes WHERE epoch>=? AND (epoch>? OR ordinal>?)
             ORDER BY epoch, ordinal LIMIT ?",
        )?;
        let mut rows = statement.query(params![epoch, epoch, ordinal, limit as u64])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            result.push(Change {
                epoch: row.get(0)?,
                ordinal: row.get(1)?,
                weight: row.get(2)?,
                row: reading_at(row, 3)?,
            });
        }
        Ok(result)
    }

    pub fn epochs(&self, after: u64, limit: usize) -> Result<Vec<EpochRecord>> {
        let mut records = Vec::new();
        let mut statement = self
            .db
            .prepare("SELECT epoch, applied FROM epochs WHERE epoch>? ORDER BY epoch LIMIT ?")?;
        let mut rows = statement.query(params![after, limit as u64])?;
        while let Some(row) = rows.next()? {
            records.push(EpochRecord {
                epoch: row.get(0)?,
                applied_through: row.get(1)?,
                activated: None,
                executions: Vec::new(),
            });
        }
        let Some(last) = records.last().map(|record| record.epoch) else {
            return Ok(records);
        };
        // Epochs are contiguous from 1, so a record's index follows from its epoch.
        let first = records[0].epoch;
        let index = |epoch: u64| (epoch - first) as usize;
        let mut statement = self
            .db
            .prepare("SELECT epoch, plan FROM activations WHERE epoch BETWEEN ? AND ?")?;
        let mut rows = statement.query(params![first, last])?;
        while let Some(row) = rows.next()? {
            let plan: String = row.get(1)?;
            records[index(row.get(0)?)].activated = Some(Activation {
                digest: digest(plan.as_bytes()),
                plan: serde_json::from_str(&plan)?,
            });
        }
        let mut statement = self.db.prepare(
            "SELECT epoch, operator, version, groups, changed_rows FROM executions
             WHERE epoch BETWEEN ? AND ? ORDER BY epoch, operator",
        )?;
        let mut rows = statement.query(params![first, last])?;
        while let Some(row) = rows.next()? {
            records[index(row.get(0)?)].executions.push(Execution {
                operator: row.get(1)?,
                version: row.get(2)?,
                groups: row.get::<_, u64>(3)? as usize,
                changed_rows: row.get::<_, u64>(4)? as usize,
            });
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
        let Some(plan) = load_plan(&self.db, epoch)? else {
            return Ok(None);
        };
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
        let mut sql = format!(
            "SELECT stream, event_time, sample, value, quality, revision, since_epoch, until_epoch
             FROM versions WHERE stream IN ({})",
            vec!["?"; streams.len()].join(", ")
        );
        let mut values: Vec<Sql> = streams.iter().map(|s| Sql::Text((*s).into())).collect();
        if let Some(start) = range.start {
            sql += " AND event_time >= ?";
            values.push(Sql::BigInt(start));
        }
        if let Some(end) = range.end {
            sql += " AND event_time < ?";
            values.push(Sql::BigInt(end));
        }
        if let Some(epoch) = at {
            sql += " AND since_epoch <= ? AND (until_epoch IS NULL OR until_epoch > ?)";
            values.extend([Sql::UBigInt(epoch), Sql::UBigInt(epoch)]);
        }
        let order = if range.descending { "DESC" } else { "ASC" };
        sql += &format!(" ORDER BY stream, event_time {order}, sample {order}, since_epoch");
        if range.limit < usize::MAX {
            sql += &format!(" LIMIT {}", range.limit);
        }
        let mut statement = self.db.prepare(&sql)?;
        let mut rows = statement.query(params_from_iter(values))?;
        let mut versions = Vec::new();
        while let Some(row) = rows.next()? {
            versions.push(Version {
                reading: reading_at(row, 0)?,
                since_epoch: row.get(6)?,
                until_epoch: row.get(7)?,
            });
        }
        Ok(versions)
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
