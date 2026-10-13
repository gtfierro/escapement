use crate::{
    graph::{lineage_triples, plan_triples},
    plan::digest,
    *,
};
use duckdb::{Connection, OptionalExt, params};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    path::Path,
};

// DuckDB never reclaims or reuses space freed by DELETE; only dropping a table
// does. Queue tables are therefore rebuilt from their live rows once this many
// rows have been deleted, which bounds dead space at a small amortized cost.
const COMPACT_AFTER_DELETES: usize = 256;
const PENDING: &str = "pending (seq UBIGINT PRIMARY KEY, payload VARCHAR NOT NULL)";
const PROVENANCE: &str =
    "provenance (id UBIGINT PRIMARY KEY, epoch UBIGINT NOT NULL, triples VARCHAR NOT NULL)";

/// Replaces `table` with a copy holding only its live rows. Renaming an indexed
/// table trips a DuckDB internal assertion, so rows are copied out and back.
fn compact(db: &Connection, table: &str, schema: &str) -> Result<()> {
    db.execute_batch(&format!(
        "CREATE TEMP TABLE compacting AS SELECT * FROM {table};
         DROP TABLE {table};
         CREATE TABLE {schema};
         INSERT INTO {table} SELECT * FROM compacting;
         DROP TABLE compacting;"
    ))?;
    Ok(())
}

pub(crate) struct Store {
    pub db: Connection,
    pub snapshot: Snapshot,
    // Committed stream_kinds rows. Admission checks ownership here instead of
    // issuing a lookup per mutation; only this Store writes the table.
    kinds: HashMap<String, &'static str>,
    // Rows deleted from each queue table since it was last compacted.
    dead_pending: usize,
    dead_provenance: usize,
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
            epoch UBIGINT NOT NULL, applied UBIGINT NOT NULL, next_seq UBIGINT NOT NULL, plan VARCHAR,
            next_provenance UBIGINT NOT NULL);
            INSERT INTO state SELECT 1, 2, 0, 0, 1, NULL, 1 WHERE NOT EXISTS (SELECT 1 FROM state);
            -- Retry identities are permanent; payloads are deleted once applied.
            CREATE TABLE IF NOT EXISTS inbox (
                seq UBIGINT PRIMARY KEY, source VARCHAR NOT NULL, request_id VARCHAR NOT NULL,
                digest VARCHAR NOT NULL, UNIQUE(source, request_id));
            CREATE TABLE IF NOT EXISTS {PENDING};
            -- Keys are unique by construction (publish deletes every retracted key
            -- before inserting) and checked on load. A key index would be ~80% of
            -- this table and memory-resident, yet DuckDB never uses it for the
            -- staged DELETE ... USING join.
            CREATE TABLE IF NOT EXISTS readings (
                stream VARCHAR NOT NULL, event_time BIGINT NOT NULL, sample BIGINT NOT NULL,
                value DOUBLE NOT NULL, quality UINTEGER NOT NULL, revision UBIGINT NOT NULL);
            CREATE TABLE IF NOT EXISTS stream_kinds (stream VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS plans (id VARCHAR PRIMARY KEY, digest VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS definitions (id VARCHAR, version VARCHAR, digest VARCHAR NOT NULL, PRIMARY KEY(id, version));
            -- Append-only in (epoch, ordinal) order by the single writer, so no key
            -- index is needed: zone maps prune cursor reads on the sorted epochs.
            CREATE TABLE IF NOT EXISTS changes (
                epoch UBIGINT NOT NULL, ordinal UBIGINT NOT NULL, weight TINYINT NOT NULL,
                stream VARCHAR NOT NULL, event_time BIGINT NOT NULL, sample BIGINT NOT NULL,
                value DOUBLE NOT NULL, quality UINTEGER NOT NULL, revision UBIGINT NOT NULL);
            -- Outbox only: rows are deleted once the RDF projection acknowledges them.
            CREATE TABLE IF NOT EXISTS {PROVENANCE};
            CREATE TEMP TABLE staged_deletes (stream VARCHAR, event_time BIGINT, sample BIGINT);"))?;
        let (version, epoch, applied, plan): (u32, u64, u64, Option<String>) = db.query_row(
            "SELECT schema_version, epoch, applied, plan FROM state WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        if version != 2 {
            return Err(invalid("unsupported database schema"));
        }
        let mut snapshot = Snapshot {
            epoch,
            applied,
            plan: plan.map(|p| serde_json::from_str(&p)).transpose()?,
            ..Snapshot::default()
        };
        {
            let mut statement = db.prepare("SELECT stream, event_time, sample, value, quality, revision FROM readings ORDER BY stream, event_time, sample")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let key = Key {
                    stream: row.get(0)?,
                    time: row.get(1)?,
                    sample: row.get(2)?,
                };
                if snapshot.get(&key).is_some() {
                    return Err(invalid(format!("duplicate stored reading {key:?}")));
                }
                snapshot.put(Reading {
                    key,
                    data: Value {
                        value: row.get(3)?,
                        quality: row.get(4)?,
                    },
                    revision: row.get(5)?,
                });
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
            // Dead rows from earlier sessions are uncounted: compact on first use.
            dead_pending: COMPACT_AFTER_DELETES,
            dead_provenance: COMPACT_AFTER_DELETES,
            _owner: owner,
        })
    }

    pub fn submit(
        &mut self,
        source: &str,
        request_id: &str,
        request: &Request,
        limits: &Limits,
    ) -> Result<Receipt> {
        let payload = serde_json::to_string(request)?;
        let hash = digest(payload.as_bytes());
        let previous: Option<(u64, String)> = self
            .db
            .query_row(
                "SELECT seq, digest FROM inbox WHERE source=? AND request_id=?",
                params![source, request_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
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
        let (sequence, applied): (u64, u64) =
            self.db
                .query_row("SELECT next_seq, applied FROM state", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
        if sequence - applied > limits.max_pending_requests as u64 {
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
                let plan_digest = digest(&serde_json::to_vec(plan)?);
                let existing: Option<String> = tx
                    .query_row("SELECT digest FROM plans WHERE id=?", [&plan.id], |r| {
                        r.get(0)
                    })
                    .optional()?;
                if existing.is_some_and(|previous| previous != plan_digest) {
                    return Err(invalid("plan ID is immutable; use a new ID"));
                }
                tx.execute(
                    "INSERT INTO plans VALUES (?, ?) ON CONFLICT DO NOTHING",
                    params![plan.id, plan_digest],
                )?;
                for operator in &plan.operators {
                    let hash = digest(&serde_json::to_vec(operator)?);
                    let existing: Option<String> = tx
                        .query_row(
                            "SELECT digest FROM definitions WHERE id=? AND version=?",
                            params![operator.id, operator.version],
                            |r| r.get(0),
                        )
                        .optional()?;
                    if existing.is_some_and(|previous| previous != hash) {
                        return Err(invalid("operator version is immutable; use a new version"));
                    }
                    tx.execute(
                        "INSERT INTO definitions VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                        params![operator.id, operator.version, hash],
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
        tx.execute(
            "INSERT INTO inbox VALUES (?, ?, ?, ?)",
            params![sequence, source, request_id, hash],
        )?;
        tx.execute(
            "INSERT INTO pending VALUES (?, ?)",
            params![sequence, payload],
        )?;
        tx.execute("UPDATE state SET next_seq=? WHERE singleton=1", [next])?;
        tx.commit()?;
        self.kinds.extend(reserved);
        Ok(Receipt { sequence })
    }

    pub fn prefix(&self, limit: usize) -> Result<Vec<(u64, Request)>> {
        let mut statement = self
            .db
            .prepare("SELECT seq, payload FROM pending WHERE seq>? ORDER BY seq LIMIT ?")?;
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
        lineage: &[Lineage],
        plan_changed: bool,
        before_commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        // Compact before this transaction deletes anything: DuckDB asserts if a
        // table is dropped after rows were deleted from it in the same transaction.
        let mut dead_pending = self.dead_pending;
        if dead_pending >= COMPACT_AFTER_DELETES {
            compact(&tx, "pending", PENDING)?;
            dead_pending = 0;
        }
        // Rows are written in bulk: a statement per row dominated epoch time.
        // diff emits at most one retraction then one insertion per key, so
        // deleting every retracted key before inserting matches row order.
        if changes.iter().any(|change| change.weight == -1) {
            let mut staged = tx.appender_to_catalog_and_db("staged_deletes", "temp", "main")?;
            for change in changes.iter().filter(|change| change.weight == -1) {
                let key = &change.row.key;
                staged.append_row(params![key.stream, key.time, key.sample])?;
            }
            staged.flush()?;
            drop(staged);
            tx.execute_batch(
                "DELETE FROM readings USING staged_deletes d
                    WHERE readings.stream=d.stream AND readings.event_time=d.event_time
                    AND readings.sample=d.sample;
                 DELETE FROM staged_deletes;",
            )?;
        }
        let mut readings = tx.appender("readings")?;
        for change in changes.iter().filter(|change| change.weight != -1) {
            let key = &change.row.key;
            readings.append_row(params![
                key.stream,
                key.time,
                key.sample,
                change.row.data.value,
                change.row.data.quality,
                change.row.revision
            ])?;
        }
        readings.flush()?;
        drop(readings);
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
        dead_pending += tx.execute("DELETE FROM pending WHERE seq<=?", [snapshot.applied])?;
        // Acknowledged rows are deleted, so the next ID is kept in state.
        let mut outbox_id: u64 = tx.query_row(
            "SELECT next_provenance FROM state WHERE singleton=1",
            [],
            |r| r.get(0),
        )?;
        let mut provenance = tx.appender("provenance")?;
        let mut outbox = |triples: String| -> Result<()> {
            provenance.append_row(params![outbox_id, snapshot.epoch, triples])?;
            outbox_id = outbox_id
                .checked_add(1)
                .ok_or_else(|| invalid("outbox sequence overflow"))?;
            Ok(())
        };
        if plan_changed && let Some(plan) = &snapshot.plan {
            outbox(plan_triples(plan, snapshot.epoch)?)?;
        }
        // Plan triples already declare reads/writes; record only executions
        // that changed outputs, so idle operators add no graph volume.
        for record in lineage.iter().filter(|record| record.changed_rows > 0) {
            outbox(lineage_triples(
                record,
                snapshot.plan.as_ref().expect("lineage has active plan"),
            )?)?;
        }
        provenance.flush()?;
        drop(provenance);
        tx.execute(
            "UPDATE state SET epoch=?, applied=?, plan=?, next_provenance=? WHERE singleton=1",
            params![
                snapshot.epoch,
                snapshot.applied,
                snapshot
                    .plan
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?,
                outbox_id
            ],
        )?;
        // Used by recovery tests at the actual transaction boundary, after writes.
        before_commit()?;
        tx.commit()?;
        self.snapshot = snapshot;
        self.dead_pending = dead_pending;
        Ok(())
    }

    pub fn changes(&self, epoch: u64, ordinal: u64, limit: usize) -> Result<Vec<Change>> {
        // The redundant epoch>=? conjunct lets zone maps skip earlier epochs.
        let mut statement = self.db.prepare(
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
                row: Reading {
                    key: Key {
                        stream: row.get(3)?,
                        time: row.get(4)?,
                        sample: row.get(5)?,
                    },
                    data: Value {
                        value: row.get(6)?,
                        quality: row.get(7)?,
                    },
                    revision: row.get(8)?,
                },
            });
        }
        Ok(result)
    }

    pub fn provenance(&self, limit: usize) -> Result<Vec<ProvenanceRecord>> {
        let mut statement = self
            .db
            .prepare("SELECT id, epoch, triples FROM provenance ORDER BY id LIMIT ?")?;
        let mut rows = statement.query([limit as u64])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            result.push(ProvenanceRecord {
                id: row.get(0)?,
                epoch: row.get(1)?,
                triples: row.get(2)?,
            });
        }
        Ok(result)
    }

    pub fn ack_provenance(&mut self, id: u64) -> Result<()> {
        // Any issued ID is a valid cursor, so repeated acknowledgments are no-ops.
        let next: u64 = self.db.query_row(
            "SELECT next_provenance FROM state WHERE singleton=1",
            [],
            |r| r.get(0),
        )?;
        if id == 0 || id >= next {
            return Err(invalid("unknown provenance cursor"));
        }
        let tx = self.db.transaction()?;
        // As in publish, compaction must precede this transaction's delete.
        let mut dead = self.dead_provenance;
        if dead >= COMPACT_AFTER_DELETES {
            compact(&tx, "provenance", PROVENANCE)?;
            dead = 0;
        }
        dead += tx.execute("DELETE FROM provenance WHERE id<=?", [id])?;
        tx.commit()?;
        self.dead_provenance = dead;
        Ok(())
    }
}
