use super::*;
use ::duckdb::{Connection, OptionalExt, Transaction, params, params_from_iter};
use std::{
    fs::{File, OpenOptions},
    path::PathBuf,
};

// DuckDB reclaims deleted rows only in tables without an index, so the log
// tables have none, and retry generations are emptied
// by dropping and recreating their table.
mod log;

fn retries(generation: u64) -> String {
    format!(
        "retries_{} (seq UBIGINT NOT NULL, source VARCHAR NOT NULL, request_id VARCHAR NOT NULL,
            digest BLOB NOT NULL)",
        generation % 2
    )
}

/// Records each digest, rejecting a different earlier one.
fn ensure_immutable(tx: &Transaction<'_>, immutables: &[Immutable]) -> Result<()> {
    for immutable in immutables {
        let key = &immutable.key;
        let columns = ["id", "version"][..key.len()]
            .iter()
            .map(|c| format!("{c}=?"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let existing: Option<String> = tx
            .query_row(
                &format!("SELECT digest FROM {} WHERE {columns}", immutable.table),
                params_from_iter(key),
                |r| r.get(0),
            )
            .optional()?;
        match existing {
            Some(previous) if previous != immutable.digest => {
                return Err(invalid(immutable.message));
            }
            Some(_) => {}
            None => {
                let values = vec!["?"; key.len() + 1].join(", ");
                tx.execute(
                    &format!("INSERT INTO {} VALUES ({values})", immutable.table),
                    params_from_iter(key.iter().chain([&immutable.digest])),
                )?;
            }
        }
    }
    Ok(())
}

struct DirectoryEntry {
    stream: String,
    day: i64,
    file: String,
    summary: String,
    staged_epoch: Option<u64>,
}

pub(super) struct DuckDb {
    db: Connection,
    blocks: Option<PathBuf>,
    // A second Engine in the same process must not maintain a stale private cache.
    // DuckDB's own file lock already excludes other writer processes.
    _owner: Option<File>,
}

impl DuckDb {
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
        let blocks = owner.as_ref().map(|_| {
            let mut directory = path.as_os_str().to_os_string();
            directory.push(".blocks");
            PathBuf::from(directory)
        });
        Ok(Self {
            db: Connection::open(&path)?,
            blocks,
            _owner: owner,
        })
    }

    fn block_directory(&self) -> Result<Vec<DirectoryEntry>> {
        let mut statement = self.db.prepare(
            "SELECT stream, day, file, summary, NULL::UBIGINT AS staged_epoch FROM block_directory
             UNION ALL SELECT stream, day, file, summary, epoch FROM staged_blocks
             ORDER BY staged_epoch NULLS FIRST, stream, day",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(DirectoryEntry {
                stream: row.get(0)?,
                day: row.get(1)?,
                file: row.get(2)?,
                summary: row.get(3)?,
                staged_epoch: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<::duckdb::Result<_>>()?)
    }

    fn remove_orphan_blocks(&self, entries: &[DirectoryEntry]) -> Result<()> {
        let Some(directory) = self.blocks.as_ref().filter(|path| path.is_dir()) else {
            return Ok(());
        };
        let live: BTreeSet<_> = entries.iter().map(|entry| entry.file.as_str()).collect();
        for entry in directory.read_dir()? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str()
                && seal::managed_block(name)
                && !live.contains(name)
                && entry.file_type()?.is_file()
            {
                archive::retire(&entry.path())?;
            }
        }
        archive::prune_leases();
        Ok(())
    }

    fn read_archive(
        &self,
        entries: Vec<DirectoryEntry>,
        sealed: u64,
        published: u64,
    ) -> Result<Archive> {
        let mut archive = Archive {
            sealed,
            ..Archive::default()
        };
        for entry in entries {
            let directory = self
                .blocks
                .as_ref()
                .ok_or_else(|| invalid("missing block directory"))?;
            if !seal::managed_block(&entry.file) {
                return Err(invalid("invalid block file name"));
            }
            let path = directory.join(&entry.file);
            let summary: archive::BlockSummary = serde_json::from_str(&entry.summary)?;
            if let Some(epoch) = entry.staged_epoch {
                if epoch <= sealed || epoch > published || summary.last_epoch != epoch {
                    return Err(invalid("invalid staged block epoch"));
                }
                summary.check(entry.day, epoch)?;
                let block =
                    archive::SealedBlock::new(path, archive.cache.clone(), entry.day, summary);
                archive.add_staged(&entry.stream, entry.day, epoch, block);
            } else {
                summary.check(entry.day, sealed)?;
                archive.add(&entry.stream, entry.day, path, summary);
            }
        }
        Ok(archive)
    }

    /// Feed rows in scan order, or with `ORDER BY` when `ordered`; None if
    /// the scan returned rows out of (epoch, ordinal) order.
    fn replay_scan(
        &self,
        archive: Archive,
        published: u64,
        ordered: bool,
    ) -> Result<Option<Replayed>> {
        use ::duckdb::arrow::{
            array::{Array, AsArray},
            datatypes::{Float64Type, Int64Type, UInt32Type, UInt64Type},
        };
        let sealed = archive.sealed;
        let mut feed = Replay {
            archive,
            ..Replay::default()
        };
        if feed.archive.staged.is_empty() {
            let mut statement = self
                .db
                .prepare("SELECT stream, count(*) FROM derived_versions GROUP BY stream")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let count: u64 = row.get(1)?;
                feed.reserve(row.get(0)?, count as usize);
            }
        }
        let order = if ordered {
            " ORDER BY epoch, ordinal"
        } else {
            ""
        };
        let sql = format!(
            "SELECT epoch, ordinal, stream, event_time, sample, value, text, quality,
                revision FROM derived_versions{order}"
        );
        // Streamed: a materialized result would hold all of history again.
        let mut statement = self.db.prepare(&sql)?;
        for batch in statement.stream_arrow([])? {
            let batch = batch?;
            let column = |i: usize| batch.column(i).as_ref();
            let (epoch, ordinal) = (
                column(0).as_primitive::<UInt64Type>(),
                column(1).as_primitive::<UInt64Type>(),
            );
            let stream = column(2)
                .as_string_opt::<i32>()
                .ok_or_else(|| invalid("unexpected stream column type"))?;
            let (time, sample) = (
                column(3).as_primitive::<Int64Type>(),
                column(4).as_primitive::<Int64Type>(),
            );
            let value = column(5).as_primitive::<Float64Type>();
            let text = column(6)
                .as_string_opt::<i32>()
                .ok_or_else(|| invalid("unexpected text column type"))?;
            let quality = column(7).as_primitive::<UInt32Type>();
            let revision = column(8).as_primitive::<UInt64Type>();
            for i in 0..batch.num_rows() {
                if epoch.value(i) <= sealed || epoch.value(i) > published {
                    return Err(invalid("derived version outside the unsealed epoch range"));
                }
                if !feed.advance(epoch.value(i), ordinal.value(i)) {
                    return Ok(None);
                }
                let slot = (time.value(i), sample.value(i));
                let stream = stream.value(i);
                if feed.archive.staged_through(stream, model::bucket(slot)) >= epoch.value(i) {
                    continue;
                }
                let row = if revision.is_valid(i) {
                    Some(model::Row {
                        data: Value {
                            value: scalar(
                                value.is_valid(i).then(|| value.value(i)),
                                text.is_valid(i).then(|| text.value(i).to_owned()),
                            )?,
                            quality: quality.value(i),
                        },
                        revision: revision.value(i),
                    })
                } else {
                    None
                };
                feed.record(stream, slot, epoch.value(i), row)?;
            }
        }
        Ok(Some(feed.finish()?))
    }
}

impl Backend for DuckDb {
    fn state(&mut self) -> Result<State> {
        let tx = self.db.transaction()?;
        tx.execute_batch(&format!("CREATE TABLE IF NOT EXISTS state (
            singleton INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
            epoch UBIGINT NOT NULL, applied UBIGINT NOT NULL, next_seq UBIGINT NOT NULL,
            retry_generation UBIGINT NOT NULL);
            INSERT INTO state SELECT 1, {DUCKDB_SCHEMA_VERSION}, 0, 0, 1, 0
                WHERE NOT EXISTS (SELECT 1 FROM state);
            CREATE TABLE IF NOT EXISTS {retries_0};
            CREATE TABLE IF NOT EXISTS {retries_1};
            -- Requests are retained until the seal covering their publication.
            CREATE TABLE IF NOT EXISTS request_log (
                seq UBIGINT NOT NULL, source VARCHAR NOT NULL, request_id VARCHAR NOT NULL,
                mutation_count UBIGINT NOT NULL, activation VARCHAR, refresh VARCHAR,
                payload_bytes UBIGINT NOT NULL);
            CREATE TABLE IF NOT EXISTS request_mutations (
                seq UBIGINT NOT NULL, ordinal UBIGINT NOT NULL, op TINYINT NOT NULL,
                stream VARCHAR NOT NULL, event_time BIGINT, sample BIGINT, end_time BIGINT,
                value DOUBLE, text VARCHAR, quality UINTEGER);
            CREATE TABLE IF NOT EXISTS stream_kinds (stream VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS plans (id VARCHAR PRIMARY KEY, digest VARCHAR NOT NULL);
            -- Provenance, by epoch: the applied frontier, every activated plan,
            -- and each operator that invoked its function. Append-only.
            CREATE TABLE IF NOT EXISTS epochs (epoch UBIGINT NOT NULL, applied UBIGINT NOT NULL);
            CREATE TABLE IF NOT EXISTS activations (epoch UBIGINT NOT NULL, plan VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS operator_failures (epoch UBIGINT NOT NULL, failures VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS cached_states (epoch UBIGINT NOT NULL, state VARCHAR NOT NULL);
            CREATE TABLE IF NOT EXISTS executions (
                epoch UBIGINT NOT NULL, operator VARCHAR NOT NULL, version VARCHAR NOT NULL,
                groups UBIGINT NOT NULL, changed_rows UBIGINT NOT NULL);
            CREATE TABLE IF NOT EXISTS definitions (id VARCHAR, version VARCHAR, digest VARCHAR NOT NULL, PRIMARY KEY(id, version));
            CREATE TABLE IF NOT EXISTS block_directory (
                stream VARCHAR NOT NULL, day BIGINT NOT NULL, file VARCHAR NOT NULL,
                summary VARCHAR NOT NULL, PRIMARY KEY (stream, day));
            CREATE TABLE IF NOT EXISTS staged_blocks (
                epoch UBIGINT NOT NULL, stream VARCHAR NOT NULL, day BIGINT NOT NULL,
                file VARCHAR NOT NULL, summary VARCHAR NOT NULL,
                PRIMARY KEY (epoch, stream, day));
            CREATE TABLE IF NOT EXISTS sealed (
                singleton INTEGER PRIMARY KEY, epoch UBIGINT NOT NULL);
            INSERT INTO sealed SELECT 1, 0 WHERE NOT EXISTS (SELECT 1 FROM sealed);
            -- Append-only in (epoch, ordinal) order by the single writer, so no key
            -- index is needed: zone maps prune cursor reads on the sorted epochs.
            CREATE TABLE IF NOT EXISTS derived_versions (
                epoch UBIGINT NOT NULL, ordinal UBIGINT NOT NULL,
                stream VARCHAR NOT NULL, event_time BIGINT NOT NULL, sample BIGINT NOT NULL,
                -- A null revision is a tombstone.
                value DOUBLE, text VARCHAR, quality UINTEGER, revision UBIGINT);",
            retries_0 = retries(0), retries_1 = retries(1)))?;
        let (schema_version, state) = tx.query_row(
            "SELECT schema_version, epoch, applied, next_seq, retry_generation
             FROM state WHERE singleton=1",
            [],
            |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    State {
                        epoch: r.get(1)?,
                        applied: r.get(2)?,
                        next_seq: r.get(3)?,
                        retry_generation: r.get(4)?,
                    },
                ))
            },
        )?;
        if schema_version != DUCKDB_SCHEMA_VERSION {
            return Err(invalid("unsupported DuckDB database schema"));
        }
        tx.commit()?;
        Ok(state)
    }

    fn retries(&self, table: u64) -> Result<Vec<RetryRow>> {
        let mut statement = self.db.prepare(&format!(
            "SELECT source, request_id, seq, digest FROM retries_{table}"
        ))?;
        let rows = statement.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        Ok(rows.collect::<::duckdb::Result<_>>()?)
    }

    fn kinds(&self) -> Result<Vec<(String, String)>> {
        let mut statement = self.db.prepare("SELECT stream, kind FROM stream_kinds")?;
        let rows = statement.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<::duckdb::Result<_>>()?)
    }

    fn plan(&self, epoch: u64) -> Result<Option<String>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT plan FROM activations WHERE epoch<=? ORDER BY epoch DESC LIMIT 1",
            )?
            .query_row([epoch], |r| r.get(0))
            .optional()?)
    }

    fn failures(&self, epoch: u64) -> Result<Option<String>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT failures FROM operator_failures WHERE epoch<=? ORDER BY epoch DESC LIMIT 1",
            )?
            .query_row([epoch], |r| r.get(0))
            .optional()?)
    }

    fn cached(&self, epoch: u64) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row(
                "SELECT state FROM cached_states WHERE epoch<=? ORDER BY epoch DESC LIMIT 1",
                [epoch],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn pending_refresh(&self, applied: u64) -> Result<Option<(u64, String)>> {
        let mut statement = self.db.prepare(
            "SELECT seq, refresh FROM request_log WHERE seq>? AND refresh IS NOT NULL ORDER BY seq LIMIT 2",
        )?;
        let mut rows = statement.query([applied])?;
        let pending = if let Some(row) = rows.next()? {
            Some((row.get(0)?, row.get(1)?))
        } else {
            None
        };
        if rows.next()?.is_some() {
            return Err(invalid("more than one cached refresh is pending"));
        }
        Ok(pending)
    }

    fn replay(&self) -> Result<Replayed> {
        let (published, applied, sealed): (u64, u64, u64) = self.db.query_row(
            "SELECT state.epoch, state.applied, sealed.epoch
             FROM state JOIN sealed USING (singleton) WHERE state.singleton=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        if sealed > published {
            return Err(invalid(
                "invalid sealed epoch for database schema and published frontier",
            ));
        }
        let entries = self.block_directory()?;
        self.remove_orphan_blocks(&entries)?;
        let archive = self.read_archive(entries, sealed, published)?;
        // The single writer appends in (epoch, ordinal) order. Sort only if
        // a scan of the unsealed changes returns them out of order.
        let replayed = match self.replay_scan(archive.clone(), published, false)? {
            Some(replayed) => replayed,
            None => self
                .replay_scan(archive, published, true)?
                .ok_or_else(|| invalid("derived versions have duplicate positions"))?,
        };
        self.replay_sources(replayed, published, applied)
    }

    fn sealed_epoch(&self) -> Result<u64> {
        Ok(self
            .db
            .query_row("SELECT epoch FROM sealed WHERE singleton=1", [], |row| {
                row.get(0)
            })?)
    }

    fn seal_directory(&self) -> Option<&Path> {
        self.blocks.as_deref()
    }

    fn install_seal(
        &mut self,
        seal: &mut PreparedSeal,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Vec<String>> {
        let tx = self.db.transaction()?;
        let mut retired = Vec::new();
        for (stream, day, file, summary) in &seal.files {
            if let Some(old) = tx
                .query_row(
                    "SELECT file FROM block_directory WHERE stream=? AND day=?",
                    params![stream, day],
                    |row| row.get(0),
                )
                .optional()?
            {
                retired.push(old);
            }
            let name = file
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| invalid("invalid block file name"))?;
            tx.execute(
                "INSERT INTO block_directory (stream, day, file, summary) VALUES (?, ?, ?, ?)
                 ON CONFLICT (stream, day) DO UPDATE SET file=excluded.file, summary=excluded.summary",
                params![stream, day, name, serde_json::to_string(summary)?],
            )?;
        }
        tx.execute("UPDATE sealed SET epoch=? WHERE singleton=1", [seal.epoch])?;
        tx.execute("DELETE FROM derived_versions WHERE epoch<=?", [seal.epoch])?;
        {
            let mut statement = tx.prepare("SELECT file FROM staged_blocks WHERE epoch<=?")?;
            let files = statement.query_map([seal.epoch], |row| row.get::<_, String>(0))?;
            retired.extend(files.collect::<::duckdb::Result<Vec<_>>>()?);
        }
        tx.execute("DELETE FROM staged_blocks WHERE epoch<=?", [seal.epoch])?;
        log::trim_requests(&tx, seal.applied)?;
        before_commit()?;
        for (_, _, file, _) in &mut seal.files {
            // Keep the files even if COMMIT returns an ambiguous failure.
            // The next open removes files outside the durable catalog.
            file.disable_cleanup(true);
        }
        tx.commit()?;
        Ok(retired)
    }

    fn check(&mut self, immutables: &[Immutable]) -> Result<()> {
        // Dropping the transaction rolls back the definitions it recorded.
        ensure_immutable(&self.db.transaction()?, immutables)
    }

    fn admit(&mut self, admissions: &[Admission<'_>]) -> Result<()> {
        let tx = self.db.transaction()?;
        for admission in admissions {
            ensure_immutable(&tx, &admission.immutables)?;
            if !admission.kinds.is_empty() {
                let mut insert = tx.prepare("INSERT INTO stream_kinds VALUES (?, ?)")?;
                for (stream, kind) in &admission.kinds {
                    insert.execute(params![stream, kind])?;
                }
            }
            let generation = admission.generation;
            if admission.rotated {
                tx.execute_batch(&format!(
                    "DROP TABLE retries_{}; CREATE TABLE {};",
                    generation % 2,
                    retries(generation)
                ))?;
                tx.execute(
                    "UPDATE state SET retry_generation=? WHERE singleton=1",
                    [generation],
                )?;
            }
            // Not prepared once: a rotation recreates the table.
            tx.execute(
                &format!("INSERT INTO retries_{} VALUES (?, ?, ?, ?)", generation % 2),
                params![
                    admission.sequence,
                    admission.source,
                    admission.request_id,
                    &admission.hash[..]
                ],
            )?;
        }
        log::append_requests(&tx, admissions)?;
        let last = admissions.last().expect("admissions are nonempty");
        tx.execute(
            "UPDATE state SET next_seq=? WHERE singleton=1",
            [last.sequence + 1],
        )?;
        tx.commit()?;
        Ok(())
    }

    fn pending(&self, after: u64, rows: usize) -> Result<Vec<LoggedRequest>> {
        self.read_requests(after, after.saturating_add(rows as u64))
    }

    fn last_activation(&self, after: u64) -> Result<Option<u64>> {
        let mut statement = self.db.prepare_cached(
            "SELECT max(seq) FROM request_log WHERE seq>? AND activation IS NOT NULL",
        )?;
        Ok(statement.query_row(params![after], |r| r.get(0))?)
    }

    fn publish(
        &mut self,
        publication: &mut Publication<'_>,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        // Rows are written in bulk: a statement per row dominated epoch time.
        let mut log = tx.appender("derived_versions")?;
        for key_changes in publication.changes.chunk_by(|a, b| a.row.key == b.row.key) {
            let change = key_changes.last().expect("key has a net change");
            let row = &change.row;
            if publication.kinds.get(&row.key.stream) == Some(&"source") {
                continue;
            }
            let present = change.weight > 0;
            log.append_row(params![
                change.epoch,
                change.ordinal,
                row.key.stream,
                row.key.time,
                row.key.sample,
                present.then(|| row.data.value.number()).flatten(),
                present.then(|| row.data.value.text()).flatten(),
                present.then_some(row.data.quality),
                present.then_some(row.revision),
            ])?;
        }
        log.flush()?;
        drop(log);
        for block in publication.staged.iter() {
            let name = block
                .file
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| invalid("invalid staged block file name"))?;
            tx.execute(
                "INSERT INTO staged_blocks VALUES (?, ?, ?, ?, ?)",
                params![
                    publication.epoch,
                    block.stream,
                    block.day,
                    name,
                    serde_json::to_string(&block.summary)?
                ],
            )?;
        }
        if self.blocks.is_none() {
            log::trim_requests(&tx, publication.applied)?;
        }
        tx.execute(
            "INSERT INTO epochs VALUES (?, ?)",
            params![publication.epoch, publication.applied],
        )?;
        if let Some(failures) = &publication.failures {
            tx.execute(
                "INSERT INTO operator_failures VALUES (?, ?)",
                params![publication.epoch, failures],
            )?;
        }
        if let Some(cached) = &publication.cached {
            tx.execute(
                "INSERT INTO cached_states VALUES (?, ?)",
                params![publication.epoch, cached],
            )?;
        }
        if let Some(plan) = &publication.activated {
            tx.execute(
                "INSERT INTO activations VALUES (?, ?)",
                params![publication.epoch, plan],
            )?;
        }
        let mut ran = tx.appender("executions")?;
        for execution in &publication.executions {
            ran.append_row(params![
                publication.epoch,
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
            params![publication.epoch, publication.applied],
        )?;
        before_commit()?;
        for block in publication.staged.iter_mut() {
            // An ambiguous commit must leave every referenced file available.
            block.file.disable_cleanup(true);
        }
        tx.commit()?;
        Ok(())
    }

    fn epochs(&self, after: u64, rows: usize) -> Result<Vec<(u64, u64)>> {
        let mut statement = self
            .db
            .prepare("SELECT epoch, applied FROM epochs WHERE epoch>? ORDER BY epoch LIMIT ?")?;
        let rows =
            statement.query_map(params![after, limit(rows)], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<::duckdb::Result<_>>()?)
    }

    fn epoch_of(&self, sequence: u64) -> Result<Option<u64>> {
        // Both columns only grow, so the least applied frontier past
        // `sequence` belongs to the earliest such epoch.
        let mut statement = self
            .db
            .prepare("SELECT epoch FROM epochs WHERE applied>=? ORDER BY applied LIMIT 1")?;
        let mut rows = statement.query_map(params![sequence], |r| r.get(0))?;
        Ok(rows.next().transpose()?)
    }

    fn activations(&self, first: u64, last: u64) -> Result<Vec<(u64, String)>> {
        let mut statement = self
            .db
            .prepare("SELECT epoch, plan FROM activations WHERE epoch BETWEEN ? AND ?")?;
        let rows = statement.query_map(params![first, last], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<::duckdb::Result<_>>()?)
    }

    fn executions(&self, first: u64, last: u64) -> Result<Vec<(u64, Execution)>> {
        let mut statement = self.db.prepare(
            "SELECT epoch, operator, version, groups, changed_rows FROM executions
             WHERE epoch BETWEEN ? AND ? ORDER BY epoch, operator",
        )?;
        let rows = statement.query_map(params![first, last], |row| {
            Ok((
                row.get(0)?,
                Execution {
                    operator: row.get(1)?,
                    version: row.get(2)?,
                    groups: row.get::<_, u64>(3)? as usize,
                    changed_rows: row.get::<_, u64>(4)? as usize,
                },
            ))
        })?;
        Ok(rows.collect::<::duckdb::Result<_>>()?)
    }
}
