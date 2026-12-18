//! The storage interface on PostgreSQL, with TimescaleDB where it is
//! installed.

use crate::geometry::{Interval, IntervalSet, Time};
use crate::plan::{Active, InstanceId, Plan};
use crate::series::batch::{EdgeRow, Extent, Reading, Version};
use crate::series::{
    Catalog, Changes, Edge, End, Entry, Epoch, EpochRecord, Error, Module, NewStream, PlanHistory,
    Publication, Record, Records, Request, RequestId, Result, Sequence, Store, StreamId,
    StreamInfo, StreamKind, Streams, Value, Values, altering, changed_width, check_evaluated,
    check_plan_read, check_plan_versions, check_prune, check_publish, check_read, check_records,
    check_span, check_through, check_versions,
};
use crate::store::current::Current;
use crate::store::sql;
use crate::store::{
    Gate, Names, Options, POSTGRES_LAYOUT as LAYOUT, StoredBinding, active_at, bigint, binding_row,
    changed_sets, check_append_identities, dated, epoch_columns, epoch_of, epoch_row, forgotten,
    instance_row, lock, mismatched, pending_row, plan_changes, plan_moved, raced, record_row,
    seen_through, stored_plan, template_row, wrong_layout,
};
use postgres::binary_copy::{BinaryCopyInWriter, BinaryCopyOutIter, BinaryCopyOutRow};
use postgres::fallible_iterator::FallibleIterator;
use postgres::types::{ToSql, Type};
use postgres::{Client, GenericClient, NoTls, Transaction};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The advisory lock class held by the store's owner; the key is derived
/// from the database and schema.
const LOCK_CLASS: i32 = 0x4553_4341; // "ESCA"

/// How often, at most, publication recompresses the chunks that corrections
/// have left partly compressed.
const RECOMPRESS_EVERY: Duration = Duration::from_secs(3600);

/// Bits of TimescaleDB's chunk status.
const STATUS_COMPRESSED: i32 = 1;
const STATUS_PARTIAL: i32 = 8;

/// A store in a PostgreSQL schema.
///
/// The owner connection holds an advisory lock, so one engine at a time
/// publishes to a schema. Reads use their own connections. Any other client
/// may read the tables with SQL.
///
/// On plain PostgreSQL reads never wait for a publication. On TimescaleDB
/// they wait while the store compresses chunks, and while a publication
/// writes into compressed chunks: TimescaleDB 2.28 does not isolate either
/// from concurrent queries, which can miss a compressed batch of rows.
/// Clients reading the tables directly are not protected.
pub struct PostgresStore {
    url: String,
    schema: String,
    timescale: bool,
    owner: Mutex<Client>,
    /// The connection that appends to the log, so that appends never wait
    /// for a publication.
    logger: Mutex<Client>,
    pool: Mutex<Vec<Client>>,
    /// The schema's layout version, checked on open.
    layout: i32,
    published: AtomicU64,
    retention: AtomicU64,
    /// Reads share it; pruning, compression and publications that write
    /// into compressed chunks take it alone. Taken after `owner`.
    gate: Gate,
    /// The active plan and the streams, between the publications that
    /// change them.
    current: Current,
    run_gap: i64,
    compress_after: Option<i64>,
    /// When publication last recompressed partly compressed chunks.
    recompressed: Mutex<Option<Instant>>,
}

/// A chunk of `readings` or `history`.
struct Chunk {
    name: String,
    span: Interval,
    /// Compressed, perhaps only partly.
    compressed: bool,
    /// Compressed, with rows written since.
    partial: bool,
}

/// The engine's clock, in nanoseconds since 1970.
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A reader connection, returned to the pool when dropped.
struct Pooled<'a> {
    store: &'a PostgresStore,
    client: Option<Client>,
}

impl Pooled<'_> {
    fn client(&mut self) -> &mut Client {
        self.client.as_mut().expect("held until drop")
    }
}

impl Drop for Pooled<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.client.take()
            && !c.is_closed()
        {
            lock(&self.store.pool).push(c);
        }
    }
}

fn tables(timescale: bool, options: &Options) -> String {
    let mut ddl = String::from(
        "CREATE TABLE streams (id INTEGER PRIMARY KEY, name TEXT COLLATE \"C\" NOT NULL UNIQUE,
                               kind TEXT NOT NULL);
         CREATE TABLE readings (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                                value DOUBLE PRECISION, text TEXT, since BIGINT NOT NULL,
                                PRIMARY KEY (stream, event_time));
         CREATE TABLE history (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                               value DOUBLE PRECISION, text TEXT, since BIGINT NOT NULL,
                               until BIGINT NOT NULL);
         CREATE TABLE store_state (layout INTEGER NOT NULL, published BIGINT NOT NULL,
                                   retention BIGINT NOT NULL, applied BIGINT NOT NULL,
                                   evaluated BIGINT NOT NULL);
         -- The log: each request whose identity is kept, with its encoding
         -- until an epoch applies it. Appends write it and `log_state`;
         -- publications only clear payloads, so the two never change the same
         -- row.
         CREATE TABLE log (seq BIGINT PRIMARY KEY, source TEXT COLLATE \"C\" NOT NULL,
                           request_id TEXT COLLATE \"C\" NOT NULL, digest TEXT NOT NULL,
                           kind TEXT NOT NULL, payload BYTEA);
         CREATE INDEX log_identity ON log (source, request_id);
         -- One row: the last request appended.
         CREATE TABLE log_state (accepted BIGINT NOT NULL);
         -- One row per published epoch: the requests it applied, whether it
         -- activated a plan, what its publisher noted, and the cursor G as
         -- of it.
         CREATE TABLE epochs (epoch BIGINT PRIMARY KEY, first_request BIGINT,
                              last_request BIGINT, activated BOOLEAN NOT NULL,
                              committed BIGINT, report JSON, evaluated BIGINT NOT NULL);
         CREATE INDEX epochs_requests ON epochs (last_request);
         -- The bytes of each version of a module a plan names.
         CREATE TABLE modules (module TEXT COLLATE \"C\" NOT NULL, digest TEXT NOT NULL,
                               file TEXT NOT NULL, package BOOLEAN NOT NULL,
                               bytes BYTEA NOT NULL, PRIMARY KEY (module, digest));
         -- Opaque application catalog payloads, content-addressed by digest.
         CREATE TABLE catalogs (digest TEXT PRIMARY KEY, bytes BYTEA NOT NULL);
         -- The plan, each row with the epoch that added it and the one that
         -- ended it. JSON, not JSONB: JSONB rewrites numbers.
         CREATE TABLE templates (id TEXT COLLATE \"C\" NOT NULL, definition JSON NOT NULL,
                                 annotations JSON NOT NULL, since BIGINT NOT NULL,
                                 until BIGINT);
         CREATE TABLE instances (template TEXT COLLATE \"C\" NOT NULL,
                                 key TEXT COLLATE \"C\" NOT NULL, parameters JSON NOT NULL,
                                 outputs JSON NOT NULL, annotations JSON NOT NULL,
                                 since BIGINT NOT NULL, until BIGINT);
         CREATE TABLE bindings (template TEXT COLLATE \"C\" NOT NULL,
                                instance TEXT COLLATE \"C\" NOT NULL,
                                role TEXT COLLATE \"C\" NOT NULL, stream INTEGER NOT NULL,
                                valid_from BIGINT, valid_to BIGINT, context TEXT NOT NULL,
                                since BIGINT NOT NULL, until BIGINT);
         -- Maintenance records, versioned like the plan. `frontier` is NULL
         -- for a record with nothing built, and `error` for an instance
         -- whose own work has not failed.
         CREATE TABLE maintenance (template TEXT COLLATE \"C\" NOT NULL,
                                   instance TEXT COLLATE \"C\" NOT NULL,
                                   definition TEXT NOT NULL, reflects BIGINT NOT NULL,
                                   frontier BIGINT, error JSON, since BIGINT NOT NULL,
                                   until BIGINT);",
    );
    if timescale {
        let chunk = options.chunk_interval;
        ddl.push_str(&format!(
            "SELECT create_hypertable('readings', 'event_time',
                 chunk_time_interval => {chunk}::bigint, create_default_indexes => false);
             SELECT create_hypertable('history', 'event_time',
                 chunk_time_interval => {chunk}::bigint, create_default_indexes => false);
             ALTER TABLE readings SET (timescaledb.compress,
                 timescaledb.compress_segmentby = 'stream',
                 timescaledb.compress_orderby = 'event_time');
             ALTER TABLE history SET (timescaledb.compress,
                 timescaledb.compress_segmentby = 'stream',
                 timescaledb.compress_orderby = 'event_time, since');"
        ));
        // No compression policy: the store compresses, so that its own
        // reads can wait (see PostgresStore).
    } else {
        // Reads as of an earlier epoch look up `history` by stream and time.
        ddl.push_str("CREATE INDEX history_key ON history (stream, event_time);");
    }
    // What an epoch touched, by `since` and `until`: the reads that ask
    // which keys epochs changed (`changed`, `changed_since`, `versions`)
    // find them here rather than scanning both tables. On hypertables each
    // chunk gets its own.
    ddl.push_str(
        "CREATE INDEX readings_since ON readings (since);
         CREATE INDEX history_since ON history (since);
         CREATE INDEX history_until ON history (until);",
    );
    ddl.push_str(&format!(
        "INSERT INTO store_state VALUES ({LAYOUT}, 0, 0, 0, 0); \
         INSERT INTO log_state VALUES (0);"
    ));
    ddl
}

impl PostgresStore {
    /// Connects to `url` and opens the store in `options.schema`, or in the
    /// connection's current schema, creating the schema and the tables if
    /// needed. Refuses schemas another engine owns, unsupported layouts,
    /// and unrelated `readings` tables.
    pub fn open(url: &str, options: &Options) -> Result<Self> {
        let mut client = Client::connect(url, NoTls).map_err(Error::backend)?;
        let schema = match &options.schema {
            Some(s) => s.clone(),
            None => client
                .query_one("SELECT current_schema()", &[])
                .map_err(Error::backend)?
                .try_get::<_, Option<String>>(0)
                .map_err(Error::backend)?
                .ok_or_else(|| Error::Invalid("the connection has no current schema".into()))?,
        };
        client
            .batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS {s}; SET search_path TO {s}, public;",
                s = quote(&schema)
            ))
            .map_err(Error::backend)?;
        let owned: bool = client
            .query_one(
                "SELECT pg_try_advisory_lock($1, hashtext(current_database() || '.' || $2))",
                &[&LOCK_CLASS, &schema],
            )
            .map_err(Error::backend)?
            .get(0);
        if !owned {
            return Err(Error::Invalid(format!(
                "schema {schema:?} is owned by another engine"
            )));
        }
        let timescale: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')",
                &[],
            )
            .map_err(Error::backend)?
            .get(0);
        let exists = |client: &mut Client, table: &str| -> Result<bool> {
            Ok(client
                .query_one(
                    "SELECT to_regclass($1) IS NOT NULL",
                    &[&format!("{}.{table}", quote(&schema))],
                )
                .map_err(Error::backend)?
                .get(0))
        };
        if !exists(&mut client, "store_state")? {
            if exists(&mut client, "readings")? {
                return Err(Error::Invalid(format!(
                    "schema {schema:?} holds tables that are not an Escapement store of layout {LAYOUT}"
                )));
            }
            let mut tx = client.transaction().map_err(Error::backend)?;
            tx.batch_execute(&tables(timescale, options))
                .map_err(Error::backend)?;
            tx.commit().map_err(Error::backend)?;
        }
        let row = client
            .query_one("SELECT layout, published, retention FROM store_state", &[])
            .map_err(Error::backend)?;
        let layout: i32 = row.get(0);
        if layout != LAYOUT {
            return Err(wrong_layout(&format!("schema {schema:?}"), layout, LAYOUT));
        }
        let (published, retention): (i64, i64) = (row.get(1), row.get(2));
        let activated: i64 = client
            .query_one(sql::LAST_ACTIVATION, &[])
            .map_err(Error::backend)?
            .get(0);
        client
            .batch_execute(
                "CREATE TEMP TABLE keys (stream INTEGER, event_time BIGINT) ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE began (stream INTEGER, event_time BIGINT,
                     value DOUBLE PRECISION, text TEXT) ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE ended_templates (id TEXT COLLATE \"C\") ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE ended_instances (template TEXT COLLATE \"C\",
                     key TEXT COLLATE \"C\") ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE ended_bindings (template TEXT COLLATE \"C\",
                     instance TEXT COLLATE \"C\", role TEXT COLLATE \"C\", stream INTEGER,
                     valid_from BIGINT, valid_to BIGINT, context TEXT) ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE added_templates (id TEXT, definition TEXT, annotations TEXT)
                     ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE added_instances (template TEXT, key TEXT, parameters TEXT,
                     outputs TEXT, annotations TEXT) ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE added_bindings (template TEXT, instance TEXT, role TEXT,
                     stream INTEGER, valid_from BIGINT, valid_to BIGINT, context TEXT)
                     ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE record_ids (template TEXT COLLATE \"C\",
                     instance TEXT COLLATE \"C\") ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE added_records (template TEXT, instance TEXT,
                     definition TEXT, reflects BIGINT, frontier BIGINT, error TEXT)
                     ON COMMIT DELETE ROWS;",
            )
            .map_err(Error::backend)?;
        let mut logger = Client::connect(url, NoTls).map_err(Error::backend)?;
        logger
            .batch_execute(&format!("SET search_path TO {}, public", quote(&schema)))
            .map_err(Error::backend)?;
        Ok(Self {
            url: url.to_owned(),
            schema,
            timescale,
            owner: Mutex::new(client),
            logger: Mutex::new(logger),
            pool: Mutex::new(Vec::new()),
            layout,
            published: AtomicU64::new(published as u64),
            retention: AtomicU64::new(retention as u64),
            gate: Gate::default(),
            current: Current::new(activated as u64),
            run_gap: options.run_gap,
            compress_after: options.compress_after,
            recompressed: Mutex::new(None),
        })
    }

    /// The schema that holds the tables.
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// Whether the tables are TimescaleDB hypertables.
    pub fn timescale(&self) -> bool {
        self.timescale
    }

    fn reader(&self) -> Result<Pooled<'_>> {
        let client = match lock(&self.pool).pop() {
            Some(c) => c,
            None => {
                let mut c = Client::connect(&self.url, NoTls).map_err(Error::backend)?;
                c.batch_execute(&format!(
                    "SET search_path TO {}, public",
                    quote(&self.schema)
                ))
                .map_err(Error::backend)?;
                c
            }
        };
        Ok(Pooled {
            store: self,
            client: Some(client),
        })
    }

    /// Runs `f` in a [`snapshot`](Self::snapshot) once `check`, given the
    /// published epoch and the retention point, passes, holding the gate
    /// until it returns.
    fn read<T>(
        &self,
        check: impl FnOnce(Epoch, Epoch) -> Result<()>,
        f: impl FnOnce(&mut Client) -> Result<T>,
    ) -> Result<T> {
        let _gate = self.gate.read();
        check(
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        self.snapshot(f)
    }

    /// Runs `f` on a reader connection inside one read-only, repeatable-read
    /// transaction, so that every statement plans and runs against one
    /// snapshot.
    fn snapshot<T>(&self, f: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let mut pooled = self.reader()?;
        let client = pooled.client();
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .map_err(Error::backend)?;
        let out = f(client);
        let end = client.batch_execute(if out.is_ok() { "COMMIT" } else { "ROLLBACK" });
        if end.is_err() {
            // Not returned to the pool in an unknown state.
            pooled.client = None;
        }
        let out = out?;
        end.map_err(Error::backend)?;
        Ok(out)
    }

    /// TimescaleDB only: compresses every chunk of `readings` and `history`
    /// whose event time ends at or before `before`, and recompresses those
    /// that corrections have left partly compressed. Returns the number of
    /// chunks compressed.
    ///
    /// The store's own reads wait while this runs. Publication does the
    /// same for the chunks `Options::compress_after` makes due; this is for
    /// compressing at another time, or other chunks.
    pub fn compress(&self, before: Time) -> Result<usize> {
        if !self.timescale {
            return Ok(0);
        }
        let mut client = lock(&self.owner);
        let mut chunks = self.chunks(&mut client)?;
        let due: Vec<usize> = (0..chunks.len())
            .filter(|&i| {
                let c = &chunks[i];
                c.span.end <= before && (!c.compressed || c.partial)
            })
            .collect();
        self.compress_chunks(&mut client, &mut chunks, &due)?;
        Ok(due.len())
    }

    /// The chunks of both tables, oldest first.
    fn chunks(&self, client: &mut Client) -> Result<Vec<Chunk>> {
        Ok(client
            .query(
                "SELECT format('%I.%I', chunk_schema, chunk_name), range_start_integer,
                        range_end_integer,
                        _timescaledb_functions.chunk_status(
                            format('%I.%I', chunk_schema, chunk_name)::regclass)
                 FROM timescaledb_information.chunks
                 WHERE hypertable_schema = $1 AND hypertable_name IN ('readings', 'history')
                 ORDER BY range_start_integer, hypertable_name",
                &[&self.schema],
            )
            .map_err(Error::backend)?
            .iter()
            .map(|r| {
                let status: i32 = r.get(3);
                Chunk {
                    name: r.get(0),
                    span: Interval::new(r.get(1), r.get(2)),
                    compressed: status & STATUS_COMPRESSED != 0,
                    partial: status & STATUS_PARTIAL != 0,
                }
            })
            .collect())
    }

    /// Compresses `chunks[i]` for each `i` in `which`, holding the gate, on
    /// the owner's connection.
    fn compress_chunks(
        &self,
        client: &mut Client,
        chunks: &mut [Chunk],
        which: &[usize],
    ) -> Result<()> {
        if which.is_empty() {
            return Ok(());
        }
        let _gate = self.gate.write();
        for &i in which {
            client
                .execute(
                    "SELECT compress_chunk($1::text::regclass, if_not_compressed => true)",
                    &[&chunks[i].name],
                )
                .map_err(Error::backend)?;
            chunks[i].compressed = true;
            chunks[i].partial = false;
        }
        Ok(())
    }

    /// The chunks of both tables, after compressing those that
    /// `compress_after` makes due: chunks never compressed at once, and
    /// partly compressed ones at most once every [`RECOMPRESS_EVERY`].
    fn compress_due(&self, client: &mut Client) -> Result<Vec<Chunk>> {
        let mut chunks = self.chunks(client)?;
        let Some(after) = self.compress_after else {
            return Ok(chunks);
        };
        let horizon = now().saturating_sub(after);
        let mut recompressed = lock(&self.recompressed);
        let recompress = recompressed.is_none_or(|t| t.elapsed() >= RECOMPRESS_EVERY);
        let due: Vec<usize> = (0..chunks.len())
            .filter(|&i| {
                let c = &chunks[i];
                c.span.end <= horizon && (!c.compressed || (recompress && c.partial))
            })
            .collect();
        let partial = due.iter().any(|&i| chunks[i].partial);
        self.compress_chunks(client, &mut chunks, &due)?;
        if partial {
            *recompressed = Some(Instant::now());
        }
        Ok(chunks)
    }

    /// [`Store::publish`], calling `before_commit` inside the transaction
    /// just before it commits. An error from it aborts the publication.
    pub fn publish_with(
        &self,
        epoch: Epoch,
        publication: &Publication,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut client = lock(&self.owner);
        check_publish(epoch, self.published.load(Ordering::Acquire), publication)?;
        // Layout 9 has no stream lifetimes, so it cannot end a source and
        // keep earlier snapshots. Admission refuses the request first.
        if !publication.retiring.is_empty() {
            return Err(Error::Invalid(
                "PostgreSQL stores cannot retire source streams".into(),
            ));
        }
        // Layout 9 has no recomputations table. Admission refuses the
        // request first.
        if !publication.forced.is_empty() {
            return Err(Error::Invalid(
                "PostgreSQL stores cannot keep recomputations".into(),
            ));
        }
        let (streams, changes) = (publication.streams, publication.changes);
        let e = i64::try_from(epoch).map_err(|_| Error::Invalid("epoch exceeds BIGINT".into()))?;
        // Compressed before the transaction: a failure leaves the epoch
        // unpublished, to try again.
        let chunks = if self.timescale {
            self.compress_due(&mut client)?
        } else {
            Vec::new()
        };
        // Held from the first write into a compressed chunk until the epoch
        // is published.
        let mut _gate = None;
        let mut tx = client.transaction().map_err(Error::backend)?;
        if self.timescale {
            // Recomputing ninety days of one stream replaces 129,600 rows;
            // TimescaleDB's default limit is 100,000.
            tx.batch_execute(
                "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0",
            )
            .map_err(Error::backend)?;
        }
        apply_requests(&mut tx, epoch, publication)?;
        add_streams(&mut tx, streams)?;
        if let Some(plan) = publication.plan {
            // Admission refuses a bounded plan; a publication that bypasses
            // it must not store it unbounded.
            crate::series::check_bounds(self, plan)?;
            write_plan(&mut tx, epoch, plan, &self.current)?;
        }
        if !publication.records.is_empty() {
            // Checked against the plan after the epoch: the one activated,
            // or the active one, which the store keeps.
            let active;
            let plan = match publication.plan {
                Some(plan) => plan,
                None => {
                    active = self.current.plan(epoch - 1, || {
                        let names = names(&mut tx)?;
                        load_plan(&mut tx, epoch - 1, &names)
                    })?;
                    active.plan()
                }
            };
            write_records(&mut tx, epoch, publication, plan)?;
        }
        let altered: Vec<i32> = changes.streams().iter().map(|s| s.0 as i32).collect();
        if !altered.is_empty() {
            let present: BTreeSet<i32> = tx
                .query("SELECT id FROM streams WHERE id = ANY($1)", &[&altered])
                .map_err(Error::backend)?
                .iter()
                .map(|r| r.get(0))
                .collect();
            if let Some(missing) = altered.iter().find(|s| !present.contains(s)) {
                return Err(Error::UnknownStream(StreamId(*missing as u32)));
            }
        }
        let ended = changes.ended().count() as u64;
        if !changes.is_empty() {
            load(&mut tx, changes)?;
            let runs = sql::runs(changes.iter().map(|(k, _)| k), self.run_gap);
            let mut moved = 0u64;
            let move_rows = |within: &str| {
                format!(
                    "WITH old AS (DELETE FROM readings r USING keys k \
                       WHERE r.stream = k.stream AND r.event_time = k.event_time AND ({within}) \
                       RETURNING r.*) \
                     INSERT INTO history SELECT stream, event_time, value, text, since, {e} FROM old"
                )
            };
            // Runs grouped by the stretch of time between compressed chunks
            // they lie in; plain PostgreSQL has one stretch.
            let mut stretches: BTreeMap<usize, Vec<(StreamId, Interval)>> = BTreeMap::new();
            if self.timescale {
                // In a compressed chunk, one statement per run, with its
                // stream and bounds as constants: TimescaleDB then
                // decompresses only the batches that hold them. Runs in
                // uncompressed chunks share one statement per stretch, whose
                // constant bounds keep it out of the compressed chunks.
                let mut compressed: Vec<Interval> = chunks
                    .iter()
                    .filter(|c| c.compressed)
                    .map(|c| c.span)
                    .collect();
                compressed.sort_by_key(|c| (c.start, c.end));
                compressed.dedup();
                if runs
                    .iter()
                    .any(|(_, run)| compressed.iter().any(|c| c.meets(run)))
                {
                    _gate = Some(self.gate.write());
                }
                for (stream, run) in runs {
                    if compressed.iter().any(|c| c.meets(&run)) {
                        let within = format!(
                            "r.stream = {stream} AND r.event_time >= {} AND r.event_time < {}",
                            run.start, run.end
                        );
                        moved += tx
                            .execute(&move_rows(&within), &[])
                            .map_err(Error::backend)?;
                    } else {
                        let stretch = compressed.partition_point(|c| c.end <= run.start);
                        stretches.entry(stretch).or_default().push((stream, run));
                    }
                }
            } else {
                stretches.insert(0, runs);
            }
            for together in stretches.values() {
                let within = sql::runs_predicate(together, "r.");
                moved += tx
                    .execute(&move_rows(&within), &[])
                    .map_err(Error::backend)?;
            }
            if moved != ended {
                return Err(mismatched(moved, changes));
            }
            tx.execute(&sql::insert_began(epoch), &[])
                .map_err(Error::backend)?;
        }
        before_commit()?;
        tx.commit().map_err(Error::backend)?;
        self.current.published(epoch, publication, None);
        self.published.store(epoch, Ordering::Release);
        Ok(())
    }
}

impl Drop for PostgresStore {
    /// Releases the owner's lock before the connection closes, so that the
    /// store can be opened again at once: a closed connection's backend may
    /// hold its locks for a moment after the client has gone.
    fn drop(&mut self) {
        let client = self.owner.get_mut().unwrap_or_else(|e| e.into_inner());
        let _ = client.execute(
            "SELECT pg_advisory_unlock($1, hashtext(current_database() || '.' || $2))",
            &[&LOCK_CLASS, &self.schema],
        );
    }
}

/// Loads the keys the epoch alters, and its new versions, into the
/// temporary tables.
fn load(tx: &mut Transaction<'_>, changes: &Changes) -> Result<()> {
    let writer = tx
        .copy_in("COPY keys FROM STDIN BINARY")
        .map_err(Error::backend)?;
    let mut keys = BinaryCopyInWriter::new(writer, &[Type::INT4, Type::INT8]);
    for (key, _) in changes.iter() {
        keys.write(&[&(key.stream.0 as i32), &key.time])
            .map_err(Error::backend)?;
    }
    keys.finish().map_err(Error::backend)?;
    let writer = tx
        .copy_in("COPY began FROM STDIN BINARY")
        .map_err(Error::backend)?;
    let mut began =
        BinaryCopyInWriter::new(writer, &[Type::INT4, Type::INT8, Type::FLOAT8, Type::TEXT]);
    for (key, value) in changes.began() {
        began
            .write(&[
                &(key.stream.0 as i32),
                &key.time,
                &value.as_number(),
                &value.as_text(),
            ])
            .map_err(Error::backend)?;
    }
    began.finish().map_err(Error::backend)?;
    tx.batch_execute("ANALYZE keys").map_err(Error::backend)?;
    Ok(())
}

/// Every stream, by name and id.
fn names(client: &mut impl GenericClient) -> Result<Names> {
    let streams = client
        .query("SELECT id, name, kind FROM streams", &[])
        .map_err(Error::backend)?
        .iter()
        .map(|r| {
            Ok(StreamInfo {
                id: StreamId(r.get::<_, i32>(0) as u32),
                name: r.get(1),
                kind: StreamKind::parse(r.get(2))?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Names::new(streams))
}

/// The plan active at `epoch`, read from the plan tables.
fn load_plan(client: &mut impl GenericClient, epoch: Epoch, names: &Names) -> Result<Plan> {
    stored_plan(&load_history(client, &active_at(epoch), epoch, names)?.at(epoch))
}

/// The plan rows that satisfy `filter`, as seen through `through`.
fn load_history(
    client: &mut impl GenericClient,
    filter: &str,
    through: Epoch,
    names: &Names,
) -> Result<PlanHistory> {
    let mut history = PlanHistory::default();
    let query = |client: &mut _, sql: String| -> Result<Vec<postgres::Row>> {
        GenericClient::query(client, &sql, &[]).map_err(Error::backend)
    };
    for r in query(
        client,
        format!(
            "SELECT id, definition::text, annotations::text, since, until \
             FROM templates WHERE {filter}"
        ),
    )? {
        let row = template_row(r.get(0), r.get(1), r.get(2))?;
        history
            .templates
            .push(dated(row, r.get(3), r.get(4), through));
    }
    for r in query(
        client,
        format!(
            "SELECT template, key, parameters::text, outputs::text, annotations::text, \
             since, until FROM instances WHERE {filter}"
        ),
    )? {
        // Layout 9 holds no activity bounds: plans that have them are
        // refused before they reach it (`publish`).
        let row = instance_row(
            names,
            r.get(0),
            r.get(1),
            [r.get(2), r.get(3), r.get(4)],
            (None, None),
        )?;
        history
            .instances
            .push(dated(row, r.get(5), r.get(6), through));
    }
    for r in query(
        client,
        format!(
            "SELECT template, instance, role, stream, valid_from, valid_to, context, since, until \
             FROM bindings WHERE {filter}"
        ),
    )? {
        let stored: StoredBinding = (
            r.get(0),
            r.get(1),
            r.get(2),
            r.get(3),
            r.get(4),
            r.get(5),
            r.get(6),
        );
        let row = binding_row(names, stored)?;
        history
            .bindings
            .push(dated(row, r.get(7), r.get(8), through));
    }
    Ok(history.sorted())
}

/// Ends the active plan rows `plan` lacks and adds the rows it has that the
/// active plan lacks, at `epoch`, then ends the records of the instances it
/// removes. The publication's streams are added.
///
/// Set-based: the plan tables have no index, so an `UPDATE` per ended row
/// is a sequential scan each time, and an `INSERT` per added row a round
/// trip. The ended rows' keys and the added rows are copied into temporary
/// tables in one `COPY` each; one `UPDATE ... FROM` per plan table ends the
/// rows, and one `INSERT ... SELECT` adds them. Each ended row must be
/// exactly one active row, so the count ended must be the count asked.
fn write_plan(
    tx: &mut Transaction<'_>,
    epoch: Epoch,
    plan: &Plan,
    current: &Current,
) -> Result<()> {
    let names = names(tx)?;
    let active = current.plan(epoch - 1, || load_plan(tx, epoch - 1, &names))?;
    let (ended, added) = plan_changes(&active, plan, &names)?;
    let e = bigint(epoch)?;
    // Every scratch table starts empty: they are emptied at each commit.
    copy_rows(
        tx,
        "ended_templates",
        &[Type::TEXT],
        ended
            .templates
            .iter()
            .map(|r| vec![&r.id as &(dyn ToSql + Sync)]),
    )?;
    copy_rows(
        tx,
        "ended_instances",
        &[Type::TEXT, Type::TEXT],
        ended
            .instances
            .iter()
            .map(|r| vec![&r.template as &(dyn ToSql + Sync), &r.key]),
    )?;
    let ended_streams = ended
        .bindings
        .iter()
        .map(|r| names.id(&r.stream))
        .collect::<Result<Vec<i32>>>()?;
    copy_rows(
        tx,
        "ended_bindings",
        &BINDING_TYPES,
        ended.bindings.iter().zip(&ended_streams).map(|(r, s)| {
            vec![
                &r.template as &(dyn ToSql + Sync),
                &r.instance,
                &r.role,
                s,
                &r.valid_from,
                &r.valid_to,
                &r.context,
            ]
        }),
    )?;
    for (table, expected) in [
        ("templates", ended.templates.len()),
        ("instances", ended.instances.len()),
        ("bindings", ended.bindings.len()),
    ] {
        if expected == 0 {
            continue;
        }
        let n = tx
            .execute(&sql::end_plan_rows(table, epoch), &[])
            .map_err(Error::backend)?;
        if n != expected as u64 {
            return Err(plan_moved(table));
        }
    }
    let templates: Vec<[&str; 3]> = added
        .templates
        .iter()
        .map(|r| [r.id.as_str(), r.definition.as_str(), r.annotations.as_str()])
        .collect();
    copy_rows(
        tx,
        "added_templates",
        &[Type::TEXT, Type::TEXT, Type::TEXT],
        templates
            .iter()
            .map(|row| row.iter().map(|c| c as &(dyn ToSql + Sync)).collect()),
    )?;
    let outputs = added
        .instances
        .iter()
        .map(|r| names.outputs_json(&r.outputs))
        .collect::<Result<Vec<String>>>()?;
    let instances: Vec<[&str; 5]> = added
        .instances
        .iter()
        .zip(&outputs)
        .map(|(r, o)| {
            [
                r.template.as_str(),
                r.key.as_str(),
                r.parameters.as_str(),
                o.as_str(),
                r.annotations.as_str(),
            ]
        })
        .collect();
    copy_rows(
        tx,
        "added_instances",
        &[Type::TEXT, Type::TEXT, Type::TEXT, Type::TEXT, Type::TEXT],
        instances
            .iter()
            .map(|row| row.iter().map(|c| c as &(dyn ToSql + Sync)).collect()),
    )?;
    let added_streams = added
        .bindings
        .iter()
        .map(|r| names.id(&r.stream))
        .collect::<Result<Vec<i32>>>()?;
    copy_rows(
        tx,
        "added_bindings",
        &BINDING_TYPES,
        added.bindings.iter().zip(&added_streams).map(|(r, s)| {
            vec![
                &r.template as &(dyn ToSql + Sync),
                &r.instance,
                &r.role,
                s,
                &r.valid_from,
                &r.valid_to,
                &r.context,
            ]
        }),
    )?;
    tx.batch_execute(&format!(
        "INSERT INTO templates SELECT id, definition::json, annotations::json, {e}, NULL \
           FROM added_templates; \
         INSERT INTO instances SELECT template, key, parameters::json, outputs::json, \
           annotations::json, {e}, NULL FROM added_instances; \
         INSERT INTO bindings SELECT template, instance, role, stream, valid_from, valid_to, \
           context, {e}, NULL FROM added_bindings; \
         {}",
        sql::end_removed_records(epoch)
    ))
    .map_err(Error::backend)?;
    Ok(())
}

/// The column types of a binding row: template, instance, role, stream,
/// valid_from, valid_to, context.
const BINDING_TYPES: [Type; 7] = [
    Type::TEXT,
    Type::TEXT,
    Type::TEXT,
    Type::INT4,
    Type::INT8,
    Type::INT8,
    Type::TEXT,
];

/// Copies `rows`, each of `types`, into the temporary table `table` in one
/// `COPY`. Nothing is sent for no rows.
fn copy_rows<'a>(
    tx: &mut Transaction<'_>,
    table: &str,
    types: &[Type],
    rows: impl IntoIterator<Item = Vec<&'a (dyn ToSql + Sync)>>,
) -> Result<()> {
    let mut rows = rows.into_iter().peekable();
    if rows.peek().is_none() {
        return Ok(());
    }
    let writer = tx
        .copy_in(&format!("COPY {table} FROM STDIN BINARY"))
        .map_err(Error::backend)?;
    let mut writer = BinaryCopyInWriter::new(writer, types);
    for row in rows {
        writer.write(&row).map_err(Error::backend)?;
    }
    writer.finish().map_err(Error::backend)?;
    Ok(())
}

/// The records active at `epoch`.
fn load_records(client: &mut impl GenericClient, epoch: Epoch) -> Result<Records> {
    records_where(client, &active_at(epoch))
}

/// The records in the rows of `maintenance` that satisfy `filter`, which
/// names the table `m`.
fn records_where(client: &mut impl GenericClient, filter: &str) -> Result<Records> {
    let rows = client
        .query(
            &format!(
                "SELECT template, instance, definition, reflects, frontier, error::text \
                 FROM maintenance m WHERE {filter}"
            ),
            &[],
        )
        .map_err(Error::backend)?;
    rows.iter()
        .map(|r| {
            Ok((
                InstanceId::new(r.get::<_, String>(0), r.get::<_, String>(1)),
                record_row(r.get(2), r.get(3), r.get(4), r.get::<_, Option<&str>>(5))?,
            ))
        })
        .collect()
}

/// Replaces the rows of the temporary table `record_ids` with `ids`.
fn fill_record_ids<'a>(
    tx: &mut Transaction<'_>,
    ids: impl IntoIterator<Item = &'a InstanceId>,
) -> Result<()> {
    tx.batch_execute("DELETE FROM record_ids")
        .map_err(Error::backend)?;
    copy_rows(
        tx,
        "record_ids",
        &[Type::TEXT, Type::TEXT],
        ids.into_iter()
            .map(|id| vec![&id.template as &(dyn ToSql + Sync), &id.key]),
    )
}

/// Sets and clears the publication's records at `epoch`, checked against
/// `plan`, the plan after it. Runs after the plan is written, so the
/// records of the instances it removed are already ended.
///
/// Set-based, like [`write_plan`]: the changed ids are copied to a
/// temporary table, one query reads the records they hold now, one
/// `UPDATE ... FROM` ends those that change, and one `COPY` adds the new
/// rows. No other record is read.
fn write_records(
    tx: &mut Transaction<'_>,
    epoch: Epoch,
    publication: &Publication,
    plan: &Plan,
) -> Result<()> {
    let changes = publication.records;
    check_records(epoch, plan, changes)?;
    let e = bigint(epoch)?;
    fill_record_ids(tx, changes.keys())?;
    let before = records_where(tx, sql::CURRENT_RECORDS_OF_IDS)?;
    let changes = altering(&before, changes);
    let ending: Vec<&InstanceId> = changes
        .keys()
        .filter(|id| before.contains_key(*id))
        .collect();
    if !ending.is_empty() {
        fill_record_ids(tx, ending.iter().copied())?;
        let n = tx
            .execute(&sql::end_records(epoch), &[])
            .map_err(Error::backend)?;
        if n != ending.len() as u64 {
            return Err(plan_moved("maintenance"));
        }
    }
    /// A record to add: its instance, the record, and its `reflects`,
    /// `frontier` and `error` columns.
    type Added<'r> = (&'r InstanceId, &'r Record, i64, Option<i64>, Option<String>);
    let set: Vec<Added> = changes
        .iter()
        .filter_map(|(id, change)| Some((id, change.as_ref()?)))
        .map(|(id, r)| {
            Ok((
                id,
                r,
                bigint(r.reflects)?,
                super::frontier_column(r.frontier),
                r.error.as_ref().map(|e| e.to_text()),
            ))
        })
        .collect::<Result<_>>()?;
    copy_rows(
        tx,
        "added_records",
        &[
            Type::TEXT,
            Type::TEXT,
            Type::TEXT,
            Type::INT8,
            Type::INT8,
            Type::TEXT,
        ],
        set.iter().map(|(id, r, reflects, frontier, error)| {
            vec![
                &id.template as &(dyn ToSql + Sync),
                &id.key,
                &r.definition,
                reflects,
                frontier,
                error,
            ]
        }),
    )?;
    if !set.is_empty() {
        tx.execute(
            &format!(
                "INSERT INTO maintenance SELECT template, instance, definition, reflects, \
                 frontier, error::json, {e}, NULL FROM added_records"
            ),
            &[],
        )
        .map_err(Error::backend)?;
    }
    Ok(())
}

/// Adds `streams`, refusing an id or name already taken.
fn add_streams(tx: &mut Transaction<'_>, streams: &[NewStream]) -> Result<()> {
    if streams.is_empty() {
        return Ok(());
    }
    names(tx)?.check_new(streams)?;
    let writer = tx
        .copy_in("COPY streams FROM STDIN BINARY")
        .map_err(Error::backend)?;
    let mut add = BinaryCopyInWriter::new(writer, &[Type::INT4, Type::TEXT, Type::TEXT]);
    for s in streams {
        add.write(&[&(s.id.0 as i32), &s.name, &s.kind.as_str()])
            .map_err(Error::backend)?;
    }
    add.finish().map_err(Error::backend)?;
    Ok(())
}

/// Builds the columns of readings, from `offset` in each row.
fn reading_at(row: &BinaryCopyOutRow, offset: usize) -> Result<Reading> {
    let stream: i32 = row.try_get(offset).map_err(Error::backend)?;
    let time: i64 = row.try_get(offset + 1).map_err(Error::backend)?;
    let number: Option<f64> = row.try_get(offset + 2).map_err(Error::backend)?;
    let text: Option<String> = row.try_get(offset + 3).map_err(Error::backend)?;
    let value = match (number, text) {
        (Some(x), None) => Value::number(x)?,
        (None, Some(s)) => Value::Text(s),
        _ => {
            return Err(Error::Invalid(
                "a stored row must set exactly one of value and text".into(),
            ));
        }
    };
    Ok(Reading {
        stream: StreamId(stream as u32),
        time,
        value,
    })
}

/// Runs `query` through `COPY ... TO STDOUT BINARY`, calling `each` on each
/// row.
fn copy_out(
    client: &mut Client,
    query: &str,
    types: &[Type],
    mut each: impl FnMut(&BinaryCopyOutRow) -> Result<()>,
) -> Result<()> {
    let reader = client
        .copy_out(&format!("COPY ({query}) TO STDOUT BINARY"))
        .map_err(Error::backend)?;
    let mut rows = BinaryCopyOutIter::new(reader, types);
    while let Some(row) = rows.next().map_err(Error::backend)? {
        each(&row)?;
    }
    Ok(())
}

const READING_TYPES: [Type; 4] = [Type::INT4, Type::INT8, Type::FLOAT8, Type::TEXT];

fn readings(client: &mut Client, query: &str) -> Result<Vec<Reading>> {
    let mut out = Vec::new();
    copy_out(client, query, &READING_TYPES, |row| {
        out.push(reading_at(row, 0)?);
        Ok(())
    })?;
    Ok(out)
}

/// Publishes `epoch` in `store_state`, unless another publisher has, marks
/// the requests `publication` applies applied, clears their payloads, and
/// adds the epoch's record.
fn apply_requests(tx: &mut Transaction, epoch: Epoch, publication: &Publication) -> Result<()> {
    let row = tx
        .query_one(
            "SELECT applied, accepted, evaluated FROM store_state, log_state",
            &[],
        )
        .map_err(Error::backend)?;
    let applied = epoch_of(row.get(0))?;
    let through = publication.through.unwrap_or(applied);
    check_through(through, applied, epoch_of(row.get(1))?)?;
    let evaluated = check_evaluated(epoch, epoch_of(row.get(2))?, publication)?;
    let taken = tx
        .execute(
            "UPDATE store_state SET published = $1, applied = $2, evaluated = $3 \
             WHERE published = $4",
            &[
                &bigint(epoch)?,
                &bigint(through)?,
                &bigint(evaluated)?,
                &bigint(epoch - 1)?,
            ],
        )
        .map_err(Error::backend)?;
    if taken != 1 {
        return Err(raced());
    }
    if through > applied {
        let cleared = tx
            .execute(
                "UPDATE log SET payload = NULL \
                 WHERE seq > $1 AND seq <= $2 AND payload IS NOT NULL",
                &[&bigint(applied)?, &bigint(through)?],
            )
            .map_err(Error::backend)?;
        if cleared != through - applied {
            return Err(Error::Invalid(format!(
                "requests {} to {through} are not all pending",
                applied + 1
            )));
        }
    }
    let record = EpochRecord::new(
        epoch,
        applied,
        through,
        publication.plan.is_some(),
        evaluated,
        publication.note,
    );
    let (first, last, committed, report) = epoch_columns(&record)?;
    tx.execute(
        "INSERT INTO epochs VALUES ($1, $2, $3, $4, $5, $6::TEXT::JSON, $7)",
        &[
            &bigint(epoch)?,
            &first,
            &last,
            &record.activated,
            &committed,
            &report,
            &bigint(evaluated)?,
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// The request stored under each identity, and its digest, fetched in a single
/// batched query.
fn identities_in(
    client: &mut impl GenericClient,
    ids: &[RequestId],
) -> Result<Vec<Option<(Sequence, String)>>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let sources: Vec<&str> = ids.iter().map(|id| id.source.as_str()).collect();
    let request_ids: Vec<&str> = ids.iter().map(|id| id.id.as_str()).collect();
    let rows = client
        .query(
            "SELECT l.source, l.request_id, l.seq, l.digest \
             FROM log l \
             JOIN UNNEST($1::text[], $2::text[]) AS q(source, request_id) \
               ON l.source = q.source AND l.request_id = q.request_id",
            &[&sources, &request_ids],
        )
        .map_err(Error::backend)?;
    let mut found: HashMap<(String, String), (Sequence, String)> =
        HashMap::with_capacity(rows.len());
    for r in rows {
        found.insert((r.get(0), r.get(1)), (epoch_of(r.get(2))?, r.get(3)));
    }
    Ok(ids
        .iter()
        .map(|id| found.get(&(id.source.clone(), id.id.clone())).cloned())
        .collect())
}

impl PostgresStore {
    fn load_streams(&self) -> Result<Vec<StreamInfo>> {
        let mut pooled = self.reader()?;
        pooled
            .client()
            .query("SELECT id, name, kind FROM streams ORDER BY id", &[])
            .map_err(Error::backend)?
            .iter()
            .map(|r| {
                Ok(StreamInfo {
                    id: StreamId(r.get::<_, i32>(0) as u32),
                    name: r.get(1),
                    kind: StreamKind::parse(r.get(2))?,
                })
            })
            .collect()
    }
}

impl Store for PostgresStore {
    /// Layout 9 has no activity columns.
    fn holds_bounds(&self) -> bool {
        false
    }

    fn layout(&self) -> Option<i32> {
        Some(self.layout)
    }

    fn published(&self) -> Result<Epoch> {
        Ok(self.published.load(Ordering::Acquire))
    }

    fn retention(&self) -> Result<Epoch> {
        Ok(self.retention.load(Ordering::Acquire))
    }

    fn evaluated(&self) -> Result<Epoch> {
        let row = self
            .reader()?
            .client()
            .query_one("SELECT evaluated FROM store_state", &[])
            .map_err(Error::backend)?;
        epoch_of(row.get(0))
    }

    fn streams(&self) -> Result<Arc<Streams>> {
        self.current
            .streams(|| self.load_streams().map(Streams::new))
    }

    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |client| {
                let merged = sql::merge(requests);
                if merged.is_empty() {
                    return Ok(Vec::new());
                }
                let selection = sql::select(&merged);
                let columns = "stream, event_time, value, text";
                let query = if selection.exact {
                    let inner = sql::as_of(epoch, columns, &selection.predicate, values);
                    format!("SELECT {columns} FROM ({inner}) x ORDER BY stream, event_time")
                } else {
                    let values_sql =
                        sql::values_rows(selection.intervals.iter().map(|(s, lo, hi)| {
                            [format!("{s}"), format!("{lo}::int8"), format!("{hi}::int8")]
                        }));
                    let inner = sql::as_of(
                        epoch,
                        columns,
                        "stream = q.stream AND event_time >= q.lo AND event_time < q.hi",
                        values,
                    );
                    format!(
                        "SELECT x.* FROM (VALUES {values_sql}) q(stream, lo, hi) \
                     CROSS JOIN LATERAL ({inner}) x ORDER BY x.stream, x.event_time"
                    )
                };
                readings(client, &query)
            },
        )
    }

    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>> {
        self.read(|p, r| check_read(epoch, p, r), |client| {
            let filter = sql::value_clause(values);
            let mut blocks = Vec::new();
            for (end, order, ord) in [
                (End::Newest, "DESC", "-x.event_time"),
                (End::Oldest, "ASC", "x.event_time"),
            ] {
                let asked: Vec<String> = requests
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| e.end == end && e.limit > 0 && !e.interval.is_empty())
                    .map(|(i, e)| {
                        let (lo, hi, limit) = sql::edge_bounds(e);
                        format!(
                            "({i}, {}, {lo}::int8, {hi}::int8, {limit}::int8)",
                            e.stream.0
                        )
                    })
                    .collect();
                if asked.is_empty() {
                    continue;
                }
                let within = "stream = q.stream AND event_time >= q.lo AND event_time < q.hi";
                blocks.push(format!(
                    "SELECT q.request, x.stream, x.event_time, x.value, x.text, {ord} AS ord \
                     FROM (VALUES {values}) q(request, stream, lo, hi, lim) \
                     CROSS JOIN LATERAL ( \
                       SELECT * FROM ( \
                         (SELECT stream, event_time, value, text FROM readings \
                            WHERE {within}{filter} AND since <= {epoch} \
                            ORDER BY event_time {order} LIMIT q.lim) \
                         UNION ALL \
                         (SELECT stream, event_time, value, text FROM history \
                            WHERE {within}{filter} AND since <= {epoch} AND until > {epoch} \
                            ORDER BY event_time {order} LIMIT q.lim)) u \
                       ORDER BY event_time {order} LIMIT q.lim) x",
                    values = asked.join(", ")
                ));
            }
            if blocks.is_empty() {
                return Ok(Vec::new());
            }
            let query = format!(
                "SELECT request, stream, event_time, value, text FROM ({}) z ORDER BY request, ord",
                blocks.join(" UNION ALL ")
            );
            let mut out = Vec::new();
            let types = [Type::INT4, Type::INT4, Type::INT8, Type::FLOAT8, Type::TEXT];
            copy_out(client, &query, &types, |row| {
                out.push(EdgeRow {
                    request: row.try_get::<i32>(0).map_err(Error::backend)? as u32,
                    reading: reading_at(row, 1)?,
                });
                Ok(())
            })?;
            Ok(out)
        })
    }

    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        values: Option<Values>,
    ) -> Result<Vec<Extent>> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |client| {
                let predicate = sql::streams_within(streams, interval);
                let inner = sql::as_of(epoch, "stream, event_time", &predicate, values);
                let rows = client
                    .query(
                        &format!(
                            "SELECT stream, count(*), min(event_time), max(event_time) \
                         FROM ({inner}) x GROUP BY stream ORDER BY stream"
                        ),
                        &[],
                    )
                    .map_err(Error::backend)?;
                Ok(rows
                    .iter()
                    .map(|r| Extent {
                        stream: StreamId(r.get::<_, i32>(0) as u32),
                        count: r.get::<_, i64>(1) as u64,
                        first: r.get(2),
                        last: r.get(3),
                    })
                    .collect())
            },
        )
    }

    /// One query, as [`Store::extent`] makes, grouped by bucket too.
    fn counts(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        width: i64,
    ) -> Result<Vec<crate::series::Count>> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |client| {
                if streams.is_empty() || interval.is_empty() {
                    return Ok(Vec::new());
                }
                let predicate = sql::streams_within(Some(streams), interval);
                let inner = sql::as_of(epoch, "stream, event_time", &predicate, None);
                let bucket = sql::bucket(width, "/");
                let rows = client
                    .query(
                        &format!(
                            "SELECT stream, {bucket} AS bucket, count(*) \
                             FROM ({inner}) x GROUP BY 1, 2 ORDER BY 1, 2"
                        ),
                        &[],
                    )
                    .map_err(Error::backend)?;
                Ok(rows
                    .iter()
                    .map(|r| {
                        crate::series::Count::new(
                            StreamId(r.get::<_, i32>(0) as u32),
                            r.get::<_, i64>(1),
                            width,
                            r.get::<_, i64>(2) as u64,
                        )
                    })
                    .collect())
            },
        )
    }

    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        let query = format!(
            "SELECT DISTINCT stream, event_time FROM ({}) x",
            sql::touched(
                &sql::streams_in("stream", streams.iter().copied()),
                after,
                through
            )
        );
        let mut times: BTreeMap<StreamId, Vec<i64>> = BTreeMap::new();
        self.read(
            |p, r| check_span(after, through, p, r),
            |client| {
                if streams.is_empty() {
                    return Ok(());
                }
                copy_out(client, &query, &[Type::INT4, Type::INT8], |row| {
                    let stream: i32 = row.try_get(0).map_err(Error::backend)?;
                    times
                        .entry(StreamId(stream as u32))
                        .or_default()
                        .push(row.try_get(1).map_err(Error::backend)?);
                    Ok(())
                })
            },
        )?;
        Ok(changed_sets(streams, times))
    }

    /// Two queries over the touched rows, found through the `since` and
    /// `until` indexes: the first counts each stream's versions and bounds
    /// their times, the second groups each stream's times into its buckets
    /// ([`changed_width`], 1 wide for exact times), the streams' first
    /// times and widths passed as arrays.
    fn changed_since(
        &self,
        after: Epoch,
        through: Epoch,
    ) -> Result<BTreeMap<StreamId, (u64, IntervalSet)>> {
        self.read(
            |p, r| check_span(after, through, p, r),
            |client| {
                let touched = sql::touched("TRUE", after, through);
                let summary = client
                    .query(
                        &format!(
                            "SELECT stream, count(*), min(event_time), max(event_time) \
                             FROM ({touched}) x GROUP BY stream"
                        ),
                        &[],
                    )
                    .map_err(Error::backend)?;
                if summary.is_empty() {
                    return Ok(BTreeMap::new());
                }
                let mut out: BTreeMap<StreamId, (u64, IntervalSet)> = BTreeMap::new();
                let (mut streams, mut firsts, mut widths) = (Vec::new(), Vec::new(), Vec::new());
                for r in &summary {
                    let (stream, count, first, last): (i32, i64, i64, i64) =
                        (r.get(0), r.get(1), r.get(2), r.get(3));
                    out.insert(StreamId(stream as u32), (count as u64, IntervalSet::new()));
                    streams.push(stream);
                    firsts.push(first);
                    widths.push(changed_width(count as u64, first, last));
                }
                let buckets = client
                    .query(
                        &format!(
                            "SELECT x.stream, min(x.event_time), max(x.event_time) \
                             FROM ({touched}) x \
                             JOIN unnest($1::int4[], $2::int8[], $3::int8[]) AS q(stream, lo, width) \
                               ON x.stream = q.stream \
                             GROUP BY x.stream, div(x.event_time::numeric - q.lo, q.width)"
                        ),
                        &[&streams, &firsts, &widths],
                    )
                    .map_err(Error::backend)?;
                for r in &buckets {
                    let (stream, lo, hi): (i32, i64, i64) = (r.get(0), r.get(1), r.get(2));
                    if let Some((_, set)) = out.get_mut(&StreamId(stream as u32)) {
                        set.insert(Interval::new(lo, hi + 1));
                    }
                }
                Ok(out)
            },
        )
    }

    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<Vec<Version>> {
        let inner = sql::versions(through, &sql::streams_within(streams, interval), after);
        let query = format!("SELECT * FROM ({inner}) x ORDER BY stream, event_time, since");
        let mut out = Vec::new();
        let types = [
            Type::INT4,
            Type::INT8,
            Type::FLOAT8,
            Type::TEXT,
            Type::INT8,
            Type::INT8,
        ];
        self.read(
            |p, r| check_versions(through, after, p, r),
            |client| {
                copy_out(client, &query, &types, |row| {
                    let r = reading_at(row, 0)?;
                    let since = row.try_get::<i64>(4).map_err(Error::backend)? as u64;
                    let until = row
                        .try_get::<Option<i64>>(5)
                        .map_err(Error::backend)?
                        .map(|u| u as u64);
                    out.push(Version {
                        stream: r.stream,
                        time: r.time,
                        value: r.value,
                        since,
                        until,
                    });
                    Ok(())
                })
            },
        )?;
        Ok(out)
    }

    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        self.publish_with(epoch, publication, &mut || Ok(()))
    }

    /// Reads in one snapshot, without waiting for compression: the plan
    /// tables are never compressed.
    fn plan(&self, epoch: Epoch) -> Result<Plan> {
        Ok(self.active(epoch)?.plan().clone())
    }

    fn active(&self, epoch: Epoch) -> Result<Arc<Active>> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        self.current.plan(epoch, || {
            self.snapshot(|client| {
                let names = names(client)?;
                load_plan(client, epoch, &names)
            })
        })
    }

    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory> {
        check_plan_versions(through, after, self.published.load(Ordering::Acquire))?;
        self.snapshot(|client| {
            let names = names(client)?;
            load_history(client, &seen_through(through, after), through, &names)
        })
    }

    /// Reads rows no later publication changes, as [`Store::plan`] does.
    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        load_records(self.reader()?.client(), epoch)
    }

    fn accepted(&self) -> Result<Sequence> {
        let row = self
            .reader()?
            .client()
            .query_one("SELECT accepted FROM log_state", &[])
            .map_err(Error::backend)?;
        epoch_of(row.get(0))
    }

    fn applied(&self) -> Result<Sequence> {
        let row = self
            .reader()?
            .client()
            .query_one("SELECT applied FROM store_state", &[])
            .map_err(Error::backend)?;
        epoch_of(row.get(0))
    }

    fn identities(&self, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>> {
        identities_in(self.reader()?.client(), ids)
    }

    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[Catalog],
        keep: u64,
    ) -> Result<Sequence> {
        let mut client = lock(&self.logger);
        let mut tx = client.transaction().map_err(Error::backend)?;
        // Taken first, so that two appends cannot number from one point.
        let row = tx
            .query_one(
                "SELECT accepted, applied FROM log_state, store_state FOR UPDATE OF log_state",
                &[],
            )
            .map_err(Error::backend)?;
        let (accepted, applied): (i64, i64) = (row.get(0), row.get(1));
        let ids: Vec<RequestId> = entries.iter().map(|e| e.id().clone()).collect();
        let held = identities_in(&mut tx, &ids)?;
        check_append_identities(entries, &held)?;
        let mut sequence = accepted;
        let insert = tx
            .prepare("INSERT INTO log VALUES ($1, $2, $3, $4, $5, $6)")
            .map_err(Error::backend)?;
        for e in entries {
            sequence += 1;
            tx.execute(
                &insert,
                &[
                    &sequence,
                    &e.id().source,
                    &e.id().id,
                    &e.digest(),
                    &e.kind(),
                    &e.payload(),
                ],
            )
            .map_err(Error::backend)?;
        }
        for m in modules {
            tx.execute(
                "INSERT INTO modules VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                &[&m.module, &m.digest, &m.file, &m.package, &m.bytes],
            )
            .map_err(Error::backend)?;
        }
        for c in catalogs {
            tx.execute(
                "INSERT INTO catalogs VALUES ($1, $2) ON CONFLICT DO NOTHING",
                &[&c.digest, &c.bytes],
            )
            .map_err(Error::backend)?;
        }
        tx.execute(
            "DELETE FROM log WHERE seq <= $1 AND kind <> 'group'",
            &[&forgotten(sequence, applied, keep)],
        )
        .map_err(Error::backend)?;
        tx.execute("UPDATE log_state SET accepted = $1", &[&sequence])
            .map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        epoch_of(sequence)
    }

    fn acknowledge_group(&self, id: &RequestId, sequence: Sequence) -> Result<()> {
        lock(&self.logger).execute(
            "UPDATE log SET kind = 'group_acknowledged' WHERE seq = $1 AND source = $2 AND request_id = $3 AND kind = 'group'",
            &[&bigint(sequence)?, &id.source, &id.id],
        ).map_err(Error::backend)?;
        Ok(())
    }

    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>> {
        let rows = self
            .reader()?
            .client()
            .query(
                "SELECT seq, kind, payload FROM log \
                 WHERE seq > $1 AND payload IS NOT NULL \
                 ORDER BY seq LIMIT $2",
                &[&bigint(after)?, &crate::store::limit(limit)],
            )
            .map_err(Error::backend)?;
        rows.iter()
            .map(|r| pending_row(r.get(0), r.get(1), r.get(2)))
            .collect()
    }

    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        let rows = self
            .reader()?
            .client()
            .query(
                "SELECT epoch, first_request, last_request, activated, committed, \
                        report::TEXT, evaluated \
                 FROM epochs WHERE epoch > $1 ORDER BY epoch LIMIT $2",
                &[&bigint(after)?, &crate::store::limit(limit)],
            )
            .map_err(Error::backend)?;
        rows.iter()
            .map(|r| {
                epoch_row((
                    r.get(0),
                    r.get(1),
                    r.get(2),
                    r.get(3),
                    r.get(4),
                    r.get(5),
                    r.get(6),
                ))
            })
            .collect()
    }

    fn applied_at(&self, epoch: Epoch) -> Result<Sequence> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        let found = self
            .reader()?
            .client()
            .query_opt(&sql::applied_at(epoch), &[])
            .map_err(Error::backend)?;
        epoch_of(found.map_or(0, |r| r.get(0)))
    }

    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>> {
        if sequences.is_empty() {
            return Ok(Vec::new());
        }
        let valid: Vec<i64> = sequences
            .iter()
            .filter_map(|&s| i64::try_from(s).ok())
            .collect();
        if valid.is_empty() {
            return Ok(vec![None; sequences.len()]);
        }
        let mut reader = self.reader()?;
        let rows = reader
            .client()
            .query(
                "SELECT DISTINCT q.seq, e.epoch \
                 FROM UNNEST($1::bigint[]) AS q(seq) \
                 JOIN epochs e ON e.last_request >= q.seq AND e.first_request <= q.seq",
                &[&valid],
            )
            .map_err(Error::backend)?;
        let mut by_seq: HashMap<i64, Epoch> = HashMap::with_capacity(rows.len());
        for r in rows {
            by_seq.insert(r.get(0), epoch_of(r.get(1))?);
        }
        Ok(sequences
            .iter()
            .map(|&s| i64::try_from(s).ok().and_then(|s| by_seq.get(&s).copied()))
            .collect())
    }

    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>> {
        let found = self
            .reader()?
            .client()
            .query_opt(
                "SELECT file, package, bytes FROM modules WHERE module = $1 AND digest = $2",
                &[&module, &digest],
            )
            .map_err(Error::backend)?;
        Ok(found.map(|r| Module {
            module: module.to_owned(),
            digest: digest.to_owned(),
            file: r.get(0),
            package: r.get(1),
            bytes: r.get(2),
        }))
    }

    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        let found = self
            .reader()?
            .client()
            .query_opt("SELECT bytes FROM catalogs WHERE digest = $1", &[&digest])
            .map_err(Error::backend)?;
        Ok(found.map(|r| r.get(0)))
    }

    fn prune(&self, before: Epoch) -> Result<()> {
        let mut client = lock(&self.owner);
        let _gate = self.gate.write();
        let moves = check_prune(
            before,
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        if !moves {
            return Ok(());
        }
        let mut tx = client.transaction().map_err(Error::backend)?;
        if self.timescale {
            tx.batch_execute(
                "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0",
            )
            .map_err(Error::backend)?;
        }
        tx.batch_execute(&sql::prune(before))
            .map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        self.retention.store(before, Ordering::Release);
        Ok(())
    }

    /// Refused: PostgreSQL has its own tool for this. `pg_dump` reads every
    /// table in one repeatable-read transaction, and each publication
    /// commits in one transaction, so a dump of the store's schema holds
    /// exactly one published epoch, just as a DuckDB backup does, without
    /// holding up publication.
    fn backup(&self, _path: &Path) -> Result<Epoch> {
        Err(Error::Invalid(format!(
            "a PostgreSQL store is not copied by the engine: back it up with \
             pg_dump --schema={} --format=custom, and restore it with pg_restore",
            quote(&self.schema)
        )))
    }
}
