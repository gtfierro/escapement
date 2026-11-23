//! The storage interface on PostgreSQL, with TimescaleDB where it is
//! installed.

use crate::sql;
use crate::{Gate, LAYOUT, Options, backend};
use duckdb::arrow::array::{
    ArrayRef, Float64Builder, Int64Builder, StringBuilder, UInt32Builder, UInt64Builder,
};
use duckdb::arrow::datatypes::SchemaRef;
use escapement_series::batch::{
    Extent, edges_schema, extent_batch, readings_schema, versions_schema,
};
use escapement_series::{
    Changes, Edge, End, Epoch, Error, Interval, IntervalSet, NewStream, RecordBatch, Result, Store,
    StreamId, StreamInfo, StreamKind, changed_from_touched, check_feed, check_publish, check_read,
};
use postgres::binary_copy::{BinaryCopyInWriter, BinaryCopyOutIter, BinaryCopyOutRow};
use postgres::fallible_iterator::FallibleIterator;
use postgres::types::Type;
use postgres::{Client, NoTls, Transaction};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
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
    pool: Mutex<Vec<Client>>,
    published: AtomicU64,
    retention: AtomicU64,
    /// Reads share it; pruning, compression and publications that write
    /// into compressed chunks take it alone. Taken after `owner`.
    gate: Gate,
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

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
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
                                   retention BIGINT NOT NULL);",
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
    ddl.push_str(&format!("INSERT INTO store_state VALUES ({LAYOUT}, 0, 0);"));
    ddl
}

impl PostgresStore {
    /// Connects to `url` and opens the store in `options.schema`, or in the
    /// connection's current schema, creating the schema and the tables if
    /// needed. Refuses a schema another engine owns, one that holds other
    /// tables named `readings`, or a store of another layout version.
    pub fn open(url: &str, options: &Options) -> Result<Self> {
        let mut client = Client::connect(url, NoTls).map_err(backend)?;
        let schema = match &options.schema {
            Some(s) => s.clone(),
            None => client
                .query_one("SELECT current_schema()", &[])
                .map_err(backend)?
                .try_get::<_, Option<String>>(0)
                .map_err(backend)?
                .ok_or_else(|| Error::Invalid("the connection has no current schema".into()))?,
        };
        client
            .batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS {s}; SET search_path TO {s}, public;",
                s = quote(&schema)
            ))
            .map_err(backend)?;
        let owned: bool = client
            .query_one(
                "SELECT pg_try_advisory_lock($1, hashtext(current_database() || '.' || $2))",
                &[&LOCK_CLASS, &schema],
            )
            .map_err(backend)?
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
            .map_err(backend)?
            .get(0);
        let exists = |client: &mut Client, table: &str| -> Result<bool> {
            Ok(client
                .query_one(
                    "SELECT to_regclass($1) IS NOT NULL",
                    &[&format!("{}.{table}", quote(&schema))],
                )
                .map_err(backend)?
                .get(0))
        };
        if !exists(&mut client, "store_state")? {
            if exists(&mut client, "readings")? {
                return Err(Error::Invalid(format!(
                    "schema {schema:?} holds tables that are not an Escapement store of layout {LAYOUT}"
                )));
            }
            let mut tx = client.transaction().map_err(backend)?;
            tx.batch_execute(&tables(timescale, options))
                .map_err(backend)?;
            tx.commit().map_err(backend)?;
        }
        let row = client
            .query_one("SELECT layout, published, retention FROM store_state", &[])
            .map_err(backend)?;
        let layout: i32 = row.get(0);
        if layout != LAYOUT {
            return Err(Error::Invalid(format!(
                "schema {schema:?} is a store of layout {layout}; this build reads layout {LAYOUT}"
            )));
        }
        let (published, retention): (i64, i64) = (row.get(1), row.get(2));
        client
            .batch_execute(
                "CREATE TEMP TABLE keys (stream INTEGER, event_time BIGINT) ON COMMIT DELETE ROWS;
                 CREATE TEMP TABLE began (stream INTEGER, event_time BIGINT,
                     value DOUBLE PRECISION, text TEXT) ON COMMIT DELETE ROWS;",
            )
            .map_err(backend)?;
        Ok(Self {
            url: url.to_owned(),
            schema,
            timescale,
            owner: Mutex::new(client),
            pool: Mutex::new(Vec::new()),
            published: AtomicU64::new(published as u64),
            retention: AtomicU64::new(retention as u64),
            gate: Gate::default(),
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
                let mut c = Client::connect(&self.url, NoTls).map_err(backend)?;
                c.batch_execute(&format!(
                    "SET search_path TO {}, public",
                    quote(&self.schema)
                ))
                .map_err(backend)?;
                c
            }
        };
        Ok(Pooled {
            store: self,
            client: Some(client),
        })
    }

    fn read<T>(&self, epoch: Epoch, f: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let _gate = self.gate.read();
        check_read(
            epoch,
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
            .map_err(backend)?;
        let out = f(client);
        let end = client.batch_execute(if out.is_ok() { "COMMIT" } else { "ROLLBACK" });
        if end.is_err() {
            // Not returned to the pool in an unknown state.
            pooled.client = None;
        }
        let out = out?;
        end.map_err(backend)?;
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
    pub fn compress(&self, before: escapement_series::Time) -> Result<usize> {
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
            .map_err(backend)?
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
                .map_err(backend)?;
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
        streams: &[NewStream],
        changes: &Changes,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut client = lock(&self.owner);
        check_publish(epoch, self.published.load(Ordering::Acquire), changes)?;
        let e = i64::try_from(epoch).map_err(|_| Error::Invalid("epoch exceeds BIGINT".into()))?;
        for (_, value) in changes.began() {
            value.check()?;
        }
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
        let mut tx = client.transaction().map_err(backend)?;
        if self.timescale {
            // Recomputing ninety days of one stream replaces 129,600 rows;
            // TimescaleDB's default limit is 100,000.
            tx.batch_execute(
                "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0",
            )
            .map_err(backend)?;
        }
        let taken = tx
            .execute(
                "UPDATE store_state SET published = $1 WHERE published = $2",
                &[&e, &(e - 1)],
            )
            .map_err(backend)?;
        if taken != 1 {
            return Err(Error::Conflict(
                "another publisher changed the store".to_owned(),
            ));
        }
        add_streams(&mut tx, streams)?;
        let altered: Vec<i32> = changes.streams().iter().map(|s| s.0 as i32).collect();
        if !altered.is_empty() {
            let present: Vec<i32> = tx
                .query("SELECT id FROM streams WHERE id = ANY($1)", &[&altered])
                .map_err(backend)?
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
                        moved += tx.execute(&move_rows(&within), &[]).map_err(backend)?;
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
                moved += tx.execute(&move_rows(&within), &[]).map_err(backend)?;
            }
            if moved != ended {
                return Err(Error::Conflict(format!(
                    "{moved} stored readings match the {} keys the epoch alters, \
                     where {ended} were expected",
                    changes.len()
                )));
            }
            tx.execute(
                &format!(
                    "INSERT INTO readings SELECT stream, event_time, value, text, {e} FROM began"
                ),
                &[],
            )
            .map_err(backend)?;
        }
        before_commit()?;
        tx.commit().map_err(backend)?;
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
    let writer = tx.copy_in("COPY keys FROM STDIN BINARY").map_err(backend)?;
    let mut keys = BinaryCopyInWriter::new(writer, &[Type::INT4, Type::INT8]);
    for (key, _) in changes.iter() {
        keys.write(&[&(key.stream.0 as i32), &key.time])
            .map_err(backend)?;
    }
    keys.finish().map_err(backend)?;
    let writer = tx
        .copy_in("COPY began FROM STDIN BINARY")
        .map_err(backend)?;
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
            .map_err(backend)?;
    }
    began.finish().map_err(backend)?;
    tx.batch_execute("ANALYZE keys").map_err(backend)?;
    Ok(())
}

/// Adds `streams`, refusing an id or name already taken.
fn add_streams(tx: &mut Transaction<'_>, streams: &[NewStream]) -> Result<()> {
    for (i, s) in streams.iter().enumerate() {
        let id = s.id.0 as i32;
        let taken: i64 = tx
            .query_one(
                "SELECT count(*) FROM streams WHERE id = $1 OR name = $2",
                &[&id, &s.name],
            )
            .map_err(backend)?
            .get(0);
        let repeated = streams[..i]
            .iter()
            .any(|t| t.id == s.id || t.name == s.name);
        if taken > 0 || repeated {
            return Err(Error::StreamExists {
                id: s.id,
                name: s.name.clone(),
            });
        }
        tx.execute(
            "INSERT INTO streams VALUES ($1, $2, $3)",
            &[&id, &s.name, &s.kind.as_str()],
        )
        .map_err(backend)?;
    }
    Ok(())
}

/// Builds the columns of readings, from `offset` in each row.
#[derive(Default)]
struct ReadingColumns {
    stream: UInt32Builder,
    time: Int64Builder,
    value: Float64Builder,
    text: StringBuilder,
}

impl ReadingColumns {
    fn push(&mut self, row: &BinaryCopyOutRow, offset: usize) -> Result<()> {
        let stream: i32 = row.try_get(offset).map_err(backend)?;
        self.stream.append_value(stream as u32);
        self.time
            .append_value(row.try_get(offset + 1).map_err(backend)?);
        self.value
            .append_option(row.try_get::<Option<f64>>(offset + 2).map_err(backend)?);
        self.text
            .append_option(row.try_get::<Option<&str>>(offset + 3).map_err(backend)?);
        Ok(())
    }

    fn finish(mut self) -> Vec<ArrayRef> {
        vec![
            Arc::new(self.stream.finish()),
            Arc::new(self.time.finish()),
            Arc::new(self.value.finish()),
            Arc::new(self.text.finish()),
        ]
    }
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
        .map_err(backend)?;
    let mut rows = BinaryCopyOutIter::new(reader, types);
    while let Some(row) = rows.next().map_err(backend)? {
        each(&row)?;
    }
    Ok(())
}

const READING_TYPES: [Type; 4] = [Type::INT4, Type::INT8, Type::FLOAT8, Type::TEXT];

fn readings(client: &mut Client, query: &str, schema: SchemaRef) -> Result<RecordBatch> {
    let mut columns = ReadingColumns::default();
    copy_out(client, query, &READING_TYPES, |row| columns.push(row, 0))?;
    Ok(RecordBatch::try_new(schema, columns.finish())?)
}

impl Store for PostgresStore {
    fn published(&self) -> Result<Epoch> {
        Ok(self.published.load(Ordering::Acquire))
    }

    fn retention(&self) -> Result<Epoch> {
        Ok(self.retention.load(Ordering::Acquire))
    }

    fn streams(&self) -> Result<Vec<StreamInfo>> {
        let mut pooled = self.reader()?;
        pooled
            .client()
            .query("SELECT id, name, kind FROM streams ORDER BY id", &[])
            .map_err(backend)?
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

    fn stream_ids(&self, names: &[&str]) -> Result<Vec<Option<StreamId>>> {
        let mut pooled = self.reader()?;
        let client = pooled.client();
        let statement = client
            .prepare("SELECT id FROM streams WHERE name = $1")
            .map_err(backend)?;
        names
            .iter()
            .map(|name| {
                Ok(client
                    .query_opt(&statement, &[name])
                    .map_err(backend)?
                    .map(|r| StreamId(r.get::<_, i32>(0) as u32)))
            })
            .collect()
    }

    fn range(&self, epoch: Epoch, requests: &[(StreamId, Interval)]) -> Result<RecordBatch> {
        self.read(epoch, |client| {
            let merged = sql::merge(requests);
            if merged.is_empty() {
                return Ok(RecordBatch::new_empty(readings_schema()));
            }
            let selection = sql::select(&merged);
            let columns = "stream, event_time, value, text";
            let query = if selection.exact {
                let inner = sql::as_of(epoch, columns, &selection.predicate);
                format!("SELECT {columns} FROM ({inner}) x ORDER BY stream, event_time")
            } else {
                let values = sql::values_rows(selection.intervals.iter().map(|(s, lo, hi)| {
                    [format!("{s}"), format!("{lo}::int8"), format!("{hi}::int8")]
                }));
                let inner = sql::as_of(
                    epoch,
                    columns,
                    "stream = q.stream AND event_time >= q.lo AND event_time < q.hi",
                );
                format!(
                    "SELECT x.* FROM (VALUES {values}) q(stream, lo, hi) \
                     CROSS JOIN LATERAL ({inner}) x ORDER BY x.stream, x.event_time"
                )
            };
            readings(client, &query, readings_schema())
        })
    }

    fn edges(&self, epoch: Epoch, requests: &[Edge]) -> Result<RecordBatch> {
        self.read(epoch, |client| {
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
                        format!(
                            "({i}, {}, {}::int8, {}::int8, {}::int8)",
                            e.stream.0,
                            e.interval.start.max(sql::FIRST_TIME),
                            e.interval.end,
                            e.limit.min(i64::MAX as u64)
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
                            WHERE {within} AND since <= {epoch} \
                            ORDER BY event_time {order} LIMIT q.lim) \
                         UNION ALL \
                         (SELECT stream, event_time, value, text FROM history \
                            WHERE {within} AND since <= {epoch} AND until > {epoch} \
                            ORDER BY event_time {order} LIMIT q.lim)) u \
                       ORDER BY event_time {order} LIMIT q.lim) x",
                    values = asked.join(", ")
                ));
            }
            if blocks.is_empty() {
                return Ok(RecordBatch::new_empty(edges_schema()));
            }
            let query = format!(
                "SELECT request, stream, event_time, value, text FROM ({}) z ORDER BY request, ord",
                blocks.join(" UNION ALL ")
            );
            let mut request = UInt32Builder::new();
            let mut columns = ReadingColumns::default();
            let types = [Type::INT4, Type::INT4, Type::INT8, Type::FLOAT8, Type::TEXT];
            copy_out(client, &query, &types, |row| {
                request.append_value(row.try_get::<i32>(0).map_err(backend)? as u32);
                columns.push(row, 1)
            })?;
            let mut all: Vec<ArrayRef> = vec![Arc::new(request.finish())];
            all.extend(columns.finish());
            Ok(RecordBatch::try_new(edges_schema(), all)?)
        })
    }

    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> Result<RecordBatch> {
        self.read(epoch, |client| {
            let predicate = sql::streams_within(streams, interval);
            let inner = sql::as_of(epoch, "stream, event_time", &predicate);
            let rows = client
                .query(
                    &format!(
                        "SELECT stream, count(*), min(event_time), max(event_time) \
                         FROM ({inner}) x GROUP BY stream ORDER BY stream"
                    ),
                    &[],
                )
                .map_err(backend)?;
            let rows: Vec<Extent> = rows
                .iter()
                .map(|r| Extent {
                    stream: StreamId(r.get::<_, i32>(0) as u32),
                    count: r.get::<_, i64>(1) as u64,
                    first: r.get(2),
                    last: r.get(3),
                })
                .collect();
            Ok(extent_batch(&rows))
        })
    }

    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        let _gate = self.gate.read();
        check_feed(
            after,
            through,
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        if streams.is_empty() {
            return Ok(Vec::new());
        }
        let query = format!(
            "SELECT DISTINCT stream, event_time FROM ({}) x",
            sql::touched(&sql::streams_in(streams.iter().copied()), after, through)
        );
        let mut times: BTreeMap<StreamId, Vec<i64>> = BTreeMap::new();
        self.snapshot(|client| {
            copy_out(client, &query, &[Type::INT4, Type::INT8], |row| {
                let stream: i32 = row.try_get(0).map_err(backend)?;
                times
                    .entry(StreamId(stream as u32))
                    .or_default()
                    .push(row.try_get(1).map_err(backend)?);
                Ok(())
            })
        })?;
        Ok(streams
            .iter()
            .map(|s| changed_from_touched(times.get(s).cloned().unwrap_or_default()))
            .collect())
    }

    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<RecordBatch> {
        let _gate = self.gate.read();
        let (published, retention) = (
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        );
        match after {
            Some(a) => check_feed(a, through, published, retention)?,
            None => check_read(through, published, retention)?,
        }
        let inner = sql::versions(through, &sql::streams_within(streams, interval), after);
        let query = format!("SELECT * FROM ({inner}) x ORDER BY stream, event_time, since");
        let mut columns = ReadingColumns::default();
        let mut since = UInt64Builder::new();
        let mut until = UInt64Builder::new();
        let types = [
            Type::INT4,
            Type::INT8,
            Type::FLOAT8,
            Type::TEXT,
            Type::INT8,
            Type::INT8,
        ];
        self.snapshot(|client| {
            copy_out(client, &query, &types, |row| {
                columns.push(row, 0)?;
                since.append_value(row.try_get::<i64>(4).map_err(backend)? as u64);
                until.append_option(
                    row.try_get::<Option<i64>>(5)
                        .map_err(backend)?
                        .map(|u| u as u64),
                );
                Ok(())
            })
        })?;
        let mut all = columns.finish();
        all.push(Arc::new(since.finish()));
        all.push(Arc::new(until.finish()));
        Ok(RecordBatch::try_new(versions_schema(), all)?)
    }

    fn publish(&self, epoch: Epoch, streams: &[NewStream], changes: &Changes) -> Result<()> {
        self.publish_with(epoch, streams, changes, &mut || Ok(()))
    }

    fn prune(&self, before: Epoch) -> Result<()> {
        let mut client = lock(&self.owner);
        let _gate = self.gate.write();
        let published = self.published.load(Ordering::Acquire);
        if before > published {
            return Err(Error::NotPublished {
                epoch: before,
                published,
            });
        }
        if before <= self.retention.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut tx = client.transaction().map_err(backend)?;
        if self.timescale {
            tx.batch_execute(
                "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0",
            )
            .map_err(backend)?;
        }
        tx.batch_execute(&format!(
            "DELETE FROM history WHERE until <= {before};
             UPDATE store_state SET retention = {before};"
        ))
        .map_err(backend)?;
        tx.commit().map_err(backend)?;
        self.retention.store(before, Ordering::Release);
        Ok(())
    }
}
