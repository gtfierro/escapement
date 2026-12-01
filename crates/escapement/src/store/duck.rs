//! The storage interface on a DuckDB file.

use crate::geometry::{Interval, IntervalSet};
use crate::plan::{InstanceId, Plan};
use crate::series::batch::{
    EdgeRow, edges_batch, edges_rows, edges_schema, extent_schema, feed_schema, readings_schema,
    versions_schema,
};
use crate::series::{
    Catalog, Edge, End, Entry, Epoch, EpochRecord, Error, FeedKey, Module, NewStream, PlanHistory,
    Publication, Reading, Records, Request, RequestId, Result, Sequence, Staging, Store, StreamId,
    StreamInfo, StreamKind, check_feed, check_plan_read, check_plan_versions, check_prune,
    check_publish, check_read, check_records, check_stage, check_through, check_versions,
    intervals_text, unstaged,
};
use crate::store::current::Current;
use crate::store::sql;
use crate::store::{
    Gate, LAYOUT, Names, Options, StoredBinding, StoredEpoch, active_at, bigint, binding_row,
    changed_sets, check_append_identities, dated, epoch_columns, epoch_of, epoch_row, forgotten,
    instance_row, last_of_each, lock, mismatched, pending_row, plan_changes, plan_moved, raced,
    record_row, seen_through, staging_row, stored_plan, template_row,
};
use arrow_array::RecordBatch;
use duckdb::arrow::array::AsArray;
use duckdb::arrow::compute::concat_batches;
use duckdb::arrow::datatypes::{Int64Type, SchemaRef, UInt32Type};
use duckdb::{Connection, params};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

const TABLES: &str = "
CREATE TABLE streams (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL UNIQUE,
                      kind VARCHAR NOT NULL);
-- No key or index: DuckDB finds keys by the row groups' statistics.
CREATE TABLE readings (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                       value DOUBLE, text VARCHAR, since BIGINT NOT NULL);
CREATE TABLE history (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                      value DOUBLE, text VARCHAR, since BIGINT NOT NULL,
                      until BIGINT NOT NULL);
-- The plan, each row with the epoch that added it and the one that ended it.
CREATE TABLE templates (id VARCHAR NOT NULL, definition JSON NOT NULL,
                        annotations JSON NOT NULL, since BIGINT NOT NULL, until BIGINT);
CREATE TABLE instances (template VARCHAR NOT NULL, key VARCHAR NOT NULL,
                        parameters JSON NOT NULL, outputs JSON NOT NULL,
                        annotations JSON NOT NULL, since BIGINT NOT NULL, until BIGINT);
CREATE TABLE bindings (template VARCHAR NOT NULL, instance VARCHAR NOT NULL,
                       role VARCHAR NOT NULL, stream INTEGER NOT NULL, valid_from BIGINT,
                       valid_to BIGINT, context VARCHAR NOT NULL, since BIGINT NOT NULL,
                       until BIGINT);
-- Maintenance records, each row with the epoch that set it and the one that
-- ended it. `error` is NULL for an instance that is only behind.
CREATE TABLE maintenance (template VARCHAR NOT NULL, instance VARCHAR NOT NULL,
                          definition VARCHAR NOT NULL, reflects BIGINT NOT NULL, error JSON,
                          since BIGINT NOT NULL, until BIGINT);
-- Staged refreshes: one row of progress per instance, and its rows.
CREATE TABLE staging (template VARCHAR NOT NULL, instance VARCHAR NOT NULL,
                      pinned BIGINT NOT NULL, definition VARCHAR NOT NULL,
                      finished JSON NOT NULL, region JSON NOT NULL);
CREATE TABLE staged (template VARCHAR NOT NULL, instance VARCHAR NOT NULL,
                     stream INTEGER NOT NULL, event_time BIGINT NOT NULL, value DOUBLE,
                     text VARCHAR);
-- One row: the layout version, the published epoch, the retention point and
-- the last request applied.
CREATE TABLE store_state (layout INTEGER NOT NULL, published BIGINT NOT NULL,
                          retention BIGINT NOT NULL, applied BIGINT NOT NULL);
-- The log: each request whose identity is kept, with its encoding until an
-- epoch applies it. Appends write it and `log_state`, publications only
-- clear payloads, so the two never change the same row.
CREATE TABLE log (seq BIGINT NOT NULL, source VARCHAR NOT NULL,
                       request_id VARCHAR NOT NULL, digest VARCHAR NOT NULL,
                       kind VARCHAR NOT NULL, payload BLOB);
-- One row: the last request appended.
CREATE TABLE log_state (accepted BIGINT NOT NULL);
-- One row per published epoch: the requests it applied, whether it activated
-- a plan, and what its publisher noted.
CREATE TABLE epochs (epoch BIGINT NOT NULL, first_request BIGINT, last_request BIGINT,
                     activated BOOLEAN NOT NULL, committed BIGINT, report JSON);
-- The bytes of each version of a module a plan names.
CREATE TABLE modules (module VARCHAR NOT NULL, digest VARCHAR NOT NULL, file VARCHAR NOT NULL,
                      package BOOLEAN NOT NULL, bytes BLOB NOT NULL);
-- Opaque application catalog payloads, content-addressed by digest.
CREATE TABLE catalogs (digest VARCHAR NOT NULL, bytes BLOB NOT NULL);
";

/// A DuckDB file that holds an Escapement store.
///
/// One thread publishes at a time; any number read at once, each on its own
/// connection, without waiting for a publication. DuckDB's lock on the file
/// keeps every other process out, even readers.
pub struct DuckStore {
    path: PathBuf,
    /// The connection that publishes.
    owner: Mutex<Connection>,
    /// The connection that appends to the log, so that appends never wait
    /// for a publication.
    logger: Mutex<Connection>,
    /// A connection only cloned, so that opening a reader never waits for a
    /// publication to release the owner.
    source: Mutex<Connection>,
    /// Connections for reads, cloned from `source` as needed.
    pool: Mutex<Vec<Connection>>,
    published: AtomicU64,
    retention: AtomicU64,
    /// Reads share it; pruning takes it alone, so that no read can pass the
    /// retention check and then lose the rows it reads.
    gate: Gate,
    /// The active plan and the streams, between the publications that
    /// change them.
    current: Current,
    run_gap: i64,
    // Dropped after the connections, so a new owner opens after shutdown.
    _file: Option<FileOwner>,
}

struct FileOwner(PathBuf);

impl FileOwner {
    fn paths() -> &'static Mutex<BTreeSet<PathBuf>> {
        static PATHS: OnceLock<Mutex<BTreeSet<PathBuf>>> = OnceLock::new();
        PATHS.get_or_init(Mutex::default)
    }

    fn acquire(path: &Path) -> Result<Self> {
        let canonical = path.canonicalize().map_err(Error::backend)?;
        if !lock(Self::paths()).insert(canonical.clone()) {
            return Err(Error::Invalid(format!(
                "{} is owned by another engine",
                path.display()
            )));
        }
        Ok(Self(canonical))
    }
}

impl Drop for FileOwner {
    fn drop(&mut self) {
        lock(Self::paths()).remove(&self.0);
    }
}

/// The first window an edge search tries, from the requested end: one hour.
const FIRST_WINDOW: i128 = 3_600_000_000_000;

/// How much each later window is wider than the one before.
const WINDOW_GROWTH: i128 = 32;

/// `edge` limited to the `width` of its interval nearest its requested end.
fn window(edge: &Edge, width: i128) -> Edge {
    let (start, end) = (edge.interval.start as i128, edge.interval.end as i128);
    let interval = match edge.end {
        End::Newest if end - start > width => {
            Interval::new((end - width) as i64, edge.interval.end)
        }
        End::Oldest if end - start > width => {
            Interval::new(edge.interval.start, (start + width) as i64)
        }
        _ => edge.interval,
    };
    Edge { interval, ..*edge }
}

/// A reader connection, returned to the pool when dropped.
struct Pooled<'a> {
    store: &'a DuckStore,
    connection: Option<Connection>,
}

impl std::ops::Deref for Pooled<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.connection.as_ref().expect("held until drop")
    }
}

impl Drop for Pooled<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.connection.take() {
            lock(&self.store.pool).push(c);
        }
    }
}

fn count(conn: &Connection, sql: &str) -> Result<i64> {
    conn.query_row(sql, [], |r| r.get(0))
        .map_err(Error::backend)
}

/// Replaces the reader connection's requests with `rows`, of (request,
/// stream, lo, hi, limit, newest). A list of thousands of rows is far
/// cheaper appended than parsed as SQL.
fn fill_requests(
    conn: &Connection,
    rows: impl IntoIterator<Item = (usize, u32, i64, i64, i64, bool)>,
) -> Result<()> {
    conn.execute_batch("DELETE FROM requests")
        .map_err(Error::backend)?;
    let mut appender = conn
        .appender_to_catalog_and_db("requests", "temp", "main")
        .map_err(Error::backend)?;
    for (request, stream, lo, hi, limit, newest) in rows {
        appender
            .append_row(params![
                request as i32,
                stream as i32,
                lo,
                hi,
                limit,
                newest
            ])
            .map_err(Error::backend)?;
    }
    appender.flush().map_err(Error::backend)?;
    Ok(())
}

/// The first `limit` readings of each request from its requested end, in
/// one query. Requests are numbered by their index in the call.
fn edges_query(conn: &Connection, epoch: Epoch, asked: &[(usize, Edge)]) -> Result<RecordBatch> {
    if let Some(batch) = uniform_edges(conn, epoch, asked)? {
        return Ok(batch);
    }
    let merged = sql::merge(
        &asked
            .iter()
            .map(|(_, e)| (e.stream, e.interval))
            .collect::<Vec<_>>(),
    );
    let selection = sql::select(&merged);
    let inner = sql::as_of(
        epoch,
        "stream, event_time, value, text",
        &selection.predicate,
    );
    fill_requests(
        conn,
        asked.iter().map(|(i, e)| {
            let (lo, hi, limit) = sql::edge_bounds(e);
            (*i, e.stream.0, lo, hi, limit, e.end == End::Newest)
        }),
    )?;
    let query = format!(
        "WITH q AS (SELECT * FROM requests), s AS ({inner}) \
         SELECT request::UINTEGER, stream::UINTEGER, event_time, value, text FROM ( \
           SELECT q.request, s.stream, s.event_time, s.value, s.text, q.lim, \
                  row_number() OVER (PARTITION BY q.request ORDER BY \
                    CASE WHEN q.newest THEN s.event_time END DESC NULLS LAST, \
                    s.event_time) AS rn \
           FROM q JOIN s ON s.stream = q.stream \
             AND s.event_time >= q.lo AND s.event_time < q.hi) x \
         WHERE rn <= lim ORDER BY request, rn"
    );
    batch(conn, &query, edges_schema())
}

/// A top-N aggregate can keep just N candidates per stream when all
/// requests have the same bounds, direction and limit.
fn uniform_edges(
    conn: &Connection,
    epoch: Epoch,
    asked: &[(usize, Edge)],
) -> Result<Option<RecordBatch>> {
    let Some((_, first)) = asked.first() else {
        return Ok(None);
    };
    // For a large N the window query avoids allocating a large aggregate
    // state for streams that may have very few readings.
    if first.limit > 32
        || asked.len() > 1024
        || !asked
            .iter()
            .all(|(_, e)| (e.interval, e.end, e.limit) == (first.interval, first.end, first.limit))
    {
        return Ok(None);
    }
    let predicate = sql::streams_within(
        Some(&asked.iter().map(|(_, e)| e.stream).collect::<Vec<_>>()),
        first.interval,
    );
    let inner = sql::as_of(epoch, "stream, event_time, value, text", &predicate);
    let (aggregate, order) = match first.end {
        End::Newest => ("arg_max", "DESC"),
        End::Oldest => ("arg_min", "ASC"),
    };
    let values = asked
        .iter()
        .map(|(i, e)| format!("({i}, {})", e.stream.0))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = first.limit;
    // DuckDB's top-N aggregate normalizes signed zero inside a struct.
    // Carry its sign separately so an edge matches a range bit for bit.
    let query = format!(
        "WITH picked AS (SELECT stream, unnest({aggregate}(\
           struct_pack(t := event_time, n := value, s := text, neg := signbit(value)), \
             event_time, {limit})) r \
         FROM ({inner}) GROUP BY stream) \
         SELECT q.request::UINTEGER, p.stream::UINTEGER, p.r.t, \
           CASE WHEN p.r.n = 0 AND p.r.neg THEN CAST('-0.0' AS DOUBLE) ELSE p.r.n END, p.r.s \
         FROM picked p JOIN (VALUES {values}) q(request, stream) USING (stream) \
         ORDER BY q.request, p.r.t {order}"
    );
    batch(conn, &query, edges_schema()).map(Some)
}

/// Tightens a search that starts at an unbounded end. Both tables count:
/// the newest or oldest value visible at a past epoch may be in history.
fn bound_edges(conn: &Connection, requests: &[Edge]) -> Result<Vec<Edge>> {
    let extreme = |end, unbounded, aggregate: &str| -> Result<Option<i64>> {
        if !requests.iter().any(|r| {
            r.end == end
                && r.limit > 0
                && !r.interval.is_empty()
                && (if end == End::Newest {
                    r.interval.end
                } else {
                    r.interval.start
                }) == unbounded
        }) {
            return Ok(None);
        }
        let sql = format!(
            "SELECT {aggregate}(t) FROM (SELECT {aggregate}(event_time) t FROM readings \
             UNION ALL SELECT {aggregate}(event_time) FROM history)"
        );
        conn.query_row(&sql, [], |r| r.get(0))
            .map_err(Error::backend)
    };
    let max = extreme(End::Newest, i64::MAX, "max")?;
    let min = extreme(End::Oldest, i64::MIN, "min")?;
    Ok(requests
        .iter()
        .map(|r| {
            let mut e = *r;
            if e.end == End::Newest
                && e.interval.end == i64::MAX
                && let Some(max) = max
            {
                e.interval.end = max + 1;
            } else if e.end == End::Oldest
                && e.interval.start == i64::MIN
                && let Some(min) = min
            {
                e.interval.start = min;
            }
            e
        })
        .collect())
}

/// Combines Arrow batches returned by DuckDB into a single batch with `schema`.
/// Skips `concat_batches` when DuckDB already produced a single batch.
fn collect_batches(batches: Vec<RecordBatch>, schema: SchemaRef) -> Result<RecordBatch> {
    let whole = match batches.len() {
        0 => return Ok(RecordBatch::new_empty(schema)),
        1 => batches.into_iter().next().expect("one batch"),
        _ => concat_batches(&batches[0].schema(), &batches).map_err(Error::backend)?,
    };
    RecordBatch::try_new(schema, whole.columns().to_vec())
        .map_err(|e| Error::Invalid(format!("DuckDB returned columns of unexpected types: {e}")))
}

/// Runs a query and returns its result as one batch with `schema`, whose
/// columns the query must produce in order and with the same types.
fn batch(conn: &Connection, sql: &str, schema: SchemaRef) -> Result<RecordBatch> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let batches: Vec<RecordBatch> = statement.query_arrow([]).map_err(Error::backend)?.collect();
    collect_batches(batches, schema)
}

impl DuckStore {
    /// Opens the store in the DuckDB file at `path`, creating the file and
    /// the tables if needed. Refuses unsupported layouts and unrelated
    /// `readings` tables.
    pub fn open(path: &Path, options: &Options) -> Result<Self> {
        let conn = Connection::open(path).map_err(Error::backend)?;
        let file = (path != Path::new(":memory:"))
            .then(|| FileOwner::acquire(path))
            .transpose()?;
        // The JSON extension is linked in. Nothing is ever downloaded.
        conn.execute_batch(
            "SET autoinstall_known_extensions = false; SET autoload_known_extensions = false;",
        )
        .map_err(Error::backend)?;
        let table = |name: &str| {
            count(
                &conn,
                &format!(
                    "SELECT count(*) FROM information_schema.tables \
                     WHERE table_catalog = current_database() AND table_schema = 'main' \
                       AND table_name = '{name}'"
                ),
            )
        };
        if table("store_state")? == 0 {
            if table("readings")? > 0 {
                return Err(Error::Invalid(format!(
                    "{} holds tables that are not an Escapement store of layout {LAYOUT}",
                    path.display()
                )));
            }
            conn.execute_batch(&format!(
                "BEGIN; {TABLES} INSERT INTO store_state VALUES ({LAYOUT}, 0, 0, 0); \
                 INSERT INTO log_state VALUES (0); COMMIT;"
            ))
            .map_err(Error::backend)?;
        }
        let (layout, published, retention): (i32, i64, i64) = conn
            .query_row(
                "SELECT layout, published, retention FROM store_state",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(Error::backend)?;
        if layout != LAYOUT {
            return Err(Error::Invalid(format!(
                "{} is a store of layout {layout}; this build reads layout {LAYOUT}",
                path.display()
            )));
        }
        conn.execute_batch(
            "CREATE TEMP TABLE keys (stream INTEGER, event_time BIGINT);
             CREATE TEMP TABLE began (stream INTEGER, event_time BIGINT, value DOUBLE,
                                      text VARCHAR);",
        )
        .map_err(Error::backend)?;
        Ok(Self {
            path: path.to_owned(),
            source: Mutex::new(conn.try_clone().map_err(Error::backend)?),
            logger: Mutex::new(conn.try_clone().map_err(Error::backend)?),
            owner: Mutex::new(conn),
            pool: Mutex::new(Vec::new()),
            published: AtomicU64::new(published as u64),
            retention: AtomicU64::new(retention as u64),
            gate: Gate::default(),
            current: Current::new(published as u64),
            run_gap: options.run_gap,
            _file: file,
        })
    }

    /// The file the store lives in.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// A new connection to the store's database, for reading the tables
    /// with SQL by hand. Writing through it is invisible to the engine.
    pub fn connection(&self) -> Result<Connection> {
        lock(&self.source).try_clone().map_err(Error::backend)
    }

    fn reader(&self) -> Result<Pooled<'_>> {
        let connection = match lock(&self.pool).pop() {
            Some(c) => c,
            None => {
                let c = self.connection()?;
                // The requests of a read with too many to write as SQL.
                c.execute_batch(
                    "CREATE TEMP TABLE requests (request INTEGER, stream INTEGER, \
                       lo BIGINT, hi BIGINT, lim BIGINT, newest BOOLEAN)",
                )
                .map_err(Error::backend)?;
                c
            }
        };
        Ok(Pooled {
            store: self,
            connection: Some(connection),
        })
    }

    /// Runs `f` on a reader connection once `check`, given the published
    /// epoch and the retention point, passes, holding off pruning until it
    /// returns.
    fn read<T>(
        &self,
        check: impl FnOnce(Epoch, Epoch) -> Result<()>,
        f: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        let _gate = self.gate.read();
        check(
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        f(&*self.reader()?)
    }

    /// The progress of the staged refresh of `instance`, if any.
    fn staging_of(&self, conn: &Connection, instance: &InstanceId) -> Result<Option<Staging>> {
        let mut statement = conn
            .prepare(
                "SELECT pinned, definition, finished::VARCHAR, region::VARCHAR FROM staging \
                 WHERE template = ? AND instance = ?",
            )
            .map_err(Error::backend)?;
        let mut found = statement
            .query(params![instance.template, instance.key])
            .map_err(Error::backend)?;
        match found.next().map_err(Error::backend)? {
            Some(r) => {
                let get = |i| r.get::<_, String>(i).map_err(Error::backend);
                Ok(Some(staging_row(
                    r.get(0).map_err(Error::backend)?,
                    get(1)?,
                    &get(2)?,
                    &get(3)?,
                )?))
            }
            None => Ok(None),
        }
    }

    /// [`Store::publish`], calling `before_commit` inside the transaction
    /// just before it commits. An error from it aborts the publication.
    pub fn publish_with(
        &self,
        epoch: Epoch,
        publication: &Publication,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut conn = lock(&self.owner);
        check_publish(epoch, self.published.load(Ordering::Acquire), publication)?;
        let (streams, changes) = (publication.streams, publication.changes);
        if i64::try_from(epoch).is_err() {
            return Err(Error::Invalid("epoch exceeds BIGINT".to_owned()));
        }
        let tx = conn.transaction().map_err(Error::backend)?;
        apply_requests(&tx, epoch, publication)?;
        add_streams(&tx, streams)?;
        if let Some(plan) = publication.plan {
            write_plan(&tx, epoch, plan, &self.current)?;
        }
        // The plan the records are checked against: the one activated, or
        // the active one.
        let active;
        let checked = match publication.plan {
            Some(plan) => Some(plan),
            None if publication.records.is_empty() => None,
            None => {
                active = self
                    .current
                    .plan(epoch - 1, || load_plan(&tx, epoch - 1, &names(&tx)?))?;
                Some(&active)
            }
        };
        write_records(&tx, epoch, publication, checked)?;
        let altered = changes.streams();
        if !altered.is_empty() {
            let mut found = tx
                .prepare(&format!(
                    "SELECT id FROM streams WHERE {}",
                    sql::streams_in("id", altered.iter().copied())
                ))
                .map_err(Error::backend)?;
            let present: BTreeSet<u32> = found
                .query_map([], |r| r.get(0))
                .map_err(Error::backend)?
                .collect::<std::result::Result<_, _>>()
                .map_err(Error::backend)?;
            if let Some(missing) = altered.iter().find(|s| !present.contains(&s.0)) {
                return Err(Error::UnknownStream(*missing));
            }
        }

        // Move every key the epoch alters out of `readings`. Only the keys it
        // ends should be there; any other means the changes were worked out
        // against another snapshot.
        let ended = changes.ended().count();
        if !changes.is_empty() {
            tx.execute_batch("DELETE FROM keys; DELETE FROM began;")
                .map_err(Error::backend)?;
            {
                let mut keys = tx
                    .appender_to_catalog_and_db("keys", "temp", "main")
                    .map_err(Error::backend)?;
                for (key, _) in changes.iter() {
                    keys.append_row(params![key.stream.0, key.time])
                        .map_err(Error::backend)?;
                }
                keys.flush().map_err(Error::backend)?;
                let mut began = tx
                    .appender_to_catalog_and_db("began", "temp", "main")
                    .map_err(Error::backend)?;
                for (key, value) in changes.began() {
                    began
                        .append_row(params![
                            key.stream.0,
                            key.time,
                            value.as_number(),
                            value.as_text()
                        ])
                        .map_err(Error::backend)?;
                }
                began.flush().map_err(Error::backend)?;
            }
            let runs = sql::runs(changes.iter().map(|(k, _)| k), self.run_gap);
            let within = format!("AND ({})", sql::runs_predicate(&runs, "readings."));
            let moved = tx
                .execute(
                    &format!(
                        "INSERT INTO history \
                         SELECT readings.stream, readings.event_time, readings.value, \
                                readings.text, readings.since, {epoch} \
                         FROM readings SEMI JOIN keys k \
                           ON readings.stream = k.stream AND readings.event_time = k.event_time \
                         WHERE TRUE {within}"
                    ),
                    [],
                )
                .map_err(Error::backend)?;
            let deleted = tx
                .execute(
                    &format!(
                        "DELETE FROM readings USING keys k \
                         WHERE readings.stream = k.stream AND readings.event_time = k.event_time \
                         {within}"
                    ),
                    [],
                )
                .map_err(Error::backend)?;
            if moved != ended || deleted != ended {
                return Err(mismatched(deleted as u64, changes));
            }
            tx.execute(&sql::insert_began(epoch), [])
                .map_err(Error::backend)?;
        }
        before_commit()?;
        tx.commit().map_err(Error::backend)?;
        self.current.published(epoch, publication);
        self.published.store(epoch, Ordering::Release);
        Ok(())
    }
}

/// Publishes `epoch` in `store_state`, unless another publisher has, marks
/// the requests `publication` applies applied, clears their payloads, and
/// adds the epoch's record.
fn apply_requests(tx: &Connection, epoch: Epoch, publication: &Publication) -> Result<()> {
    let (applied, accepted): (i64, i64) = tx
        .query_row(
            "SELECT applied, accepted FROM store_state, log_state",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(Error::backend)?;
    let applied = epoch_of(applied)?;
    let through = publication.through.unwrap_or(applied);
    check_through(through, applied, epoch_of(accepted)?)?;
    let taken = tx
        .execute(
            "UPDATE store_state SET published = ?, applied = ? WHERE published = ?",
            params![bigint(epoch)?, bigint(through)?, bigint(epoch - 1)?],
        )
        .map_err(Error::backend)?;
    if taken != 1 {
        return Err(raced());
    }
    if through > applied {
        let cleared = tx
            .execute(
                "UPDATE log SET payload = NULL \
                 WHERE seq > ? AND seq <= ? AND payload IS NOT NULL",
                params![bigint(applied)?, bigint(through)?],
            )
            .map_err(Error::backend)?;
        if cleared as u64 != through - applied {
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
        publication.note,
    );
    let (first, last, committed, report) = epoch_columns(&record)?;
    tx.execute(
        "INSERT INTO epochs VALUES (?, ?, ?, ?, ?, ?)",
        params![
            bigint(epoch)?,
            first,
            last,
            record.activated,
            committed,
            report
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// The request stored under each identity, and its digest.
fn identities_in(conn: &Connection, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn
        .prepare("SELECT seq, digest FROM log WHERE source = ? AND request_id = ?")
        .map_err(Error::backend)?;
    ids.iter()
        .map(|id| {
            let mut found = statement
                .query(params![id.source, id.id])
                .map_err(Error::backend)?;
            match found.next().map_err(Error::backend)? {
                Some(r) => Ok(Some((
                    epoch_of(r.get(0).map_err(Error::backend)?)?,
                    r.get(1).map_err(Error::backend)?,
                ))),
                None => Ok(None),
            }
        })
        .collect()
}

/// Every stream, by name and id.
fn names(conn: &Connection) -> Result<Names> {
    let mut statement = conn
        .prepare("SELECT id, name, kind FROM streams")
        .map_err(Error::backend)?;
    let rows = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, u32>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(Error::backend)?;
    let streams = rows
        .map(|row| {
            let (id, name, kind) = row.map_err(Error::backend)?;
            Ok(StreamInfo {
                id: StreamId(id),
                name,
                kind: StreamKind::parse(&kind)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Names::new(streams))
}

/// The plan active at `epoch`, read from the plan tables.
fn load_plan(conn: &Connection, epoch: Epoch, names: &Names) -> Result<Plan> {
    stored_plan(&load_history(conn, &active_at(epoch), epoch, names)?.at(epoch))
}

/// The plan rows that satisfy `filter`, as seen through `through`.
fn load_history(
    conn: &Connection,
    filter: &str,
    through: Epoch,
    names: &Names,
) -> Result<PlanHistory> {
    let mut history = PlanHistory::default();
    let mut statement = conn
        .prepare(&format!(
            "SELECT id, definition::VARCHAR, annotations::VARCHAR, since, until \
             FROM templates WHERE {filter}"
        ))
        .map_err(Error::backend)?;
    let mut found = statement.query([]).map_err(Error::backend)?;
    while let Some(r) = found.next().map_err(Error::backend)? {
        let text = |i| r.get::<_, String>(i).map_err(Error::backend);
        let row = template_row(text(0)?, &text(1)?, &text(2)?)?;
        let (since, until) = (
            r.get(3).map_err(Error::backend)?,
            r.get(4).map_err(Error::backend)?,
        );
        history.templates.push(dated(row, since, until, through));
    }
    let mut statement = conn
        .prepare(&format!(
            "SELECT template, key, parameters::VARCHAR, outputs::VARCHAR, annotations::VARCHAR, \
             since, until FROM instances WHERE {filter}"
        ))
        .map_err(Error::backend)?;
    let mut found = statement.query([]).map_err(Error::backend)?;
    while let Some(r) = found.next().map_err(Error::backend)? {
        let text = |i| r.get::<_, String>(i).map_err(Error::backend);
        let row = instance_row(names, text(0)?, text(1)?, [&text(2)?, &text(3)?, &text(4)?])?;
        let (since, until) = (
            r.get(5).map_err(Error::backend)?,
            r.get(6).map_err(Error::backend)?,
        );
        history.instances.push(dated(row, since, until, through));
    }
    let mut statement = conn
        .prepare(&format!(
            "SELECT template, instance, role, stream, valid_from, valid_to, context, since, until \
             FROM bindings WHERE {filter}"
        ))
        .map_err(Error::backend)?;
    let stored = statement
        .query_map([], |r| {
            let binding: StoredBinding = (
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            );
            Ok((binding, r.get::<_, i64>(7)?, r.get::<_, Option<i64>>(8)?))
        })
        .map_err(Error::backend)?;
    for row in stored {
        let (binding, since, until) = row.map_err(Error::backend)?;
        let row = binding_row(names, binding)?;
        history.bindings.push(dated(row, since, until, through));
    }
    Ok(history.sorted())
}

/// Ends the active plan rows `plan` lacks and adds the rows it has that the
/// active plan lacks, at `epoch`. The publication's streams are added.
fn write_plan(tx: &Connection, epoch: Epoch, plan: &Plan, current: &Current) -> Result<()> {
    let names = names(tx)?;
    let active = current.plan(epoch - 1, || load_plan(tx, epoch - 1, &names))?;
    let (ended, added) = plan_changes(&active, plan, &names)?;
    let e = epoch as i64;
    // Each ended row must be exactly one active row.
    let one = |n: duckdb::Result<usize>, table: &str| match n.map_err(Error::backend)? {
        1 => Ok(()),
        _ => Err(plan_moved(table)),
    };
    let mut end = tx
        .prepare("UPDATE templates SET until = ? WHERE id = ? AND until IS NULL")
        .map_err(Error::backend)?;
    for r in &ended.templates {
        one(end.execute(params![e, r.id]), "templates")?;
    }
    let mut end = tx
        .prepare("UPDATE instances SET until = ? WHERE template = ? AND key = ? AND until IS NULL")
        .map_err(Error::backend)?;
    for r in &ended.instances {
        one(end.execute(params![e, r.template, r.key]), "instances")?;
    }
    let mut end = tx
        .prepare(
            "UPDATE bindings SET until = ? WHERE template = ? AND instance = ? AND role = ? \
             AND stream = ? AND valid_from IS NOT DISTINCT FROM ? \
             AND valid_to IS NOT DISTINCT FROM ? AND context = ? AND until IS NULL",
        )
        .map_err(Error::backend)?;
    for r in &ended.bindings {
        let n = end.execute(params![
            e,
            r.template,
            r.instance,
            r.role,
            names.id(&r.stream)?,
            r.valid_from,
            r.valid_to,
            r.context
        ]);
        one(n, "bindings")?;
    }
    // Appended: a prepared insert per row costs a millisecond in DuckDB.
    let none: Option<i64> = None;
    let mut add = tx.appender("templates").map_err(Error::backend)?;
    for r in &added.templates {
        add.append_row(params![
            r.id,
            r.definition.as_str(),
            r.annotations.as_str(),
            e,
            none
        ])
        .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)?;
    let mut add = tx.appender("instances").map_err(Error::backend)?;
    for r in &added.instances {
        add.append_row(params![
            r.template,
            r.key,
            r.parameters.as_str(),
            names.outputs_json(&r.outputs)?,
            r.annotations.as_str(),
            e,
            none
        ])
        .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)?;
    let mut add = tx.appender("bindings").map_err(Error::backend)?;
    for r in &added.bindings {
        add.append_row(params![
            r.template,
            r.instance,
            r.role,
            names.id(&r.stream)?,
            r.valid_from,
            r.valid_to,
            r.context,
            e,
            none
        ])
        .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)?;
    Ok(())
}

/// The records active at `epoch`.
fn load_records(conn: &Connection, epoch: Epoch) -> Result<Records> {
    let mut statement = conn
        .prepare(&format!(
            "SELECT template, instance, definition, reflects, error::VARCHAR FROM maintenance \
             WHERE {}",
            active_at(epoch)
        ))
        .map_err(Error::backend)?;
    let mut found = statement.query([]).map_err(Error::backend)?;
    let mut records = Records::new();
    while let Some(r) = found.next().map_err(Error::backend)? {
        let get = |i| r.get::<_, String>(i).map_err(Error::backend);
        let error: Option<String> = r.get(4).map_err(Error::backend)?;
        records.insert(
            InstanceId::new(get(0)?, get(1)?),
            record_row(get(2)?, r.get(3).map_err(Error::backend)?, error.as_deref())?,
        );
    }
    Ok(records)
}

/// The instances with a staged refresh.
fn staged_instances(conn: &Connection) -> Result<BTreeSet<InstanceId>> {
    let mut statement = conn
        .prepare("SELECT template, instance FROM staging")
        .map_err(Error::backend)?;
    let rows = statement
        .query_map([], |r| {
            Ok(InstanceId::new(
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
            ))
        })
        .map_err(Error::backend)?;
    rows.collect::<std::result::Result<_, _>>()
        .map_err(Error::backend)
}

/// Removes the staged refresh of `id`.
fn remove_staged(conn: &Connection, id: &InstanceId) -> Result<()> {
    for table in ["staging", "staged"] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE template = ? AND instance = ?"),
            params![id.template, id.key],
        )
        .map_err(Error::backend)?;
    }
    Ok(())
}

/// Sets and clears the publication's records at `epoch`, checked against
/// `checked`, the plan after it, which is given when the epoch activates a
/// plan or changes records; and removes the staged refreshes it applies or
/// its plan's removals end. Runs after the plan is written.
fn write_records(
    tx: &Connection,
    epoch: Epoch,
    publication: &Publication,
    checked: Option<&Plan>,
) -> Result<()> {
    let e = bigint(epoch)?;
    if let Some(after) = checked {
        let before = load_records(tx, epoch - 1)?;
        let changes = check_records(epoch, after, &before, publication.records)?;
        let mut end = tx
            .prepare(
                "UPDATE maintenance SET until = ? WHERE template = ? AND instance = ? \
                 AND until IS NULL",
            )
            .map_err(Error::backend)?;
        for id in changes.keys().filter(|id| before.contains_key(*id)) {
            match end
                .execute(params![e, id.template, id.key])
                .map_err(Error::backend)?
            {
                1 => {}
                _ => return Err(plan_moved("maintenance")),
            }
        }
        let none: Option<i64> = None;
        let mut add = tx.appender("maintenance").map_err(Error::backend)?;
        for (id, record) in changes
            .iter()
            .filter_map(|(id, change)| Some((id, change.as_ref()?)))
        {
            add.append_row(params![
                id.template,
                id.key,
                record.definition,
                bigint(record.reflects)?,
                record.error.as_ref().map(|e| e.to_text()),
                e,
                none
            ])
            .map_err(Error::backend)?;
        }
        add.flush().map_err(Error::backend)?;
    }
    if !publication.applied.is_empty() || publication.plan.is_some() {
        let removed = unstaged(
            publication.applied,
            publication.plan,
            &staged_instances(tx)?,
        )?;
        for id in &removed {
            remove_staged(tx, id)?;
        }
    }
    Ok(())
}

/// Adds `streams`, refusing an id or name already taken.
fn add_streams(tx: &Connection, streams: &[NewStream]) -> Result<()> {
    if streams.is_empty() {
        return Ok(());
    }
    names(tx)?.check_new(streams)?;
    let mut add = tx.appender("streams").map_err(Error::backend)?;
    for s in streams {
        add.append_row(params![s.id.0, s.name, s.kind.as_str()])
            .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)
}

impl DuckStore {
    fn load_streams(&self) -> Result<Vec<StreamInfo>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare("SELECT id, name, kind FROM streams ORDER BY id")
            .map_err(Error::backend)?;
        let rows = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(Error::backend)?;
        rows.map(|row| {
            let (id, name, kind) = row.map_err(Error::backend)?;
            Ok(StreamInfo {
                id: StreamId(id),
                name,
                kind: StreamKind::parse(&kind)?,
            })
        })
        .collect()
    }
}

impl Store for DuckStore {
    fn published(&self) -> Result<Epoch> {
        Ok(self.published.load(Ordering::Acquire))
    }

    fn retention(&self) -> Result<Epoch> {
        Ok(self.retention.load(Ordering::Acquire))
    }

    fn streams(&self) -> Result<Vec<StreamInfo>> {
        self.current.streams(|| self.load_streams())
    }

    fn stream_ids(&self, names: &[&str]) -> Result<Vec<Option<StreamId>>> {
        self.current.stream_ids(names, || self.load_streams())
    }

    fn range(&self, epoch: Epoch, requests: &[(StreamId, Interval)]) -> Result<RecordBatch> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |conn| {
                let merged = sql::merge(requests);
                if merged.is_empty() {
                    return Ok(RecordBatch::new_empty(readings_schema()));
                }
                let selection = sql::select(&merged);
                let inner = sql::as_of(
                    epoch,
                    "stream, event_time, value, text",
                    &selection.predicate,
                );
                let query = if selection.exact {
                    format!(
                        "SELECT stream::UINTEGER, event_time, value, text FROM ({inner}) x \
                     ORDER BY stream, event_time"
                    )
                } else {
                    // The intervals of a stream are disjoint, so the latest that
                    // starts at or before a reading is the only one that can hold
                    // it.
                    fill_requests(
                        conn,
                        selection
                            .intervals
                            .iter()
                            .enumerate()
                            .map(|(i, &(s, lo, hi))| (i, s, lo, hi, 0, false)),
                    )?;
                    format!(
                        "SELECT x.stream::UINTEGER, x.event_time, x.value, x.text FROM ({inner}) x \
                     ASOF JOIN requests q \
                       ON x.stream = q.stream AND x.event_time >= q.lo \
                     WHERE x.event_time < q.hi ORDER BY 1, 2"
                    )
                };
                batch(conn, &query, readings_schema())
            },
        )
    }

    /// Searched from the requested end in windows that widen until each
    /// request has its rows or has covered its interval: a row group holds
    /// every stream, so only time prunes, and the newest reading of a stream
    /// would otherwise mean ranking every reading it has.
    fn edges(&self, epoch: Epoch, requests: &[Edge]) -> Result<RecordBatch> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |conn| {
                let bounded = bound_edges(conn, requests)?;
                let requests = bounded.as_slice();
                let mut pending: Vec<usize> = (0..requests.len())
                    .filter(|&i| requests[i].limit > 0 && !requests[i].interval.is_empty())
                    .collect();
                let mut found: BTreeMap<u32, Vec<EdgeRow>> = BTreeMap::new();
                let mut width = FIRST_WINDOW;
                let mut first_round = true;
                while !pending.is_empty() {
                    let narrowed: Vec<(usize, Edge)> = pending
                        .iter()
                        .map(|&i| (i, window(&requests[i], width)))
                        .collect();
                    let result = edges_query(conn, epoch, &narrowed)?;
                    if first_round {
                        // Fast path: when every request finishes on the first
                        // window, return the Arrow batch directly without
                        // unpacking to `Vec<EdgeRow>` and rebuilding it.
                        let req_col = result.column(0).as_primitive::<UInt32Type>();
                        let mut counts = vec![0u64; requests.len()];
                        for i in 0..result.num_rows() {
                            if let Some(slot) = counts.get_mut(req_col.value(i) as usize) {
                                *slot += 1;
                            }
                        }
                        if narrowed.iter().all(|&(i, edge)| {
                            counts[i] >= edge.limit || edge.interval == requests[i].interval
                        }) {
                            return Ok(result);
                        }
                        first_round = false;
                    }
                    let rows = edges_rows(&result, requests)?;
                    let mut got: BTreeMap<u32, Vec<EdgeRow>> = BTreeMap::new();
                    for row in rows {
                        got.entry(row.request).or_default().push(row);
                    }
                    pending = narrowed
                        .into_iter()
                        .filter_map(|(i, edge)| {
                            let rows = got.remove(&(i as u32)).unwrap_or_default();
                            let done = rows.len() as u64 >= edge.limit
                                || edge.interval == requests[i].interval;
                            if done {
                                found.insert(i as u32, rows);
                                None
                            } else {
                                Some(i)
                            }
                        })
                        .collect();
                    width *= WINDOW_GROWTH;
                }
                let rows: Vec<EdgeRow> = found.into_values().flatten().collect();
                Ok(edges_batch(&rows))
            },
        )
    }

    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> Result<RecordBatch> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |conn| {
                let predicate = sql::streams_within(streams, interval);
                let inner = sql::as_of(epoch, "stream, event_time", &predicate);
                let query = format!(
                    "SELECT stream::UINTEGER, count(*)::UBIGINT, min(event_time), max(event_time) \
                 FROM ({inner}) x GROUP BY stream ORDER BY stream"
                );
                batch(conn, &query, extent_schema())
            },
        )
    }

    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        self.read(
            |p, r| check_feed(after, through, p, r),
            |conn| {
                if streams.is_empty() {
                    return Ok(Vec::new());
                }
                let query = format!(
                    "SELECT DISTINCT stream::UINTEGER, event_time FROM ({}) x",
                    sql::touched(
                        &sql::streams_in("stream", streams.iter().copied()),
                        after,
                        through
                    )
                );
                let mut statement = conn.prepare(&query).map_err(Error::backend)?;
                let mut times: BTreeMap<StreamId, Vec<i64>> = BTreeMap::new();
                for b in statement.query_arrow([]).map_err(Error::backend)? {
                    let stream = b.column(0).as_primitive::<UInt32Type>();
                    let time = b.column(1).as_primitive::<Int64Type>();
                    for i in 0..b.num_rows() {
                        times
                            .entry(StreamId(stream.value(i)))
                            .or_default()
                            .push(time.value(i));
                    }
                }
                Ok(changed_sets(streams, times))
            },
        )
    }

    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<RecordBatch> {
        self.read(
            |p, r| check_versions(through, after, p, r),
            |conn| {
                let inner = sql::versions(through, &sql::streams_within(streams, interval), after);
                let query = format!(
                    "SELECT stream::UINTEGER, event_time, value, text, since::UBIGINT, \
                        until::UBIGINT \
                 FROM ({inner}) x ORDER BY stream, event_time, since"
                );
                batch(conn, &query, versions_schema())
            },
        )
    }

    fn feed(
        &self,
        after: Epoch,
        through: Epoch,
        from: Option<FeedKey>,
        skip: u64,
        limit: u64,
    ) -> Result<RecordBatch> {
        self.read(
            |p, r| check_feed(after, through, p, r),
            |conn| {
                let inner = sql::feed(after, through, from, skip, limit);
                let query = format!(
                    "SELECT epoch::UBIGINT, stream::UINTEGER, event_time, value, text, \
                        since::UBIGINT, began FROM ({inner}) x ORDER BY epoch, stream, event_time, began"
                );
                batch(conn, &query, feed_schema())
            },
        )
    }

    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        self.publish_with(epoch, publication, &mut || Ok(()))
    }

    /// Reads rows no later publication changes: those of epoch `epoch` or
    /// before, with an `until`, if any, after it. So the three queries need
    /// no common snapshot, and pruning cannot reach them.
    fn plan(&self, epoch: Epoch) -> Result<Plan> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        self.current.plan(epoch, || {
            let conn = self.reader()?;
            load_plan(&conn, epoch, &names(&conn)?)
        })
    }

    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory> {
        check_plan_versions(through, after, self.published.load(Ordering::Acquire))?;
        let conn = self.reader()?;
        load_history(
            &conn,
            &seen_through(through, after),
            through,
            &names(&conn)?,
        )
    }

    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        load_records(&*self.reader()?, epoch)
    }

    fn staging(&self) -> Result<BTreeMap<InstanceId, Staging>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare(
                "SELECT template, instance, pinned, definition, finished::VARCHAR, \
                 region::VARCHAR FROM staging",
            )
            .map_err(Error::backend)?;
        let mut found = statement.query([]).map_err(Error::backend)?;
        let mut out = BTreeMap::new();
        while let Some(r) = found.next().map_err(Error::backend)? {
            let get = |i| r.get::<_, String>(i).map_err(Error::backend);
            out.insert(
                InstanceId::new(get(0)?, get(1)?),
                staging_row(
                    r.get(2).map_err(Error::backend)?,
                    get(3)?,
                    &get(4)?,
                    &get(5)?,
                )?,
            );
        }
        Ok(out)
    }

    fn staged(&self, instance: &InstanceId) -> Result<RecordBatch> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare(
                "SELECT stream::UINTEGER, event_time, value, text FROM staged \
                 WHERE template = ? AND instance = ? ORDER BY stream, event_time",
            )
            .map_err(Error::backend)?;
        let batches: Vec<RecordBatch> = statement
            .query_arrow(params![instance.template, instance.key])
            .map_err(Error::backend)?
            .collect();
        collect_batches(batches, readings_schema())
    }

    fn stage(&self, instance: &InstanceId, staging: &Staging, rows: &[Reading]) -> Result<()> {
        let mut conn = lock(&self.owner);
        let published = self.published.load(Ordering::Acquire);
        let tx = conn.transaction().map_err(Error::backend)?;
        let names = names(&tx)?;
        let plan = self
            .current
            .plan(published, || load_plan(&tx, published, &names))?;
        let existing = self.staging_of(&tx, instance)?;
        check_stage(
            instance,
            staging,
            rows,
            &plan,
            published,
            existing.as_ref(),
            |name| names.stream_id(name),
        )?;
        let (finished, region) = (
            intervals_text(&staging.finished),
            intervals_text(&staging.region),
        );
        if existing.is_some() {
            tx.execute(
                "UPDATE staging SET finished = ?, region = ? WHERE template = ? AND instance = ?",
                params![finished, region, instance.template, instance.key],
            )
            .map_err(Error::backend)?;
        } else {
            tx.execute(
                "INSERT INTO staging VALUES (?, ?, ?, ?, ?, ?)",
                params![
                    instance.template,
                    instance.key,
                    bigint(staging.pinned)?,
                    staging.definition,
                    finished,
                    region
                ],
            )
            .map_err(Error::backend)?;
        }
        if !rows.is_empty() {
            tx.execute_batch("DELETE FROM began")
                .map_err(Error::backend)?;
            {
                let mut began = tx
                    .appender_to_catalog_and_db("began", "temp", "main")
                    .map_err(Error::backend)?;
                for (key, value) in last_of_each(rows) {
                    began
                        .append_row(params![
                            key.stream.0,
                            key.time,
                            value.as_number(),
                            value.as_text()
                        ])
                        .map_err(Error::backend)?;
                }
                began.flush().map_err(Error::backend)?;
            }
            tx.execute(
                "DELETE FROM staged USING began b WHERE staged.template = ? \
                 AND staged.instance = ? AND staged.stream = b.stream \
                 AND staged.event_time = b.event_time",
                params![instance.template, instance.key],
            )
            .map_err(Error::backend)?;
            tx.execute(
                "INSERT INTO staged SELECT ?, ?, stream, event_time, value, text FROM began",
                params![instance.template, instance.key],
            )
            .map_err(Error::backend)?;
        }
        tx.commit().map_err(Error::backend)
    }

    fn discard(&self, instance: &InstanceId) -> Result<()> {
        let mut conn = lock(&self.owner);
        let tx = conn.transaction().map_err(Error::backend)?;
        remove_staged(&tx, instance)?;
        tx.commit().map_err(Error::backend)
    }

    fn accepted(&self) -> Result<Sequence> {
        epoch_of(count(&*self.reader()?, "SELECT accepted FROM log_state")?)
    }

    fn applied(&self) -> Result<Sequence> {
        epoch_of(count(&*self.reader()?, "SELECT applied FROM store_state")?)
    }

    fn identities(&self, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>> {
        identities_in(&*self.reader()?, ids)
    }

    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[Catalog],
        keep: u64,
    ) -> Result<Sequence> {
        let mut conn = lock(&self.logger);
        let tx = conn.transaction().map_err(Error::backend)?;
        let (accepted, applied): (i64, i64) = tx
            .query_row(
                "SELECT accepted, applied FROM log_state, store_state",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::backend)?;
        let ids: Vec<RequestId> = entries.iter().map(|e| e.id().clone()).collect();
        let held = identities_in(&tx, &ids)?;
        check_append_identities(entries, &held)?;
        let mut sequence = accepted;
        {
            let mut insert = tx
                .prepare("INSERT INTO log VALUES (?, ?, ?, ?, ?, ?)")
                .map_err(Error::backend)?;
            for e in entries {
                sequence += 1;
                insert
                    .execute(params![
                        sequence,
                        e.id().source,
                        e.id().id,
                        e.digest(),
                        e.kind(),
                        e.payload()
                    ])
                    .map_err(Error::backend)?;
            }
            let mut add = tx
                .prepare(
                    "INSERT INTO modules SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS \
                     (SELECT 1 FROM modules WHERE module = ? AND digest = ?)",
                )
                .map_err(Error::backend)?;
            for m in modules {
                add.execute(params![
                    m.module, m.digest, m.file, m.package, m.bytes, m.module, m.digest
                ])
                .map_err(Error::backend)?;
            }
            let mut add_catalog = tx
                .prepare(
                    "INSERT INTO catalogs SELECT ?, ? WHERE NOT EXISTS \
                     (SELECT 1 FROM catalogs WHERE digest = ?)",
                )
                .map_err(Error::backend)?;
            for c in catalogs {
                add_catalog
                    .execute(params![c.digest, c.bytes, c.digest])
                    .map_err(Error::backend)?;
            }
        }
        tx.execute(
            "DELETE FROM log WHERE seq <= ? AND kind <> 'group'",
            [forgotten(sequence, applied, keep)],
        )
        .map_err(Error::backend)?;
        tx.execute("UPDATE log_state SET accepted = ?", [sequence])
            .map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        epoch_of(sequence)
    }

    fn acknowledge_group(&self, id: &RequestId, sequence: Sequence) -> Result<()> {
        lock(&self.logger).execute(
            "UPDATE log SET kind = 'group_acknowledged' WHERE seq = ? AND source = ? AND request_id = ? AND kind = 'group'",
            params![bigint(sequence)?, id.source, id.id],
        ).map_err(Error::backend)?;
        Ok(())
    }

    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare(
                "SELECT seq, kind, payload FROM log \
                 WHERE seq > ? AND payload IS NOT NULL \
                 ORDER BY seq LIMIT ?",
            )
            .map_err(Error::backend)?;
        let rows = statement
            .query_map(params![bigint(after)?, crate::store::limit(limit)], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })
            .map_err(Error::backend)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Error::backend)?;
        rows.iter()
            .map(|(s, kind, payload)| pending_row(*s, kind, payload))
            .collect()
    }

    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare(
                "SELECT epoch, first_request, last_request, activated, committed, \
                        report::VARCHAR \
                 FROM epochs WHERE epoch > ? ORDER BY epoch LIMIT ?",
            )
            .map_err(Error::backend)?;
        let rows = statement
            .query_map(params![bigint(after)?, crate::store::limit(limit)], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .map_err(Error::backend)?
            .collect::<std::result::Result<Vec<StoredEpoch>, _>>()
            .map_err(Error::backend)?;
        rows.into_iter().map(epoch_row).collect()
    }

    fn applied_at(&self, epoch: Epoch) -> Result<Sequence> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        let conn = self.reader()?;
        let found: Option<i64> = conn
            .query_row(&sql::applied_at(epoch), [], |r| r.get(0))
            .map(Some)
            .or_else(|e| match e {
                duckdb::Error::QueryReturnedNoRows => Ok(None),
                e => Err(Error::backend(e)),
            })?;
        epoch_of(found.unwrap_or(0))
    }

    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare("SELECT epoch FROM epochs WHERE first_request <= ? AND last_request >= ?")
            .map_err(Error::backend)?;
        sequences
            .iter()
            .map(|&s| {
                let Ok(s) = i64::try_from(s) else {
                    return Ok(None);
                };
                let mut found = statement.query(params![s, s]).map_err(Error::backend)?;
                match found.next().map_err(Error::backend)? {
                    Some(r) => Ok(Some(epoch_of(r.get(0).map_err(Error::backend)?)?)),
                    None => Ok(None),
                }
            })
            .collect()
    }

    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare("SELECT file, package, bytes FROM modules WHERE module = ? AND digest = ?")
            .map_err(Error::backend)?;
        let mut found = statement
            .query(params![module, digest])
            .map_err(Error::backend)?;
        match found.next().map_err(Error::backend)? {
            Some(r) => Ok(Some(Module {
                module: module.to_owned(),
                digest: digest.to_owned(),
                file: r.get(0).map_err(Error::backend)?,
                package: r.get(1).map_err(Error::backend)?,
                bytes: r.get(2).map_err(Error::backend)?,
            })),
            None => Ok(None),
        }
    }

    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare("SELECT bytes FROM catalogs WHERE digest = ?")
            .map_err(Error::backend)?;
        let mut found = statement.query(params![digest]).map_err(Error::backend)?;
        match found.next().map_err(Error::backend)? {
            Some(r) => Ok(Some(r.get(0).map_err(Error::backend)?)),
            None => Ok(None),
        }
    }

    fn prune(&self, before: Epoch) -> Result<()> {
        let mut conn = lock(&self.owner);
        let _gate = self.gate.write();
        let moves = check_prune(
            before,
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        if !moves {
            return Ok(());
        }
        let tx = conn.transaction().map_err(Error::backend)?;
        tx.execute_batch(&sql::prune(before))
            .map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        self.retention.store(before, Ordering::Release);
        Ok(())
    }
}
