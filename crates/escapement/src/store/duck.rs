//! The storage interface on a DuckDB file.

mod catalog;
mod directory;
mod generation;
#[cfg(test)]
mod hybrid_tests;
mod index;
mod read;
mod segments;
mod settle;

use crate::geometry::{Interval, IntervalSet};
use crate::plan::{Active, InstanceId, Plan};
use crate::series::batch::{EdgeRow, Extent, Reading, Version};
use crate::series::{
    Catalog, Edge, End, Entry, Epoch, EpochRecord, Error, Module, NewStream, PlanHistory,
    Publication, ReadingPages, Records, Request, RequestId, Result, Sequence, Store, StreamId,
    StreamInfo, StreamKind, Streams, Value, Values, altering, changed_width, check_evaluated,
    check_plan_read, check_plan_versions, check_prune, check_publish, check_read, check_records,
    check_span, check_through, check_versions,
};
use crate::store::current::Current;
use crate::store::sql;
use crate::store::{
    Gate, Hooks, LAYOUT, Names, Options, StoredBinding, StoredEpoch, active_at, bigint,
    binding_row, changed_sets, check_append_identities, dated, epoch_columns, epoch_of, epoch_row,
    forgotten, instance_row, lock, mismatched, pending_row, plan_changes, plan_moved, raced,
    record_row, seen_through, stored_plan, template_row, wrong_layout,
};
use duckdb::arrow::array::{Array, AsArray, Float64Array, StringArray};
use duckdb::arrow::datatypes::{Float64Type, Int64Type, UInt32Type, UInt64Type};
use duckdb::{Connection, InterruptHandle, params};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::thread::JoinHandle;

const FLAT_TABLES: &str = "
CREATE TABLE streams (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL UNIQUE,
                      kind VARCHAR NOT NULL);
-- No key or index: DuckDB finds keys by the row groups' statistics.
CREATE TABLE readings (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                       value DOUBLE, text VARCHAR, since BIGINT NOT NULL);
";

const TABLES: &str = "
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
-- ended it. `frontier` is NULL for a record with nothing built, and `error`
-- for an instance whose own work has not failed.
CREATE TABLE maintenance (template VARCHAR NOT NULL, instance VARCHAR NOT NULL,
                          definition VARCHAR NOT NULL, reflects BIGINT NOT NULL,
                          frontier BIGINT, error JSON, since BIGINT NOT NULL, until BIGINT);
-- One row: the layout version, the published epoch, the retention point,
-- the last request applied, and the cursor G.
CREATE TABLE store_state (layout INTEGER NOT NULL, published BIGINT NOT NULL,
                          retention BIGINT NOT NULL, applied BIGINT NOT NULL,
                          evaluated BIGINT NOT NULL);
-- The log: each request whose identity is kept, with its encoding until an
-- epoch applies it. Appends write it and `log_state`, publications only
-- clear payloads, so the two never change the same row.
CREATE TABLE log (seq BIGINT NOT NULL, source VARCHAR NOT NULL,
                       request_id VARCHAR NOT NULL, digest VARCHAR NOT NULL,
                       kind VARCHAR NOT NULL, payload BLOB);
-- One row: the last request appended.
CREATE TABLE log_state (accepted BIGINT NOT NULL);
-- One row per published epoch: the requests it applied, whether it activated
-- a plan, what its publisher noted, and the cursor G as of it.
CREATE TABLE epochs (epoch BIGINT NOT NULL, first_request BIGINT, last_request BIGINT,
                     activated BOOLEAN NOT NULL, committed BIGINT, report JSON,
                     evaluated BIGINT NOT NULL);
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
    hooks: Hooks,
    /// The connection that publishes.
    owner: Mutex<Connection>,
    /// The connection that appends to the log, so that appends never wait
    /// for a publication.
    logger: Mutex<Connection>,
    /// A connection only cloned, so that opening a reader never waits for a
    /// publication to release the owner.
    source: Mutex<Connection>,
    /// Connections for reads, cloned from `source` as needed. Shared with
    /// streaming workers so clean completions return connections to the pool.
    pool: Arc<Mutex<Vec<Connection>>>,
    published: AtomicU64,
    retention: AtomicU64,
    /// Reads share it; pruning takes it alone, so that no read can pass the
    /// retention check and then lose the rows it reads.
    gate: Gate,
    /// The active plan and the streams, between the publications that
    /// change them.
    current: Current,
    run_gap: i64,
    /// Bounds on the times of every row `readings` and `history` hold,
    /// for edge searches from an unbounded end ([`DuckStore::times`]):
    /// `None` until the first such search, then the earliest and latest
    /// time, or `None` inside for no rows.
    times: Mutex<Option<Option<(i64, i64)>>>,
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

/// Beyond this many intervals, [`Store::range`] filters on the hull and
/// joins the intervals rather than writing one predicate term each. DuckDB
/// checks every term against the statistics of every row group, so the
/// predicate's cost grows with its terms. On a table of 3 billion readings,
/// for one-hour windows: 20 intervals took 28 ms as terms and 23 ms joined,
/// 64 took 40 ms and 26 ms, 300 took 217 ms and 30 ms. With a single
/// interval the two are within a millisecond.
const RANGE_TERMS: usize = 8;

/// The first `limit` readings of each request from its requested end, in
/// one query. Requests are numbered by their index in the call.
fn edges_query(
    conn: &Connection,
    epoch: Epoch,
    asked: &[(usize, Edge)],
    values: Option<Values>,
) -> Result<Vec<EdgeRow>> {
    if let Some(rows) = uniform_edges(conn, epoch, asked, values)? {
        return Ok(rows);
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
        values,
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
    query_edges(conn, &query)
}

/// A top-N aggregate can keep just N candidates per stream when all
/// requests have the same bounds, direction and limit.
fn uniform_edges(
    conn: &Connection,
    epoch: Epoch,
    asked: &[(usize, Edge)],
    values: Option<Values>,
) -> Result<Option<Vec<EdgeRow>>> {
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
    let inner = sql::as_of(epoch, "stream, event_time, value, text", &predicate, values);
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
    query_edges(conn, &query).map(Some)
}

/// Tightens a search that starts at an unbounded end to `times`, the
/// earliest and latest time any row may have ([`DuckStore::times`]): both
/// tables count, since the newest or oldest value visible at a past epoch
/// may be in history. `times` is asked for only when some request starts
/// at an unbounded end; when the tables hold no row, every request is empty
/// and none is returned, so the caller skips the widening loop.
fn bound_edges(
    requests: &[Edge],
    times: impl FnOnce() -> Result<Option<(i64, i64)>>,
) -> Result<Vec<Edge>> {
    let unbounded = |r: &Edge| {
        r.limit > 0
            && !r.interval.is_empty()
            && match r.end {
                End::Newest => r.interval.end == i64::MAX,
                End::Oldest => r.interval.start == i64::MIN,
            }
    };
    if !requests.iter().any(unbounded) {
        return Ok(requests.to_vec());
    }
    let Some((min, max)) = times()? else {
        return Ok(Vec::new());
    };
    Ok(requests
        .iter()
        .map(|r| {
            let mut e = *r;
            if e.end == End::Newest && e.interval.end == i64::MAX {
                e.interval.end = max + 1;
            } else if e.end == End::Oldest && e.interval.start == i64::MIN {
                e.interval.start = min;
            }
            e
        })
        .collect())
}

fn value_at(value: &Float64Array, text: &StringArray, i: usize) -> Result<Value> {
    match (value.is_valid(i), text.is_valid(i)) {
        (true, false) => Value::number(value.value(i)),
        (false, true) => Ok(Value::Text(text.value(i).to_owned())),
        _ => Err(Error::Invalid(
            "a stored row must set exactly one of value and text".into(),
        )),
    }
}

fn query_readings(conn: &Connection, sql: &str) -> Result<Vec<Reading>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement.query_arrow([]).map_err(Error::backend)? {
        let stream = b.column(0).as_primitive::<UInt32Type>();
        let time = b.column(1).as_primitive::<Int64Type>();
        let value = b.column(2).as_primitive::<Float64Type>();
        let text = b.column(3).as_string::<i32>();
        for i in 0..b.num_rows() {
            out.push(Reading {
                stream: StreamId(stream.value(i)),
                time: time.value(i),
                value: value_at(value, text, i)?,
            });
        }
    }
    Ok(out)
}

fn query_edges(conn: &Connection, sql: &str) -> Result<Vec<EdgeRow>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement.query_arrow([]).map_err(Error::backend)? {
        let req = b.column(0).as_primitive::<UInt32Type>();
        let stream = b.column(1).as_primitive::<UInt32Type>();
        let time = b.column(2).as_primitive::<Int64Type>();
        let value = b.column(3).as_primitive::<Float64Type>();
        let text = b.column(4).as_string::<i32>();
        for i in 0..b.num_rows() {
            out.push(EdgeRow {
                request: req.value(i),
                reading: Reading {
                    stream: StreamId(stream.value(i)),
                    time: time.value(i),
                    value: value_at(value, text, i)?,
                },
            });
        }
    }
    Ok(out)
}

fn query_extents(conn: &Connection, sql: &str) -> Result<Vec<Extent>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement.query_arrow([]).map_err(Error::backend)? {
        let stream = b.column(0).as_primitive::<UInt32Type>();
        let count = b.column(1).as_primitive::<UInt64Type>();
        let first = b.column(2).as_primitive::<Int64Type>();
        let last = b.column(3).as_primitive::<Int64Type>();
        for i in 0..b.num_rows() {
            out.push(Extent {
                stream: StreamId(stream.value(i)),
                count: count.value(i),
                first: first.value(i),
                last: last.value(i),
            });
        }
    }
    Ok(out)
}

fn query_versions(conn: &Connection, sql: &str) -> Result<Vec<Version>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement.query_arrow([]).map_err(Error::backend)? {
        let stream = b.column(0).as_primitive::<UInt32Type>();
        let time = b.column(1).as_primitive::<Int64Type>();
        let value = b.column(2).as_primitive::<Float64Type>();
        let text = b.column(3).as_string::<i32>();
        let since = b.column(4).as_primitive::<UInt64Type>();
        let until = b.column(5).as_primitive::<UInt64Type>();
        for i in 0..b.num_rows() {
            out.push(Version {
                stream: StreamId(stream.value(i)),
                time: time.value(i),
                value: value_at(value, text, i)?,
                since: since.value(i),
                until: until.is_valid(i).then(|| until.value(i)),
            });
        }
    }
    Ok(out)
}

/// Resolve configuration before opening the catalog, including invalid
/// environment values that must leave the destination untouched.
fn memory_limit(options: &Options) -> Result<Option<u64>> {
    let memory_limit = match options.memory_limit {
        Some(0) => return Err(Error::Invalid("memory_limit must be positive".into())),
        Some(bytes) => Some(bytes),
        None => match std::env::var("ESCAPEMENT_DUCKDB_MEMORY_LIMIT") {
            Ok(raw) if !raw.trim().is_empty() => Some(crate::store::parse_memory_limit(&raw)?),
            _ => None,
        },
    };
    Ok(memory_limit)
}

/// The bundled extensions need no network or shared extension cache.
fn configure(conn: &Connection, memory_limit: Option<u64>) -> Result<()> {
    // The JSON extension is linked in. Nothing is ever downloaded.
    conn.execute_batch(
        "SET autoinstall_known_extensions = false; SET autoload_known_extensions = false;",
    )
    .map_err(Error::backend)?;
    if let Some(bytes) = memory_limit {
        // Applies database-wide across the owner, logger, and cloned reader
        // connections so DuckDB's buffer manager stays bounded on shared hosts.
        conn.execute_batch(&format!("SET memory_limit = '{bytes}B';"))
            .map_err(Error::backend)?;
    }
    Ok(())
}

impl DuckStore {
    /// Opens the store in the DuckDB file at `path`, creating the file and
    /// the tables if needed. Refuses unsupported layouts and unrelated
    /// `readings` tables.
    pub fn open(path: &Path, options: &Options) -> Result<Self> {
        options.storage.validate()?;
        let conn = Connection::open(path).map_err(Error::backend)?;
        let file = (path != Path::new(":memory:"))
            .then(|| FileOwner::acquire(path))
            .transpose()?;
        configure(&conn, memory_limit(options)?)?;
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
                "BEGIN; {FLAT_TABLES} {TABLES} INSERT INTO store_state VALUES ({LAYOUT}, 0, 0, 0, 0); \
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
            return Err(wrong_layout(&path.display().to_string(), layout));
        }
        let activated: i64 = conn
            .query_row(sql::LAST_ACTIVATION, [], |r| r.get(0))
            .map_err(Error::backend)?;
        // The publisher's scratch tables: the keys an epoch alters and its
        // new versions, and the keys of the plan rows and records it ends.
        conn.execute_batch(
            "CREATE TEMP TABLE keys (stream INTEGER, event_time BIGINT);
             CREATE TEMP TABLE began (stream INTEGER, event_time BIGINT, value DOUBLE,
                                      text VARCHAR);
             CREATE TEMP TABLE ended_templates (id VARCHAR);
             CREATE TEMP TABLE ended_instances (template VARCHAR, key VARCHAR);
             CREATE TEMP TABLE ended_bindings (template VARCHAR, instance VARCHAR,
                                               role VARCHAR, stream INTEGER,
                                               valid_from BIGINT, valid_to BIGINT,
                                               context VARCHAR);
             CREATE TEMP TABLE record_ids (template VARCHAR, instance VARCHAR);",
        )
        .map_err(Error::backend)?;
        Ok(Self {
            path: path.to_owned(),
            hooks: options.hooks.clone(),
            source: Mutex::new(conn.try_clone().map_err(Error::backend)?),
            logger: Mutex::new(conn.try_clone().map_err(Error::backend)?),
            owner: Mutex::new(conn),
            pool: Arc::new(Mutex::new(Vec::new())),
            published: AtomicU64::new(published as u64),
            retention: AtomicU64::new(retention as u64),
            gate: Gate::default(),
            current: Current::new(activated as u64),
            run_gap: options.run_gap,
            times: Mutex::new(None),
            _file: file,
        })
    }

    /// The earliest and latest time of any row in `readings` or `history`,
    /// or a wider span; `None` when neither table has a row.
    ///
    /// The first call asks the tables, which on a large store takes most
    /// of a second: DuckDB cannot answer `min` and `max` from its
    /// statistics once rows have been deleted from a row group. Every
    /// publication then widens the span by the times it writes, and rows
    /// that a publication or pruning removes leave it wider than it must
    /// be, which an edge search only pays for in a wider first window.
    /// The lock is held across the first query, so that a publication
    /// that commits meanwhile widens what it finds rather than being
    /// overwritten by it.
    fn times(&self, conn: &Connection) -> Result<Option<(i64, i64)>> {
        let mut times = lock(&self.times);
        if let Some(known) = *times {
            return Ok(known);
        }
        let found: (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT min(lo), max(hi) FROM ( \
                   SELECT min(event_time) lo, max(event_time) hi FROM readings \
                   UNION ALL SELECT min(event_time), max(event_time) FROM history)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::backend)?;
        let known = match found {
            (Some(lo), Some(hi)) => Some((lo, hi)),
            _ => None,
        };
        *times = Some(known);
        Ok(known)
    }

    /// Widens [`DuckStore::times`], once known, by the times `changes`
    /// writes. Called after the publication commits.
    fn widen_times(&self, changes: &crate::series::Changes) {
        let mut times = lock(&self.times);
        let Some(known) = times.as_mut() else {
            return;
        };
        for (key, _) in changes.began() {
            *known = Some(match *known {
                Some((lo, hi)) => (lo.min(key.time), hi.max(key.time)),
                None => (key.time, key.time),
            });
        }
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

    fn take_reader(&self) -> Result<Connection> {
        match lock(&self.pool).pop() {
            Some(c) => Ok(c),
            None => {
                let c = self.connection()?;
                // The requests of a read with too many to write as SQL.
                c.execute_batch(
                    "CREATE TEMP TABLE requests (request INTEGER, stream INTEGER, \
                       lo BIGINT, hi BIGINT, lim BIGINT, newest BOOLEAN)",
                )
                .map_err(Error::backend)?;
                Ok(c)
            }
        }
    }

    fn reader(&self) -> Result<Pooled<'_>> {
        Ok(Pooled {
            store: self,
            connection: Some(self.take_reader()?),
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
        if !publication.records.is_empty() {
            // Checked against the plan after the epoch: the one activated,
            // or the active one, which the store keeps.
            let active;
            let plan = match publication.plan {
                Some(plan) => plan,
                None => {
                    active = self
                        .current
                        .plan(epoch - 1, || load_plan(&tx, epoch - 1, &names(&tx)?))?;
                    active.plan()
                }
            };
            write_records(&tx, epoch, publication, plan)?;
        }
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
        self.hooks
            .at("publish.before_commit")
            .map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        // A crash here must recover the new epoch even before the caches
        // see it. A returned hook error cannot turn a commit into a retry.
        let _ = self.hooks.at("publish.committed");
        self.widen_times(changes);
        self.current.published(epoch, publication);
        self.published.store(epoch, Ordering::Release);
        Ok(())
    }

    /// [`Store::backup`], calling `pinned` once the copy's epoch is fixed
    /// and before any row is copied. Tests publish from it to show that the
    /// copy keeps the epoch it started at.
    ///
    /// The copy is made on a connection of its own, never the owner's, so
    /// the epoch driver, appends and reads all carry on while it runs:
    ///
    /// 1. `ATTACH` creates the new database file under a private name.
    /// 2. One transaction reads `store_state` from the store, which fixes
    ///    the snapshot every later statement in it reads, then runs
    ///    `COPY FROM DATABASE ... (SCHEMA)` and `(DATA)` into the new file.
    /// 3. `CHECKPOINT` writes the copy out in full and `DETACH` closes it,
    ///    so the file needs no WAL to open.
    ///
    /// On failure the transaction is rolled back and the new file and its
    /// WAL are removed, so a failed backup leaves nothing at `path`.
    pub fn backup_with(
        &self,
        path: &Path,
        pinned: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Epoch> {
        // DuckDB would open an existing file as a database and replay a WAL
        // left beside it into the copy, so both must be absent.
        let wal = wal_path(path);
        for taken in [path, wal.as_path()] {
            if taken.try_exists().map_err(Error::backend)? {
                return Err(Error::Invalid(format!(
                    "{} already exists; a backup writes a new file",
                    taken.display()
                )));
            }
        }
        let target = path
            .to_str()
            .ok_or_else(|| Error::Invalid(format!("{} is not a UTF-8 path", path.display())))?;
        // Attached databases belong to the DuckDB instance, so every
        // connection of this store sees the name while the copy runs. A
        // counter keeps two concurrent backups apart.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let alias = format!("escapement_backup_{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let conn = self.connection()?;
        conn.execute_batch(&format!("ATTACH {} AS {alias}", sql_string(target)))
            .map_err(Error::backend)?;
        let copied = copy_database(&conn, &alias, pinned);
        if copied.is_err() {
            // An open transaction would make DETACH fail.
            let _ = conn.execute_batch("ROLLBACK");
        }
        let detached = conn
            .execute_batch(&format!("DETACH {alias}"))
            .map_err(Error::backend);
        match (copied, detached) {
            (Ok(epoch), Ok(())) => Ok(epoch),
            (Err(e), Ok(())) => {
                // Detached, so the files are ours to remove.
                let _ = std::fs::remove_file(path);
                let _ = std::fs::remove_file(&wal);
                Err(e)
            }
            // Still attached: removing the file under DuckDB would be worse
            // than leaving it for the caller to delete.
            (Err(e), Err(_)) | (Ok(_), Err(e)) => Err(e),
        }
    }
}

/// The WAL DuckDB keeps beside the database file at `path`.
fn wal_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".wal");
    PathBuf::from(name)
}

/// `text` as an SQL string literal.
fn sql_string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// `name` as an SQL identifier.
fn sql_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Copies the connection's database into the attached database `alias` in
/// one transaction, calling `pinned` once the snapshot is fixed, and returns
/// the epoch the copy holds. Leaves the transaction open on failure.
///
/// Why the copy is one epoch: every publication commits `readings`,
/// `history`, the plan tables, `maintenance`, `epochs` and `store_state` in
/// one transaction ([`DuckStore::publish_with`]), and appends commit `log`
/// and `log_state` in one transaction of their own. DuckDB gives each
/// transaction a snapshot of the commits before it, fixed at its first read
/// of a database and kept for its life, and readers never block writers.
/// Reading `store_state` first therefore fixes the epoch, and the two `COPY`
/// statements read every table as of that same snapshot: epochs published
/// meanwhile are not in the copy, and none waits for it. The cost is that
/// DuckDB keeps the versions those epochs replace until the copy commits.
///
/// DuckDB's thread count is a setting of the whole database instance, not
/// of a connection, so the copy cannot be held to fewer threads without
/// slowing the store's own queries too. It runs on the shared pool, and its
/// tasks interleave with those of the epoch driver and readers.
fn copy_database(
    conn: &Connection,
    alias: &str,
    pinned: &mut dyn FnMut() -> Result<()>,
) -> Result<Epoch> {
    // Temporary tables live in the `temp` catalog, which is not copied.
    let source: String = conn
        .query_row("SELECT current_database()", [], |r| r.get(0))
        .map_err(Error::backend)?;
    let source = sql_identifier(&source);
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(Error::backend)?;
    let published: i64 = conn
        .query_row(
            &format!("SELECT published FROM {source}.main.store_state"),
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    pinned()?;
    // Schema first: the tables, their keys and any index, then the rows.
    // Written out as two statements because the bare form is a pragma
    // that expands to the same two, each in a transaction of its own.
    conn.execute_batch(&format!(
        "COPY FROM DATABASE {source} TO {alias} (SCHEMA); \
         COPY FROM DATABASE {source} TO {alias} (DATA);"
    ))
    .map_err(Error::backend)?;
    conn.execute_batch("COMMIT").map_err(Error::backend)?;
    conn.execute_batch(&format!("CHECKPOINT {alias}"))
        .map_err(Error::backend)?;
    epoch_of(published)
}

/// Publishes `epoch` in `store_state`, unless another publisher has, marks
/// the requests `publication` applies applied, clears their payloads, and
/// adds the epoch's record.
fn apply_requests(tx: &Connection, epoch: Epoch, publication: &Publication) -> Result<()> {
    let (applied, accepted, evaluated): (i64, i64, i64) = tx
        .query_row(
            "SELECT applied, accepted, evaluated FROM store_state, log_state",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(Error::backend)?;
    let applied = epoch_of(applied)?;
    let through = publication.through.unwrap_or(applied);
    check_through(through, applied, epoch_of(accepted)?)?;
    let evaluated = check_evaluated(epoch, epoch_of(evaluated)?, publication)?;
    let taken = tx
        .execute(
            "UPDATE store_state SET published = ?, applied = ?, evaluated = ? \
             WHERE published = ?",
            params![
                bigint(epoch)?,
                bigint(through)?,
                bigint(evaluated)?,
                bigint(epoch - 1)?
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
        evaluated,
        publication.note,
    );
    let (first, last, committed, report) = epoch_columns(&record)?;
    tx.execute(
        "INSERT INTO epochs VALUES (?, ?, ?, ?, ?, ?, ?)",
        params![
            bigint(epoch)?,
            first,
            last,
            record.activated,
            committed,
            report,
            bigint(evaluated)?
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
/// active plan lacks, at `epoch`, then ends the records of the instances it
/// removes. The publication's streams are added.
///
/// Set-based, because DuckDB has no index on the plan tables: an `UPDATE`
/// per ended row scans its table each time, 1.26 ms a row on Eichler's
/// 30,079 instances, about 38 s for all of them. Instead the ended rows'
/// keys are appended to a temporary table and one `UPDATE ... FROM` per
/// plan table ends them, 0.01 s for the same rows. Each ended row must be
/// exactly one active row, so the count ended must be the count asked.
fn write_plan(tx: &Connection, epoch: Epoch, plan: &Plan, current: &Current) -> Result<()> {
    let names = names(tx)?;
    let active = current.plan(epoch - 1, || load_plan(tx, epoch - 1, &names))?;
    let (ended, added) = plan_changes(&active, plan, &names)?;
    let e = bigint(epoch)?;
    tx.execute_batch(
        "DELETE FROM ended_templates; DELETE FROM ended_instances; DELETE FROM ended_bindings;",
    )
    .map_err(Error::backend)?;
    {
        let mut keys = tx
            .appender_to_catalog_and_db("ended_templates", "temp", "main")
            .map_err(Error::backend)?;
        for r in &ended.templates {
            keys.append_row(params![r.id]).map_err(Error::backend)?;
        }
        keys.flush().map_err(Error::backend)?;
        let mut keys = tx
            .appender_to_catalog_and_db("ended_instances", "temp", "main")
            .map_err(Error::backend)?;
        for r in &ended.instances {
            keys.append_row(params![r.template, r.key])
                .map_err(Error::backend)?;
        }
        keys.flush().map_err(Error::backend)?;
        let mut keys = tx
            .appender_to_catalog_and_db("ended_bindings", "temp", "main")
            .map_err(Error::backend)?;
        for r in &ended.bindings {
            keys.append_row(params![
                r.template,
                r.instance,
                r.role,
                names.id(&r.stream)?,
                r.valid_from,
                r.valid_to,
                r.context
            ])
            .map_err(Error::backend)?;
        }
        keys.flush().map_err(Error::backend)?;
    }
    let end = |table: &str, expected: usize| -> Result<()> {
        if expected == 0 {
            return Ok(());
        }
        let n = tx
            .execute(&sql::end_plan_rows(table, epoch), [])
            .map_err(Error::backend)?;
        if n == expected {
            Ok(())
        } else {
            Err(plan_moved(table))
        }
    };
    end("templates", ended.templates.len())?;
    end("instances", ended.instances.len())?;
    end("bindings", ended.bindings.len())?;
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
    tx.execute(&sql::end_removed_records(epoch), [])
        .map_err(Error::backend)?;
    Ok(())
}

/// The records active at `epoch`.
fn load_records(conn: &Connection, epoch: Epoch) -> Result<Records> {
    records_where(conn, &active_at(epoch))
}

/// The records in the rows of `maintenance` that satisfy `filter`, which
/// names the table `m`.
fn records_where(conn: &Connection, filter: &str) -> Result<Records> {
    let mut statement = conn
        .prepare(&format!(
            "SELECT template, instance, definition, reflects, frontier, error::VARCHAR \
             FROM maintenance m WHERE {filter}"
        ))
        .map_err(Error::backend)?;
    let mut found = statement.query([]).map_err(Error::backend)?;
    let mut records = Records::new();
    while let Some(r) = found.next().map_err(Error::backend)? {
        let get = |i| r.get::<_, String>(i).map_err(Error::backend);
        let error: Option<String> = r.get(5).map_err(Error::backend)?;
        records.insert(
            InstanceId::new(get(0)?, get(1)?),
            record_row(
                get(2)?,
                r.get(3).map_err(Error::backend)?,
                r.get(4).map_err(Error::backend)?,
                error.as_deref(),
            )?,
        );
    }
    Ok(records)
}

/// Replaces the rows of the temporary table `record_ids` with `ids`.
fn fill_record_ids<'a>(
    tx: &Connection,
    ids: impl IntoIterator<Item = &'a InstanceId>,
) -> Result<()> {
    tx.execute_batch("DELETE FROM record_ids")
        .map_err(Error::backend)?;
    let mut keys = tx
        .appender_to_catalog_and_db("record_ids", "temp", "main")
        .map_err(Error::backend)?;
    for id in ids {
        keys.append_row(params![id.template, id.key])
            .map_err(Error::backend)?;
    }
    keys.flush().map_err(Error::backend)
}

/// Sets and clears the publication's records at `epoch`, checked against
/// `plan`, the plan after it. Runs after the plan is written, so the
/// records of the instances it removed are already ended.
///
/// Set-based, like [`write_plan`]: the changed ids go to a temporary table,
/// one query reads the records they hold now, one `UPDATE ... FROM` ends
/// those that change, and the new rows are appended. No other record is
/// read.
fn write_records(
    tx: &Connection,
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
            .execute(&sql::end_records(epoch), [])
            .map_err(Error::backend)?;
        if n != ending.len() {
            return Err(plan_moved("maintenance"));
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
            super::frontier_column(record.frontier),
            record.error.as_ref().map(|e| e.to_text()),
            e,
            none
        ])
        .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)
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

    fn evaluated(&self) -> Result<Epoch> {
        epoch_of(count(
            &*self.reader()?,
            "SELECT evaluated FROM store_state",
        )?)
    }

    fn streams(&self) -> Result<Arc<Streams>> {
        self.current.streams(|| self.load_streams())
    }

    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |conn| {
                let merged = sql::merge(requests);
                if merged.is_empty() {
                    return Ok(Vec::new());
                }
                let selection = sql::select_with(&merged, RANGE_TERMS);
                let inner = sql::as_of(
                    epoch,
                    "stream, event_time, value, text",
                    &selection.predicate,
                    values,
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
                query_readings(conn, &query)
            },
        )
    }

    fn stream_range(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
        page_rows: usize,
    ) -> Result<Option<ReadingPages>> {
        let _gate = self.gate.read();
        check_read(
            epoch,
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        if streams.is_empty() || interval.is_empty() {
            return Ok(Some(Box::new(std::iter::empty())));
        }
        let page_rows = page_rows.max(1);
        let predicate = sql::streams_within(Some(streams), interval);
        let inner = sql::as_of(epoch, "stream, event_time, value, text", &predicate, values);
        let order = if newest_first { "DESC" } else { "ASC" };
        let sorted_ids = streams.windows(2).all(|w| w[0] < w[1]);
        let (query, temp_order) = if streams.len() == 1 {
            (
                format!(
                    "SELECT stream::UINTEGER, event_time, value, text FROM ({inner}) x \
                     ORDER BY event_time {order}"
                ),
                None,
            )
        } else if sorted_ids {
            (
                format!(
                    "SELECT stream::UINTEGER, event_time, value, text FROM ({inner}) x \
                     ORDER BY stream ASC, event_time {order}"
                ),
                None,
            )
        } else if streams.len() <= 1024 {
            let values_list = streams
                .iter()
                .enumerate()
                .map(|(ord, s)| format!("({ord}, {})", s.0))
                .collect::<Vec<_>>()
                .join(", ");
            (
                format!(
                    "WITH q(ord, stream) AS (VALUES {values_list}), x AS ({inner}) \
                     SELECT x.stream::UINTEGER, x.event_time, x.value, x.text \
                     FROM x JOIN q ON x.stream = q.stream \
                     ORDER BY q.ord, x.event_time {order}"
                ),
                None,
            )
        } else {
            (
                format!(
                    "WITH x AS ({inner}) \
                     SELECT x.stream::UINTEGER, x.event_time, x.value, x.text \
                     FROM x JOIN requests q ON x.stream = q.stream \
                     ORDER BY q.request, x.event_time {order}"
                ),
                Some(streams.to_vec()),
            )
        };

        let conn = self.take_reader()?;
        let interrupt = conn.interrupt_handle();
        let cancelled = Arc::new(AtomicBool::new(false));
        let pool = Arc::clone(&self.pool);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<()>>(1);
        let (batch_tx, batch_rx) = mpsc::sync_channel::<Result<Vec<Reading>>>(2);
        let worker_cancelled = Arc::clone(&cancelled);
        let handle = std::thread::Builder::new()
            .name("escapement-duck-stream".into())
            .spawn(move || {
                stream_worker(
                    conn,
                    pool,
                    query,
                    temp_order,
                    page_rows,
                    worker_cancelled,
                    ready_tx,
                    batch_tx,
                );
            })
            .map_err(Error::backend)?;

        // Wait until the worker opens its DuckDB transaction while we still
        // hold `gate.read()`. DuckDB's MVCC snapshot then pins the `history`
        // rows visible at `epoch` even if `prune` runs next, and releasing
        // `gate` here keeps pruning from waiting on slow readers.
        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Some(Box::new(DuckStream {
                rx: Some(batch_rx),
                interrupt,
                cancelled,
                handle: Some(handle),
            }))),
            Ok(Err(e)) => {
                let _ = handle.join();
                Err(e)
            }
            Err(_) => {
                let _ = handle.join();
                Err(Error::Backend(
                    "duckdb stream worker exited before starting".into(),
                ))
            }
        }
    }

    /// Searched from the requested end in windows that widen until each
    /// request has its rows or has covered its interval: a row group holds
    /// every stream, so only time prunes, and the newest reading of a stream
    /// would otherwise mean ranking every reading it has.
    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |conn| {
                let bounded = bound_edges(requests, || self.times(conn))?;
                let requests = bounded.as_slice();
                let mut pending: Vec<usize> = (0..requests.len())
                    .filter(|&i| requests[i].limit > 0 && !requests[i].interval.is_empty())
                    .collect();
                let mut found: BTreeMap<u32, Vec<EdgeRow>> = BTreeMap::new();
                let mut width = FIRST_WINDOW;
                while !pending.is_empty() {
                    let narrowed: Vec<(usize, Edge)> = pending
                        .iter()
                        .map(|&i| (i, window(&requests[i], width)))
                        .collect();
                    let rows = edges_query(conn, epoch, &narrowed, values)?;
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
                Ok(found.into_values().flatten().collect())
            },
        )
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
            |conn| {
                let predicate = sql::streams_within(streams, interval);
                let inner = sql::as_of(epoch, "stream, event_time", &predicate, values);
                let query = format!(
                    "SELECT stream::UINTEGER, count(*)::UBIGINT, min(event_time), max(event_time) \
                 FROM ({inner}) x GROUP BY stream ORDER BY stream"
                );
                query_extents(conn, &query)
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
            |conn| {
                if streams.is_empty() || interval.is_empty() {
                    return Ok(Vec::new());
                }
                let predicate = sql::streams_within(Some(streams), interval);
                let inner = sql::as_of(epoch, "stream, event_time", &predicate, None);
                let bucket = sql::bucket(width, "//");
                let query = format!(
                    "SELECT stream::UINTEGER, {bucket} AS bucket, count(*)::UBIGINT \
                     FROM ({inner}) x GROUP BY 1, 2 ORDER BY 1, 2"
                );
                let mut statement = conn.prepare(&query).map_err(Error::backend)?;
                let mut out = Vec::new();
                for b in statement.query_arrow([]).map_err(Error::backend)? {
                    let stream = b.column(0).as_primitive::<UInt32Type>();
                    let bucket = b.column(1).as_primitive::<Int64Type>();
                    let rows = b.column(2).as_primitive::<UInt64Type>();
                    for i in 0..b.num_rows() {
                        out.push(crate::series::Count::new(
                            StreamId(stream.value(i)),
                            bucket.value(i),
                            width,
                            rows.value(i),
                        ));
                    }
                }
                Ok(out)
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
            |p, r| check_span(after, through, p, r),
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

    /// Two queries over the touched rows, which DuckDB finds by pruning row
    /// groups on `since` and `until`: they follow the order rows were
    /// written in. The first counts each stream's versions and bounds their
    /// times; the second groups each stream's times into its buckets
    /// ([`changed_width`], 1 wide for exact times) through the reader's
    /// `requests` table, one row a stream: `lo` the first time and `lim`
    /// the width.
    fn changed_since(
        &self,
        after: Epoch,
        through: Epoch,
    ) -> Result<BTreeMap<StreamId, (u64, IntervalSet)>> {
        self.read(
            |p, r| check_span(after, through, p, r),
            |conn| {
                let touched = sql::touched("TRUE", after, through);
                let summary = query_extents(
                    conn,
                    &format!(
                        "SELECT stream::UINTEGER, count(*)::UBIGINT, min(event_time), \
                           max(event_time) FROM ({touched}) x GROUP BY stream"
                    ),
                )?;
                if summary.is_empty() {
                    return Ok(BTreeMap::new());
                }
                fill_requests(
                    conn,
                    summary.iter().enumerate().map(|(i, e)| {
                        let width = changed_width(e.count, e.first, e.last);
                        (i, e.stream.0, e.first, 0, width, false)
                    }),
                )?;
                let mut statement = conn
                    .prepare(&format!(
                        "SELECT x.stream::UINTEGER, min(x.event_time), max(x.event_time) \
                         FROM ({touched}) x JOIN requests q ON x.stream = q.stream \
                         GROUP BY x.stream, (x.event_time::HUGEINT - q.lo) // q.lim"
                    ))
                    .map_err(Error::backend)?;
                let mut out: BTreeMap<StreamId, (u64, IntervalSet)> = summary
                    .iter()
                    .map(|e| (e.stream, (e.count, IntervalSet::new())))
                    .collect();
                for b in statement.query_arrow([]).map_err(Error::backend)? {
                    let stream = b.column(0).as_primitive::<UInt32Type>();
                    let lo = b.column(1).as_primitive::<Int64Type>();
                    let hi = b.column(2).as_primitive::<Int64Type>();
                    for i in 0..b.num_rows() {
                        if let Some((_, set)) = out.get_mut(&StreamId(stream.value(i))) {
                            set.insert(Interval::new(lo.value(i), hi.value(i) + 1));
                        }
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
        self.read(
            |p, r| check_versions(through, after, p, r),
            |conn| {
                let inner = sql::versions(through, &sql::streams_within(streams, interval), after);
                let query = format!(
                    "SELECT stream::UINTEGER, event_time, value, text, since::UBIGINT, \
                        until::UBIGINT \
                 FROM ({inner}) x ORDER BY stream, event_time, since"
                );
                query_versions(conn, &query)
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
        Ok(self.active(epoch)?.plan().clone())
    }

    fn active(&self, epoch: Epoch) -> Result<Arc<Active>> {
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
                        report::VARCHAR, evaluated \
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
                    r.get(6)?,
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

    fn backup(&self, path: &Path) -> Result<Epoch> {
        self.backup_with(path, &mut || Ok(()))
    }
}

/// A single-scan DuckDB streaming read backed by a dedicated reader connection
/// and a bounded channel. Dropping early interrupts DuckDB and joins the
/// worker so the database file lock and connection pool are always cleaned up.
struct DuckStream {
    rx: Option<mpsc::Receiver<Result<Vec<Reading>>>>,
    interrupt: Arc<InterruptHandle>,
    cancelled: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Iterator for DuckStream {
    type Item = Result<Vec<Reading>>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.rx.as_ref()?.recv().ok();
        if item.is_none() {
            // Stream exhausted normally: drop the channel and join eagerly so
            // the connection is already back in the pool.
            self.rx.take();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
        item
    }
}

impl Drop for DuckStream {
    fn drop(&mut self) {
        if self.handle.is_some() {
            self.cancelled.store(true, Ordering::Release);
            // Drop the receiver before interrupting so a worker blocked in
            // `batch_tx.send` wakes immediately.
            self.rx.take();
            self.interrupt.interrupt();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }
}

/// Runs one DuckDB streaming query inside a read transaction and sends pages
/// of `page_rows` readings over `batch_tx`. Signals `ready_tx` once the
/// transaction's MVCC snapshot is active so the caller can drop `gate.read()`.
#[allow(clippy::too_many_arguments)]
fn stream_worker(
    conn: Connection,
    pool: Arc<Mutex<Vec<Connection>>>,
    query: String,
    temp_order: Option<Vec<StreamId>>,
    page_rows: usize,
    cancelled: Arc<AtomicBool>,
    ready_tx: mpsc::SyncSender<Result<()>>,
    batch_tx: mpsc::SyncSender<Result<Vec<Reading>>>,
) {
    if let Some(order) = temp_order
        && let Err(e) = fill_requests(
            &conn,
            order
                .iter()
                .enumerate()
                .map(|(i, s)| (i, s.0, 0, 0, 0, false)),
        )
    {
        let _ = ready_tx.send(Err(e));
        return;
    }
    // DuckDB defers allocating a transaction's MVCC snapshot until the first
    // table read inside the transaction. Reading the one-row `store_state`
    // table before signalling `ready_tx` guarantees the snapshot is pinned
    // while the caller still holds `gate.read()`, so a subsequent `prune`
    // cannot hide `history` rows before the streaming query starts.
    if let Err(e) = conn
        .execute_batch("BEGIN TRANSACTION; SELECT 1 FROM store_state;")
        .map_err(Error::backend)
    {
        let _ = ready_tx.send(Err(e));
        return;
    }
    if ready_tx.send(Ok(())).is_err() {
        let _ = conn.execute_batch("ROLLBACK");
        return;
    }

    let outcome: Result<bool> = (|| {
        if cancelled.load(Ordering::Acquire) {
            return Ok(false);
        }
        let mut statement = conn.prepare(&query).map_err(Error::backend)?;
        if cancelled.load(Ordering::Acquire) {
            return Ok(false);
        }
        let stream = statement.stream_arrow([]).map_err(Error::backend)?;
        let mut buf = Vec::with_capacity(page_rows);
        for batch in stream {
            if cancelled.load(Ordering::Acquire) {
                return Ok(false);
            }
            let b = batch.map_err(Error::backend)?;
            let stream_col = b.column(0).as_primitive::<UInt32Type>();
            let time_col = b.column(1).as_primitive::<Int64Type>();
            let value_col = b.column(2).as_primitive::<Float64Type>();
            let text_col = b.column(3).as_string::<i32>();
            for i in 0..b.num_rows() {
                buf.push(Reading {
                    stream: StreamId(stream_col.value(i)),
                    time: time_col.value(i),
                    value: value_at(value_col, text_col, i)?,
                });
            }
            if buf.len() >= page_rows {
                let page = std::mem::replace(&mut buf, Vec::with_capacity(page_rows));
                if batch_tx.send(Ok(page)).is_err() {
                    return Ok(false);
                }
            }
        }
        Ok(buf.is_empty() || batch_tx.send(Ok(buf)).is_ok())
    })();

    let clean = match outcome {
        Ok(completed) => completed && !cancelled.load(Ordering::Acquire),
        Err(e) => {
            if !cancelled.load(Ordering::Acquire) {
                let _ = batch_tx.send(Err(e));
            }
            false
        }
    };
    // Only reuse connections that finished cleanly without interruption;
    // dropping an interrupted connection rolls back and clears its state.
    if clean && conn.execute_batch("ROLLBACK").is_ok() {
        lock(&pool).push(conn);
    }
}
