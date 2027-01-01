//! DuckDB owns the catalog and change log. Settled rows live in native
//! span tables and immutable Parquet files. Each logical read holds a
//! DuckDB snapshot and a lease on the physical generation it observes.

mod backup;
mod catalog;
mod directory;
mod generation;
mod groups;
#[cfg(test)]
mod hybrid_tests;
mod index;
mod read;
mod recovery;
mod repack;
pub use repack::{DiskUsage, RepackReport};
mod retire;
mod segments;
mod settle;
mod shrink;
mod upkeep;
#[cfg(windows)]
mod windows;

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
    Gate, Hooks, Names, Options, StoredBinding, StoredEpoch, active_at, bigint, binding_row,
    changed_sets, check_append_identities, dated, epoch_columns, epoch_of, epoch_row, forgotten,
    instance_row, lock, mismatched, pending_row, plan_changes, plan_moved, raced, record_row,
    seen_through, stored_plan, template_row,
};
use duckdb::arrow::array::{Array, AsArray, Float64Array, StringArray};
use duckdb::arrow::datatypes::{Float64Type, Int64Type, UInt32Type, UInt64Type};
use duckdb::{Connection, InterruptHandle, params, params_from_iter};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;

const TABLES: &str = "
CREATE TABLE history (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                      value DOUBLE, text VARCHAR, since BIGINT NOT NULL,
                      until BIGINT NOT NULL);
-- The plan, each row with the epoch that added it and the one that ended it.
CREATE TABLE templates (id VARCHAR NOT NULL, definition JSON NOT NULL,
                        annotations JSON NOT NULL, since BIGINT NOT NULL, until BIGINT);
CREATE TABLE instances (template VARCHAR NOT NULL, key VARCHAR NOT NULL,
                        parameters JSON NOT NULL, outputs JSON NOT NULL,
                        annotations JSON NOT NULL, since BIGINT NOT NULL, until BIGINT,
                        active_from BIGINT, active_until BIGINT);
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
-- Recomputations: each recompute request's forced work on each instance it
-- names, written by the epoch that applies the request and by the passes
-- whose work changes it. `pending` is false once nothing remains; such rows
-- go when retention passes `applied`.
CREATE TABLE recomputations (seq BIGINT NOT NULL, source VARCHAR NOT NULL,
                             request_id VARCHAR NOT NULL, template VARCHAR NOT NULL,
                             instance VARCHAR NOT NULL, applied BIGINT NOT NULL,
                             pending BOOLEAN NOT NULL, detail JSON NOT NULL);
-- Paused templates, each row with the epoch that paused it and the one that
-- resumed it or removed the template. Ended rows go with retention.
CREATE TABLE pauses (template VARCHAR NOT NULL, since BIGINT NOT NULL, until BIGINT);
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

/// A directory store with one publisher and one maintenance writer.
/// The directory lease outlives streaming workers and the last connection.
pub struct DuckStore {
    #[cfg(feature = "replay-profile")]
    profile: crate::profile::Profile,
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
    /// The layout version `store_state` records, read once on open.
    layout: i32,
    published: AtomicU64,
    /// Only a trigger. The writer chooses the actual cut from durable rows.
    log_rows: AtomicU64,
    retention: AtomicU64,
    /// Reads share it; pruning takes it alone, so that no read can pass the
    /// retention check and then lose the rows it reads.
    gate: Gate,
    /// The active plan and the streams, between the publications that
    /// change them.
    current: Current,
    root: PathBuf,
    generations: generation::Generations,
    options: Options,
    /// Bounds on the times of all spans, history and pending changes,
    /// for edge searches from an unbounded end ([`DuckStore::times`]):
    /// `None` until the first such search, then the earliest and latest
    /// time, or `None` inside for no rows.
    times: Mutex<Option<Option<(i64, i64)>>>,
    // Kept last so every connection closes before we relinquish ownership.
    directory: Arc<Mutex<directory::Directory>>,
    _temporary: Option<Arc<tempfile::TempDir>>,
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

/// Beyond this many intervals, [`Store::range`] reads span by span
/// ([`groups`]) and, in each, filters on the hull and joins the intervals
/// rather than writing one predicate term each. DuckDB
/// checks every term against the statistics of every row group, so the
/// predicate's cost grows with its terms. On a table of 3 billion readings,
/// for one-hour windows: 20 intervals took 28 ms as terms and 23 ms joined,
/// 64 took 40 ms and 26 ms, 300 took 217 ms and 30 ms. With a single
/// interval the two are within a millisecond.
const RANGE_TERMS: usize = 8;

/// From this many single readings, a lookup first asks for the stored rows
/// between them, in case those are few ([`DuckStore::between`]).
const DENSE_POINTS: usize = 4096;

/// The first `limit` readings of each request from its requested end, in
/// one query. Requests are numbered by their index in the call.
fn edges_query(
    store: &DuckStore,
    conn: &Connection,
    epoch: Epoch,
    asked: &[(usize, Edge)],
    values: Option<Values>,
) -> Result<Vec<EdgeRow>> {
    if let Some(rows) = uniform_edges(store, conn, epoch, asked, values)? {
        return Ok(rows);
    }
    let merged = sql::merge(
        &asked
            .iter()
            .map(|(_, e)| (e.stream, e.interval))
            .collect::<Vec<_>>(),
    );
    let selection = sql::select(&merged);
    let plan = store.selection(conn, epoch, &selection, values)?;
    let inner = &plan.relation;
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
    query_edges(conn, &query, &plan.paths)
}

/// A top-N aggregate can keep just N candidates per stream when all
/// requests have the same bounds, direction and limit.
fn uniform_edges(
    store: &DuckStore,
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
    let ids = asked.iter().map(|(_, e)| e.stream).collect::<Vec<_>>();
    let plan = read::as_of(
        conn,
        &store.root,
        epoch,
        first.interval,
        Some(&ids),
        &store.hooks,
    )?;
    let inner = format!(
        "SELECT * FROM {} WHERE true{}",
        plan.relation,
        sql::value_clause(values)
    );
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
    query_edges(conn, &query, &plan.paths).map(Some)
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

fn query_readings(conn: &Connection, sql: &str, paths: &[String]) -> Result<Vec<Reading>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement
        .query_arrow(params_from_iter(paths))
        .map_err(Error::backend)?
    {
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

fn query_edges(conn: &Connection, sql: &str, paths: &[String]) -> Result<Vec<EdgeRow>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement
        .query_arrow(params_from_iter(paths))
        .map_err(Error::backend)?
    {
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

fn query_extents(conn: &Connection, sql: &str, paths: &[String]) -> Result<Vec<Extent>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement
        .query_arrow(params_from_iter(paths))
        .map_err(Error::backend)?
    {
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

fn query_versions(conn: &Connection, sql: &str, paths: &[String]) -> Result<Vec<Version>> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let mut out = Vec::new();
    for b in statement
        .query_arrow(params_from_iter(paths))
        .map_err(Error::backend)?
    {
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
fn configure(conn: &Connection, memory_limit: Option<u64>, spill_limit: Option<u64>) -> Result<()> {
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
    if let Some(bytes) = spill_limit {
        // A single budget covers concurrent spill from reads and upkeep.
        conn.execute_batch(&format!("SET max_temp_directory_size = '{bytes}B';"))
            .map_err(Error::backend)?;
    }
    Ok(())
}

impl DuckStore {
    /// Keep large JSON pass notes out of cursor and activation checks.
    fn epoch_rows(&self, after: Epoch, limit: usize, notes: bool) -> Result<Vec<EpochRecord>> {
        let conn = self.reader()?;
        let columns = if notes {
            "committed, report::VARCHAR"
        } else {
            "NULL, NULL"
        };
        let mut statement = conn
            .prepare(&format!(
                "SELECT epoch, first_request, last_request, activated, {columns}, evaluated \
                 FROM epochs WHERE epoch > ? ORDER BY epoch LIMIT ?",
            ))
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

    /// Open one directory of layout [`LAYOUT`](crate::store::LAYOUT) or create a store at an empty location.
    /// In-memory fixtures get an isolated, automatically removed directory.
    pub fn open(path: &Path, options: &Options) -> Result<Self> {
        options.storage.validate()?;
        if options.retention.is_some_and(|age| age < 0) {
            return Err(Error::Invalid("retention cannot be negative".into()));
        }
        let temporary = (path == Path::new(":memory:"))
            .then(tempfile::tempdir)
            .transpose()
            .map_err(Error::backend)?
            .map(Arc::new);
        let directory =
            directory::Directory::open(temporary.as_ref().map_or(path, |d| d.path()), options)?;
        Self::from_directory(path, directory, options, temporary)
    }

    /// Construct all connections under an already acquired owner. Repack
    /// keeps that same lock from source validation through publication.
    fn from_directory(
        path: &Path,
        directory: directory::Directory,
        options: &Options,
        temporary: Option<Arc<tempfile::TempDir>>,
    ) -> Result<Self> {
        let conn = directory.db.try_clone().map_err(Error::backend)?;
        // The directory checked the layout as it opened the catalog.
        let (layout, published, retention): (i32, i64, i64) = conn
            .query_row(
                "SELECT layout, published, retention FROM store_state",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(Error::backend)?;
        let activated: i64 = conn
            .query_row(sql::LAST_ACTIVATION, [], |r| r.get(0))
            .map_err(Error::backend)?;
        // The publisher's scratch tables: the keys an epoch alters and its
        // new versions, and the keys of the plan rows and records it ends.
        conn.execute_batch(
            "CREATE TEMP TABLE keys (stream INTEGER, event_time BIGINT);
             CREATE TEMP TABLE began (stream INTEGER, event_time BIGINT, value DOUBLE,
                                      text VARCHAR);
             CREATE TEMP TABLE ended_streams (id INTEGER);
             CREATE TEMP TABLE ended_templates (id VARCHAR);
             CREATE TEMP TABLE ended_instances (template VARCHAR, key VARCHAR);
             CREATE TEMP TABLE ended_bindings (template VARCHAR, instance VARCHAR,
                                               role VARCHAR, stream INTEGER,
                                               valid_from BIGINT, valid_to BIGINT,
                                               context VARCHAR);
             CREATE TEMP TABLE record_ids (template VARCHAR, instance VARCHAR);
             CREATE TEMP TABLE forced_keys (seq BIGINT, template VARCHAR, instance VARCHAR);",
        )
        .map_err(Error::backend)?;
        Ok(Self {
            path: path.to_owned(),
            hooks: options.hooks.clone(),
            #[cfg(feature = "replay-profile")]
            profile: {
                let profile = crate::profile::Profile::default();
                profile.record(directory.catalog_open);
                profile
            },
            source: Mutex::new(conn.try_clone().map_err(Error::backend)?),
            logger: Mutex::new(conn.try_clone().map_err(Error::backend)?),
            log_rows: AtomicU64::new(count(&conn, "SELECT count(*) FROM change_log")? as u64),
            owner: Mutex::new(conn),
            pool: Arc::new(Mutex::new(Vec::new())),
            layout,
            published: AtomicU64::new(published as u64),
            retention: AtomicU64::new(retention as u64),
            gate: Gate::default(),
            current: Current::new(activated as u64),
            root: directory.root.clone(),
            generations: directory.generations.clone(),
            options: options.clone(),
            times: Mutex::new(None),
            directory: Arc::new(Mutex::new(directory)),
            _temporary: temporary,
        })
    }

    /// Conservative bounds across all spans, history and pending changes.
    /// An empty catalog with no log or historical rows returns None.
    ///
    /// The first call asks the tables, which on a large store takes most
    /// of a second: DuckDB cannot answer `min` and `max` from its
    /// statistics once rows have been deleted from a row group. Every
    /// publication then widens the span by the times it writes, and rows
    /// that a publication or pruning removes leave it wider than it must
    /// be, which an edge search only pays for in a wider first window.
    /// The snapshot predates this mutex. An older reader can discover
    /// narrower bounds after a publication has already widened the cache.
    /// Use those bounds locally, but only seed the cache at the current
    /// publication. The same mutex protects the publisher's epoch update.
    fn times(&self, conn: &Connection) -> Result<Option<(i64, i64)>> {
        let mut times = lock(&self.times);
        if let Some(known) = *times {
            return Ok(known);
        }
        let (epoch, lo, hi): (Epoch, Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT (SELECT published FROM store_state), min(lo), max(hi) FROM ( \
                   SELECT min(lo) lo, max(hi-1) hi FROM spans \
                   UNION ALL SELECT min(event_time),max(event_time) FROM change_log \
                   UNION ALL SELECT min(event_time), max(event_time) FROM history)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(Error::backend)?;
        let known = match (lo, hi) {
            (Some(lo), Some(hi)) => Some((lo, hi)),
            _ => None,
        };
        if epoch == self.published.load(Ordering::Acquire) {
            *times = Some(known);
        }
        Ok(known)
    }

    /// Advance the visible epoch while holding the bounds lock. This also
    /// covers the uninitialized case, where a stale reader could otherwise
    /// populate the cache between the widening step and the epoch update.
    fn publish_bounds(&self, epoch: Epoch, changes: &crate::series::Changes) {
        let mut times = lock(&self.times);
        if let Some(known) = times.as_mut() {
            for (key, _) in changes.began() {
                *known = Some(match *known {
                    Some((lo, hi)) => (lo.min(key.time), hi.max(key.time)),
                    None => (key.time, key.time),
                });
            }
        }
        self.published.store(epoch, Ordering::Release);
    }

    /// Settle a complete prefix through the evaluated cursor or earlier.
    /// Manual callers must exclude in-flight evaluator passes requiring an
    /// earlier log boundary. Historical reads remain available after a swap.
    pub fn settle(&self, through: Epoch) -> Result<u64> {
        let mut directory = lock(&self.directory);
        if through > self.evaluated()? {
            return Err(Error::Invalid(
                "cannot settle beyond the evaluated cursor".into(),
            ));
        }
        self.settle_counted(&mut directory, through)
    }

    /// Seal one eligible native span. A flush at zero age includes the
    /// current partial span. The return value reports physical progress.
    pub fn seal(&self, kind: StreamKind, interval: Interval, flush: bool) -> Result<bool> {
        lock(&self.directory).seal(kind, interval, flush)
    }

    /// Delete retired immutable files that no open snapshot can reference.
    pub fn collect_retired(&self) -> Result<usize> {
        let directory = lock(&self.directory);
        self.generations
            .collect(&directory.db, &self.root, &self.hooks)
    }

    /// The directory path passed to open, or the temporary store marker.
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

    /// Push the coarse time and stream bounds down to the manifest.
    /// Apply exact intervals and the type mask only to resolved rows.
    fn selection(
        &self,
        db: &Connection,
        epoch: Epoch,
        selection: &sql::Selection,
        values: Option<Values>,
    ) -> Result<read::Resolved> {
        let mut interval = Interval::new(i64::MAX, i64::MIN);
        let mut ids = Vec::new();
        for &(id, lo, hi) in &selection.intervals {
            interval.start = interval.start.min(lo);
            interval.end = interval.end.max(hi);
            if ids.last() != Some(&StreamId(id)) {
                ids.push(StreamId(id));
            }
        }
        let mut plan = read::as_of(db, &self.root, epoch, interval, Some(&ids), &self.hooks)?;
        plan.relation = format!(
            "SELECT stream,event_time,value,text FROM {} WHERE ({}){}",
            plan.relation,
            selection.predicate,
            sql::value_clause(values)
        );
        Ok(plan)
    }

    /// The readings in each stream's intervals, in order, read span by span
    /// when there are many ([`groups`]).
    fn lookup(
        &self,
        epoch: Epoch,
        merged: &BTreeMap<StreamId, IntervalSet>,
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        self.read(
            |p, r| check_read(epoch, p, r),
            |conn| {
                if merged.is_empty() {
                    return Ok(Vec::new());
                }
                if merged.values().map(IntervalSet::len).sum::<usize>() <= RANGE_TERMS {
                    return self.intervals(conn, epoch, merged, values);
                }
                let requests = merged
                    .iter()
                    .flat_map(|(&stream, set)| set.iter().map(move |&i| (stream, i)));
                let groups = groups::by_span(&self.options.storage, requests)?;
                let lookups = groups.spans.len() + usize::from(!groups.long.is_empty());
                let mut rows = if groups.long.is_empty() {
                    Vec::new()
                } else {
                    self.intervals(conn, epoch, &sql::merge(&groups.long), values)?
                };
                for group in &groups.spans {
                    rows.extend(if group.points() {
                        self.points(conn, epoch, group, values)?
                    } else {
                        self.intervals(conn, epoch, &sql::merge(&group.requests), values)?
                    });
                }
                // Each lookup is in order, but one stream can be in several.
                if lookups > 1 {
                    rows.sort_unstable_by_key(Reading::key);
                }
                Ok(rows)
            },
        )
    }

    /// The readings in each stream's intervals, in order, in one query.
    fn intervals(
        &self,
        conn: &Connection,
        epoch: Epoch,
        merged: &BTreeMap<StreamId, IntervalSet>,
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        let selection = sql::select_with(merged, RANGE_TERMS);
        let plan = self.selection(conn, epoch, &selection, values)?;
        let inner = &plan.relation;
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
        query_readings(conn, &query, &plan.paths)
    }

    /// [`intervals`](Self::intervals) for a group of single readings. An
    /// equality join hashes the requests and streams the stored readings
    /// past them, where the join for longer intervals first sorts every
    /// stored reading in the hull.
    fn points(
        &self,
        conn: &Connection,
        epoch: Epoch,
        group: &groups::Group,
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        let plan = read::as_of(
            conn,
            &self.root,
            epoch,
            group.hull,
            Some(&group.streams),
            &self.hooks,
        )?;
        let stored = format!(
            "SELECT * FROM {} WHERE true{}",
            plan.relation,
            sql::value_clause(values)
        );
        if group.requests.len() >= DENSE_POINTS
            && let Some(mut rows) = self.between(conn, &stored, &plan.paths, group)?
        {
            // Only this group's requests: another lookup returns the
            // readings of the others, also those between these.
            let asked = sql::merge(&group.requests);
            rows.retain(|r| asked[&r.stream].contains(r.time));
            return Ok(rows);
        }
        fill_requests(
            conn,
            group
                .requests
                .iter()
                .enumerate()
                .map(|(i, (s, at))| (i, s.0, at.start, at.end, 0, false)),
        )?;
        let query = format!(
            "SELECT x.stream::UINTEGER, x.event_time, x.value, x.text \
             FROM ({stored}) x \
             JOIN requests q ON x.stream = q.stream AND x.event_time = q.lo ORDER BY 1, 2"
        );
        query_readings(conn, &query, &plan.paths)
    }

    /// Every reading `stored` selects in the group's hull, in order, or
    /// `None` when there are over twice as many as the group asks for. A
    /// bulk load finds nothing stored there, and a correction of a dense
    /// stretch about as many readings as it writes. Neither needs its
    /// requests written out and joined.
    fn between(
        &self,
        conn: &Connection,
        stored: &str,
        paths: &[String],
        group: &groups::Group,
    ) -> Result<Option<Vec<Reading>>> {
        // Counted, not read up to a LIMIT. DuckDB 2.0.0 stopped for good in
        // the limited query after a few corrections of 160,000 readings.
        let count: usize = conn
            .query_row(
                &format!("SELECT count(*) FROM ({stored}) x"),
                params_from_iter(paths),
                |r| r.get(0),
            )
            .map_err(Error::backend)?;
        if count == 0 {
            return Ok(Some(Vec::new()));
        }
        if count > 2 * group.requests.len() {
            return Ok(None);
        }
        let query = format!(
            "SELECT stream::UINTEGER, event_time, value, text FROM ({stored}) x ORDER BY 1, 2"
        );
        query_readings(conn, &query, paths).map(Some)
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
        let conn = self.reader()?;
        let snapshot = self.generations.snapshot(&conn, &self.hooks)?;
        f(&snapshot)
    }

    /// [`Store::publish`], calling `before_commit` inside the transaction
    /// just before it commits. An error from it aborts the publication.
    pub fn publish_with(
        &self,
        epoch: Epoch,
        publication: &Publication,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        #[cfg(feature = "replay-profile")]
        let started = crate::profile::now();
        let conn = lock(&self.owner);
        #[cfg(feature = "replay-profile")]
        let owner = crate::profile::now();
        check_publish(epoch, self.published.load(Ordering::Acquire), publication)?;
        let (streams, changes) = (publication.streams, publication.changes);
        if i64::try_from(epoch).is_err() {
            return Err(Error::Invalid("epoch exceeds BIGINT".to_owned()));
        }
        let tx = self.generations.snapshot(&conn, &self.hooks)?;
        #[cfg(feature = "replay-profile")]
        let applying = crate::profile::now();
        apply_requests(
            &tx,
            epoch,
            publication,
            #[cfg(feature = "replay-profile")]
            &self.profile,
        )?;
        #[cfg(feature = "replay-profile")]
        let applied = crate::profile::now();
        if !streams.is_empty() {
            add_streams(&tx, self.streams()?.as_ref(), streams, epoch)?;
        }
        let mut retired = match publication.plan {
            Some(plan) => write_plan(&tx, epoch, plan, &self.current)?,
            None => Vec::new(),
        };
        if !publication.retiring.is_empty() {
            retire_sources(&tx, epoch, publication.retiring)?;
            retired.extend_from_slice(publication.retiring);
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
        if !publication.forced.is_empty() {
            write_forced(&tx, publication.forced)?;
        }
        write_pauses(&tx, epoch, publication.pausing)?;
        let altered = changes.streams();
        if !altered.is_empty() {
            let mut found = tx
                .prepare(&format!(
                    "SELECT id FROM streams WHERE until IS NULL AND {}",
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

        // Precomputed differences still have to agree with this snapshot.
        // Append one row per key. Missing payloads represent deletions.
        let ended = changes.ended().count();
        #[cfg(feature = "replay-profile")]
        let staging = crate::profile::now();
        #[cfg(feature = "replay-profile")]
        {
            // The same state row advances for source and derived epochs.
            // Keep both so a delayed evaluator turn can be traced as well.
            self.profile
                .record(("publish_snapshot", epoch, owner, applying));
            self.profile
                .record(("publish_metadata", epoch, applied, staging));
        }
        #[cfg(feature = "replay-profile")]
        let mut staged = None;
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
            #[cfg(feature = "replay-profile")]
            let checking = crate::profile::now();
            let mut moved = 0;
            let altered = changes
                .iter()
                .map(|(k, _)| (k.stream, Interval::point(k.time)));
            for group in groups::by_span(&self.options.storage, altered)?.spans {
                let visible = read::as_of(
                    &tx,
                    &self.root,
                    epoch - 1,
                    group.hull,
                    Some(&group.streams),
                    &self.hooks,
                )?;
                moved += tx
                    .query_row(
                        &format!(
                            "SELECT count(*) FROM {} v SEMI JOIN (SELECT * FROM keys \
                             WHERE event_time >= {} AND event_time < {}) k \
                             USING(stream,event_time)",
                            visible.relation, group.hull.start, group.hull.end
                        ),
                        params_from_iter(&visible.paths),
                        |r| r.get::<_, usize>(0),
                    )
                    .map_err(Error::backend)?;
            }
            if moved != ended {
                return Err(mismatched(moved as u64, changes));
            }
            #[cfg(feature = "replay-profile")]
            {
                staged = Some((checking, crate::profile::now()));
            }
            tx.execute(
                "INSERT INTO change_log SELECT k.stream,k.event_time,b.value,b.text,?
                         FROM keys k LEFT JOIN began b USING(stream,event_time)",
                [epoch],
            )
            .map_err(Error::backend)?;
        }
        before_commit()?;
        self.hooks
            .at("publish.before_commit")
            .map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        let committing = crate::profile::now();
        tx.finish()?;
        #[cfg(feature = "replay-profile")]
        if publication.through.is_some() {
            // One timestamp per committed source epoch, shared by every
            // receipt in it. Cache updates and observer wakeups come later.
            let committed = crate::profile::now();
            self.profile
                .record(("publish_owner_wait", epoch, started, owner));
            self.profile
                .record(("publish_setup", epoch, started, staging));
            if let Some((checking, inserting)) = staged {
                self.profile.record(("stage", epoch, staging, checking));
                self.profile.record(("check", epoch, checking, inserting));
                self.profile
                    .record(("insert", epoch, inserting, committing));
            }
            self.profile
                .record(("commit", epoch, committing, committed));
        } else {
            // The evaluator and driver take turns. A derived publication
            // can delay the next source epoch even with no maintenance.
            let end = crate::profile::now();
            self.profile
                .record(("derived_publish", epoch, started, end));
            self.profile
                .record(("derived_commit", epoch, committing, end));
        }
        // A crash here must recover the new epoch even before the caches
        // see it. A returned hook error cannot turn a commit into a retry.
        let _ = self.hooks.at("publish.committed");
        self.current.published(epoch, publication, Some(&retired));
        // This precedes the evaluator's eligibility update. A cut can
        // never subtract an epoch whose rows we have yet to count.
        self.log_rows
            .fetch_add(changes.len() as u64, Ordering::Release);
        self.publish_bounds(epoch, changes);
        Ok(())
    }

    /// Copy one pinned catalog and its complete immutable file set.
    /// The callback runs after pinning, before copying either component.
    pub fn backup_with(
        &self,
        path: &Path,
        pinned: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Epoch> {
        backup::copy(self, path, pinned, |_| Ok(())).map(|(epoch, ())| epoch)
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

/// Publishes `epoch` in `store_state`, unless another publisher has, marks
/// the requests `publication` applies applied, clears their payloads, and
/// adds the epoch's record.
fn apply_requests(
    tx: &Connection,
    epoch: Epoch,
    publication: &Publication,
    #[cfg(feature = "replay-profile")] profile: &crate::profile::Profile,
) -> Result<()> {
    #[cfg(feature = "replay-profile")]
    let started = crate::profile::now();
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
    #[cfg(feature = "replay-profile")]
    let updating = crate::profile::now();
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
    #[cfg(feature = "replay-profile")]
    let clearing = crate::profile::now();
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
    #[cfg(feature = "replay-profile")]
    let recording = crate::profile::now();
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
    #[cfg(feature = "replay-profile")]
    {
        let end = crate::profile::now();
        profile.record(("publish_read_state", epoch, started, updating));
        profile.record(("publish_update_state", epoch, updating, clearing));
        if through > applied {
            profile.record(("publish_clear_log", epoch, clearing, recording));
        }
        profile.record(("publish_epoch", epoch, recording, end));
    }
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

/// Only live names may be encoded. Old plan rows can still be decoded
/// by ID, including across a concurrent retirement cleanup transaction.
fn names(conn: &Connection) -> Result<Names> {
    load_names(
        conn,
        "SELECT id, name, CASE WHEN until IS NULL THEN kind END FROM streams
         UNION ALL SELECT id, name, NULL FROM retired_names",
    )
}

/// The two plans involved in an activation both use the live name map.
fn live_names(conn: &Connection) -> Result<Names> {
    load_names(
        conn,
        "SELECT id, name, kind FROM streams WHERE until IS NULL",
    )
}

fn load_names(conn: &Connection, query: &str) -> Result<Names> {
    let mut statement = conn.prepare(query).map_err(Error::backend)?;
    let mut rows = statement.query([]).map_err(Error::backend)?;
    let mut result = Names::new([]);
    while let Some(row) = rows.next().map_err(Error::backend)? {
        let id = StreamId(row.get(0).map_err(Error::backend)?);
        let name: String = row.get(1).map_err(Error::backend)?;
        if let Some(kind) = row.get::<_, Option<String>>(2).map_err(Error::backend)? {
            result
                .ids
                .insert(name.clone(), (id, StreamKind::parse(&kind)?));
        }
        result.names.insert(id, name);
    }
    Ok(result)
}

/// The plan active at `epoch`, read from the plan tables.
fn load_plan(conn: &Connection, epoch: Epoch, names: &Names) -> Result<Plan> {
    stored_plan(&load_history(conn, &active_at(epoch), epoch, names, None)?.at(epoch))
}

/// The plan rows that satisfy `filter`, as seen through `through`.
fn load_history(
    conn: &Connection,
    filter: &str,
    through: Epoch,
    names: &Names,
    template: Option<&str>,
) -> Result<PlanHistory> {
    let (by_id, by_template) = if template.is_some() {
        (" AND id = ?", " AND template = ?")
    } else {
        ("", "")
    };
    let mut history = PlanHistory::default();
    let mut statement = conn
        .prepare(&format!(
            "SELECT id, definition::VARCHAR, annotations::VARCHAR, since, until \
             FROM templates WHERE {filter}{by_id}"
        ))
        .map_err(Error::backend)?;
    let mut found = statement
        .query(params_from_iter(template))
        .map_err(Error::backend)?;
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
             since, until, active_from, active_until FROM instances WHERE {filter}{by_template}"
        ))
        .map_err(Error::backend)?;
    let mut found = statement
        .query(params_from_iter(template))
        .map_err(Error::backend)?;
    while let Some(r) = found.next().map_err(Error::backend)? {
        let text = |i| r.get::<_, String>(i).map_err(Error::backend);
        let active = (
            r.get(7).map_err(Error::backend)?,
            r.get(8).map_err(Error::backend)?,
        );
        let row = instance_row(
            names,
            text(0)?,
            text(1)?,
            [&text(2)?, &text(3)?, &text(4)?],
            active,
        )?;
        let (since, until) = (
            r.get(5).map_err(Error::backend)?,
            r.get(6).map_err(Error::backend)?,
        );
        history.instances.push(dated(row, since, until, through));
    }
    let mut statement = conn
        .prepare(&format!(
            "SELECT template, instance, role, stream, valid_from, valid_to, context, since, until \
             FROM bindings WHERE {filter}{by_template}"
        ))
        .map_err(Error::backend)?;
    let stored = statement
        .query_map(params_from_iter(template), |r| {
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
fn write_plan(
    tx: &Connection,
    epoch: Epoch,
    plan: &Plan,
    current: &Current,
) -> Result<Vec<StreamId>> {
    // An activation encodes only the current and incoming plans.
    // Historical IDs are needed only when decoding old plan rows.
    let names = live_names(tx)?;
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
            none,
            r.active_from,
            r.active_until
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

    // Ownership can move to another instance without ending the stream.
    // Close only names absent from the entire new plan. No output key is
    // read or tombstoned, even if the old values span many sealed files.
    let live: BTreeSet<_> = plan.outputs().map(|(name, _, _)| name).collect();
    let retired = active
        .outputs()
        .filter(|(name, _, _)| !live.contains(name))
        .map(|(name, _, _)| names.id(name).map(|id| StreamId(id as u32)))
        .collect::<Result<Vec<_>>>()?;
    if !retired.is_empty() {
        tx.execute_batch("DELETE FROM ended_streams")
            .map_err(Error::backend)?;
        let mut ids = tx
            .appender_to_catalog_and_db("ended_streams", "temp", "main")
            .map_err(Error::backend)?;
        for id in &retired {
            ids.append_row(params![id.0]).map_err(Error::backend)?;
        }
        ids.flush().map_err(Error::backend)?;
        drop(ids);
        let count = tx
            .execute(
                "UPDATE streams SET until = ? FROM ended_streams e
            WHERE streams.id=e.id AND streams.kind='derived' AND streams.until IS NULL",
                [e],
            )
            .map_err(Error::backend)?;
        if count != retired.len() {
            return Err(plan_moved("streams"));
        }
    }
    Ok(retired)
}

/// End the lifetimes of the source streams `ids` at `epoch`, after the
/// epoch's plan is written. Like an output's retirement this touches only
/// the catalog: no reading is read, copied or tombstoned, however many
/// sealed files hold the stream. Readers at earlier epochs still resolve
/// the IDs; maintenance reclaims the rows once no retained epoch can
/// (`retire.rs`). Refuses an ID that is not a current source, or that a
/// binding of the plan after the epoch still names.
fn retire_sources(tx: &Connection, epoch: Epoch, ids: &[StreamId]) -> Result<()> {
    let e = i64::try_from(epoch).map_err(|_| Error::Invalid("epoch exceeds BIGINT".into()))?;
    let list = sql::streams_in("id", ids.iter().copied());
    let bound: usize = tx
        .query_row(
            &format!(
                "SELECT count(*) FROM bindings WHERE until IS NULL AND {}",
                sql::streams_in("stream", ids.iter().copied())
            ),
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    if bound != 0 {
        return Err(Error::Invalid(format!(
            "epoch {epoch} retires a stream the active plan still binds"
        )));
    }
    let count = tx
        .execute(
            &format!(
                "UPDATE streams SET until = ? WHERE {list} AND kind='source' AND until IS NULL"
            ),
            [e],
        )
        .map_err(Error::backend)?;
    if count != ids.len() {
        return Err(Error::Conflict(format!(
            "epoch {epoch} retires {} source streams, and only {count} are current",
            ids.len()
        )));
    }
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

/// Writes recomputation rows, each replacing the row with its key: the
/// keys go to the temporary table `forced_keys`, one `DELETE` removes the
/// rows they replace, and the new rows are appended.
fn write_forced(tx: &Connection, rows: &crate::series::Recomputations) -> Result<()> {
    tx.execute_batch("DELETE FROM forced_keys")
        .map_err(Error::backend)?;
    {
        let mut keys = tx
            .appender_to_catalog_and_db("forced_keys", "temp", "main")
            .map_err(Error::backend)?;
        for (seq, id) in rows.keys() {
            keys.append_row(params![bigint(*seq)?, id.template, id.key])
                .map_err(Error::backend)?;
        }
        keys.flush().map_err(Error::backend)?;
    }
    tx.execute_batch(
        "DELETE FROM recomputations r USING forced_keys k \
         WHERE r.seq = k.seq AND r.template = k.template AND r.instance = k.instance",
    )
    .map_err(Error::backend)?;
    let mut add = tx.appender("recomputations").map_err(Error::backend)?;
    for ((seq, id), row) in rows {
        add.append_row(params![
            bigint(*seq)?,
            row.request.source,
            row.request.id,
            id.template,
            id.key,
            bigint(row.applied)?,
            row.pending(),
            row.detail_text(),
        ])
        .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)
}

/// Starts and ends pauses at `epoch`. Pausing a template already paused
/// keeps its row, and so its first epoch; ending one not paused does
/// nothing.
fn write_pauses(
    tx: &Connection,
    epoch: Epoch,
    pausing: &crate::series::PauseChanges,
) -> Result<()> {
    let epoch = bigint(epoch)?;
    for (template, paused) in pausing {
        match paused {
            true => tx.execute(
                "INSERT INTO pauses SELECT ?, ?, NULL WHERE NOT EXISTS \
                 (SELECT 1 FROM pauses WHERE template = ? AND until IS NULL)",
                params![template, epoch, template],
            ),
            false => tx.execute(
                "UPDATE pauses SET until = ? WHERE template = ? AND until IS NULL",
                params![epoch, template],
            ),
        }
        .map_err(Error::backend)?;
    }
    Ok(())
}

/// The recomputation rows that satisfy `filter`.
fn forced_where(conn: &Connection, filter: &str) -> Result<crate::series::Recomputations> {
    let mut statement = conn
        .prepare(&format!(
            "SELECT seq, source, request_id, template, instance, applied, detail::VARCHAR \
             FROM recomputations WHERE {filter}"
        ))
        .map_err(Error::backend)?;
    let mut found = statement.query([]).map_err(Error::backend)?;
    let mut rows = crate::series::Recomputations::new();
    while let Some(r) = found.next().map_err(Error::backend)? {
        let get = |i| r.get::<_, String>(i).map_err(Error::backend);
        let seq = epoch_of(r.get(0).map_err(Error::backend)?)?;
        let request = RequestId::new(get(1)?, get(2)?);
        let id = InstanceId::new(get(3)?, get(4)?);
        let applied = epoch_of(r.get(5).map_err(Error::backend)?)?;
        let row = crate::series::Forced::from_detail(request, applied, &get(6)?)?;
        rows.insert((seq, id), row);
    }
    Ok(rows)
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
fn add_streams(
    tx: &Connection,
    known: &Streams,
    streams: &[NewStream],
    epoch: Epoch,
) -> Result<()> {
    // The driver allocates from the high-water mark. Check just the
    // incoming names on that path, even if there are millions of old
    // IDs in plan history. Raw imports may also fill never-used gaps.
    let next_id = known.next();
    if streams.iter().any(|s| s.id.0 > i32::MAX as u32) {
        return Err(Error::Invalid("stream ids are exhausted".into()));
    }
    if streams.iter().any(|s| s.id < next_id) {
        names(tx)?.check_new(streams)?;
    } else if let Some(s) = streams.iter().find(|s| known.id(&s.name).is_some()) {
        return Err(Error::StreamExists {
            id: s.id,
            name: s.name.clone(),
        });
    }
    let mut add = tx.appender("streams").map_err(Error::backend)?;
    for s in streams {
        add.append_row(params![s.id.0, s.name, s.kind.as_str(), epoch, None::<i64>])
            .map_err(Error::backend)?;
    }
    add.flush().map_err(Error::backend)?;
    drop(add);
    let next = streams.iter().map(|s| u64::from(s.id.0) + 1).max().unwrap();
    tx.execute(
        "UPDATE stream_state SET next_id=greatest(next_id,?)",
        [next],
    )
    .map_err(Error::backend)?;
    Ok(())
}

impl DuckStore {
    fn load_streams(&self) -> Result<Streams> {
        let conn = self.reader()?;
        let next = conn
            .query_row("SELECT next_id FROM stream_state", [], |r| r.get(0))
            .map_err(Error::backend)?;
        let mut statement = conn
            .prepare("SELECT id, name, kind, since, until FROM streams ORDER BY since, id")
            .map_err(Error::backend)?;
        let rows = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Epoch>(3)?,
                    r.get::<_, Option<Epoch>>(4)?,
                ))
            })
            .map_err(Error::backend)?;
        let lifetimes = rows
            .map(|row| {
                let (id, name, kind, since, until) = row.map_err(Error::backend)?;
                Ok((
                    StreamInfo {
                        id: StreamId(id),
                        name,
                        kind: StreamKind::parse(&kind)?,
                    },
                    since,
                    until,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Streams::from_lifetimes(lifetimes, next))
    }
}

impl DuckStore {
    /// A raw store reader must hold the original transaction through prune.
    /// Only an engine lease makes it safe to replace the transaction.
    #[allow(clippy::too_many_arguments)]
    fn stream_pages(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
        page_rows: usize,
        leased: bool,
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
        // Build the SQL on the worker after pinning its own snapshot.
        let inner = "{resolved}";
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
        let (batch_tx, batch_rx) = mpsc::sync_channel::<Result<StreamPage>>(2);
        let worker_cancelled = Arc::clone(&cancelled);
        let generations = self.generations.clone();
        let hooks = self.hooks.clone();
        let root = self.root.clone();
        let directory = Arc::clone(&self.directory);
        let temporary = self._temporary.clone();
        let ids = streams.to_vec();
        let handle = std::thread::Builder::new()
            .name("escapement-duck-stream".into())
            .spawn(move || {
                // A consumer may outlive its DuckStore. Keep both the root
                // and lock until the connection and its pool are released.
                let _temporary = temporary;
                let _directory = directory;
                stream_worker(
                    conn,
                    pool,
                    generations,
                    hooks,
                    move |db, hooks, cursor: Option<(StreamId, i64)>| {
                        // Each call resolves the leased epoch against the new
                        // physical generation. A saved path could be gone.
                        let mut interval = interval;
                        let mut remaining = &ids[..];
                        let mut resume = String::new();
                        if let Some((id, time)) = cursor {
                            // The caller passes distinct ids in request order.
                            // Only the first remaining id needs a time bound.
                            let index = ids
                                .iter()
                                .position(|s| *s == id)
                                .ok_or_else(|| Error::Backend("unknown stream in cursor".into()))?;
                            remaining = &ids[index..];
                            if remaining.len() == 1 {
                                if newest_first {
                                    interval.end = time;
                                } else {
                                    interval.start = time.saturating_add(1);
                                }
                            } else {
                                let cmp = if newest_first { "<" } else { ">" };
                                resume =
                                    format!(" AND (stream <> {id} OR event_time {cmp} {time})");
                            }
                        }
                        let mut plan =
                            read::as_of(db, &root, epoch, interval, Some(remaining), hooks)?;
                        let inner = format!(
                            "SELECT stream,event_time,value,text FROM {} WHERE true{}{resume}",
                            plan.relation,
                            sql::value_clause(values)
                        );
                        plan.relation = query.replace("{resolved}", &inner);
                        Ok(plan)
                    },
                    temp_order,
                    page_rows,
                    leased,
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
}

impl Store for DuckStore {
    #[cfg(feature = "replay-profile")]
    fn profile(&self) -> Option<&crate::profile::Profile> {
        Some(&self.profile)
    }

    fn retires_outputs(&self) -> bool {
        true
    }

    fn upkeep(&self) -> Option<&dyn crate::store::Upkeep> {
        Some(self)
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
        self.lookup(epoch, &sql::merge(requests), values)
    }

    /// Single readings are looked up by their exact times, so filling the
    /// gaps between them would only add to what is read.
    fn touched(
        &self,
        epoch: Epoch,
        touched: &BTreeMap<StreamId, IntervalSet>,
    ) -> Result<Vec<Reading>> {
        self.lookup(epoch, touched, None)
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
        self.stream_pages(
            epoch,
            streams,
            interval,
            newest_first,
            values,
            page_rows,
            false,
        )
    }

    fn leased_stream_range(
        &self,
        epoch: Epoch,
        streams: &[StreamId],
        interval: Interval,
        newest_first: bool,
        values: Option<Values>,
        page_rows: usize,
    ) -> Result<Option<ReadingPages>> {
        self.stream_pages(
            epoch,
            streams,
            interval,
            newest_first,
            values,
            page_rows,
            true,
        )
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
                    let rows = edges_query(self, conn, epoch, &narrowed, values)?;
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
                let plan = read::as_of(conn, &self.root, epoch, interval, streams, &self.hooks)?;
                let inner = format!(
                    "SELECT stream,event_time FROM {} WHERE true{}",
                    plan.relation,
                    sql::value_clause(values)
                );
                let query = format!(
                    "SELECT stream::UINTEGER, count(*)::UBIGINT, min(event_time), max(event_time) \
                 FROM ({inner}) x GROUP BY stream ORDER BY stream"
                );
                query_extents(conn, &query, &plan.paths)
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
                let plan = read::as_of(
                    conn,
                    &self.root,
                    epoch,
                    interval,
                    Some(streams),
                    &self.hooks,
                )?;
                let inner = format!("SELECT stream,event_time FROM {}", plan.relation);
                let bucket = sql::bucket(width, "//");
                let query = format!(
                    "SELECT stream::UINTEGER, {bucket} AS bucket, count(*)::UBIGINT \
                     FROM ({inner}) x GROUP BY 1, 2 ORDER BY 1, 2"
                );
                let mut statement = conn.prepare(&query).map_err(Error::backend)?;
                let mut out = Vec::new();
                for b in statement
                    .query_arrow(params_from_iter(&plan.paths))
                    .map_err(Error::backend)?
                {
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
                let plan = read::transitions(
                    conn,
                    &self.root,
                    after,
                    through,
                    Some(streams),
                    &self.hooks,
                )?;
                let query = format!(
                    "SELECT DISTINCT stream::UINTEGER,event_time FROM {}",
                    plan.relation
                );
                let mut statement = conn.prepare(&query).map_err(Error::backend)?;
                let mut times: BTreeMap<StreamId, Vec<i64>> = BTreeMap::new();
                for b in statement
                    .query_arrow(params_from_iter(&plan.paths))
                    .map_err(Error::backend)?
                {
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
    /// written in. The first counts each stream's transitions and bounds their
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
                let plan = read::transitions(conn, &self.root, after, through, None, &self.hooks)?;
                let touched = format!("SELECT stream,event_time FROM {}", plan.relation);
                let summary = query_extents(
                    conn,
                    &format!(
                        "SELECT stream::UINTEGER, count(*)::UBIGINT, min(event_time), \
                           max(event_time) FROM ({touched}) x GROUP BY stream"
                    ),
                    &plan.paths,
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
                for b in statement
                    .query_arrow(params_from_iter(&plan.paths))
                    .map_err(Error::backend)?
                {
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
                let plan = read::versions(
                    conn,
                    &self.root,
                    through,
                    interval,
                    streams,
                    after,
                    &self.hooks,
                )?;
                let inner = format!("SELECT * FROM {}", plan.relation);
                let query = format!(
                    "SELECT stream::UINTEGER, event_time, value, text, since::UBIGINT, \
                        until::UBIGINT \
                 FROM ({inner}) x ORDER BY stream, event_time, since"
                );
                query_versions(conn, &query, &plan.paths)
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
            None,
        )
    }

    fn template_versions(
        &self,
        name: &str,
        through: Epoch,
        after: Option<Epoch>,
    ) -> Result<PlanHistory> {
        check_plan_versions(through, after, self.published.load(Ordering::Acquire))?;
        let conn = self.reader()?;
        load_history(
            &conn,
            &seen_through(through, after),
            through,
            &names(&conn)?,
            Some(name),
        )
    }

    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        load_records(&*self.reader()?, epoch)
    }

    fn recomputes(&self) -> bool {
        true
    }

    fn pauses_templates(&self) -> bool {
        true
    }

    fn pauses(&self, epoch: Epoch) -> Result<BTreeMap<String, Epoch>> {
        check_plan_read(epoch, self.published.load(Ordering::Acquire))?;
        let conn = self.reader()?;
        let mut statement = conn
            .prepare(
                "SELECT template, since FROM pauses \
                 WHERE since <= ? AND (until IS NULL OR until > ?)",
            )
            .map_err(Error::backend)?;
        let at = bigint(epoch)?;
        let mut found = statement.query(params![at, at]).map_err(Error::backend)?;
        let mut paused = BTreeMap::new();
        while let Some(r) = found.next().map_err(Error::backend)? {
            let template: String = r.get(0).map_err(Error::backend)?;
            paused.insert(template, epoch_of(r.get(1).map_err(Error::backend)?)?);
        }
        Ok(paused)
    }

    fn forced(&self) -> Result<crate::series::Recomputations> {
        forced_where(&*self.reader()?, "pending")
    }

    fn recomputation(&self, sequence: Sequence) -> Result<crate::series::Recomputations> {
        forced_where(&*self.reader()?, &format!("seq = {}", bigint(sequence)?))
    }

    fn recomputation_named(&self, id: &RequestId) -> Result<Option<Sequence>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare("SELECT max(seq) FROM recomputations WHERE source = ? AND request_id = ?")
            .map_err(Error::backend)?;
        let found: Option<i64> = statement
            .query_row(params![id.source, id.id], |r| r.get(0))
            .map_err(Error::backend)?;
        found.map(epoch_of).transpose()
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
        #[cfg(feature = "replay-profile")]
        let started = crate::profile::now();
        let mut conn = lock(&self.logger);
        let tx = conn.transaction().map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        let reading = crate::profile::now();
        let (accepted, applied): (i64, i64) = tx
            .query_row(
                "SELECT accepted, applied FROM log_state, store_state",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        let checking = crate::profile::now();
        let ids: Vec<RequestId> = entries.iter().map(|e| e.id().clone()).collect();
        let held = identities_in(&tx, &ids)?;
        check_append_identities(entries, &held)?;
        #[cfg(feature = "replay-profile")]
        let inserting = crate::profile::now();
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
        #[cfg(feature = "replay-profile")]
        let deleting = crate::profile::now();
        tx.execute(
            "DELETE FROM log WHERE seq <= ? AND kind <> 'group'",
            [forgotten(sequence, applied, keep)],
        )
        .map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        let updating = crate::profile::now();
        tx.execute("UPDATE log_state SET accepted = ?", [sequence])
            .map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        let committing = crate::profile::now();
        tx.commit().map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        {
            // A group shares one append transaction. Key it by the last
            // sequence, rather than charging its cost to each request.
            let end = crate::profile::now();
            let key = sequence as u64;
            self.profile.record(("append_begin", key, started, reading));
            self.profile
                .record(("append_read_state", key, reading, checking));
            self.profile
                .record(("append_ids", key, checking, inserting));
            self.profile
                .record(("append_insert", key, inserting, deleting));
            self.profile
                .record(("append_delete", key, deleting, updating));
            self.profile
                .record(("append_update_state", key, updating, committing));
            self.profile
                .record(("append", sequence as u64, started, committing));
            self.profile
                .record(("log_commit", sequence as u64, committing, end));
        }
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
        self.epoch_rows(after, limit, true)
    }

    fn epoch_headers(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        self.epoch_rows(after, limit, false)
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
        // Settlement also inserts history. Serialize the floor move so a
        // prepared prefix cannot restore versions that pruning just removed.
        #[cfg(feature = "replay-profile")]
        let started = crate::profile::now();
        let _maintenance = lock(&self.directory);
        #[cfg(feature = "replay-profile")]
        let directory = crate::profile::now();
        let mut conn = lock(&self.owner);
        #[cfg(feature = "replay-profile")]
        let owner = crate::profile::now();
        let _gate = self.gate.write();
        #[cfg(feature = "replay-profile")]
        {
            let gate = crate::profile::now();
            self.profile
                .record(("prune_directory_wait", before, started, directory));
            self.profile
                .record(("prune_owner_wait", before, directory, owner));
            self.profile
                .record(("prune_gate_wait", before, owner, gate));
        }
        let moves = check_prune(
            before,
            self.published.load(Ordering::Acquire),
            self.retention.load(Ordering::Acquire),
        )?;
        if !moves {
            return Ok(());
        }
        #[cfg(feature = "replay-profile")]
        let start = crate::profile::now();
        let tx = conn.transaction().map_err(Error::backend)?;
        tx.execute_batch(&sql::prune(before))
            .map_err(Error::backend)?;
        // A finished recomputation goes with the history of the epoch that
        // applied it, all its rows at once: while any instance of a request
        // has work remaining, every row of it is kept however old, so its
        // status never loses the instances that finished first.
        tx.execute_batch(&format!(
            "DELETE FROM recomputations WHERE seq IN (\
               SELECT seq FROM recomputations GROUP BY seq \
               HAVING NOT bool_or(pending) AND max(applied) < {})",
            bigint(before)?
        ))
        .map_err(Error::backend)?;
        // A pause that ended before the retention point no snapshot reads.
        tx.execute_batch(&format!(
            "DELETE FROM pauses WHERE until <= {}",
            bigint(before)?
        ))
        .map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        self.profile
            .record(("prune_tx", before, start, crate::profile::now()));
        self.retention.store(before, Ordering::Release);
        Ok(())
    }

    fn backup(&self, path: &Path) -> Result<Epoch> {
        self.backup_with(path, &mut || Ok(()))
    }
}

/// A stalled leased read drains the queued rows before asking for a new
/// transaction. Dropping the receiver discards the signal and wakes the
/// worker even if it is already waiting for the consumer to resume.
enum StreamPage {
    Rows(Vec<Reading>),
    Resume(mpsc::SyncSender<()>),
}

/// A DuckDB streaming read backed by a dedicated reader connection
/// and a bounded channel. Dropping early interrupts DuckDB and joins the
/// worker so the database file lock and connection pool are always cleaned up.
struct DuckStream {
    rx: Option<mpsc::Receiver<Result<StreamPage>>>,
    interrupt: Arc<InterruptHandle>,
    cancelled: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Iterator for DuckStream {
    type Item = Result<Vec<Reading>>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Ok(item) = self.rx.as_ref()?.recv() {
            if let Some(handle) = &self.handle {
                // Batch delivery may be waiting for room with a deadline.
                handle.thread().unpark();
            }
            match item {
                Ok(StreamPage::Rows(rows)) => return Some(Ok(rows)),
                Ok(StreamPage::Resume(start)) => {
                    let _ = start.send(());
                }
                Err(error) => return Some(Err(error)),
            }
        }
        {
            // Stream exhausted normally: drop the channel and join eagerly so
            // the connection is already back in the pool.
            self.rx.take();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
        None
    }
}

impl Drop for DuckStream {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            self.cancelled.store(true, Ordering::Release);
            // Drop the receiver before interrupting so a worker blocked in
            // `batch_tx.send` wakes immediately.
            self.rx.take();
            handle.thread().unpark();
            self.interrupt.interrupt();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }
}

/// On a full queue, a raw store reader must keep its transaction alive.
/// An engine reader can instead finish the transaction and deliver the
/// pending page after closing it. Brief stalls should not repeat the sort.
enum Delivery {
    Sent,
    Cancelled,
    Pause(Vec<Reading>),
}

/// Enqueue a page, returning ownership to a leased worker if the queue
/// stays full long enough to justify starting a new scan on demand.
fn deliver(
    tx: &mpsc::SyncSender<Result<StreamPage>>,
    page: Vec<Reading>,
    hooks: &Hooks,
    leased: bool,
) -> Result<Delivery> {
    use mpsc::TrySendError::{Disconnected, Full};
    let mut page = match tx.try_send(Ok(StreamPage::Rows(page))) {
        Ok(()) => return Ok(Delivery::Sent),
        Err(Disconnected(_)) => return Ok(Delivery::Cancelled),
        Err(Full(page)) => page,
    };
    hooks.at("stream.full").map_err(Error::backend)?;
    if !leased {
        return Ok(if tx.send(page).is_ok() {
            Delivery::Sent
        } else {
            Delivery::Cancelled
        });
    }
    // The receiver wakes this thread whenever it takes a page or drops
    // the channel. A wake racing park_timeout leaves an unpark token.
    let start = std::time::Instant::now();
    let wait = std::time::Duration::from_millis(250);
    loop {
        match tx.try_send(page) {
            Ok(()) => return Ok(Delivery::Sent),
            Err(Disconnected(_)) => return Ok(Delivery::Cancelled),
            Err(Full(pending)) => page = pending,
        }
        let remaining = wait.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            let Ok(StreamPage::Rows(rows)) = page else {
                unreachable!()
            };
            return Ok(Delivery::Pause(rows));
        }
        std::thread::park_timeout(remaining);
    }
}

/// Runs one DuckDB streaming query per transaction and sends pages
/// of `page_rows` readings over `batch_tx`. Signals `ready_tx` once the
/// transaction's MVCC snapshot is active so the caller can drop `gate.read()`.
#[allow(clippy::too_many_arguments)]
fn stream_worker(
    conn: Connection,
    pool: Arc<Mutex<Vec<Connection>>>,
    generations: generation::Generations,
    hooks: Hooks,
    resolve: impl Fn(&Connection, &Hooks, Option<(StreamId, i64)>) -> Result<read::Resolved>,
    temp_order: Option<Vec<StreamId>>,
    page_rows: usize,
    leased: bool,
    cancelled: Arc<AtomicBool>,
    ready_tx: mpsc::SyncSender<Result<()>>,
    batch_tx: mpsc::SyncSender<Result<StreamPage>>,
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
    let mut first = Some(ready_tx);
    let outcome: Result<bool> = (|| {
        let mut cursor = None;
        loop {
            let snapshot = generations.snapshot(&conn, &hooks)?;
            let plan = resolve(&snapshot, &hooks, cursor)?;
            if let Some(ready) = first.take()
                && ready.send(Ok(())).is_err()
            {
                return Ok(false);
            }
            let mut paused = false;
            let mut buf = Vec::with_capacity(page_rows);
            {
                if cancelled.load(Ordering::Acquire) {
                    return Ok(false);
                }
                let mut statement = snapshot.prepare(&plan.relation).map_err(Error::backend)?;
                if cancelled.load(Ordering::Acquire) {
                    return Ok(false);
                }
                let stream = statement
                    .stream_arrow(params_from_iter(&plan.paths))
                    .map_err(Error::backend)?;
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
                        match deliver(&batch_tx, page, &hooks, leased)? {
                            Delivery::Sent => {}
                            Delivery::Cancelled => return Ok(false),
                            Delivery::Pause(page) => {
                                buf = page;
                                paused = true;
                                break;
                            }
                        }
                    }
                }
            }
            // Resolve no more rows until the consumer explicitly asks for
            // them. A final partial page can also be delivered after close.
            drop(snapshot);
            if paused {
                let last = buf.last().expect("a full page");
                cursor = Some((last.stream, last.time));
                hooks.at("stream.paused").map_err(Error::backend)?;
            }
            if !buf.is_empty() && batch_tx.send(Ok(StreamPage::Rows(buf))).is_err() {
                return Ok(false);
            }
            if !paused {
                return Ok(true);
            }
            let (start, demand) = mpsc::sync_channel(0);
            if batch_tx.send(Ok(StreamPage::Resume(start))).is_err() || demand.recv().is_err() {
                return Ok(false);
            }
        }
    })();

    let clean = match outcome {
        Ok(completed) => completed && !cancelled.load(Ordering::Acquire),
        Err(e) => {
            if let Some(ready) = first {
                let _ = ready.send(Err(e));
            } else if !cancelled.load(Ordering::Acquire) {
                let _ = batch_tx.send(Err(e));
            }
            false
        }
    };
    // Only reuse connections that finished cleanly without interruption.
    if clean {
        lock(&pool).push(conn);
    }
}
