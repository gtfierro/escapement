//! The storage interface on a DuckDB file.

use crate::sql;
use crate::{Gate, LAYOUT, Options, changed_sets, lock, mismatched, raced};
use duckdb::arrow::array::AsArray;
use duckdb::arrow::compute::concat_batches;
use duckdb::arrow::datatypes::{Int64Type, SchemaRef, UInt32Type};
use duckdb::{Connection, params};
use escapement_series::batch::{
    EdgeRow, edges_batch, edges_rows, edges_schema, extent_schema, readings_schema, versions_schema,
};
use escapement_series::{
    Changes, Edge, End, Epoch, Error, Interval, IntervalSet, NewStream, RecordBatch, Result, Store,
    StreamId, StreamInfo, StreamKind, check_feed, check_prune, check_publish, check_read,
    check_versions,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

const TABLES: &str = "
CREATE TABLE streams (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL UNIQUE,
                      kind VARCHAR NOT NULL);
-- No key or index: DuckDB finds keys by the row groups' statistics.
CREATE TABLE readings (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                       value DOUBLE, text VARCHAR, since BIGINT NOT NULL);
CREATE TABLE history (stream INTEGER NOT NULL, event_time BIGINT NOT NULL,
                      value DOUBLE, text VARCHAR, since BIGINT NOT NULL,
                      until BIGINT NOT NULL);
-- One row: the layout version, the published epoch and the retention point.
CREATE TABLE store_state (layout INTEGER NOT NULL, published BIGINT NOT NULL,
                          retention BIGINT NOT NULL);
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
    run_gap: i64,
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

/// Runs a query and returns its result as one batch with `schema`, whose
/// columns the query must produce in order and with the same types.
fn batch(conn: &Connection, sql: &str, schema: SchemaRef) -> Result<RecordBatch> {
    let mut statement = conn.prepare(sql).map_err(Error::backend)?;
    let batches: Vec<RecordBatch> = statement.query_arrow([]).map_err(Error::backend)?.collect();
    let Some(first) = batches.first() else {
        return Ok(RecordBatch::new_empty(schema));
    };
    let whole = concat_batches(&first.schema(), &batches).map_err(Error::backend)?;
    RecordBatch::try_new(schema, whole.columns().to_vec())
        .map_err(|e| Error::Invalid(format!("DuckDB returned columns of unexpected types: {e}")))
}

impl DuckStore {
    /// Opens the store in the DuckDB file at `path`, creating the file and
    /// the tables if needed. Refuses a file that holds other tables named
    /// `readings`, or a store of another layout version.
    pub fn open(path: &Path, options: &Options) -> Result<Self> {
        let conn = Connection::open(path).map_err(Error::backend)?;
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
                "BEGIN; {TABLES} INSERT INTO store_state VALUES ({LAYOUT}, 0, 0); COMMIT;"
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
            owner: Mutex::new(conn),
            pool: Mutex::new(Vec::new()),
            published: AtomicU64::new(published as u64),
            retention: AtomicU64::new(retention as u64),
            gate: Gate::default(),
            run_gap: options.run_gap,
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

    /// [`Store::publish`], calling `before_commit` inside the transaction
    /// just before it commits. An error from it aborts the publication.
    pub fn publish_with(
        &self,
        epoch: Epoch,
        streams: &[NewStream],
        changes: &Changes,
        before_commit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut conn = lock(&self.owner);
        check_publish(
            epoch,
            self.published.load(Ordering::Acquire),
            streams,
            changes,
        )?;
        if i64::try_from(epoch).is_err() {
            return Err(Error::Invalid("epoch exceeds BIGINT".to_owned()));
        }
        let tx = conn.transaction().map_err(Error::backend)?;
        let taken = tx
            .execute(
                &format!(
                    "UPDATE store_state SET published = {epoch} WHERE published = {}",
                    epoch - 1
                ),
                [],
            )
            .map_err(Error::backend)?;
        if taken != 1 {
            return Err(raced());
        }
        add_streams(&tx, streams)?;
        let altered = changes.streams();
        if !altered.is_empty() {
            let mut found = tx
                .prepare(&format!(
                    "SELECT id FROM streams WHERE {}",
                    sql::streams_in("id", altered.iter().copied())
                ))
                .map_err(Error::backend)?;
            let present: Vec<u32> = found
                .query_map([], |r| r.get(0))
                .map_err(Error::backend)?
                .collect::<std::result::Result<_, _>>()
                .map_err(Error::backend)?;
            if let Some(missing) = altered.iter().find(|s| !present.contains(&s.0)) {
                return Err(Error::UnknownStream(*missing));
            }
        }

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

        // Move every key the epoch alters out of `readings`. Only the keys it
        // ends should be there; any other means the changes were worked out
        // against another snapshot.
        let ended = changes.ended().count();
        if !changes.is_empty() {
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
        self.published.store(epoch, Ordering::Release);
        Ok(())
    }
}

/// Adds `streams`, refusing an id or name already taken.
fn add_streams(tx: &Connection, streams: &[NewStream]) -> Result<()> {
    for s in streams {
        let taken: i64 = tx
            .query_row(
                "SELECT count(*) FROM streams WHERE id = ? OR name = ?",
                params![s.id.0, s.name],
                |r| r.get(0),
            )
            .map_err(Error::backend)?;
        if taken > 0 {
            return Err(Error::StreamExists {
                id: s.id,
                name: s.name.clone(),
            });
        }
        tx.execute(
            "INSERT INTO streams VALUES (?, ?, ?)",
            params![s.id.0, s.name, s.kind.as_str()],
        )
        .map_err(Error::backend)?;
    }
    Ok(())
}

impl Store for DuckStore {
    fn published(&self) -> Result<Epoch> {
        Ok(self.published.load(Ordering::Acquire))
    }

    fn retention(&self) -> Result<Epoch> {
        Ok(self.retention.load(Ordering::Acquire))
    }

    fn streams(&self) -> Result<Vec<StreamInfo>> {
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

    fn stream_ids(&self, names: &[&str]) -> Result<Vec<Option<StreamId>>> {
        let conn = self.reader()?;
        let mut statement = conn
            .prepare("SELECT id FROM streams WHERE name = ?")
            .map_err(Error::backend)?;
        names
            .iter()
            .map(|name| {
                let mut rows = statement.query(params![name]).map_err(Error::backend)?;
                match rows.next().map_err(Error::backend)? {
                    Some(row) => Ok(Some(StreamId(row.get(0).map_err(Error::backend)?))),
                    None => Ok(None),
                }
            })
            .collect()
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
                    let rows = edges_rows(&edges_query(conn, epoch, &narrowed)?, requests)?;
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

    fn publish(&self, epoch: Epoch, streams: &[NewStream], changes: &Changes) -> Result<()> {
        self.publish_with(epoch, streams, changes, &mut || Ok(()))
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
