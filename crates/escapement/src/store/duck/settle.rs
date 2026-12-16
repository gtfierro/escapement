//! Settle a complete, evaluator-approved prefix of reading changes.
//! The maintenance connection owns private staging tables. It computes
//! historical boundaries and prepares cold files before taking the swap
//! gate. Publication changes only the selected prefix. Later epochs may
//! have arrived while the replacement files were being written.

use super::catalog;
use super::directory::Directory;
use super::recovery::Retirement;
use super::segments::{self, PreparedSet, SegmentSpec};
use crate::geometry::Interval;
use crate::series::{Epoch, Error, Result, StreamId, StreamKind};
use crate::store::PARTITION_ORIGIN;
use crate::store::sql::streams_in;
use duckdb::{Connection, params};
use std::time::Instant;

/// An existing native table or an uncovered interval to create on commit.
struct Native {
    kind: StreamKind,
    interval: Interval,
    table: Option<String>,
    has_previous: bool,
}

/// Each old group is replaced at most once per prefix.
#[derive(Default)]
struct Work {
    retired: Vec<Retirement>,
    prepared: PreparedSet,
    native: Vec<Native>,
    native_filter: String,
    ended: Vec<String>,
}

/// Bound the SQL text for sparse corrections. This is a tuning threshold,
/// independent of the number of keys that can be settled in one cut.
const STREAM_LIMIT: usize = 128;

/// A filter on the old side lets DuckDB prune row groups even when one
/// outlying stream widens the join's min/max range. Take the union across
/// the entire cut, including tombstones. One extra ID detects overflow so
/// a broad cut always falls back to the unfiltered exact join.
fn native_filter(db: &Connection) -> Result<String> {
    let mut query = db
        .prepare(&format!(
            "SELECT DISTINCT stream FROM delta LIMIT {}",
            STREAM_LIMIT + 1
        ))
        .map_err(Error::backend)?;
    let mut ids = query
        .query_map([], |row| row.get(0).map(StreamId))
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    if ids.len() > STREAM_LIMIT {
        return Ok(String::new());
    }
    ids.sort_unstable();
    Ok(format!(" AND {}", streams_in("old.stream", ids)))
}

/// The cap counts distinct streams, even when a single key is repeated.
/// Never narrow a correction to a truncated set of IDs.
#[test]
fn native_filter_is_complete_or_absent() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "CREATE TEMP TABLE delta AS SELECT i::INTEGER AS stream FROM range({STREAM_LIMIT}) t(i);
         INSERT INTO delta VALUES (0)"
    ))
    .unwrap();
    let filter = native_filter(&db).unwrap();
    assert!(filter.starts_with(" AND old.stream IN ("));
    let kept: usize = db
        .query_row(
            &format!("SELECT count(*) FROM delta old WHERE true{filter}"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kept, STREAM_LIMIT + 1);
    db.execute_batch("INSERT INTO delta VALUES (2147483647)")
        .unwrap();
    assert!(native_filter(&db).unwrap().is_empty());
}

/// Keys that changed twice or more can yield intermediate history rows
/// even if the key did not exist in the settled store at either endpoint.
fn prepare_delta(db: &Connection, start: Epoch, through: Epoch) -> Result<()> {
    db.execute_batch(&format!(
        "CREATE TEMP TABLE chain AS
           SELECT c.*,s.kind,
             lead(c.since) OVER w AS until,
             min(c.since) OVER (PARTITION BY stream,event_time) AS first_change
           FROM change_log c LEFT JOIN streams s ON c.stream=s.id
           WHERE c.since > {start} AND c.since <= {through}
           WINDOW w AS (PARTITION BY c.stream,c.event_time ORDER BY c.since);
         CREATE TEMP TABLE delta AS SELECT * EXCLUDE(until) FROM chain WHERE until IS NULL;
         CREATE TEMP TABLE past AS SELECT stream,event_time,value,text,since,until
           FROM chain WHERE until IS NOT NULL AND (value IS NOT NULL OR text IS NOT NULL);
         DROP TABLE chain;"
    ))
    .map_err(Error::backend)?;
    Ok(())
}

/// The old settled version ends at the first change even if the final
/// change was a deletion. Unchanged rows keep their original since.
/// Return the number of old keys consumed, including outright deletes.
fn end_previous(
    db: &Connection,
    source: &str,
    filter: &str,
    ended: &mut Vec<String>,
) -> Result<usize> {
    // DuckDB 2.0 can omit a large second INSERT following an empty
    // INSERT in the same transaction. Build each input exactly once,
    // then publish all history with one INSERT in the swap transaction.
    let name = format!("ended_{}", ended.len());
    db.execute_batch(&format!(
        "CREATE TEMP TABLE {name} AS
         SELECT old.*, d.first_change AS until FROM {source} old JOIN delta d
         ON old.stream=d.stream AND old.event_time=d.event_time{filter}"
    ))
    .map_err(Error::backend)?;
    let count = db
        .query_row(&format!("SELECT count(*) FROM {name}"), [], |r| r.get(0))
        .map_err(Error::backend)?;
    if count == 0 {
        db.execute_batch(&format!("DROP TABLE temp.{name}"))
            .map_err(Error::backend)?;
    } else {
        ended.push(name);
    }
    Ok(count)
}

/// Select routed spans first. Use Euclidean alignment only for times
/// without an owner. The arithmetic widens before subtracting the origin.
fn prepare_spans(store: &Directory, db: &Connection) -> Result<Work> {
    let width = store.policy.partition_interval;
    let sql = format!(
        "WITH routed AS (
          SELECT d.kind,s.lo,s.hi,s.native_table,d.event_time,
                 d.event_time::HUGEINT - {PARTITION_ORIGIN} AS offset_ns
          FROM delta d LEFT JOIN spans s ON s.kind=d.kind
             AND d.event_time>=s.lo AND d.event_time<s.hi
         )
         SELECT kind,lo,hi,native_table,min(event_time) FROM routed
         GROUP BY kind,lo,hi,native_table,
           CASE WHEN lo IS NULL THEN offset_ns - ((offset_ns % {width} + {width}) % {width}) END"
    );
    let mut query = db.prepare(&sql).map_err(Error::backend)?;
    let rows = query
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    let mut work = Work::default();
    if rows.iter().any(|(_, _, _, table, _)| table.is_some()) {
        work.native_filter = native_filter(db)?;
    }
    for (kind, lo, hi, table, time) in rows {
        let kind = StreamKind::parse(&kind)?;
        match (lo, hi, table) {
            (None, None, None) => work.native.push(Native {
                kind,
                interval: store.policy.span(time)?,
                table: None,
                has_previous: false,
            }),
            (Some(lo), Some(hi), Some(name)) if catalog::valid_native(&name) => {
                let count = end_previous(db, &name, &work.native_filter, &mut work.ended)?;
                work.native.push(Native {
                    kind,
                    interval: Interval::new(lo, hi),
                    table: Some(name),
                    has_previous: count > 0,
                });
            }
            (Some(lo), Some(hi), None) => {
                prepare_sealed(store, db, kind, Interval::new(lo, hi), &mut work)?
            }
            _ => return Err(Error::Invalid("invalid span in settlement".into())),
        }
    }
    Ok(work)
}

/// Keep the persisted routes even if a whole group disappeared on the
/// previous rewrite. A key in a vacant ID gap gets a fresh owner bounded
/// by the two neighboring groups, independent of current stream weights.
fn prepare_sealed(
    store: &Directory,
    db: &Connection,
    kind: StreamKind,
    interval: Interval,
    work: &mut Work,
) -> Result<()> {
    let (lo, hi) = (interval.start, interval.end);
    let mut query = db
        .prepare(
            "SELECT file_id,path,first_stream,last_stream,n FROM segments
        WHERE kind=? AND lo=? AND hi=? ORDER BY first_stream",
        )
        .map_err(Error::backend)?;
    let groups = query
        .query_map(params![kind.as_str(), lo, hi], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, u32>(2)?,
                r.get::<_, u32>(3)?,
                r.get::<_, usize>(4)?,
            ))
        })
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    let mut next = 0;
    let mut route = |first: u32, last: u32, file: Option<(String, String, usize)>| -> Result<()> {
        let filter = format!(
            "kind='{}' AND event_time >= {lo} AND event_time < {hi} AND stream BETWEEN {first} AND {last}",
            kind.as_str()
        );
        let (touched, inserted): (bool, usize) = db
            .query_row(
                &format!("SELECT count(*) > 0, count(*) FILTER (WHERE value IS NOT NULL OR text IS NOT NULL)
                    FROM delta WHERE {filter}"),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::backend)?;
        if !touched {
            return Ok(());
        }
        let mut rows = format!(
            "SELECT stream,event_time,value,text,since FROM delta
             WHERE {filter} AND (value IS NOT NULL OR text IS NOT NULL)"
        );
        let mut expected = inserted;
        if let Some((id, path, prior)) = file {
            let old = Retirement::select(&store.root, id, &path, kind)?;
            // Materialize in one statement. With DuckDB 2.0 an INSERT
            // into a freshly created empty temp table can report a full
            // row group yet hide it from scans until commit. Both joins
            // below must see the entire old file inside this snapshot.
            db.execute(
                "CREATE TEMP TABLE old_group AS SELECT stream,event_time,value,text,since
               FROM read_parquet(?,hive_partitioning=false)",
                [&old.path],
            )
            .map_err(Error::backend)?;
            let ended = end_previous(db, "old_group", "", &mut work.ended)?;
            expected += prior.checked_sub(ended).ok_or_else(|| {
                Error::Invalid(format!("too many previous keys in segment {}", old.id))
            })?;
            rows.push_str(" UNION ALL SELECT old_group.* FROM old_group ANTI JOIN delta USING(stream,event_time)");
            work.retired.push(old);
        }
        let spec = SegmentSpec {
            kind,
            interval,
            first_stream: StreamId(first),
            last_stream: StreamId(last),
            groups: 1,
        };
        let prepared = segments::stage_sorted(
            db,
            &store.root,
            spec,
            &rows,
            &store.hooks,
            store.staging_reserve,
        )?;
        // The footer and the writer's weights both come from the same
        // SELECT. Check them against the manifest and net change counts
        // before allowing the swap to retire the only copy of old keys.
        let actual: i64 = prepared.files().iter().map(|file| file.n).sum();
        if usize::try_from(actual).ok() != Some(expected) {
            return Err(Error::Invalid(format!(
                "sealed rewrite of {spec:?} produced {actual} rows, expected {expected}"
            )));
        }
        work.prepared.extend(prepared);
        db.execute_batch("DROP TABLE IF EXISTS temp.old_group")
            .map_err(Error::backend)?;
        Ok(())
    };
    for (id, path, first, last, n) in groups {
        if first < next || last < first || last > i32::MAX as u32 {
            return Err(Error::Invalid(format!("invalid stream coverage of {id}")));
        }
        if first > next {
            route(next, first - 1, None)?;
        }
        route(first, last, Some((id, path, n)))?;
        next = last + 1;
    }
    if next <= i32::MAX as u32 {
        route(next, i32::MAX as u32, None)?;
    }
    Ok(())
}

impl Directory {
    /// The caller supplies a complete prefix no later than the oldest
    /// evaluator pin. The new generation, history, S and exact prefix
    /// removal commit together. A stale plan leaves the old log intact.
    pub fn settle(&mut self, through: Epoch) -> Result<(u64, u64)> {
        let started = Instant::now();
        // Discard the private connection on every exit, including a failed
        // install. Retrying cannot accidentally reuse a previous delta.
        let mut connection = self.db.try_clone().map_err(Error::backend)?;
        let tx = self.generations.snapshot(&connection, &self.hooks)?;
        let version = tx.generation();
        let (start, published): (u64, u64) = tx
            .query_row(
                "SELECT settled,published FROM upkeep_state,store_state",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::backend)?;
        if through < start || through > published {
            return Err(Error::Invalid(format!(
                "cannot settle {through} from {start} at {published}"
            )));
        }
        if through == start {
            return Ok((version, 0));
        }
        self.hooks.at("settle.cut").map_err(Error::backend)?;
        prepare_delta(&tx, start, through)?;
        let work = prepare_spans(self, &tx)?;
        let mut history = String::from("SELECT * FROM past");
        for table in &work.ended {
            history.push_str(&format!(" UNION ALL SELECT * FROM {table}"));
        }
        tx.finish()?;
        let mut removed = 0;
        let generation = self.generations.swap(
            &mut connection,
            version,
            &work.retired,
            &work.prepared,
            &self.hooks,
            |db| {
                let changed = db
                    .execute(
                        "UPDATE upkeep_state SET settled=? WHERE settled=?",
                        params![through, start],
                    )
                    .map_err(Error::backend)?;
                if changed != 1 {
                    return Err(Error::Conflict("settled prefix changed".into()));
                }
                db.execute_batch(&format!(
                    "INSERT INTO history SELECT * FROM ({history}) WHERE until > (SELECT retention FROM store_state)"
                ))
                    .map_err(Error::backend)?;
                self.hooks.at("swap.history").map_err(Error::backend)?;
                for span in &work.native {
                    let name = if let Some(table) = &span.table {
                        // The generation check protects the exact old-key
                        // join prepared for this table. Later publications
                        // only append to the log. An empty join proves the
                        // delete would be a no-op even for a correction.
                        if span.has_previous {
                            self.hooks.at("swap.native_delete").map_err(Error::backend)?;
                            db.execute_batch(&format!(
                                "DELETE FROM {table} AS old USING delta d
                                 WHERE old.stream=d.stream AND old.event_time=d.event_time{}",
                                work.native_filter
                            ))
                            .map_err(Error::backend)?;
                        }
                        table.clone()
                    } else {
                        catalog::create_native(db, span.kind, span.interval)?
                    };
                    db.execute(
                        &format!(
                            "INSERT INTO {name} SELECT stream,event_time,value,text,since
                    FROM delta WHERE kind=? AND event_time>=? AND event_time<?
                    AND (value IS NOT NULL OR text IS NOT NULL) ORDER BY stream,event_time"
                        ),
                        params![span.kind.as_str(), span.interval.start, span.interval.end],
                    )
                    .map_err(Error::backend)?;
                }
                removed = db.execute(
                    "DELETE FROM change_log WHERE since>? AND since<=?",
                    params![start, through],
                )
                .map_err(Error::backend)?;
                self.hooks.at("swap.log_deleted").map_err(Error::backend)?;
                Ok(())
            },
        )?;
        // Only successful prefix advances count. A manual request to
        // settle through the current epoch returns before staging.
        let mut stats = self.generations.stats();
        stats.cuts += 1;
        stats.settled_rows += removed as u64;
        stats.max_cut_rows = stats.max_cut_rows.max(removed as u64);
        stats.settle_ns += started.elapsed().as_nanos() as u64;
        Ok((generation, removed as u64))
    }
}
