//! Settle a complete, evaluator-approved prefix of reading changes.
//! The maintenance connection owns private staging tables. It computes
//! historical boundaries and prepares cold files before taking the swap
//! gate. Publication changes only the selected prefix. Later epochs may
//! have arrived while the replacement files were being written.

use super::catalog;
use super::directory::Directory;
use super::segments::{self, PreparedSet, SegmentSpec};
use crate::geometry::Interval;
use crate::series::{Epoch, Error, Result, StreamId, StreamKind};
use crate::store::PARTITION_ORIGIN;
use duckdb::{Connection, params};

/// An existing native table or an uncovered interval to create on commit.
struct Native {
    kind: StreamKind,
    interval: Interval,
    table: Option<String>,
}

/// Each old group is replaced at most once per prefix.
#[derive(Default)]
struct Work {
    retired: Vec<String>,
    prepared: PreparedSet,
    native: Vec<Native>,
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
fn end_previous(db: &Connection, source: &str) -> Result<()> {
    db.execute_batch(&format!(
        "INSERT INTO past
        SELECT old.*, d.first_change FROM {source} old JOIN delta d USING(stream,event_time)"
    ))
    .map_err(Error::backend)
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
    for (kind, lo, hi, table, time) in rows {
        let kind = StreamKind::parse(&kind)?;
        match (lo, hi, table) {
            (None, None, None) => work.native.push(Native {
                kind,
                interval: store.policy.span(time)?,
                table: None,
            }),
            (Some(lo), Some(hi), Some(name)) if catalog::valid_native(&name) => {
                end_previous(db, &name)?;
                work.native.push(Native {
                    kind,
                    interval: Interval::new(lo, hi),
                    table: Some(name),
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
            "SELECT file_id,path,first_stream,last_stream FROM segments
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
            ))
        })
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    let mut next = 0;
    let mut route = |first: u32, last: u32, file: Option<(String, String)>| -> Result<()> {
        let filter = format!(
            "kind='{}' AND event_time >= {lo} AND event_time < {hi} AND stream BETWEEN {first} AND {last}",
            kind.as_str()
        );
        let touched: bool = db
            .query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM delta WHERE {filter})"),
                [],
                |r| r.get(0),
            )
            .map_err(Error::backend)?;
        if !touched {
            return Ok(());
        }
        let mut rows = format!(
            "SELECT stream,event_time,value,text,since FROM delta
             WHERE {filter} AND (value IS NOT NULL OR text IS NOT NULL)"
        );
        if let Some((id, path)) = file {
            let checked = segments::checked_path(&store.root, &id, &path, kind)?;
            db.execute_batch("CREATE TEMP TABLE old_group AS SELECT * FROM change_log LIMIT 0")
                .map_err(Error::backend)?;
            db.execute(
                "INSERT INTO old_group SELECT stream,event_time,value,text,since
               FROM read_parquet(?,hive_partitioning=false)",
                [checked],
            )
            .map_err(Error::backend)?;
            end_previous(db, "old_group")?;
            rows.push_str(" UNION ALL SELECT old_group.* FROM old_group ANTI JOIN delta USING(stream,event_time)");
            work.retired.push(id);
        }
        let spec = SegmentSpec {
            kind,
            interval,
            first_stream: StreamId(first),
            last_stream: StreamId(last),
            groups: 1,
        };
        work.prepared.extend(segments::stage_sorted(
            db,
            &store.root,
            spec,
            &rows,
            &store.hooks,
        )?);
        db.execute_batch("DROP TABLE IF EXISTS temp.old_group")
            .map_err(Error::backend)?;
        Ok(())
    };
    for (id, path, first, last) in groups {
        if first < next || last < first || last > i32::MAX as u32 {
            return Err(Error::Invalid(format!("invalid stream coverage of {id}")));
        }
        if first > next {
            route(next, first - 1, None)?;
        }
        route(first, last, Some((id, path)))?;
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
                db.execute_batch("INSERT INTO history SELECT * FROM past WHERE until > (SELECT retention FROM store_state)")
                    .map_err(Error::backend)?;
                self.hooks.at("swap.history").map_err(Error::backend)?;
                for span in &work.native {
                    let name = if let Some(table) = &span.table {
                        db.execute_batch(&format!(
                            "DELETE FROM {table} USING delta d
                        WHERE {table}.stream=d.stream AND {table}.event_time=d.event_time"
                        ))
                        .map_err(Error::backend)?;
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
        Ok((generation, removed as u64))
    }
}
