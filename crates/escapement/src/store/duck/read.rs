//! Resolve the logical timeline inside a generation-pinned DuckDB snapshot.
//! A change can mask any older row, including one in a sealed file. Keep
//! tombstones until the winning version or the next boundary is known.

use super::{catalog, index};
use crate::geometry::Interval;
use crate::series::{Error, Result, StreamId};
use crate::store::Hooks;
use duckdb::Connection;
use std::path::Path;

/// SQL ready to embed in a larger query. Bind paths in the returned order
/// and keep the original snapshot alive until the final batch is consumed.
pub(super) struct Resolved {
    pub relation: String,
    pub paths: Vec<String>,
}

/// Restrict only the key domain here. A value predicate must run after
/// resolving changes or a historical value of the wrong type can reappear.
fn keys(interval: Interval, streams: Option<&[StreamId]>) -> String {
    let mut sql = format!(
        "event_time >= {} AND event_time < {}",
        interval.start, interval.end
    );
    if let Some(ids) = streams {
        if ids.is_empty() {
            return "false".into();
        }
        sql += &format!(
            " AND stream IN ({})",
            ids.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        );
    }
    sql
}

/// Read the settled owners, including rows for ended streams that have
/// not yet been reclaimed. Maintenance needs the original version stamps.
pub(super) fn settled(
    db: &Connection,
    root: &Path,
    interval: Interval,
    streams: Option<&[StreamId]>,
    hooks: &Hooks,
) -> Result<Resolved> {
    let files = index::plan_scan(db, root, None, interval, streams)?;
    let filter = keys(interval, streams);
    let mut parts = vec![format!("SELECT * FROM {}", files.relation)];
    let mut query = db
        .prepare(
            "SELECT native_table FROM spans WHERE native_table IS NOT NULL
        AND lo < ? AND hi > ? ORDER BY kind,lo",
        )
        .map_err(Error::backend)?;
    let tables = query
        .query_map(duckdb::params![interval.end, interval.start], |r| {
            r.get::<_, String>(0)
        })
        .map_err(Error::backend)?;
    for table in tables {
        let name = table.map_err(Error::backend)?;
        if !catalog::valid_native(&name) {
            return Err(Error::Invalid(format!("invalid native table {name:?}")));
        }
        parts.push(format!(
            "SELECT stream,event_time,value,text,since FROM {name} WHERE {filter}"
        ));
    }
    hooks.at("read.paths").map_err(Error::backend)?;
    Ok(Resolved {
        relation: format!("({})", parts.join(" UNION ALL ")),
        paths: files.paths,
    })
}

/// Resolve one retained epoch. Only the unsettled suffix needs ranking.
/// Anti-join the winning changes before excluding their delete markers.
pub(super) fn as_of(
    db: &Connection,
    root: &Path,
    epoch: u64,
    interval: Interval,
    streams: Option<&[StreamId]>,
    hooks: &Hooks,
) -> Result<Resolved> {
    let mut result = settled(db, root, interval, streams, hooks)?;
    let filter = keys(interval, streams);
    result.relation = format!(
        "(WITH base AS (
        SELECT * FROM {} WHERE since <= {epoch}
        UNION ALL SELECT stream,event_time,value,text,since FROM history
          WHERE ({filter}) AND since <= {epoch} AND until > {epoch}
    ), delta AS MATERIALIZED (
        SELECT * FROM change_log WHERE ({filter}) AND since <= {epoch}
        QUALIFY row_number() OVER (PARTITION BY stream,event_time ORDER BY since DESC)=1
    ), visible AS (
        SELECT b.* FROM base b ANTI JOIN delta d USING (stream,event_time)
        UNION ALL SELECT * FROM delta WHERE value IS NOT NULL OR text IS NOT NULL
    )
    SELECT v.* FROM visible v SEMI JOIN streams s ON s.id=v.stream
      AND s.since <= {epoch} AND (s.until IS NULL OR s.until > {epoch}))",
        result.relation
    );
    Ok(result)
}

/// Close each base version at its first replacement and use every
/// intermediate change, including deletion, as a boundary. A boundary
/// beyond the caller's snapshot is invisible at that snapshot.
pub(super) fn versions(
    db: &Connection,
    root: &Path,
    through: u64,
    interval: Interval,
    streams: Option<&[StreamId]>,
    after: Option<u64>,
    hooks: &Hooks,
) -> Result<Resolved> {
    let mut result = settled(db, root, interval, streams, hooks)?;
    let filter = keys(interval, streams);
    let changed = after.map_or(String::new(), |a| {
        format!(" AND (v.since > {a} OR v.until > {a})")
    });
    result.relation = format!(
        "(WITH delta AS MATERIALIZED (
        SELECT *,lead(since) OVER (PARTITION BY stream,event_time ORDER BY since) AS until
        FROM change_log WHERE ({filter}) AND since <= {through}
    ), first_delta AS (
        SELECT stream,event_time,min(since) AS until FROM delta GROUP BY stream,event_time
    ), timeline AS (
        SELECT b.*,d.until FROM {} b LEFT JOIN first_delta d USING(stream,event_time)
        WHERE b.since <= {through}
        UNION ALL SELECT * FROM delta WHERE value IS NOT NULL OR text IS NOT NULL
        UNION ALL SELECT stream,event_time,value,text,since,CASE WHEN until <= {through} THEN until END
        FROM history WHERE ({filter}) AND since <= {through}
    )
    SELECT v.* FROM timeline v SEMI JOIN streams s ON s.id=v.stream
      AND s.since <= {through} AND (s.until IS NULL OR s.until > {through})
    WHERE (v.until IS NULL OR v.until > (SELECT retention FROM store_state)) {changed})",
        result.relation
    );
    Ok(result)
}

/// A pinned pass whose lower bound is at or past S needs only the log.
/// Older callers also need all settled transition stamps. The two sources
/// occupy disjoint epoch intervals, so UNION ALL across the cut is exact.
pub(super) fn transitions(
    db: &Connection,
    root: &Path,
    after: u64,
    through: u64,
    streams: Option<&[StreamId]>,
    hooks: &Hooks,
) -> Result<Resolved> {
    let floor: u64 = db
        .query_row("SELECT settled FROM upkeep_state", [], |r| r.get(0))
        .map_err(Error::backend)?;
    let filter = keys(Interval::ALL, streams);
    let log = format!(
        "SELECT stream,event_time FROM change_log WHERE ({filter}) AND since > {after} AND since <= {through}"
    );
    if after >= floor {
        return Ok(Resolved {
            relation: format!("({log})"),
            paths: Vec::new(),
        });
    }
    let mut plan = settled(db, root, Interval::ALL, streams, hooks)?;
    let prior = crate::store::sql::transitions(&plan.relation, &filter, after, through.min(floor));
    plan.relation = format!("({prior} UNION ALL {log})");
    Ok(plan)
}
