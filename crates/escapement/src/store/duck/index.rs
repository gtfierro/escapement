//! One sparse index entry describes a contiguous run of a stream in a
//! sealed file. File selection uses the transaction's manifest. The stream
//! ranges eliminate absent streams, but bounded scans must still apply exact
//! predicates to the rows, and callers must consider the change log separately.

use super::segments::{SegmentSpec, checked_path};
use crate::geometry::{Interval, UNBOUNDED_START};
use crate::series::{Error, Result, StreamId, StreamKind};
use duckdb::Connection;
use duckdb::arrow::array::AsArray;
use duckdb::arrow::datatypes::{Int32Type, Int64Type};
use std::path::Path;

/// Group numbers are zero-based and inclusive. Several neighboring streams
/// can share a row group, and a single stream may span many row groups.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Run {
    pub stream: i32,
    pub first_time: i64,
    pub last_time: i64,
    pub n: i64,
    pub first_group: i64,
    pub last_group: i64,
}

/// Return the exclusive end ordinal of each row group. Short groups are
/// legal anywhere in a file, so the configured row group size is no guide.
fn boundaries(db: &Connection, path: &str) -> Result<Vec<i64>> {
    let mut statement = db
        .prepare(
            "SELECT row_group_id, row_group_num_rows
         FROM parquet_metadata(?) WHERE path_in_schema='stream' ORDER BY row_group_id",
        )
        .map_err(Error::backend)?;
    let groups = statement
        .query_map([path], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
        .map_err(Error::backend)?;
    let mut ends = Vec::new();
    let mut total = 0_i64;
    for group in groups {
        let (id, n) = group.map_err(Error::backend)?;
        if id != ends.len() as i64 || n <= 0 {
            return Err(Error::Invalid(format!("invalid row group {id} in {path}")));
        }
        total = total
            .checked_add(n)
            .ok_or_else(|| Error::Invalid(format!("oversized file {path}")))?;
        ends.push(total);
    }
    Ok(ends)
}

/// Verify physical key order and index a private output before installation.
/// A streaming scan keeps memory proportional to streams and group counts.
/// Verify the actual ordinal as well as the key so a reordered scan cannot
/// silently create an incorrect index.
pub(super) fn inspect(
    db: &Connection,
    path: &str,
    spec: SegmentSpec,
    expected_rows: i64,
) -> Result<(Vec<Run>, i64)> {
    let ends = boundaries(db, path)?;
    if expected_rows <= 0 || ends.last() != Some(&expected_rows) {
        return Err(Error::Invalid(format!("inconsistent row count in {path}")));
    }
    let mut statement = db
        .prepare(
            "SELECT stream, event_time, file_row_number FROM read_parquet(
             ?, file_row_number=true, hive_partitioning=false)",
        )
        .map_err(Error::backend)?;
    let mut runs: Vec<Run> = Vec::new();
    let mut group = 0;
    let mut ordinal = 0;
    for batch in statement.stream_arrow([path]).map_err(Error::backend)? {
        let batch = batch.map_err(Error::backend)?;
        let streams = batch.column(0).as_primitive_opt::<Int32Type>();
        let times = batch.column(1).as_primitive_opt::<Int64Type>();
        let positions = batch.column(2).as_primitive_opt::<Int64Type>();
        let (Some(streams), Some(times), Some(positions)) = (streams, times, positions) else {
            return Err(Error::Invalid(format!("invalid key types in {path}")));
        };
        if batch
            .columns()
            .iter()
            .any(|column| column.null_count() != 0)
        {
            return Err(Error::Invalid(format!("null key in {path}")));
        }
        for i in 0..batch.num_rows() {
            let stream = streams.value(i);
            let time = times.value(i);
            if ordinal >= expected_rows
                || positions.value(i) != ordinal
                || stream < spec.first_stream.0 as i32
                || stream > spec.last_stream.0 as i32
                || !spec.interval.contains(time)
                || time == UNBOUNDED_START
            {
                return Err(Error::Invalid(format!(
                    "unexpected key or ordinal at {ordinal} in {path}"
                )));
            }
            if ordinal == ends[group] {
                group += 1;
            }
            ordinal += 1;
            if let Some(run) = runs.last_mut() {
                if (stream, time) <= (run.stream, run.last_time) {
                    return Err(Error::Invalid(format!(
                        "duplicate or unsorted key in {path}"
                    )));
                }
                if run.stream == stream {
                    run.last_time = time;
                    run.n += 1;
                    run.last_group = group as i64;
                    continue;
                }
            }
            runs.push(Run {
                stream,
                first_time: time,
                last_time: time,
                n: 1,
                first_group: group as i64,
                last_group: group as i64,
            });
        }
    }
    if ordinal != expected_rows {
        return Err(Error::Invalid(format!("incomplete scan of {path}")));
    }
    Ok((runs, ends.len() as i64))
}

/// A parenthesized relation for READ to union with its native scan.
/// Bind the paths in order using `duckdb::params_from_iter(&plan.paths)`.
/// The caller must keep its snapshot and generation pin through consumption.
#[derive(Debug)]
pub(super) struct ScanPlan {
    pub relation: String,
    pub paths: Vec<String>,
    /// Total size of selected files, not measured I/O.
    pub bytes: u64,
    /// Upper bound from the index on groups containing matching rows.
    /// DuckDB may read additional groups when pruning by statistics.
    pub candidate_groups: u64,
}

impl ScanPlan {
    /// An empty scan still binds correctly when the only key is in the log.
    fn empty() -> Self {
        Self {
            relation: "(SELECT NULL::INTEGER AS stream, NULL::BIGINT AS event_time,
                NULL::DOUBLE AS value, NULL::VARCHAR AS text, NULL::BIGINT AS since WHERE false)"
                .into(),
            paths: Vec::new(),
            bytes: 0,
            candidate_groups: 0,
        }
    }
}

/// Choose files from one pinned catalog snapshot, with `None` meaning all
/// streams and an empty slice meaning none. SQL fragments contain only
/// integer bounds and known enum values. Paths are always bound parameters.
pub(super) fn plan_scan(
    db: &Connection,
    root: &Path,
    kind: Option<StreamKind>,
    interval: Interval,
    streams: Option<&[StreamId]>,
) -> Result<ScanPlan> {
    let mut plan = ScanPlan::empty();
    if interval.is_empty() || streams.is_some_and(<[StreamId]>::is_empty) {
        return Ok(plan);
    }
    let (lo, hi) = (interval.start, interval.end);
    let by_stream = streams
        .map(|ids| {
            let mut ids = ids.to_vec();
            ids.sort_unstable();
            ids.dedup();
            let list = ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",");
            format!(" AND stream IN ({list})")
        })
        .unwrap_or_default();
    let by_kind = kind
        .map(|k| format!(" AND kind='{}'", k.as_str()))
        .unwrap_or_default();
    // For a full sweep the manifest already gives every path and an upper
    // bound on row groups. Avoid walking millions of stream_ranges entries.
    let (columns, join) = if streams.is_some() {
        (
            "first_group, last_group",
            "JOIN stream_ranges USING(file_id)".to_owned(),
        )
    } else {
        ("0::BIGINT, row_groups - 1", String::new())
    };
    let by_time = if streams.is_some() {
        format!(" AND first_time<{hi} AND last_time>={lo}")
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT file_id, path, kind, bytes, {columns} FROM segments {join}
         WHERE lo<{hi} AND hi>{lo}{by_kind}{by_stream}{by_time}
         ORDER BY file_id, 5, 6"
    );
    let mut statement = db.prepare(&sql).map_err(Error::backend)?;
    let rows = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, u64>(3)?,
                r.get::<_, u64>(4)?,
                r.get::<_, u64>(5)?,
            ))
        })
        .map_err(Error::backend)?;
    let mut previous = None;
    let mut next_group = 0;
    for row in rows {
        let (id, path, kind, bytes, first, last) = row.map_err(Error::backend)?;
        if previous.as_ref() != Some(&id) {
            plan.paths
                .push(checked_path(root, &id, &path, StreamKind::parse(&kind)?)?);
            plan.bytes += bytes;
            previous = Some(id);
            next_group = 0;
        }
        // Runs are ordered by first group. Count a shared boundary only once.
        plan.candidate_groups += (last + 1).saturating_sub(first.max(next_group));
        next_group = next_group.max(last + 1);
    }
    if !plan.paths.is_empty() {
        let paths = vec!["?"; plan.paths.len()].join(",");
        plan.relation = format!(
            "(SELECT stream, event_time, value, text, since
              FROM read_parquet([{paths}], hive_partitioning=false)
              WHERE event_time>={lo} AND event_time<{hi}{by_stream})"
        );
    }
    Ok(plan)
}
