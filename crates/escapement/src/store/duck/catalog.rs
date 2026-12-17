//! DuckDB owns the layout number, routing boundaries and active table names.
//! A new catalog becomes usable in one transaction. On reopen we check
//! committed metadata without creating missing tables or moving any rows.
//! A sealed span keeps its coverage even when its last file becomes empty.

use super::segments;
use crate::geometry::Interval;
use crate::series::{Error, Result, StreamKind};
use crate::store::{PARTITION_ORIGIN, StoragePolicy};
use duckdb::{Connection, params};

use crate::store::{BOUNDED_LAYOUT, LAYOUT};

const TABLES: &str = "
CREATE TABLE streams (
    id INTEGER PRIMARY KEY CHECK (id >= 0), name VARCHAR NOT NULL,
    kind VARCHAR NOT NULL CHECK (kind IN ('source', 'derived')),
    since BIGINT NOT NULL CHECK (since > 0), until BIGINT,
    CHECK (until IS NULL OR since < until)
);
-- Plan history outlives readings and refers to streams by ID. Keep
-- only the immutable dictionary entry once its routing data is gone.
CREATE TABLE retired_names (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL);
-- Dropping the highest retired ID cannot make it available again.
CREATE TABLE stream_state (next_id BIGINT NOT NULL CHECK (next_id >= 0));
CREATE TABLE storage_policy (
    partition_interval BIGINT NOT NULL CHECK (partition_interval > 0),
    partition_origin BIGINT NOT NULL
);
CREATE TABLE upkeep_state (
    settled BIGINT NOT NULL CHECK (settled >= 0),
    generation BIGINT NOT NULL CHECK (generation >= 0)
);
-- At most one coordinated loader per kind. A row protects the time
-- still being supplied, including spans that have no native table yet.
CREATE TABLE pending_imports (
    kind VARCHAR PRIMARY KEY CHECK (kind IN ('source', 'derived')),
    lo BIGINT NOT NULL, hi BIGINT NOT NULL, CHECK (lo < hi)
);
CREATE TABLE spans (
    kind VARCHAR NOT NULL CHECK (kind IN ('source', 'derived')),
    lo BIGINT NOT NULL, hi BIGINT NOT NULL, native_table VARCHAR UNIQUE,
    PRIMARY KEY (kind, lo), CHECK (lo < hi)
);
-- Both payloads absent means deletion. The admission log is independent.
CREATE TABLE change_log (
    stream INTEGER NOT NULL, event_time BIGINT NOT NULL, value DOUBLE,
    text VARCHAR, since BIGINT NOT NULL CHECK (since > 0),
    CHECK (value IS NULL OR (text IS NULL AND isfinite(value)))
);
CREATE TABLE retired_segments (
    file_id VARCHAR PRIMARY KEY, path VARCHAR NOT NULL,
    kind VARCHAR NOT NULL CHECK (kind IN ('source', 'derived')),
    retired_at BIGINT NOT NULL CHECK (retired_at > 0)
);
";

/// Create only when the directory owner has reserved a new store. An
/// existing directory with no catalog is an error, even if DuckDB would
/// happily create an empty file there. Width and origin are persistent.
/// The age and grouping targets govern future work and can be changed.
pub(super) fn initialize(db: &mut Connection, policy: &StoragePolicy, fresh: bool) -> Result<()> {
    policy.validate()?;
    let tx = db.transaction().map_err(Error::backend)?;
    if fresh {
        reject_if(
            &tx,
            "SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_catalog = current_database()
        )",
            "cannot initialize a nonempty DuckDB catalog",
        )?;
        tx.execute_batch(&format!(
            "{} {TABLES} {}
             INSERT INTO store_state VALUES ({LAYOUT}, 0, 0, 0, 0);
             INSERT INTO stream_state VALUES (0);
             INSERT INTO log_state VALUES (0);
             INSERT INTO upkeep_state VALUES (0, 0);",
            super::TABLES,
            segments::TABLES,
        ))
        .map_err(Error::backend)?;
        tx.execute(
            "INSERT INTO storage_policy VALUES (?, ?)",
            params![policy.partition_interval, PARTITION_ORIGIN],
        )
        .map_err(Error::backend)?;
    } else {
        validate_catalog(&tx, policy)?;
    }
    tx.commit().map_err(Error::backend)
}

/// Fail closed on an inconsistent catalog. Keep the original diagnostic
/// when a statement fails to bind because a required column is missing.
fn reject_if(db: &Connection, query: &str, problem: &str) -> Result<()> {
    let bad: bool = db
        .query_row(query, [], |r| r.get(0))
        .map_err(Error::backend)?;
    if bad {
        return Err(Error::Invalid(problem.into()));
    }
    Ok(())
}

/// Check metadata before any caller interpolates a table name or retires
/// an unreferenced file. This path never scans the readings themselves.
fn validate_catalog(db: &Connection, policy: &StoragePolicy) -> Result<()> {
    let layout: i32 = db
        .query_row("SELECT layout FROM store_state", [], |r| r.get(0))
        .map_err(|e| Error::Invalid(format!("missing or invalid DuckDB store_state: {e}")))?;
    if layout != LAYOUT && layout != BOUNDED_LAYOUT {
        return Err(crate::store::wrong_layout(
            "DuckDB catalog",
            layout,
            &format!("{LAYOUT} or {BOUNDED_LAYOUT}"),
        ));
    }
    // Layout 11 is layout 10 with the activity columns, which the
    // transaction that set it added. Without them every instance would
    // read back unbounded.
    let columns: i64 = db
        .query_row(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema='main' AND table_catalog=current_database()
              AND table_name='instances' AND column_name IN ('active_from', 'active_until')",
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    if columns != if layout == BOUNDED_LAYOUT { 2 } else { 0 } {
        return Err(Error::Invalid(format!(
            "a DuckDB catalog of layout {layout} with {columns} instance activity columns"
        )));
    }
    // Do not silently recreate an absent table. In particular a missing
    // manifest would make recovery consider every sealed file unreferenced.
    let missing: Option<String> = db
        .query_row(
            "SELECT string_agg(name, ', ' ORDER BY name)
         FROM (VALUES ('streams'), ('retired_names'), ('stream_state'), ('storage_policy'),
          ('upkeep_state'), ('pending_imports'), ('spans'), ('change_log'), ('retired_segments'),
          ('segments'), ('staged_segments'), ('stream_ranges'), ('history'), ('templates'),
          ('instances'), ('bindings'), ('maintenance'), ('store_state'),
          ('log'), ('log_state'), ('epochs'), ('modules'), ('catalogs')) AS required(name)
         WHERE name NOT IN (
          SELECT table_name FROM information_schema.tables
          WHERE table_schema='main' AND table_catalog=current_database()
           AND table_type='BASE TABLE')",
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    if let Some(missing) = missing {
        return Err(Error::Invalid(format!(
            "incomplete DuckDB catalog, missing {missing}"
        )));
    }
    reject_if(
        db,
        "SELECT count(*) <> 1 OR NOT coalesce(bool_and(
            retention BETWEEN 0 AND published AND evaluated BETWEEN 0 AND published
            AND applied BETWEEN 0 AND accepted AND settled BETWEEN 0 AND published
            AND generation >= 0 AND next_id BETWEEN 0 AND 2147483648
         ), false)
         FROM store_state, log_state, upkeep_state, stream_state, storage_policy",
        "invalid DuckDB catalog state or singleton row count",
    )?;
    // Reopening after reclamation must never lower the allocator past
    // an ID retained only by the historical plan dictionary.
    reject_if(
        db,
        "SELECT next_id <= greatest(
            coalesce((SELECT max(id) FROM streams), -1),
            coalesce((SELECT max(id) FROM retired_names), -1))
        OR EXISTS (SELECT 1 FROM streams JOIN retired_names USING(id))
        FROM stream_state",
        "invalid stream ID allocation",
    )?;
    let (width, origin): (i64, i64) = db
        .query_row(
            "SELECT partition_interval, partition_origin FROM storage_policy",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(Error::backend)?;
    if width != policy.partition_interval || origin != PARTITION_ORIGIN {
        return Err(Error::Invalid(format!(
            "stored partition_interval {width} and origin {origin} differ from requested {} and {PARTITION_ORIGIN}",
            policy.partition_interval
        )));
    }
    reject_if(
        db,
        "SELECT EXISTS (
        SELECT 1 FROM (
            SELECT until, lead(since) OVER (PARTITION BY name ORDER BY since) AS next_since
            FROM streams
        ) WHERE next_since IS NOT NULL AND (until IS NULL OR until > next_since)
    )",
        "overlapping stream lifetimes",
    )?;
    reject_if(
        db,
        "SELECT EXISTS (
        SELECT 1 FROM (
            SELECT lo, lag(hi) OVER (PARTITION BY kind ORDER BY lo) AS previous_hi
            FROM spans
        ) WHERE lo < previous_hi
    )",
        "overlapping DuckDB spans",
    )?;
    // The sparse index is used to *exclude* files from a read. A lost
    // range would silently hide live readings even if the file itself
    // still matched its digest. Check totals and bounds before any GC.
    let invalid: Option<String> = db
        .query_row(
            "WITH coverage AS (
            SELECT file_id, sum(n) AS total, min(n) AS smallest,
                   min(stream) AS first_id, max(stream) AS last_id,
                   min(first_time) AS earliest, max(last_time) AS latest,
                   min(first_group) AS first_rg, max(last_group) AS last_rg,
                   bool_and(first_time <= last_time AND first_group <= last_group) AS ordered
            FROM stream_ranges GROUP BY file_id
         ), manifest AS (
            SELECT *, lag(last_stream) OVER
              (PARTITION BY kind,lo,hi ORDER BY first_stream) AS previous_id
            FROM segments
         )
         SELECT min(coalesce(m.file_id, c.file_id)) FROM manifest m
         FULL JOIN coverage c ON m.file_id=c.file_id
         LEFT JOIN spans s ON m.kind=s.kind AND m.lo=s.lo AND m.hi=s.hi
         WHERE m.file_id IS NULL OR c.file_id IS NULL OR s.kind IS NULL
            OR s.native_table IS NOT NULL OR m.format <> 'parquet'
            OR m.generation NOT BETWEEN 1 AND (SELECT generation FROM upkeep_state)
            OR m.first_stream < 0 OR m.previous_id >= m.first_stream
            OR c.total <> m.n OR c.smallest <= 0 OR NOT c.ordered
            OR c.first_id < m.first_stream OR c.last_id > m.last_stream
            OR c.earliest < m.lo OR c.latest >= m.hi
            OR c.first_rg <> 0 OR c.last_rg <> m.row_groups - 1",
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    if let Some(id) = invalid {
        return Err(Error::Invalid(format!(
            "invalid segment coverage or stream index for {id}"
        )));
    }
    let mut select = db
        .prepare(
            "SELECT s.native_table, t.table_name IS NOT NULL FROM spans s
         LEFT JOIN information_schema.tables t ON t.table_name=s.native_table
          AND t.table_catalog=current_database() AND t.table_schema='main'
          AND t.table_type='BASE TABLE'
         WHERE s.native_table IS NOT NULL",
        )
        .map_err(Error::backend)?;
    let names = select
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))
        .map_err(Error::backend)?;
    for row in names {
        let (name, exists) = row.map_err(Error::backend)?;
        if !exists || !valid_native(&name) {
            return Err(Error::Invalid(format!(
                "invalid or missing native table {name:?}"
            )));
        }
    }
    Ok(())
}

/// Only generated names can become SQL identifiers. Persisted metadata
/// must go through the same check as a freshly generated UUID.
pub(super) fn valid_native(name: &str) -> bool {
    name.strip_prefix("native_").is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// Create one native owner. The maintenance writer must call this on its
/// transaction so the table, its routing row and the initial contents are
/// published together. Roll back the caller's transaction on any error.
pub(super) fn create_native(
    db: &Connection,
    kind: StreamKind,
    interval: Interval,
) -> Result<String> {
    if interval.is_empty() {
        return Err(Error::Invalid("a native span must be nonempty".into()));
    }
    let overlaps: bool = db
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM spans WHERE kind = ? AND lo < ? AND hi > ?)",
            params![kind.as_str(), interval.end, interval.start],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    if overlaps {
        return Err(Error::Conflict(format!(
            "overlapping {kind:?} span {interval:?}"
        )));
    }
    let name = create_native_table(db)?;
    db.execute(
        "INSERT INTO spans VALUES (?, ?, ?, ?)",
        params![kind.as_str(), interval.start, interval.end, name],
    )
    .map_err(Error::backend)?;
    Ok(name)
}

/// Create an empty owner with the native constraints. The caller installs
/// the routing row in the same transaction so no orphan table is visible.
pub(super) fn create_native_table(db: &Connection) -> Result<String> {
    let name: String = db
        .query_row(
            "SELECT 'native_' || replace(uuid()::VARCHAR, '-', '')",
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    if !valid_native(&name) {
        return Err(Error::Invalid("invalid generated native table name".into()));
    }
    // Native tables contain only live rows. A delete marker belongs to
    // change_log until the corresponding settlement commits.
    db.execute_batch(&format!(
        "CREATE TABLE {name} (
            stream INTEGER NOT NULL, event_time BIGINT NOT NULL, value DOUBLE,
            text VARCHAR, since BIGINT NOT NULL CHECK (since > 0),
            CHECK ((value IS NULL) <> (text IS NULL)),
            CHECK (value IS NULL OR isfinite(value))
        )"
    ))
    .map_err(Error::backend)?;
    Ok(name)
}
