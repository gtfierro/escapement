//! Reclaim derived data once no retained snapshot can name it. The
//! directory writer serializes this with settlement, sealing and pruning.
//! A crash between turns is harmless. Remaining stream rows are the work
//! queue and disappear only after their last physical reference is gone.

use super::directory::Directory;
use super::recovery::Retirement;
use super::segments::{self, PreparedSet, SegmentSpec};
use super::{Current, catalog};
use crate::geometry::Interval;
use crate::series::{Epoch, Error, Result, StreamId, StreamKind};
use duckdb::Connection;

/// One affected file and the coverage its replacement must preserve.
struct Group {
    id: String,
    path: String,
    spec: SegmentSpec,
    mixed: bool,
}

/// Use the sparse index to avoid opening unrelated files. A group with
/// no survivors can be unlinked after the swap without decoding any rows.
fn affected(db: &Connection) -> Result<Option<Group>> {
    let mut statement = db
        .prepare(
            "SELECT s.file_id, s.path, s.lo, s.hi, s.first_stream, s.last_stream, x.n < s.n
         FROM segments s JOIN (
            SELECT file_id, sum(n) AS n FROM stream_ranges r JOIN expired e ON r.stream=e.id
            GROUP BY file_id
         ) x USING(file_id) WHERE s.kind='derived' LIMIT 1",
        )
        .map_err(Error::backend)?;
    let mut rows = statement
        .query_map([], |r| {
            Ok(Group {
                id: r.get(0)?,
                path: r.get(1)?,
                spec: SegmentSpec {
                    kind: StreamKind::Derived,
                    interval: Interval::new(r.get(2)?, r.get(3)?),
                    first_stream: StreamId(r.get(4)?),
                    last_stream: StreamId(r.get(5)?),
                    groups: 1,
                },
                mixed: r.get(6)?,
            })
        })
        .map_err(Error::backend)?;
    rows.next().transpose().map_err(Error::backend)
}

impl Directory {
    /// Do at most one sealed swap or one batch of native deletes. S must
    /// cover every retirement we select, even for a direct Store caller
    /// that moved R ahead of settlement. No later log entry can use its ID.
    pub(super) fn reclaim(&mut self, floor: Epoch, current: &Current) -> Result<bool> {
        if floor == 0 {
            return Ok(false);
        }
        let pending: bool = self
            .db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM streams WHERE kind='derived' AND until <= ?)",
                [floor],
                |r| r.get(0),
            )
            .map_err(Error::backend)?;
        if !pending {
            return Ok(false);
        }
        // A private connection discards scratch relations on every exit.
        let db = self.db.try_clone().map_err(Error::backend)?;
        let tx = self.generations.snapshot(&db, &self.hooks)?;
        let version = tx.generation();
        tx.execute(
            "CREATE TEMP TABLE expired AS
            SELECT id,name FROM streams WHERE kind='derived' AND until <= ?",
            [floor],
        )
        .map_err(Error::backend)?;
        if let Some(group) = affected(&tx)? {
            let old = Retirement::select(&self.root, group.id, &group.path, group.spec.kind)?;
            let prepared = if group.mixed {
                tx.execute(
                    "CREATE TEMP TABLE survivors AS
                    SELECT p.stream,event_time,value,text,since
                    FROM read_parquet(?, hive_partitioning=false) p
                    ANTI JOIN expired e ON p.stream=e.id",
                    [&old.path],
                )
                .map_err(Error::backend)?;
                segments::stage_sorted(
                    &tx,
                    &self.root,
                    group.spec,
                    "SELECT * FROM survivors",
                    &self.hooks,
                )?
            } else {
                PreparedSet::default()
            };
            tx.finish()?;
            self.generations.swap(
                &mut self.db,
                version,
                &[old],
                &prepared,
                &self.hooks,
                |_| Ok(()),
            )?;
            return Ok(true);
        }

        // Native spans have no per-stream manifest. Visit derived tables
        // only. Bound the number of row versions deleted per transaction.
        let tables = tx
            .prepare(
                "SELECT native_table FROM spans WHERE kind='derived' AND native_table IS NOT NULL",
            )
            .map_err(Error::backend)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(Error::backend)?
            .collect::<duckdb::Result<Vec<_>>>()
            .map_err(Error::backend)?;
        for table in tables {
            if !catalog::valid_native(&table) {
                return Err(Error::Invalid(format!("invalid native table {table}")));
            }
            let removed = tx
                .execute(
                    &format!(
                        "DELETE FROM {table} WHERE rowid IN (
                SELECT t.rowid FROM {table} t SEMI JOIN expired e ON t.stream=e.id LIMIT 100000
            )"
                    ),
                    [],
                )
                .map_err(Error::backend)?;
            if removed != 0 {
                tx.finish()?;
                return Ok(true);
            }
        }
        // History ends no later than retirement and was deleted by prune.
        // Preserve just the names used by plan_versions, which is allowed
        // to read below R. Publish the cache change only after commit.
        tx.execute_batch(
            "CREATE TEMP TABLE ready AS SELECT * FROM expired LIMIT 4096;
            INSERT INTO retired_names SELECT id,name FROM ready;
            DELETE FROM streams USING ready WHERE streams.id=ready.id;",
        )
        .map_err(Error::backend)?;
        let ids = tx
            .prepare("SELECT id FROM ready")
            .map_err(Error::backend)?
            .query_map([], |r| Ok(StreamId(r.get(0)?)))
            .map_err(Error::backend)?
            .collect::<duckdb::Result<Vec<_>>>()
            .map_err(Error::backend)?;
        tx.finish()?;
        current.forget(&ids);
        Ok(true)
    }
}
