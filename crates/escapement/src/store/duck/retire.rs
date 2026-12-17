//! Reclaim the readings of ended streams once no retained snapshot can
//! name them: outputs a plan released and sources a retirement ended. The
//! directory writer serializes this with settlement, sealing and pruning.
//! A crash between turns is harmless. Remaining stream rows are the work
//! queue and disappear only after their last physical reference is gone.
//!
//! Sources and outputs differ only in where their rows live: the kind
//! selects the segment directory and the native spans, and both kinds share
//! the stream index and the sparse per-file ranges. A source file usually
//! holds many other streams, so it is rewritten with the survivors rather
//! than dropped; a file with only expired streams goes without a rewrite.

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
            "SELECT s.file_id, s.path, s.lo, s.hi, s.first_stream, s.last_stream, x.n < s.n,
                s.kind
         FROM segments s JOIN (
            SELECT file_id, sum(n) AS n FROM stream_ranges r JOIN expired e ON r.stream=e.id
            GROUP BY file_id
         ) x USING(file_id) LIMIT 1",
        )
        .map_err(Error::backend)?;
    let mut rows = statement
        .query_map([], |r| {
            let kind: String = r.get(7)?;
            Ok(Group {
                id: r.get(0)?,
                path: r.get(1)?,
                spec: SegmentSpec {
                    kind: if kind == "source" {
                        StreamKind::Source
                    } else {
                        StreamKind::Derived
                    },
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

/// Experimental dense retirement. The caller holds the directory writer
/// and a DuckDB transaction. Only an affected table pays for the copy.
/// Reuse the original constraints and stamps. A snapshot opened before
/// commit must still resolve its old table through DuckDB's catalog.
#[cfg(feature = "replay-profile")]
fn rebuild_native(db: &Connection, table: &str) -> Result<bool> {
    let affected: bool = db
        .query_row(
            &format!(
                "SELECT EXISTS (SELECT 1 FROM {table} t SEMI JOIN expired e ON t.stream=e.id)"
            ),
            [],
            |row| row.get(0),
        )
        .map_err(Error::backend)?;
    if !affected {
        return Ok(false);
    }
    let replacement = catalog::create_native_table(db)?;
    db.execute_batch(&format!(
        "INSERT INTO {replacement} SELECT t.stream,t.event_time,t.value,t.text,t.since
         FROM {table} t ANTI JOIN expired e ON t.stream=e.id"
    ))
    .map_err(Error::backend)?;
    let moved = db
        .execute(
            "UPDATE spans SET native_table=? WHERE native_table=?",
            duckdb::params![replacement, table],
        )
        .map_err(Error::backend)?;
    if moved != 1 {
        return Err(Error::Conflict(
            "native span changed during retirement".into(),
        ));
    }
    db.execute_batch(&format!("DROP TABLE {table}"))
        .map_err(Error::backend)?;
    Ok(true)
}

impl Directory {
    /// Do at most one sealed swap or one native cleanup step. S must
    /// cover every retirement we select, even for a direct Store caller
    /// that moved R ahead of settlement. No later log entry can use its ID.
    pub(super) fn reclaim(
        &mut self,
        floor: Epoch,
        current: &Current,
        #[cfg(feature = "replay-profile")] profile: &crate::profile::Profile,
    ) -> Result<bool> {
        if floor == 0 {
            return Ok(false);
        }
        let pending: bool = self
            .db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM streams WHERE until <= ?)",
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
            SELECT id,name FROM streams WHERE until <= ?",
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
                    self.staging_reserve,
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

        // Native spans have no per-stream manifest, so each step searches
        // whole tables of the expired streams' kinds. This runs in the
        // background, after the retirement itself has returned. The replay
        // experiment copies the survivors of a whole affected span.
        // Ordinary builds bound the number of deletions.
        let tables = tx
            .prepare(
                "SELECT native_table FROM spans WHERE native_table IS NOT NULL
                 AND kind IN (SELECT DISTINCT s.kind FROM streams s JOIN expired e USING(id))
                 ORDER BY kind, lo",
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
            #[cfg(not(feature = "replay-profile"))]
            let batch = 100_000;
            #[cfg(feature = "replay-profile")]
            let Some(batch) = self.delete_rows else {
                if !rebuild_native(&tx, &table)? {
                    continue;
                }
                self.hooks.at("retire.rebuilt").map_err(Error::backend)?;
                tx.finish()?;
                return Ok(true);
            };
            #[cfg(feature = "replay-profile")]
            let deleting = crate::profile::now();
            let changed = tx
                .execute(
                    &format!(
                        "DELETE FROM {table} WHERE rowid IN (
                SELECT t.rowid FROM {table} t SEMI JOIN expired e ON t.stream=e.id LIMIT {batch}
            )"
                    ),
                    [],
                )
                .map_err(Error::backend)?
                != 0;
            if changed {
                // Separate the row search and DELETE from the durable
                // commit, which can also run an automatic checkpoint.
                #[cfg(feature = "replay-profile")]
                let committing = crate::profile::now();
                tx.finish()?;
                #[cfg(feature = "replay-profile")]
                {
                    let end = crate::profile::now();
                    profile.record(("native_delete", floor, deleting, committing));
                    profile.record(("native_commit", floor, committing, end));
                }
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

/// A reader can select a table name, pause through its replacement and
/// only then bind its scan. It must see the original table on its snapshot.
#[cfg(all(test, feature = "replay-profile"))]
#[test]
fn held_reader_can_bind_a_replaced_native_table() {
    let mut writer = Connection::open_in_memory().unwrap();
    writer
        .execute_batch(
            "CREATE TABLE spans(kind VARCHAR,lo BIGINT,hi BIGINT,native_table VARCHAR UNIQUE,
                            PRIMARY KEY(kind,lo));
         CREATE TEMP TABLE expired AS SELECT 1 AS id;",
        )
        .unwrap();
    let table = catalog::create_native(&writer, StreamKind::Derived, Interval::new(0, 10)).unwrap();
    writer
        .execute_batch(&format!(
            "INSERT INTO {table} VALUES (1,1,2,NULL,2),(2,2,NULL,'kept',3);"
        ))
        .unwrap();
    let mut reader = writer.try_clone().unwrap();
    let held = reader.transaction().unwrap();
    let route = |db: &Connection| -> String {
        db.query_row("SELECT native_table FROM spans", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(route(&held), table);
    let tx = writer.transaction().unwrap();
    assert!(rebuild_native(&tx, &table).unwrap());
    tx.commit().unwrap();
    let next = route(&writer);
    assert_ne!(table, next);
    assert_eq!(route(&held), table);
    assert_eq!(
        super::count(&held, &format!("SELECT count(*) FROM {table}")).unwrap(),
        2
    );
    assert_eq!(
        super::count(
            &writer,
            &format!(
                "SELECT count(*) FROM {next} WHERE
        stream=2 AND event_time=2 AND text='kept' AND since=3"
            )
        )
        .unwrap(),
        1
    );
    assert!(!rebuild_native(&writer, &next).unwrap());
}
