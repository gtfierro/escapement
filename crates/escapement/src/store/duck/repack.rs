//! Offline compaction uses the same standalone directory copy as backup.
//! There are no publishers, so we can reattach the finished copy and
//! compare every durable table before exposing the new name. The original
//! remains the service's store until the operator chooses to switch.

use super::{DuckStore, backup, directory::Directory, sql_identifier, sql_string};
use crate::series::{Epoch, Error, Result};
use crate::store::Options;
use duckdb::Connection;
use std::fs;
use std::path::Path;

/// Storage at a checkpoint. DuckDB block counters exclude headers.
/// File sizes and allocated filesystem blocks are measured separately.
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct DiskUsage {
    /// Bytes in occupied DuckDB blocks.
    pub used_bytes: u64,
    /// Bytes in free DuckDB blocks available for reuse.
    pub reusable_bytes: u64,
    /// Length of catalog.duckdb including its header.
    pub catalog_bytes: u64,
    /// Sum of lengths of active, verified immutable files.
    pub segment_bytes: u64,
    /// Lengths of regular files in the catalog and data directories.
    pub file_bytes: u64,
    /// Filesystem blocks allocated to those files, in bytes.
    pub on_disk_bytes: u64,
}

/// Measurements for the closed source and the verified replacement.
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct RepackReport {
    /// Published epoch preserved by the copy.
    pub epoch: Epoch,
    /// Source usage after DuckDB recovery and checkpoint.
    pub before: DiskUsage,
    /// Replacement usage before the durable rename.
    pub after: DiskUsage,
}

impl DuckStore {
    /// Build a compact independent replacement at an absent destination.
    /// The source must exist and be closed. Read its persisted span width
    /// under the store lock. No driver, pruning or automatic cutover runs.
    pub fn repack(source: &Path, destination: &Path, options: &Options) -> Result<RepackReport> {
        let directory = Directory::offline(source, options)?;
        let options = Options {
            storage: directory.policy.clone(),
            ..options.clone()
        };
        let store = Self::from_directory(source, directory, &options, None)?;
        let db = store.connection()?;
        db.execute_batch("CHECKPOINT").map_err(Error::backend)?;
        let before = usage(&db, &store.root, "catalog")?;
        let (epoch, after) = backup::copy(&store, destination, &mut || Ok(()), |stage| {
            let path = stage.join("catalog.duckdb");
            let target = path
                .to_str()
                .ok_or_else(|| Error::Invalid("non-UTF8 repack path".into()))?;
            db.execute_batch(&format!(
                "ATTACH {} AS repacked (READ_ONLY)",
                sql_string(target)
            ))
            .map_err(Error::backend)?;
            let checked = verify(&db).and_then(|()| usage(&db, stage, "repacked"));
            let detached = db.execute_batch("DETACH repacked").map_err(Error::backend);
            let after = checked?;
            detached?;
            store.hooks.at("repack.verified").map_err(Error::backend)?;
            Ok(after)
        })?;
        Ok(RepackReport {
            epoch,
            before,
            after,
        })
    }
}

/// Check both directions and preserve multiplicity. Comparing a table
/// at a time lets DuckDB release its working set between native spans.
/// Only the two physical cleanup queues are intentionally empty in a copy.
fn verify(db: &Connection) -> Result<()> {
    let mut statement = db
        .prepare(
            "SELECT table_name FROM information_schema.tables
         WHERE table_catalog=current_database() AND table_schema='main'
           AND table_type='BASE TABLE' ORDER BY table_name",
        )
        .map_err(Error::backend)?;
    let tables = statement
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    for table in tables {
        let name = sql_identifier(&table);
        let check = if matches!(table.as_str(), "staged_segments" | "retired_segments") {
            format!("SELECT EXISTS (SELECT 1 FROM repacked.main.{name})")
        } else {
            let left = format!("SELECT * FROM main.{name}");
            let right = format!("SELECT * FROM repacked.main.{name}");
            format!(
                "SELECT EXISTS ({left} EXCEPT ALL {right})
                         OR EXISTS ({right} EXCEPT ALL {left})"
            )
        };
        let differs: bool = db
            .query_row(&check, [], |r| r.get(0))
            .map_err(Error::backend)?;
        if differs {
            return Err(Error::Invalid(format!(
                "repack verification failed for {table}"
            )));
        }
    }
    Ok(())
}

/// Count all regular files in the fixed store directories, including
/// leftover staging bytes. Never traverse a link or an unrelated subtree.
fn usage(db: &Connection, root: &Path, database: &str) -> Result<DiskUsage> {
    let (used_bytes, reusable_bytes): (u64, u64) = db
        .query_row(
            "SELECT used_blocks * block_size, free_blocks * block_size
         FROM pragma_database_size() WHERE database_name=?",
            [database],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(Error::backend)?;
    let segment_bytes = db
        .query_row(
            &format!(
                "SELECT coalesce(sum(bytes),0)::BIGINT FROM {}.main.segments",
                sql_identifier(database)
            ),
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    let catalog_bytes = root
        .join("catalog.duckdb")
        .symlink_metadata()
        .map_err(Error::backend)?
        .len();
    let mut file_bytes = 0;
    let mut on_disk_bytes = 0;
    for dir in ["", "staging", "segments/sources", "segments/derived"] {
        let dir = root.join(dir);
        super::segments::checked_entry(&dir, true)?;
        for entry in fs::read_dir(dir).map_err(Error::backend)? {
            let meta = entry
                .map_err(Error::backend)?
                .metadata()
                .map_err(Error::backend)?;
            if meta.is_file() {
                file_bytes += meta.len();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    on_disk_bytes += meta.blocks() * 512;
                }
                #[cfg(not(unix))]
                {
                    on_disk_bytes += meta.len();
                }
            }
        }
    }
    Ok(DiskUsage {
        used_bytes,
        reusable_bytes,
        catalog_bytes,
        segment_bytes,
        file_bytes,
        on_disk_bytes,
    })
}
