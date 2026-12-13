//! A backup includes exactly the files in the catalog snapshot. The source
//! transaction and generation pin span the copy. Only a verified, detached
//! destination is renamed out of its private staging directory.

use super::{DuckStore, directory::Directory, segments, sql_identifier, sql_string, wal_path};
use crate::series::{Epoch, Error, Result, StreamKind};
use duckdb::Connection;
use std::fs::{self, File};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// A concurrent creator must never lose its destination, even if empty.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish(from: &Path, to: &Path) -> Result<()> {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE).map_err(Error::backend)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn publish(from: &Path, to: &Path) -> Result<()> {
    if to.try_exists().map_err(Error::backend)? {
        return Err(Error::Invalid("backup destination already exists".into()));
    }
    fs::rename(from, to).map_err(Error::backend)
}

/// Copy without relying on hard links to the source device. Verification
/// later compares each new file against its digest in the copied catalog.
fn files(tx: &Connection, root: &Path, stage: &Path) -> Result<()> {
    let mut statement = tx
        .prepare("SELECT file_id,path,kind FROM segments")
        .map_err(Error::backend)?;
    let rows = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(Error::backend)?;
    for row in rows {
        let (id, path, kind) = row.map_err(Error::backend)?;
        let source = segments::checked_path(root, &id, &path, StreamKind::parse(&kind)?)?;
        let target = stage.join(path);
        fs::copy(source, &target).map_err(Error::backend)?;
        File::open(target)
            .and_then(|f| f.sync_all())
            .map_err(Error::backend)?;
    }
    Ok(())
}

/// DuckDB can write one attached catalog per transaction. Source reads
/// include the manifest and all pending requests at the same epoch.
fn populate(
    store: &DuckStore,
    db: &Connection,
    alias: &str,
    stage: &Path,
    pinned: &mut dyn FnMut() -> Result<()>,
) -> Result<Epoch> {
    let tx = store.generations.snapshot(db, &store.hooks)?;
    let (source, epoch): (String, u64) = tx
        .query_row(
            "SELECT current_database(),published FROM store_state",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(Error::backend)?;
    let source = sql_identifier(&source);
    store.hooks.at("backup.pinned").map_err(Error::backend)?;
    pinned()?;
    files(&tx, &store.root, stage)?;
    tx.execute_batch(&format!(
        "COPY FROM DATABASE {source} TO {alias} (SCHEMA);
        COPY FROM DATABASE {source} TO {alias} (DATA);
        DELETE FROM {alias}.main.retired_segments;
        DELETE FROM {alias}.main.staged_segments;"
    ))
    .map_err(Error::backend)?;
    tx.finish()?;
    db.execute_batch(&format!("CHECKPOINT {alias}"))
        .map_err(Error::backend)?;
    Ok(epoch)
}

/// Keep the final name absent until an independent reopen succeeds.
pub(super) fn copy<T>(
    store: &DuckStore,
    path: &Path,
    pinned: &mut dyn FnMut() -> Result<()>,
    verify: impl FnOnce(&Path) -> Result<T>,
) -> Result<(Epoch, T)> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .map_err(Error::backend)?;
    if path.try_exists().map_err(Error::backend)?
        || wal_path(path).try_exists().map_err(Error::backend)?
    {
        return Err(Error::Invalid(format!(
            "backup destination or sibling WAL already exists: {}",
            path.display()
        )));
    }
    if parent.starts_with(&store.root) {
        return Err(Error::Invalid(format!(
            "backup needs a new path outside the source store: {}",
            path.display()
        )));
    }
    let temp = tempfile::Builder::new()
        .prefix(".escapement-copy-")
        .tempdir_in(&parent)
        .map_err(Error::backend)?;
    let stage = temp.path();
    let folders = [
        "segments/sources",
        "segments/derived",
        "segments",
        "staging",
    ];
    for dir in folders {
        fs::create_dir_all(stage.join(dir)).map_err(Error::backend)?;
    }
    File::create_new(stage.join("store.lock"))
        .and_then(|f| f.sync_all())
        .map_err(Error::backend)?;
    let catalog = stage.join("catalog.duckdb");
    let target = catalog
        .to_str()
        .ok_or_else(|| Error::Invalid("backup path must be UTF-8".into()))?;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let alias = format!("escapement_backup_{}", NEXT.fetch_add(1, Ordering::Relaxed));
    let epoch = {
        let db = store.connection()?;
        db.execute_batch(&format!("ATTACH {} AS {alias}", sql_string(target)))
            .map_err(Error::backend)?;
        let result = populate(store, &db, &alias, stage, pinned);
        let detached = db
            .execute_batch(&format!("DETACH {alias}"))
            .map_err(Error::backend);
        let epoch = result?;
        detached?;
        epoch
    };
    store.hooks.at("backup.copied").map_err(Error::backend)?;
    {
        let restored = Directory::open(stage, &store.options)?;
        let actual: u64 = restored
            .db
            .query_row("SELECT published FROM store_state", [], |r| r.get(0))
            .map_err(Error::backend)?;
        if actual != epoch {
            return Err(Error::Invalid("backup epoch mismatch".into()));
        }
    }
    // Offline verification may reattach the detached catalog read-only.
    // No fallible data check belongs after the final rename.
    let verified = verify(stage)?;
    for entry in folders.into_iter().chain(["catalog.duckdb", ""]) {
        File::open(stage.join(entry))
            .and_then(|f| f.sync_all())
            .map_err(Error::backend)?;
    }
    store
        .hooks
        .at("backup.before_publish")
        .map_err(Error::backend)?;
    publish(stage, path)?;
    // The staging name disappeared. Never let TempDir remove a new entry
    // that someone else might create at that name.
    let _ = temp.keep();
    File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(Error::backend)?;
    let _ = store.hooks.at("backup.published");
    Ok((epoch, verified))
}
