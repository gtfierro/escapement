//! Ownership and physical maintenance of a DuckDB directory. One owner
//! coordinates all connections, including those used by streaming readers.
//! A manifest entry is authoritative only after its transaction commits.

use super::{
    catalog,
    generation::Generations,
    segments::{self, SegmentSpec},
};
use crate::geometry::{Interval, UNBOUNDED_END, UNBOUNDED_START};
use crate::series::{Error, Result, StreamId, StreamKind};
use crate::store::{Hooks, Options, StoragePolicy};
use duckdb::{Connection, params};
use rayon::prelude::*;
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

/// Hold the file lock past the last connection and the last generation
/// guard. Maintenance methods require exclusive access to the writer.
pub(super) struct Directory {
    pub db: Connection,
    pub root: PathBuf,
    pub generations: Generations,
    pub hooks: Hooks,
    pub policy: StoragePolicy,
    pub staging_reserve: Option<u64>,
    pub shrink: super::shrink::Progress,
    #[cfg(feature = "replay-profile")]
    pub catalog_open: crate::profile::Sample,
    /// None selects a survivor copy for the replay only.
    #[cfg(feature = "replay-profile")]
    pub delete_rows: Option<usize>,
    _owner: Ownership,
}

/// Read the controls once per replay directory. Keep the original settings
/// for profiling runs that did not request a controlled retirement trial.
/// Only the replay wheel accepts overrides, one variable per experiment.
#[cfg(feature = "replay-profile")]
fn replay_policy(db: &Connection) -> Result<(u64, Option<usize>)> {
    let (mib, rows) = match std::env::var("ESCAPEMENT_REPLAY_RETIREMENT") {
        Err(std::env::VarError::NotPresent) => {
            return Ok((0, (!cfg!(feature = "replay-rebuild")).then_some(100_000)));
        }
        Ok(name) if name == "baseline" => (16, Some(100_000)),
        Ok(name) if name == "checkpoint64" => (64, Some(100_000)),
        // Keep automatic checkpoints outside the short native fixture.
        // Its committed WAL remains durable and is checkpointed on close.
        Ok(name) if name == "checkpoint256" => (256, Some(100_000)),
        Ok(name) if name == "delete50k" => (16, Some(50_000)),
        Ok(name) if name == "rebuild" => (16, None),
        _ => return Err(Error::Invalid("unknown replay retirement policy".into())),
    };
    if cfg!(feature = "replay-yield") {
        return Err(Error::Invalid(
            "retirement controls require FIFO maintenance".into(),
        ));
    }
    db.execute_batch(&format!("SET checkpoint_threshold='{mib}MiB'"))
        .map_err(Error::backend)?;
    let actual: String = db
        .try_clone()
        .map_err(Error::backend)?
        .query_row("SELECT current_setting('checkpoint_threshold')", [], |r| {
            r.get(0)
        })
        .map_err(Error::backend)?;
    if actual != format!("{mib}.0 MiB") {
        return Err(Error::Invalid(format!("unexpected threshold {actual}")));
    }
    Ok((mib, rows))
}

/// A concurrently spawned worker may briefly inherit the same open file
/// description between fork and exec. Release the lock explicitly when the
/// last owner drops so a subsequent open need not wait for the child.
struct Ownership(File);

impl Drop for Ownership {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Unix needs a separate barrier for each modified directory. Windows
/// publishes with a write-through move instead. There is no equivalent
/// directory flush for ordinary Windows callers after unlink. A lost
/// unlink can leave unreferenced bytes, never a manifest reference.
pub(super) fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(not(windows))]
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(Error::backend)?;
    #[cfg(windows)]
    check_entry(path, true)?;
    Ok(())
}

/// Flush a completed output without truncation. FlushFileBuffers requires
/// a writable handle on Windows.
pub(super) fn sync_file(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(cfg!(windows))
        .open(path)
        .map_err(Error::backend)?;
    file.sync_all().map_err(Error::backend)?;
    Ok(file)
}

/// Never accept a symlink as a catalog, staging folder or ownership file.
fn check_entry(path: &Path, directory: bool) -> Result<()> {
    let kind = path.symlink_metadata().map_err(Error::backend)?.file_type();
    if (directory && kind.is_dir()) || (!directory && kind.is_file()) {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "unexpected store entry {}",
            path.display()
        )))
    }
}

/// Verify committed files before considering any retirement or orphan work.
/// An unrelated file in a store never participates in the query.
///
/// This reads every sealed file, so it takes most of the time a large store
/// needs to open. The files are independent: check several at once.
fn verify(db: &Connection, root: &Path) -> Result<()> {
    let mut query = db
        .prepare("SELECT file_id,path,kind,bytes,digest FROM segments")
        .map_err(Error::backend)?;
    let rows = query
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, u64>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .map_err(Error::backend)?;
    let files = rows
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    let check = |(id, path, kind, size, digest): &(String, String, String, u64, String)| {
        let full = segments::checked_path(root, id, path, StreamKind::parse(kind)?)
            .map_err(|e| Error::Invalid(format!("unusable segment {id} at {path}: {e}")))?;
        if fs::metadata(&full).map_err(Error::backend)?.len() != *size
            || segments::digest(Path::new(&full))? != *digest
        {
            return Err(Error::Invalid(format!("damaged segment {id} at {path}")));
        }
        Ok(())
    };
    // The first failure in the manifest's order, whichever is found first.
    match files.par_iter().find_map_first(|file| check(file).err()) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Pick the oldest eligible owner in the staging snapshot. The loader
/// protects even a partial overlap. A pending delete is as much work
/// for a future settlement as a pending insert, including epochs that
/// are still ineligible. Only changes published after this snapshot
/// can turn into corrections to the newly sealed files.
fn candidate(
    db: &Connection,
    policy: &StoragePolicy,
    now: i64,
    flush: bool,
    requested: Option<(StreamKind, Interval)>,
) -> Result<Option<(StreamKind, Interval, String)>> {
    // Streams build at different event times. An empty log between passes says
    // nothing about the next stream's history. Each live maintenance row
    // names its first unfinished anchor. NULL means nothing has been built
    // and must participate in the minimum. A failed instance can recover
    // on retry or new input through the normal correction path.
    let mut query = db
        .prepare(
            "SELECT p.kind,p.lo,p.hi,p.native_table FROM spans p
             ANTI JOIN pending_imports i ON p.kind=i.kind AND i.lo<p.hi AND i.hi>p.lo
             WHERE p.native_table IS NOT NULL
               AND (p.kind='source' OR p.hi <= (
                   SELECT coalesce(min(coalesce(frontier, ?)), ?)
                   FROM maintenance WHERE until IS NULL AND error IS NULL
               ))
             ORDER BY p.hi,p.kind",
        )
        .map_err(Error::backend)?;
    let rows = query
        .query_map(params![UNBOUNDED_START, UNBOUNDED_END], |r| {
            Ok((
                r.get::<_, String>(0)?,
                Interval::new(r.get(1)?, r.get(2)?),
                r.get::<_, String>(3)?,
            ))
        })
        .map_err(Error::backend)?;
    let mut candidates = Vec::new();
    for row in rows {
        let (kind, interval, name) = row.map_err(Error::backend)?;
        let kind = StreamKind::parse(&kind)?;
        if requested.is_none_or(|target| target == (kind, interval))
            && policy.can_seal(interval, now, flush)
        {
            candidates.push((kind, interval, name));
        }
    }
    // Avoid touching a large change log if the loader owns all old spans.
    // Otherwise scan only the candidate time envelope, once for the round.
    // The catalog routes by persisted spans, including any split boundaries.
    let Some(lo) = candidates.iter().map(|(_, span, _)| span.start).min() else {
        return Ok(None);
    };
    let hi = candidates.last().unwrap().1.end;
    let mut query = db
        .prepare(
            "SELECT DISTINCT p.kind,p.lo
             FROM change_log c JOIN streams s ON c.stream=s.id
             JOIN spans p ON p.kind=s.kind AND c.event_time>=p.lo AND c.event_time<p.hi
             WHERE p.native_table IS NOT NULL AND c.event_time>=? AND c.event_time<?
               AND c.since>(SELECT settled FROM upkeep_state)",
        )
        .map_err(Error::backend)?;
    let rows = query
        .query_map(params![lo, hi], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })
        .map_err(Error::backend)?;
    let mut busy = HashSet::new();
    for row in rows {
        let (kind, start) = row.map_err(Error::backend)?;
        busy.insert((StreamKind::parse(&kind)?, start));
    }
    Ok(candidates
        .into_iter()
        .find(|(kind, span, _)| !busy.contains(&(*kind, span.start))))
}

impl Directory {
    /// Refuse old files, unknown nonempty directories and missing store
    /// components before DuckDB can create an empty catalog in their place.
    pub fn open(path: &Path, options: &Options) -> Result<Self> {
        Self::acquire(path, options, false)
    }

    /// Repack must never initialize a missing store, prune the source
    /// or guess its routing interval. Read the interval under ownership.
    pub(super) fn offline(path: &Path, options: &Options) -> Result<Self> {
        Self::acquire(path, options, true)
    }

    fn acquire(path: &Path, options: &Options, offline: bool) -> Result<Self> {
        options.storage.validate()?;
        let memory_limit = super::memory_limit(options)?;
        if options.spill_limit == Some(0) {
            return Err(Error::Invalid("spill_limit must be positive".into()));
        }
        if options.staging_reserve == Some(0) {
            return Err(Error::Invalid("staging_reserve must be positive".into()));
        }
        #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
        if options.staging_reserve.is_some() {
            return Err(Error::Invalid(
                "staging_reserve requires Linux, macOS or Windows".into(),
            ));
        }
        // A misspelled or unmounted parent must not silently create a
        // new store hierarchy. Only the store directory belongs to us.
        if !offline && !path.try_exists().map_err(Error::backend)? {
            fs::create_dir(path).map_err(Error::backend)?;
        } else if !path.is_dir() {
            return Err(Error::Invalid(format!(
                "{} is not a directory store. Migrate to a fresh directory",
                path.display()
            )));
        }
        let root = dunce::canonicalize(path).map_err(Error::backend)?;
        let fresh = !offline
            && fs::read_dir(&root)
                .map_err(Error::backend)?
                .next()
                .is_none();
        let lock = root.join("store.lock");
        let catalog = root.join("catalog.duckdb");
        if !fresh {
            check_entry(&lock, false)?;
            check_entry(&catalog, false)?;
        }
        // Exclusive creation closes the race between two initializers.
        // Never unlink this file while the store exists, even on close.
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(fresh)
            .open(&lock)
            .map_err(Error::backend)?;
        owner
            .try_lock()
            .map_err(|e| Error::Invalid(format!("cannot lock {}: {e}", root.display())))?;
        for dir in [
            "staging",
            "segments",
            "segments/sources",
            "segments/derived",
        ] {
            let dir = root.join(dir);
            if fresh {
                fs::create_dir(&dir).map_err(Error::backend)?;
            }
            check_entry(&dir, true)?;
        }
        let wal = root.join("catalog.duckdb.wal");
        match wal.symlink_metadata() {
            Ok(_) => check_entry(&wal, false)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(Error::backend(e)),
        }
        // Stop the replay timer before checking segment hashes. That scan
        // can dominate open time independently of the amount of WAL replay.
        #[cfg(feature = "replay-profile")]
        let start = crate::profile::now();
        let mut db = Connection::open(&catalog).map_err(Error::backend)?;
        #[cfg(feature = "replay-profile")]
        let end = crate::profile::now();
        super::configure(&db, memory_limit, options.spill_limit)?;
        #[cfg(feature = "replay-profile")]
        let replay = replay_policy(&db)?;
        let mut policy = options.storage.clone();
        if offline {
            policy.partition_interval = db
                .query_row("SELECT partition_interval FROM storage_policy", [], |r| {
                    r.get(0)
                })
                .map_err(|e| {
                    Error::Invalid(format!("cannot read stored partition interval: {e}"))
                })?;
        }
        catalog::initialize(&mut db, &policy, fresh)?;
        if fresh {
            for path in [root.join("segments"), root.clone()] {
                sync_dir(&path)?;
            }
            if let Some(parent) = root.parent() {
                sync_dir(parent)?;
            }
        }
        verify(&db, &root)?;
        let generations = Generations::default();
        if !offline {
            super::recovery::collect(&db, &root, &options.hooks)?;
            generations.collect(&db, &root, &options.hooks)?;
        }
        Ok(Self {
            db,
            root,
            generations,
            hooks: options.hooks.clone(),
            staging_reserve: options.staging_reserve,
            shrink: super::shrink::Progress::default(),
            policy,
            #[cfg(feature = "replay-profile")]
            catalog_open: ("catalog_open", replay.0, start, end),
            #[cfg(feature = "replay-profile")]
            delete_rows: replay.1,
            _owner: Ownership(owner),
        })
    }

    /// Explicit selection obeys the same first-seal policy as upkeep.
    pub fn seal(&mut self, kind: StreamKind, interval: Interval, flush: bool) -> Result<bool> {
        self.seal_next(Some((kind, interval)), flush)
    }

    /// Replace a native span with sorted immutable groups. A pure seal
    /// preserves every logical stamp and leaves both S and the log alone.
    pub(super) fn seal_next(
        &mut self,
        requested: Option<(StreamKind, Interval)>,
        flush: bool,
    ) -> Result<bool> {
        let tx = self.generations.snapshot(&self.db, &self.hooks)?;
        let version = tx.generation();
        let Some((kind, interval, name)) =
            candidate(&tx, &self.policy, self.hooks.now(), flush, requested)?
        else {
            return Ok(false);
        };
        if !catalog::valid_native(&name) {
            return Err(Error::Invalid(format!("invalid native table {name}")));
        }
        let spec = SegmentSpec {
            kind,
            interval,
            first_stream: StreamId(0),
            last_stream: StreamId(i32::MAX as u32),
            groups: self.policy.stream_groups,
        };
        let prepared = segments::stage_sorted(
            &tx,
            &self.root,
            spec,
            &format!("SELECT * FROM {name}"),
            &self.hooks,
            self.staging_reserve,
        )?;
        tx.finish()?;
        self.generations
            .swap(&mut self.db, version, &[], &prepared, &self.hooks, |db| {
                let moved = db
                    .execute(
                        "UPDATE spans SET native_table=NULL
                 WHERE native_table=? AND kind=? AND lo=? AND hi=?",
                        params![name, kind.as_str(), interval.start, interval.end],
                    )
                    .map_err(Error::backend)?;
                if moved != 1 {
                    return Err(Error::Conflict("native span changed before seal".into()));
                }
                db.execute_batch(&format!("DROP TABLE {name}"))
                    .map_err(Error::backend)
            })?;
        self.shrink.sealed = true;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclusive_reopen_validates_catalog_and_policy() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("store");
        let mut options = Options::default();
        let store = Directory::open(&path, &options).unwrap();
        assert!(Directory::open(&path.join("."), &options).is_err());
        drop(store);
        options.storage.partition_interval = 1;
        assert!(Directory::open(&path, &options).is_err());
        let mut store = Directory::open(&path, &Options::default()).unwrap();
        let tx = store.db.transaction().unwrap();
        catalog::create_native(&tx, StreamKind::Source, Interval::new(1, 3)).unwrap();
        assert!(catalog::create_native(&tx, StreamKind::Source, Interval::new(2, 4)).is_err());
        catalog::create_native(&tx, StreamKind::Derived, Interval::new(2, 4)).unwrap();
        tx.commit().unwrap();
        drop(store);
        let store = Directory::open(&path, &Options::default()).unwrap();
        store.db.execute_batch("DROP TABLE segments").unwrap();
        drop(store);
        assert!(Directory::open(&path, &Options::default()).is_err());
    }

    #[test]
    fn unrelated_files_are_untouched() {
        let parent = tempfile::tempdir().unwrap();
        let file = parent.path().join("previous.duckdb");
        fs::write(&file, b"legacy").unwrap();
        for path in [&file, parent.path()] {
            assert!(Directory::open(path, &Options::default()).is_err());
        }
        assert_eq!(fs::read(&file).unwrap(), b"legacy");
        assert_eq!(parent.path().read_dir().unwrap().count(), 1);
    }
}
