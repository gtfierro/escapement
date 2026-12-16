//! Proof of ownership for segment files outside the manifest. A second connection
//! records the empty staging file before COPY writes any data. Installing
//! its manifest row removes that record in the same commit. Retirement
//! records the old file's identity again, this time alongside a generation
//! barrier. Orphan collection always excludes these paired tickets.

use super::segments;
use crate::series::{Error, Result, StreamKind};
use crate::store::Hooks;
use duckdb::{Connection, params};
use std::fs::File;
#[cfg(not(windows))]
use std::fs::Metadata;
use std::path::Path;

/// Keep the identity observed before reading the old group. Sampling it
/// for the first time at collection could authorize deleting a different
/// file placed at the same name after a crash.
pub(super) struct Retirement {
    pub id: String,
    pub path: String,
    pub kind: StreamKind,
    pub token: String,
}

impl Retirement {
    /// Validate the manifest path before opening it for replacement.
    pub fn select(root: &Path, id: String, relative: &str, kind: StreamKind) -> Result<Self> {
        let path = segments::checked_path(root, &id, relative, kind)?;
        let meta = Path::new(&path)
            .symlink_metadata()
            .map_err(Error::backend)?;
        if !meta.is_file() {
            return Err(Error::Invalid(format!("invalid segment {id} at {path}")));
        }
        Ok(Self {
            #[cfg(not(windows))]
            token: identity(&meta),
            #[cfg(windows)]
            token: super::windows::identity(
                &super::windows::open_leaf(Path::new(&path), false)?
                    .ok_or_else(|| Error::Invalid(format!("missing segment {id}")))?,
            )?,
            id,
            path,
            kind,
        })
    }
}

/// A copied store or a file placed at a previously used name must not
/// authorize deletion of new bytes. Include birth time where available
/// because filesystems can recycle inode numbers after an unlink.
#[cfg(unix)]
fn identity(meta: &Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    let birth = meta
        .created()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|elapsed| elapsed.as_nanos().to_string())
        .unwrap_or_default();
    format!("{}:{}:{birth}", meta.dev(), meta.ino())
}

#[cfg(not(any(unix, windows)))]
fn identity(meta: &Metadata) -> String {
    format!("{:?}", meta.created().ok())
}

/// Commit independently of the pinned read transaction used for staging.
/// A failed swap will roll back only the transfer to the manifest.
pub(super) fn register(db: &Connection, id: &str, kind: StreamKind, file: &File) -> Result<String> {
    #[cfg(windows)]
    let token = super::windows::identity(file)?;
    #[cfg(not(windows))]
    let token = identity(&file.metadata().map_err(Error::backend)?);
    let journal = db.try_clone().map_err(Error::backend)?;
    journal
        .execute(
            "INSERT INTO staged_segments VALUES (?, ?, ?)",
            params![id, kind.as_str(), token],
        )
        .map_err(Error::backend)?;
    Ok(token)
}

/// Check the file again after COPY and before each recovery unlink.
/// Never follow a replacement symlink, even one pointing into this store.
pub(super) fn same_file(path: &Path, token: &str) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(meta) if !meta.is_file() => Ok(false),
        #[cfg(not(windows))]
        Ok(meta) => Ok(identity(&meta) == token),
        #[cfg(windows)]
        Ok(_) => match super::windows::open_leaf(path, false)? {
            Some(file) => Ok(super::windows::identity(&file)? == token),
            None => Ok(false),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(Error::backend(e)),
    }
}

/// Resolve each component below the owned root without following a
/// link. Keep the containing directory open from the final identity check
/// through unlink, so an ancestor rename cannot redirect deletion.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn unlink_owned(root: &Path, path: &Path, token: &str) -> Result<()> {
    use rustix::fs::{AtFlags, Mode, OFlags, open, openat, unlinkat};
    use rustix::io::Errno;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = flags | OFlags::DIRECTORY;
    let mut parent = open(root, directory, Mode::empty()).map_err(Error::backend)?;
    let relative = path.strip_prefix(root).map_err(Error::backend)?;
    for part in relative.parent().expect("internal segment path") {
        parent = openat(&parent, part, directory, Mode::empty()).map_err(Error::backend)?;
    }
    let name = relative.file_name().expect("internal segment name");
    let file = match openat(&parent, name, flags | OFlags::NONBLOCK, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT | Errno::LOOP) => return Ok(()),
        Err(e) => return Err(Error::backend(e)),
    };
    let meta = file.metadata().map_err(Error::backend)?;
    if meta.is_file() && identity(&meta) == token {
        unlinkat(&parent, name, AtFlags::empty()).map_err(Error::backend)?;
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn unlink_owned(_root: &Path, path: &Path, token: &str) -> Result<()> {
    super::windows::unlink(path, token)
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
pub(super) fn unlink_owned(_root: &Path, path: &Path, token: &str) -> Result<()> {
    if same_file(path, token)? {
        std::fs::remove_file(path).map_err(Error::backend)?;
    }
    Ok(())
}

/// Retired files have a separate queue that respects generation pins.
/// Reconstruct both possible names from validated IDs and kinds. No
/// directory scan or filename pattern alone can authorize an unlink.
pub(super) fn collect(db: &Connection, root: &Path, hooks: &Hooks) -> Result<usize> {
    // The normal case has no tickets. Do not join the potentially
    // large manifest on every maintenance turn just to discover that.
    let pending: bool = db
        .query_row("SELECT EXISTS (SELECT 1 FROM staged_segments)", [], |r| {
            r.get(0)
        })
        .map_err(Error::backend)?;
    if !pending {
        return Ok(0);
    }
    let mut query = db
        .prepare(
            "SELECT file_id,kind,identity FROM staged_segments t
         WHERE NOT EXISTS (SELECT 1 FROM segments s WHERE s.file_id=t.file_id)
           AND NOT EXISTS (SELECT 1 FROM retired_segments r WHERE r.file_id=t.file_id)",
        )
        .map_err(Error::backend)?;
    let tickets = query
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    if tickets.is_empty() {
        return Ok(0);
    }
    let staging = root.join("staging");
    segments::checked_entry(&staging, true)?;
    for (id, kind, token) in &tickets {
        let kind = StreamKind::parse(kind)?;
        let relative = format!("{}/{id}.parquet", segments::directory(kind));
        let final_path = segments::segment_path(root, id, &relative, kind)?;
        // The no-clobber rename may use link + unlink. A process exit
        // between the two can leave both names pointing at the same file.
        for path in [staging.join(format!("{id}.part")), final_path] {
            if same_file(&path, token)? {
                hooks.at("orphan.before_unlink").map_err(Error::backend)?;
                unlink_owned(root, &path, token)?;
                hooks.at("orphan.unlinked").map_err(Error::backend)?;
            }
        }
    }
    // Sync even on retry if the previous turn died after unlink. Only
    // after the directory entries are durable may we forget the tickets.
    for dir in [
        staging,
        root.join("segments/sources"),
        root.join("segments/derived"),
    ] {
        segments::checked_entry(&dir, true)?;
        super::directory::sync_dir(&dir)?;
    }
    forget(db, tickets.iter().map(|(id, _, _)| id.as_str()))?;
    Ok(tickets.len())
}

/// Transfer all prepared IDs in one statement inside the caller's swap,
/// or forget a recovered batch after the directory barriers have finished.
pub(super) fn forget<'a>(
    db: &Connection,
    ids: impl ExactSizeIterator<Item = &'a str>,
) -> Result<()> {
    let expected = ids.len();
    if expected != 0 {
        let marks = vec!["?"; expected].join(",");
        let removed = db
            .execute(
                &format!("DELETE FROM staged_segments WHERE file_id IN ({marks})"),
                duckdb::params_from_iter(ids),
            )
            .map_err(Error::backend)?;
        if removed != expected {
            return Err(Error::Conflict("staged segment set changed".into()));
        }
    }
    Ok(())
}
