//! Immutable groups of settled readings. Preparing a replacement writes,
//! checks and syncs unique files without holding the publication gate.
//! Installing it changes only the caller's transaction. A failed or
//! ambiguous commit may leave unreferenced bytes for recovery to collect.
//! Never unlink a file here, even when dropping a prepared replacement.

use super::index::{Run, inspect};
use crate::geometry::{Interval, UNBOUNDED_START};
use crate::plan::hex;
use crate::series::{Error, Result, StreamId, StreamKind};
use crate::store::Hooks;
use duckdb::{Connection, params, params_from_iter};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::path::Path;

/// Empty sealed spans live in the span catalog. These tables contain
/// the file identity journal and the occupied groups and their runs.
/// Only the latter two participate in query routing.
pub(super) const TABLES: &str = "
CREATE TABLE staged_segments (
    file_id VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL, identity VARCHAR NOT NULL
);
CREATE TABLE segments (
    file_id VARCHAR PRIMARY KEY, path VARCHAR NOT NULL UNIQUE, kind VARCHAR NOT NULL,
    lo BIGINT NOT NULL, hi BIGINT NOT NULL,
    first_stream INTEGER NOT NULL, last_stream INTEGER NOT NULL,
    generation BIGINT NOT NULL, format VARCHAR NOT NULL, n BIGINT NOT NULL,
    row_groups BIGINT NOT NULL, bytes BIGINT NOT NULL, digest VARCHAR NOT NULL
);
CREATE TABLE stream_ranges (
    file_id VARCHAR NOT NULL, stream INTEGER NOT NULL,
    first_time BIGINT NOT NULL, last_time BIGINT NOT NULL, n BIGINT NOT NULL,
    first_group BIGINT NOT NULL, last_group BIGINT NOT NULL
);
";

/// A replacement covers one kind, a half-open time span and an inclusive
/// range of stream IDs. The number of output files can be below the target.
#[derive(Clone, Copy, Debug)]
pub(super) struct SegmentSpec {
    pub kind: StreamKind,
    pub interval: Interval,
    pub first_stream: StreamId,
    pub last_stream: StreamId,
    pub groups: usize,
}

impl SegmentSpec {
    /// DuckDB stores stream IDs as signed INTEGER even though Rust uses u32.
    fn validate(self) -> Result<()> {
        if self.interval.is_empty()
            || self.groups == 0
            || self.first_stream > self.last_stream
            || self.last_stream.0 > i32::MAX as u32
        {
            return Err(Error::Invalid(format!("invalid segment coverage {self:?}")));
        }
        Ok(())
    }

    /// Two physical owners for any possible key would make a late insertion
    /// ambiguous, even if their existing keys happen to be disjoint.
    fn overlaps(self, other: Self) -> bool {
        self.kind == other.kind
            && self.interval.meets(&other.interval)
            && self.first_stream <= other.last_stream
            && other.first_stream <= self.last_stream
    }
}

/// A synced immutable file and the catalog rows prepared from its footer.
#[derive(Debug)]
pub(super) struct PreparedFile {
    pub id: String,
    pub path: String,
    pub spec: SegmentSpec,
    pub n: i64,
    pub bytes: i64,
    pub digest: String,
    destination: std::path::PathBuf,
    token: String,
    row_groups: i64,
    runs: Vec<Run>,
}

/// All outputs of one atomic swap. Empty is a valid replacement when a
/// range was completely deleted. There is no automatic cleanup on drop.
#[derive(Debug, Default)]
pub(super) struct PreparedSet(Vec<PreparedFile>);

impl PreparedSet {
    /// Combine separately prepared groups or spans for one publication.
    pub fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    /// Inspect the files whose references will become visible together.
    pub fn files(&self) -> &[PreparedFile] {
        &self.0
    }

    /// Staging later groups can take a long time. Check every destination
    /// again before making any of these names visible to readers.
    pub fn validate_files(&self) -> Result<()> {
        for file in &self.0 {
            if !super::recovery::same_file(&file.destination, &file.token)? {
                return Err(Error::Conflict(format!(
                    "prepared segment changed at {}",
                    file.path
                )));
            }
        }
        Ok(())
    }
}

/// Return the storage directory for each independent retirement domain.
pub(super) fn directory(kind: StreamKind) -> &'static str {
    match kind {
        StreamKind::Source => "segments/sources",
        StreamKind::Derived => "segments/derived",
    }
}

/// Refuse links in store-owned directories and files. The caller owns the
/// root exclusively and checks that it is the same store for the whole run.
pub(super) fn checked_entry(path: &Path, directory: bool) -> Result<()> {
    let metadata = path.symlink_metadata().map_err(Error::backend)?;
    let valid = if directory {
        metadata.is_dir()
    } else {
        metadata.is_file()
    };
    if !valid {
        return Err(Error::Invalid(format!(
            "invalid segment entry {}",
            path.display()
        )));
    }
    Ok(())
}

/// DuckDB treats patterns in a bound path as globs. Such a scan could
/// include files the manifest never selected.
fn path_text(path: &Path) -> Result<&str> {
    let text = path
        .to_str()
        .ok_or_else(|| Error::Invalid(format!("non-UTF8 path {}", path.display())))?;
    if text.contains(['*', '?', '[', ']', '{', '}']) {
        return Err(Error::Invalid(format!("wildcard in segment path {text}")));
    }
    Ok(text)
}

/// Validate the generated name and every parent even when a previous
/// collection attempt already removed the final component.
pub(super) fn segment_path(
    root: &Path,
    id: &str,
    path: &str,
    kind: StreamKind,
) -> Result<std::path::PathBuf> {
    if id.len() != 32
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || path != format!("{}/{id}.parquet", directory(kind))
    {
        return Err(Error::Invalid(format!(
            "invalid segment path for {id}: {path}"
        )));
    }
    checked_entry(&root.join("segments"), true)?;
    checked_entry(&root.join(directory(kind)), true)?;
    Ok(root.join(path))
}

/// Active manifest entries require a present, regular file.
pub(super) fn checked_path(root: &Path, id: &str, path: &str, kind: StreamKind) -> Result<String> {
    let full = segment_path(root, id, path, kind)?;
    checked_entry(&full, false)?;
    Ok(path_text(&full)?.to_owned())
}

/// Compute a digest in bounded memory, shared with recovery and backup.
pub(super) fn digest(path: &Path) -> Result<String> {
    let mut file = File::open(path).map_err(Error::backend)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0; 1 << 20];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => hash.update(&buffer[..read]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(Error::backend(e)),
        }
    }
    Ok(hex(&hash.finalize()))
}

/// Establish a measured weight per occupied stream before cutting groups.
/// `rows` is an internal SELECT with no parameters, fixed by a pinned
/// snapshot or an immutable staging relation for both this count and COPY.
fn weights(db: &Connection, spec: SegmentSpec, rows: &str) -> Result<Vec<(StreamId, i64)>> {
    let sql = format!(
        "SELECT stream, count(*), bool_and(
            event_time IS NOT NULL AND event_time > {UNBOUNDED_START}
            AND event_time >= {} AND event_time < {}
            AND since IS NOT NULL AND since > 0
            AND (value IS NULL) <> (text IS NULL)
            AND (value IS NULL OR isfinite(value)))
         FROM ({rows}) GROUP BY stream ORDER BY stream",
        spec.interval.start, spec.interval.end
    );
    let mut statement = db.prepare(&sql).map_err(Error::backend)?;
    let counts = statement
        .query_map([], |row| {
            Ok((
                StreamId(row.get::<_, u32>(0)?),
                row.get::<_, i64>(1)?,
                row.get::<_, bool>(2)?,
            ))
        })
        .map_err(Error::backend)?;
    let mut weights = Vec::new();
    for count in counts {
        let (stream, n, valid) = count.map_err(Error::backend)?;
        if !valid || stream < spec.first_stream || stream > spec.last_stream {
            return Err(Error::Invalid(format!(
                "invalid readings for stream {stream} in {spec:?}"
            )));
        }
        weights.push((stream, n));
    }
    Ok(weights)
}

/// Assign each ordered stream to the bucket containing its midpoint in
/// cumulative row counts. A large stream can jump entire buckets. Keep
/// the intervening stream IDs routable by extending the preceding group.
fn split(spec: SegmentSpec, counts: &[(StreamId, i64)]) -> Vec<(SegmentSpec, i64)> {
    let total: i128 = counts.iter().map(|(_, n)| i128::from(*n)).sum();
    let target = spec.groups.min(counts.len()) as i128;
    let mut parts: Vec<(SegmentSpec, i64)> = Vec::new();
    let mut consumed = 0_i128;
    let mut previous = None;
    for &(stream, n) in counts {
        let bucket = (2 * consumed + i128::from(n)) * target / (2 * total);
        if previous != Some(bucket) {
            let first_stream = if let Some((last, _)) = parts.last_mut() {
                last.last_stream = StreamId(stream.0 - 1);
                stream
            } else {
                spec.first_stream
            };
            parts.push((
                SegmentSpec {
                    first_stream,
                    groups: 1,
                    ..spec
                },
                0,
            ));
            previous = Some(bucket);
        }
        parts.last_mut().unwrap().1 += n;
        consumed += i128::from(n);
    }
    parts
}

/// Check actual free blocks, including the effect of spill and every
/// previously renamed output in this swap. The compressed size is unknown
/// until COPY finishes, so a single file may temporarily cross the reserve.
pub(super) fn check_reserve(staging: &Path, reserve: u64) -> Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let available = {
        let fs = rustix::fs::statvfs(staging).map_err(Error::backend)?;
        fs.f_bavail.saturating_mul(fs.f_frsize)
    };
    #[cfg(windows)]
    let available = super::windows::available(staging)?;
    #[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
    let available = Err::<u64, _>(Error::Invalid(
        "staging_reserve requires Linux, macOS or Windows".into(),
    ))?;
    if available < reserve {
        return Err(Error::backend(format!(
            "Parquet staging at {} has {available} available bytes, staging_reserve requires {reserve}. Free space or reopen with a smaller reserve and retry",
            staging.display()
        )));
    }
    Ok(())
}

/// Prepare one or more immutable files from an internal five-column SELECT.
/// The caller holds the input snapshot through this call. No manifest rows
/// are changed. An empty relation has no physical representation.
pub(super) fn stage_sorted(
    db: &Connection,
    root: &Path,
    spec: SegmentSpec,
    rows: &str,
    hooks: &Hooks,
    reserve: Option<u64>,
) -> Result<PreparedSet> {
    spec.validate()?;
    let counts = weights(db, spec, rows)?;
    let mut set = PreparedSet::default();
    for (part, n) in split(spec, &counts) {
        set.0
            .push(stage_file(db, root, part, rows, n, hooks, reserve)?);
    }
    Ok(set)
}

/// Write privately, verify the actual physical row order, then give the
/// bytes a permanent unique name. A crash before catalog commit can only
/// leave an unreferenced artifact. Never replace a previous generation.
fn stage_file(
    db: &Connection,
    root: &Path,
    spec: SegmentSpec,
    rows: &str,
    n: i64,
    hooks: &Hooks,
    reserve: Option<u64>,
) -> Result<PreparedFile> {
    let staging = root.join("staging");
    let dest = root.join(directory(spec.kind));
    checked_entry(&staging, true)?;
    checked_entry(&root.join("segments"), true)?;
    checked_entry(&dest, true)?;
    let id: String = db
        .query_row("SELECT replace(uuid()::VARCHAR, '-', '')", [], |r| r.get(0))
        .map_err(Error::backend)?;
    let path = format!("{}/{id}.parquet", directory(spec.kind));
    if let Some(bytes) = reserve {
        check_reserve(&staging, bytes)?;
    }
    hooks.at("stage.before").map_err(Error::backend)?;
    let temp = tempfile::Builder::new()
        .prefix(&id)
        .rand_bytes(0)
        .suffix(".part")
        .tempfile_in(&staging)
        .map_err(Error::backend)?;
    let token = super::recovery::register(db, &id, spec.kind, temp.as_file())?;
    // The journal now owns cleanup, including COPY and rename errors.
    // TempPath would unlink a replacement at this name on any early return.
    let mut temp = temp.into_temp_path();
    temp.disable_cleanup(true);
    // Clear FILE_ATTRIBUTE_TEMPORARY before COPY. Windows publication
    // uses our write-through move instead of TempPath::persist_noclobber.
    #[cfg(windows)]
    let temp = temp.keep().map_err(|e| Error::backend(e.error))?;
    hooks.at("stage.registered").map_err(Error::backend)?;
    let name = path_text(&temp)?;
    db.execute(
        &format!(
            "COPY (SELECT stream::INTEGER AS stream, event_time::BIGINT AS event_time,
                      value::DOUBLE AS value, text::VARCHAR AS text, since::BIGINT AS since
               FROM ({rows}) WHERE stream BETWEEN {} AND {}
               ORDER BY stream, event_time)
         TO ? (FORMAT PARQUET, COMPRESSION ZSTD, USE_TMP_FILE false)",
            spec.first_stream, spec.last_stream
        ),
        [name],
    )
    .map_err(Error::backend)?;
    hooks.at("stage.written").map_err(Error::backend)?;
    if !super::recovery::same_file(&temp, &token)? {
        return Err(Error::Invalid(format!("staged file changed for {id}")));
    }
    let file = super::directory::sync_file(&temp)?;
    hooks.at("stage.synced").map_err(Error::backend)?;
    if let Some(bytes) = reserve {
        // The identity journal still owns this file on a refusal.
        check_reserve(&staging, bytes)?;
    }
    let bytes =
        i64::try_from(file.metadata().map_err(Error::backend)?.len()).map_err(Error::backend)?;
    drop(file);
    let (runs, row_groups) = inspect(db, name, spec, n)?;
    let digest = digest(&temp)?;
    if !super::recovery::same_file(&temp, &token)? {
        return Err(Error::Invalid(format!("staged file changed for {id}")));
    }
    let destination = root.join(&path);
    #[cfg(windows)]
    super::windows::publish(&temp, &destination)?;
    #[cfg(not(windows))]
    temp.persist_noclobber(&destination)
        .map_err(|e| Error::backend(e.error))?;
    hooks.at("stage.renamed").map_err(Error::backend)?;
    super::directory::sync_dir(&dest)?;
    hooks.at("stage.dest_synced").map_err(Error::backend)?;
    super::directory::sync_dir(&staging)?;
    hooks.at("stage.dir_synced").map_err(Error::backend)?;
    Ok(PreparedFile {
        id,
        path,
        spec,
        n,
        bytes,
        digest,
        destination,
        token,
        row_groups,
        runs,
    })
}

/// Switch the manifest and sparse index inside the caller's transaction.
/// The caller validates S and V, records retirements and commits or rolls
/// back. In particular it must roll back on any error from this function.
pub(super) fn install(
    db: &Connection,
    expected: &[String],
    prepared: &PreparedSet,
    generation: u64,
) -> Result<()> {
    let generation = i64::try_from(generation).map_err(Error::backend)?;
    let ids: HashSet<_> = expected.iter().collect();
    if ids.len() != expected.len() {
        return Err(Error::Conflict("duplicate segment to retire".into()));
    }
    for (i, file) in prepared.files().iter().enumerate() {
        if ids.contains(&file.id)
            || prepared.files()[..i]
                .iter()
                .any(|other| file.spec.overlaps(other.spec))
        {
            return Err(Error::Conflict(format!(
                "reused or overlapping segment {}",
                file.id
            )));
        }
    }
    if !expected.is_empty() {
        let marks = vec!["?"; expected.len()].join(",");
        let count: usize = db
            .query_row(
                &format!("SELECT count(*) FROM segments WHERE file_id IN ({marks})"),
                params_from_iter(expected),
                |row| row.get(0),
            )
            .map_err(Error::backend)?;
        if count != expected.len() {
            return Err(Error::Conflict("stale segment replacement".into()));
        }
        for table in ["stream_ranges", "segments"] {
            db.execute(
                &format!("DELETE FROM {table} WHERE file_id IN ({marks})"),
                params_from_iter(expected),
            )
            .map_err(Error::backend)?;
        }
    }
    // Transfer journal ownership in the manifest transaction. A
    // rollback leaves every ID eligible for the next recovery turn.
    super::recovery::forget(db, prepared.files().iter().map(|file| file.id.as_str()))?;
    for file in prepared.files() {
        let spec = file.spec;
        let conflict: bool = db
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM segments WHERE kind=? AND lo<? AND hi>?
                            AND first_stream<=? AND last_stream>=?)",
                params![
                    spec.kind.as_str(),
                    spec.interval.end,
                    spec.interval.start,
                    spec.last_stream.0,
                    spec.first_stream.0
                ],
                |row| row.get(0),
            )
            .map_err(Error::backend)?;
        if conflict {
            return Err(Error::Conflict(format!(
                "occupied segment coverage {spec:?}"
            )));
        }
        db.execute(
            "INSERT INTO segments VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'parquet', ?, ?, ?, ?)",
            params![
                file.id,
                file.path,
                spec.kind.as_str(),
                spec.interval.start,
                spec.interval.end,
                spec.first_stream.0,
                spec.last_stream.0,
                generation,
                file.n,
                file.row_groups,
                file.bytes,
                file.digest
            ],
        )
        .map_err(Error::backend)?;
    }
    if !prepared.files().is_empty() {
        let mut index = db.appender("stream_ranges").map_err(Error::backend)?;
        for file in prepared.files() {
            for run in &file.runs {
                index
                    .append_row(params![
                        file.id,
                        run.stream,
                        run.first_time,
                        run.last_time,
                        run.n,
                        run.first_group,
                        run.last_group
                    ])
                    .map_err(Error::backend)?;
            }
        }
        index.flush().map_err(Error::backend)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::index::plan_scan;
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    /// The quote in the directory catches accidental string interpolation.
    fn fixture() -> (Connection, TempDir, SegmentSpec) {
        let root = tempfile::Builder::new()
            .prefix("store's data ")
            .tempdir()
            .unwrap();
        for path in ["staging", "segments/sources", "segments/derived"] {
            fs::create_dir_all(root.path().join(path)).unwrap();
        }
        let db = Connection::open(root.path().join("catalog.duckdb")).unwrap();
        db.execute_batch(TABLES).unwrap();
        let spec = SegmentSpec {
            kind: StreamKind::Source,
            interval: Interval::new(-1_000_000, 1_000_000),
            first_stream: StreamId(0),
            last_stream: StreamId(i32::MAX as u32),
            groups: 2,
        };
        (db, root, spec)
    }

    const ROWS: &str = "SELECT * FROM (VALUES
        (100, 0::BIGINT, NULL::DOUBLE, 'hot'::VARCHAR, 2::BIGINT),
        (2, -1, 1.0, NULL, 1),
        (2, -3, 3.0, NULL, 1)
    ) AS readings(stream,event_time,value,text,since)";

    /// Return the entire scan to check exact predicates and physical stamps.
    fn scan(
        db: &Connection,
        root: &Path,
        interval: Interval,
        streams: Option<&[StreamId]>,
    ) -> Vec<(u32, i64, i64)> {
        let plan = plan_scan(db, root, None, interval, streams).unwrap();
        let sql = format!(
            "SELECT stream,event_time,since FROM {} ORDER BY stream,event_time",
            plan.relation
        );
        db.prepare(&sql)
            .unwrap()
            .query_map(params_from_iter(&plan.paths), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap()
            .collect::<duckdb::Result<Vec<_>>>()
            .unwrap()
    }

    #[test]
    fn stream_membership_prunes_files_and_filters_rows() {
        let (mut db, root, spec) = fixture();
        let hooks = Hooks::default();
        let root = root.path();
        let prepared = stage_sorted(&db, root, spec, ROWS, &hooks, None).unwrap();
        let files = prepared.files();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].spec.last_stream, StreamId(99));
        assert_eq!(files[1].spec.first_stream, StreamId(100));
        assert!(scan(&db, root, Interval::ALL, None).is_empty());
        let tx = db.transaction().unwrap();
        install(&tx, &[], &prepared, 1).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            scan(&db, root, Interval::ALL, None),
            [(2, -3, 1), (2, -1, 1), (100, 0, 2)]
        );
        let ids = [StreamId(2), StreamId(2), StreamId(51)];
        let plan = plan_scan(&db, root, Some(spec.kind), Interval::ALL, Some(&ids)).unwrap();
        assert_eq!(plan.paths.len(), 1);
        assert_eq!(plan.candidate_groups, 1);
        assert_eq!(plan.bytes, files[0].bytes as u64);
        assert_eq!(
            scan(&db, root, Interval::new(-1, 0), Some(&ids)),
            [(2, -1, 1)]
        );
        assert!(scan(&db, root, Interval::ALL, Some(&[])).is_empty());
        assert!(scan(&db, root, Interval::EMPTY, None).is_empty());
        for id in [0, 51, 101] {
            let absent = plan_scan(&db, root, None, Interval::ALL, Some(&[StreamId(id)])).unwrap();
            assert!(absent.paths.is_empty());
        }
        let old = plan_scan(&db, root, None, Interval::new(-5, -3), None).unwrap();
        assert_eq!(old.paths.len(), 2);
        assert!(
            plan_scan(&db, root, None, Interval::new(-5, -3), Some(&ids))
                .unwrap()
                .paths
                .is_empty()
        );
        assert!(
            plan_scan(&db, root, Some(StreamKind::Derived), Interval::ALL, None)
                .unwrap()
                .paths
                .is_empty()
        );
    }

    #[test]
    fn many_to_one_replacement_validates_expected_files_and_rolls_back() {
        let (mut db, root, spec) = fixture();
        let hooks = Hooks::default();
        let root = root.path();
        let staged = stage_sorted(&db, root, spec, ROWS, &hooks, None).unwrap();
        let ids = staged
            .files()
            .iter()
            .map(|f| f.id.clone())
            .collect::<Vec<_>>();
        let tx = db.transaction().unwrap();
        install(&tx, &[], &staged, 1).unwrap();
        tx.commit().unwrap();
        let mut changed = PreparedSet::default();
        let merged = SegmentSpec { groups: 1, ..spec };
        changed.extend(stage_sorted(&db, root, merged, ROWS, &hooks, None).unwrap());
        assert_eq!(changed.files().len(), 1);
        let tx = db.transaction().unwrap();
        assert!(matches!(
            install(&tx, &ids[..1], &changed, 2),
            Err(Error::Conflict(_))
        ));
        tx.rollback().unwrap();
        let tx = db.transaction().unwrap();
        install(&tx, &ids, &changed, 2).unwrap();
        tx.rollback().unwrap();
        assert_eq!(
            plan_scan(&db, root, None, Interval::ALL, None)
                .unwrap()
                .paths
                .len(),
            2
        );
        let tx = db.transaction().unwrap();
        install(&tx, &ids, &changed, 2).unwrap();
        tx.commit().unwrap();
        assert!(staged.files().iter().all(|f| root.join(&f.path).exists()));
        let tx = db.transaction().unwrap();
        assert!(matches!(
            install(&tx, &ids, &changed, 3),
            Err(Error::Conflict(_))
        ));
        tx.rollback().unwrap();
        let grouped = plan_scan(
            &db,
            root,
            None,
            Interval::ALL,
            Some(&[StreamId(2), StreamId(100)]),
        )
        .unwrap();
        assert_eq!(grouped.candidate_groups, 1);
        assert_eq!(grouped.paths.len(), 1);
        let empty = stage_sorted(
            &db,
            root,
            spec,
            &format!("{ROWS} WHERE false"),
            &hooks,
            None,
        )
        .unwrap();
        let tx = db.transaction().unwrap();
        install(&tx, std::slice::from_ref(&changed.files()[0].id), &empty, 3).unwrap();
        tx.commit().unwrap();
        assert!(scan(&db, root, Interval::ALL, None).is_empty());
        assert_eq!(
            db.query_row("SELECT count(*) FROM stream_ranges", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn inspect_uses_actual_footer_and_rejects_invalid_rows() {
        let (db, root, spec) = fixture();
        let file = root.path().join("tiny-groups.parquet");
        let path = file.to_str().unwrap();
        db.execute(
            "COPY (SELECT (i >= 4097)::INTEGER AS stream, i::BIGINT AS event_time
                   FROM range(5000) t(i) ORDER BY i)
             TO ? (FORMAT PARQUET, ROW_GROUP_SIZE 2048)",
            [path],
        )
        .unwrap();
        let (runs, groups) = inspect(&db, path, spec, 5000).unwrap();
        assert_eq!(groups, 3);
        assert_eq!(runs.len(), 2);
        assert_eq!(
            (runs[0].first_group, runs[0].last_group, runs[0].n),
            (0, 2, 4097)
        );
        assert_eq!(
            (runs[1].first_group, runs[1].last_group, runs[1].n),
            (2, 2, 903)
        );
        assert!(inspect(&db, path, spec, 5001).is_err());
        fs::write(&file, b"damaged").unwrap();
        assert!(inspect(&db, path, spec, 5000).is_err());
        let hooks = Hooks::default();
        for rows in [
            format!("{ROWS} UNION ALL {ROWS}"),
            ROWS.replace("100, 0", "100, 1000000"),
            ROWS.replace("'hot'", "NULL"),
            ROWS.replace("1.0,", "'Infinity'::DOUBLE,"),
        ] {
            assert!(
                stage_sorted(&db, root.path(), spec, &rows, &hooks, None).is_err(),
                "{rows}"
            );
        }
        let invalid = SegmentSpec {
            first_stream: StreamId(5),
            ..spec
        };
        assert!(stage_sorted(&db, root.path(), invalid, ROWS, &hooks, None).is_err());
    }

    #[test]
    fn split_never_divides_a_hot_stream_or_leaves_id_gaps() {
        let (_, _, mut spec) = fixture();
        spec.groups = 8;
        let groups = split(
            spec,
            &[
                (StreamId(3), 1),
                (StreamId(42), 1000000),
                (StreamId(65000), 1),
            ],
        );
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[1].1, 1000000);
        assert_eq!(groups[1].0.first_stream, StreamId(42));
        assert_eq!(groups[1].0.last_stream, StreamId(64999));
        assert!(split(spec, &[]).is_empty());
        assert_eq!(split(spec, &[(StreamId(9000), 1)]).len(), 1);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn injected_stage_faults_never_publish_references() {
        use std::sync::Arc;
        let (db, root, spec) = fixture();
        for fail in [
            "stage.before",
            "stage.registered",
            "stage.written",
            "stage.synced",
            "stage.renamed",
            "stage.dest_synced",
            "stage.dir_synced",
        ] {
            let hooks = Hooks::new(
                Arc::new(|| 0),
                Arc::new(move |phase| {
                    if phase == fail {
                        return Err(std::io::Error::other(fail));
                    }
                    Ok(())
                }),
            );
            let error = stage_sorted(&db, root.path(), spec, ROWS, &hooks, None).unwrap_err();
            assert!(error.to_string().contains(fail), "{error}");
            assert!(scan(&db, root.path(), Interval::ALL, None).is_empty());
        }
    }

    #[test]
    fn sparse_scan_matches_the_input_across_large_and_shared_groups_after_reopen() {
        let (mut db, root, spec) = fixture();
        let root = root.path();
        let hooks = Hooks::default();
        // Reverse the physical input order. The dominant stream crosses
        // several full row groups, and the tiny neighbors share a group.
        db.execute_batch(
            "CREATE TABLE shuffled AS
            SELECT CASE WHEN i < 11 THEN 1 WHEN i < 21 THEN 7
                        WHEN i < 500021 THEN 40 ELSE 99 END AS stream,
                   250000-i AS event_time, i::DOUBLE AS value, NULL::VARCHAR AS text,
                   3::BIGINT AS since FROM range(500031) t(i)",
        )
        .unwrap();
        let set = stage_sorted(
            &db,
            root,
            SegmentSpec { groups: 3, ..spec },
            "SELECT * FROM shuffled",
            &hooks,
            None,
        )
        .unwrap();
        assert_eq!(set.files().len(), 3);
        assert!(set.files()[1].row_groups > 1);
        assert_eq!(set.files()[0].runs.len(), 2);
        for file in set.files() {
            assert_eq!(digest(&root.join(&file.path)).unwrap(), file.digest);
        }
        let tx = db.transaction().unwrap();
        install(&tx, &[], &set, 1).unwrap();
        tx.commit().unwrap();
        drop(db);
        let db = Connection::open(root.join("catalog.duckdb")).unwrap();
        let ids = [StreamId(7), StreamId(40), StreamId(76)];
        let bounds = Interval::new(-130000, 249985);
        let plan = plan_scan(&db, root, None, bounds, Some(&ids)).unwrap();
        assert_eq!(plan.paths.len(), 2);
        let diff: i64 = db
            .query_row(
                &format!(
                    "WITH expected AS (
                SELECT * FROM shuffled WHERE stream IN (7,40,76)
                AND event_time>=-130000 AND event_time<249985
            ), actual AS (SELECT * FROM {})
             SELECT count(*) FROM (
                (FROM expected EXCEPT ALL FROM actual)
                UNION ALL (FROM actual EXCEPT ALL FROM expected)
             )",
                    plan.relation
                ),
                params_from_iter(&plan.paths),
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(diff, 0);
    }

    #[test]
    fn checked_paths_resist_manifest_escape_and_symlinks() {
        let (_, root, spec) = fixture();
        let root = root.path();
        let id = "0123456789abcdef0123456789abcdef";
        let path = format!("segments/sources/{id}.parquet");
        let full = root.join(&path);
        fs::write(&full, b"owned").unwrap();
        assert!(checked_path(root, id, &path, spec.kind).is_ok());
        assert!(checked_path(root, id, &path, StreamKind::Derived).is_err());
        assert!(checked_path(root, "..", &path, spec.kind).is_err());
        assert!(checked_path(root, id, "../outside.parquet", spec.kind).is_err());
        assert!(checked_path(root, id, full.to_str().unwrap(), spec.kind).is_err());
        assert!(path_text(Path::new("data/*/file")).is_err());
        #[cfg(unix)]
        {
            let alias = "11111111111111111111111111111111";
            let alias_path = format!("segments/sources/{alias}.parquet");
            std::os::unix::fs::symlink(full, root.join(&alias_path)).unwrap();
            assert!(checked_path(root, alias, &alias_path, spec.kind).is_err());
        }
    }
}
