use super::{
    EpochIndex,
    archive::{self, BlockSummary},
};
use crate::{
    Result, Snapshot,
    chunk::{Chunk, ROW_GROUP_ROWS},
    invalid,
    model::bucket,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::PathBuf,
};

const NAME_BYTES: usize = 16;

pub(super) fn managed_block(name: &str) -> bool {
    name.strip_prefix("block-")
        .and_then(|name| name.strip_suffix(".parquet"))
        .is_some_and(|id| id.len() == NAME_BYTES && id.bytes().all(|b| b.is_ascii_alphanumeric()))
}

pub(super) fn ensure_directory(directory: &std::path::Path) -> Result<()> {
    if !directory.is_dir() {
        fs::create_dir_all(directory)?;
    }
    File::open(directory.parent().expect("block directory has a parent"))?.sync_all()?;
    Ok(())
}

pub(super) fn temporary_block(directory: &std::path::Path) -> Result<tempfile::NamedTempFile> {
    Ok(tempfile::Builder::new()
        .prefix("block-")
        .rand_bytes(NAME_BYTES)
        .suffix(".parquet")
        .tempfile_in(directory)?)
}

pub(crate) struct SealPlan {
    pub snapshot: Snapshot,
    pub(super) directory: PathBuf,
    pub(super) epoch_keys: EpochIndex,
    pub(super) sealed: u64,
    pub(super) staged_days: Vec<(String, i64)>,
}

pub(crate) struct PreparedSeal {
    pub(super) epoch: u64,
    pub(super) applied: u64,
    pub(super) directory: PathBuf,
    pub(super) files: Vec<(String, i64, tempfile::TempPath, BlockSummary)>,
}

impl SealPlan {
    /// Encode an immutable cut outside the database writer lock.
    pub(crate) fn prepare(self) -> Result<PreparedSeal> {
        let mut dirty: BTreeMap<&str, BTreeSet<i64>> = BTreeMap::new();
        for (_, keys) in self.epoch_keys.range((
            std::ops::Bound::Excluded(self.sealed),
            std::ops::Bound::Unbounded,
        )) {
            for (stream, slots) in keys.iter() {
                dirty
                    .entry(stream)
                    .or_default()
                    .extend(slots.iter().copied().map(bucket));
            }
        }
        for (stream, day) in &self.staged_days {
            dirty.entry(stream).or_default().insert(*day);
        }
        ensure_directory(&self.directory)?;
        let mut files = Vec::new();
        for (stream, days) in dirty {
            let partition = self
                .snapshot
                .streams
                .get(stream)
                .ok_or_else(|| invalid("missing changed stream"))?;
            for day in days {
                let mut versions = partition.block_versions(day).peekable();
                let groups = std::iter::from_fn(|| {
                    let first = versions.next()?;
                    Some((|| {
                        let mut rows = Vec::with_capacity(ROW_GROUP_ROWS);
                        rows.push(first?);
                        while let Some(next) = versions.next_if(|next| {
                            rows.len() < ROW_GROUP_ROWS
                                || next.as_ref().is_ok_and(|next| {
                                    next.slot == rows.last().expect("one row").slot
                                })
                        }) {
                            rows.push(next?);
                        }
                        Chunk::from_versions(rows)
                    })())
                });
                let mut file = temporary_block(&self.directory)?;
                let mut summary = BlockSummary::default();
                Chunk::write_groups(file.as_file_mut(), groups, |group| {
                    summary.record_group(group)
                })?;
                summary.check(day, self.snapshot.epoch)?;
                file.as_file().sync_all()?;
                files.push((stream.to_owned(), day, file.into_temp_path(), summary));
            }
        }
        File::open(&self.directory)?.sync_all()?;
        Ok(PreparedSeal {
            epoch: self.snapshot.epoch,
            applied: self.snapshot.applied,
            directory: self.directory,
            files,
        })
    }
}

impl PreparedSeal {
    pub(crate) fn remove_retired(self, files: Vec<String>) {
        for file in files {
            if managed_block(&file) {
                // Recovery also cleans orphan files if removal fails here.
                let _ = archive::retire(&self.directory.join(file));
            }
        }
        archive::prune_leases();
    }
}
