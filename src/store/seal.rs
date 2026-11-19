use super::EpochIndex;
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

pub(crate) struct SealPlan {
    pub snapshot: Snapshot,
    pub(super) directory: PathBuf,
    pub(super) epoch_keys: EpochIndex,
    pub(super) sealed: u64,
}

pub(crate) struct PreparedSeal {
    pub(super) epoch: u64,
    pub(super) directory: PathBuf,
    pub(super) files: Vec<(String, i64, tempfile::TempPath)>,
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
        if !self.directory.is_dir() {
            fs::create_dir(&self.directory)?;
            File::open(
                self.directory
                    .parent()
                    .expect("block directory has a parent"),
            )?
            .sync_all()?;
        }
        let mut files = Vec::new();
        for (stream, days) in dirty {
            let partition = self
                .snapshot
                .streams
                .get(stream)
                .ok_or_else(|| invalid("missing changed stream"))?;
            for day in days {
                let block = Chunk::from_versions(partition.block_versions(day))?;
                let mut file = tempfile::Builder::new()
                    .prefix("block-")
                    .rand_bytes(NAME_BYTES)
                    .suffix(".parquet")
                    .tempfile_in(&self.directory)?;
                block.encode_to(file.as_file_mut(), ROW_GROUP_ROWS)?;
                file.as_file().sync_all()?;
                files.push((stream.to_owned(), day, file.into_temp_path()));
            }
        }
        File::open(&self.directory)?.sync_all()?;
        Ok(PreparedSeal {
            epoch: self.snapshot.epoch,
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
                let _ = fs::remove_file(self.directory.join(file));
            }
        }
    }
}
