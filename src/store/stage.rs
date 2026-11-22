//! Private, complete day histories for an epoch rebuilding derived streams.
use super::{
    archive::{BlockCache, BlockSummary, SealedBlock},
    seal,
};
use crate::{
    Result, Snapshot, Value,
    chunk::{Chunk, ROW_GROUP_ROWS, Version},
    model::{Partition, Row, RowHistory, Slot, bucket},
};
use parquet::arrow::ArrowWriter;
use std::{fs::File, iter::Peekable, ops::Bound, path::PathBuf, sync::Arc};

#[derive(Clone)]
pub(crate) struct Staging {
    pub(super) directory: PathBuf,
    pub(super) cache: Arc<BlockCache>,
}

impl Staging {
    pub(crate) fn blocks_directory(&self) -> &std::path::Path {
        &self.directory
    }

    pub(crate) fn remove_refresh(&self, id: &str) -> Result<()> {
        super::cached::remove(&self.directory, id)
    }
    pub(crate) fn prepare(&self) -> Result<()> {
        seal::ensure_directory(&self.directory)
    }

    pub(crate) fn sync(&self) -> Result<()> {
        File::open(&self.directory)?.sync_all()?;
        Ok(())
    }
}

pub(crate) struct StagedBlock {
    pub(super) stream: String,
    pub(super) day: i64,
    pub(super) file: tempfile::TempPath,
    pub(super) summary: BlockSummary,
    pub(super) block: SealedBlock,
    pub(crate) changes: usize,
}

impl StagedBlock {
    pub(crate) fn output(&self) -> (&str, &SealedBlock) {
        (&self.stream, &self.block)
    }

    pub(crate) fn install(&self, snapshot: &mut Snapshot) {
        snapshot
            .streams
            .entry(self.stream.clone())
            .or_default()
            .add_sealed(self.day, self.block.clone());
    }
}

type Histories<'a> = Box<dyn Iterator<Item = Result<(Slot, RowHistory)>> + 'a>;

/// Merge a sorted output stream with its previous histories. Each completed
/// key goes to the file before the next one can fill another row group.
pub(crate) struct StreamWriter<'a> {
    staging: &'a Staging,
    stream: &'a str,
    epoch: u64,
    previous: Peekable<Histories<'a>>,
    day: Option<DayWriter>,
    files: Vec<StagedBlock>,
}

impl<'a> StreamWriter<'a> {
    pub(crate) fn new(
        staging: &'a Staging,
        stream: &'a str,
        epoch: u64,
        previous: Option<&'a Partition>,
    ) -> Self {
        let histories: Histories<'a> = Box::new(
            previous
                .into_iter()
                .flat_map(|partition| partition.histories((Bound::Unbounded, Bound::Unbounded))),
        );
        Self {
            staging,
            stream,
            epoch,
            previous: histories.peekable(),
            day: None,
            files: Vec::new(),
        }
    }

    pub(crate) fn put(&mut self, slot: Slot, data: Value) -> Result<()> {
        while let Some(old) = self
            .previous
            .next_if(|old| old.as_ref().map_or(true, |(old, _)| *old < slot))
        {
            let (key, history) = old?;
            self.write(key, Some(history), None)?;
        }
        let old = self
            .previous
            .next_if(|old| old.as_ref().is_ok_and(|(old, _)| *old == slot))
            .transpose()?
            .map(|(_, history)| history);
        self.write(slot, old, Some(data))
    }

    fn write(
        &mut self,
        slot: Slot,
        previous: Option<RowHistory>,
        data: Option<Value>,
    ) -> Result<()> {
        let day = bucket(slot);
        if self.day.as_ref().is_none_or(|writer| writer.day != day) {
            self.finish_day()?;
            self.day = Some(DayWriter::new(self.staging, day)?);
        }
        let writer = self.day.as_mut().expect("day opened");
        let before = previous
            .as_ref()
            .and_then(|history| history.row_at(self.epoch - 1));
        let changed = before.map(|row| &row.data) != data.as_ref();
        let signed_rows = usize::from(before.is_some()) + usize::from(data.is_some());
        let mut history = previous.unwrap_or_else(|| RowHistory::new(self.epoch, None));
        if changed {
            writer.changes += signed_rows;
            history.write(
                self.epoch,
                data.map(|data| Row {
                    data,
                    revision: self.epoch,
                }),
            );
        }
        writer.push(slot, history)
    }

    fn finish_day(&mut self) -> Result<()> {
        if let Some(day) = self.day.take()
            && day.changes != 0
        {
            self.files
                .push(day.finish(self.staging, self.stream, self.epoch)?);
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Vec<StagedBlock>> {
        while let Some(old) = self.previous.next() {
            let (slot, history) = old?;
            self.write(slot, Some(history), None)?;
        }
        self.finish_day()?;
        Ok(self.files)
    }
}

struct DayWriter {
    day: i64,
    changes: usize,
    writer: Option<ArrowWriter<File>>,
    file: File,
    path: tempfile::TempPath,
    summary: BlockSummary,
    versions: Vec<Version>,
}

impl DayWriter {
    fn new(staging: &Staging, day: i64) -> Result<Self> {
        let (file, path) = seal::temporary_block(&staging.directory)?.into_parts();
        Ok(Self {
            day,
            changes: 0,
            writer: None,
            file,
            path,
            summary: BlockSummary::default(),
            versions: Vec::with_capacity(ROW_GROUP_ROWS),
        })
    }

    fn push(&mut self, slot: Slot, history: RowHistory) -> Result<()> {
        if self.versions.len() >= ROW_GROUP_ROWS {
            self.flush()?;
        }
        self.versions
            .extend(history.into_versions().map(|(version, _)| Version {
                slot,
                since: version.since,
                row: version.row,
            }));
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.versions.is_empty() {
            return Ok(());
        }
        let chunk = Chunk::from_versions(self.versions.drain(..))?;
        if self.writer.is_none() {
            self.writer = Some(chunk.streaming_writer(self.file.try_clone()?)?);
        }
        chunk.write_group(self.writer.as_mut().expect("writer opened"))?;
        self.summary.record_group(&chunk);
        Ok(())
    }

    fn finish(mut self, staging: &Staging, stream: &str, epoch: u64) -> Result<StagedBlock> {
        self.flush()?;
        self.writer.take().expect("nonempty day").close()?;
        self.file.sync_all()?;
        self.summary.check(self.day, epoch)?;
        let block = SealedBlock::new(
            self.path.to_path_buf(),
            staging.cache.clone(),
            self.day,
            self.summary.clone(),
        );
        Ok(StagedBlock {
            stream: stream.to_owned(),
            day: self.day,
            file: self.path,
            summary: self.summary,
            block,
            changes: self.changes,
        })
    }
}
