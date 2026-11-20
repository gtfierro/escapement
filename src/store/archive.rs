use super::{EpochKeys, add_epoch_key};
use crate::{
    Error, Input, Result,
    chunk::Chunk,
    invalid,
    model::{RowHistory, Slot, bucket},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File},
    ops::{Bound, Range},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

pub(crate) type BlockRows = Vec<(Slot, RowHistory)>;
const CACHE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct BlockSummary {
    pub live_rows: usize,
    pub first_epoch: u64,
    pub last_epoch: u64,
    groups: Vec<GroupSummary>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct GroupSummary {
    first: Slot,
    last: Slot,
    first_epoch: u64,
    last_epoch: u64,
}

impl GroupSummary {
    fn from_bounds((first, last, first_epoch, last_epoch): (Slot, Slot, u64, u64)) -> Self {
        Self {
            first,
            last,
            first_epoch,
            last_epoch,
        }
    }
}

impl Default for BlockSummary {
    fn default() -> Self {
        Self {
            live_rows: 0,
            first_epoch: u64::MAX,
            last_epoch: 0,
            groups: Vec::new(),
        }
    }
}

impl BlockSummary {
    pub fn record_group(&mut self, group: &Chunk) {
        self.add_group(
            GroupSummary::from_bounds(group.group_bounds(0..group.len())),
            group.rows(None).count(),
        );
    }

    fn add_group(&mut self, group: GroupSummary, live: usize) {
        self.live_rows += live;
        self.first_epoch = self.first_epoch.min(group.first_epoch);
        self.last_epoch = self.last_epoch.max(group.last_epoch);
        self.groups.push(group);
    }

    pub fn check(&self, day: i64, sealed: u64) -> Result<()> {
        if self.groups.is_empty()
            || self.first_epoch == 0
            || self.last_epoch > sealed
            || self.first_epoch > self.last_epoch
            || self.groups.iter().any(|group| {
                group.first > group.last
                    || bucket(group.first) != day
                    || bucket(group.last) != day
                    || group.first_epoch < self.first_epoch
                    || group.last_epoch > self.last_epoch
                    || group.first_epoch > group.last_epoch
            })
            || self
                .groups
                .windows(2)
                .any(|pair| pair[0].last >= pair[1].first)
        {
            return Err(invalid("invalid block directory summary"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct BlockFile {
    path: PathBuf,
    retired: AtomicBool,
}

// Snapshots may outlive an Engine and its catalog. A subsequent open must
// preserve orphan files still referenced by such a snapshot in this process.
fn leases() -> &'static Mutex<BTreeMap<PathBuf, Weak<BlockFile>>> {
    static FILES: OnceLock<Mutex<BTreeMap<PathBuf, Weak<BlockFile>>>> = OnceLock::new();
    FILES.get_or_init(Mutex::default)
}

impl BlockFile {
    fn pin(path: PathBuf) -> Arc<Self> {
        let mut files = leases().lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(file) = files.get(&path).and_then(Weak::upgrade) {
            return file;
        }
        let file = Arc::new(Self {
            path: path.clone(),
            retired: AtomicBool::new(false),
        });
        files.insert(path, Arc::downgrade(&file));
        file
    }
}

impl Drop for BlockFile {
    fn drop(&mut self) {
        if self.retired.load(Ordering::Acquire) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(super) fn retire(path: &Path) -> Result<()> {
    let file = leases()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(path)
        .and_then(Weak::upgrade);
    if let Some(file) = file {
        file.retired.store(true, Ordering::Release);
    } else {
        match fs::remove_file(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn prune_leases() {
    leases()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .retain(|_, lease| lease.strong_count() > 0);
}

#[derive(Debug, Default)]
pub(super) struct BlockCache(Mutex<CacheEntries>);

#[derive(Debug, Default)]
struct CacheEntries {
    rows: VecDeque<CachedGroup>,
    bytes: usize,
}

#[derive(Debug)]
struct CachedGroup {
    file: Weak<BlockFile>,
    group: usize,
    rows: Arc<BlockRows>,
    bytes: usize,
}

impl BlockCache {
    fn get(&self, file: &Arc<BlockFile>, group: usize) -> Option<Arc<BlockRows>> {
        let mut cache = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let key = Arc::downgrade(file);
        let index = cache
            .rows
            .iter()
            .position(|entry| entry.group == group && entry.file.ptr_eq(&key))?;
        let entry = cache.rows.remove(index)?;
        let rows = entry.rows.clone();
        cache.rows.push_back(entry);
        Some(rows)
    }

    fn insert(&self, file: &Arc<BlockFile>, group: usize, rows: Arc<BlockRows>, bytes: usize) {
        if bytes > CACHE_BYTES {
            return;
        }
        let mut cache = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let key = Arc::downgrade(file);
        if cache
            .rows
            .iter()
            .any(|entry| entry.group == group && entry.file.ptr_eq(&key))
        {
            return;
        }
        while cache.bytes > CACHE_BYTES - bytes {
            cache.bytes -= cache.rows.pop_front().expect("accounted group").bytes;
        }
        cache.rows.push_back(CachedGroup {
            file: key,
            group,
            rows,
            bytes,
        });
        cache.bytes += bytes;
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SealedBlock {
    file: Arc<BlockFile>,
    cache: Arc<BlockCache>,
    day: i64,
    summary: Arc<BlockSummary>,
}

impl SealedBlock {
    pub(super) fn new(
        path: PathBuf,
        cache: Arc<BlockCache>,
        day: i64,
        summary: BlockSummary,
    ) -> Self {
        Self {
            file: BlockFile::pin(path),
            cache,
            day,
            summary: Arc::new(summary),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.summary.live_rows
    }

    pub(crate) fn epochs(&self) -> (u64, u64) {
        (self.summary.first_epoch, self.summary.last_epoch)
    }

    pub(crate) fn group_for(&self, slot: Slot) -> Option<usize> {
        let index = self
            .summary
            .groups
            .partition_point(|group| group.last < slot);
        let group = self.summary.groups.get(index)?;
        (group.first <= slot).then_some(index)
    }

    pub(crate) fn extent(&self) -> (Slot, Slot) {
        let groups = &self.summary.groups;
        (groups[0].first, groups[groups.len() - 1].last)
    }

    pub(crate) fn covering_groups(&self, bounds: (Bound<Slot>, Bound<Slot>)) -> Range<usize> {
        let groups = &self.summary.groups;
        let start = groups.partition_point(|group| match bounds.0 {
            Bound::Included(slot) => group.last < slot,
            Bound::Excluded(slot) => group.last <= slot,
            Bound::Unbounded => false,
        });
        let end = groups.partition_point(|group| match bounds.1 {
            Bound::Included(slot) => group.first <= slot,
            Bound::Excluded(slot) => group.first < slot,
            Bound::Unbounded => true,
        });
        start..end
    }

    pub(crate) fn load_group(&self, group: usize) -> Result<Arc<BlockRows>> {
        if let Some(rows) = self.cache.get(&self.file, group) {
            return Ok(rows);
        }
        let rows = self.read_group(group).map_err(|error| {
            Error::Storage(format!(
                "{} row group {group}: {error}",
                self.file.path.display(),
            ))
        })?;
        let bytes = rows
            .capacity()
            .saturating_mul(std::mem::size_of::<(Slot, RowHistory)>())
            .saturating_add(
                rows.iter()
                    .map(|(_, history)| history.allocated_bytes())
                    .sum(),
            );
        let rows = Arc::new(rows);
        self.cache.insert(&self.file, group, rows.clone(), bytes);
        Ok(rows)
    }

    fn read_group(&self, group: usize) -> Result<BlockRows> {
        let expected = &self.summary.groups[group];
        let chunk = Chunk::decode_from(File::open(&self.file.path)?, Some(group))?;
        let (summary, rows) = group_rows(&chunk, self.day, expected.last_epoch)?;
        if summary != *expected {
            return Err(invalid("row group does not match its directory summary"));
        }
        Ok(rows)
    }
}

#[derive(Clone, Default)]
pub(super) struct Archive {
    pub sealed: u64,
    pub streams: imbl::OrdMap<String, imbl::OrdMap<i64, SealedBlock>>,
    pub(super) cache: Arc<BlockCache>,
    pub staged: imbl::OrdMap<String, imbl::OrdMap<i64, u64>>,
}

impl Archive {
    pub fn input_changed(&self, input: &Input, after: u64) -> Result<bool> {
        for block in self
            .streams
            .get(&input.stream)
            .into_iter()
            .flat_map(|days| days.values())
        {
            for (index, group) in block.summary.groups.iter().enumerate() {
                if group.last_epoch <= after
                    || group.last.0 < input.valid_from
                    || input.valid_to.is_some_and(|end| end <= group.first.0)
                {
                    continue;
                }
                if group.first_epoch > after
                    && input.contains(group.first.0)
                    && input.contains(group.last.0)
                {
                    return Ok(true);
                }
                if block.load_group(index)?.iter().any(|(slot, history)| {
                    input.contains(slot.0)
                        && history.versions().any(|(version, _)| version.since > after)
                }) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub fn add(
        &mut self,
        stream: &str,
        day: i64,
        path: PathBuf,
        summary: BlockSummary,
    ) -> SealedBlock {
        let block = SealedBlock::new(path, self.cache.clone(), day, summary);
        self.streams
            .entry(stream.to_owned())
            .or_default()
            .insert(day, block.clone());
        block
    }

    pub fn add_staged(&mut self, stream: &str, day: i64, epoch: u64, block: SealedBlock) {
        self.streams
            .entry(stream.to_owned())
            .or_default()
            .insert(day, block);
        self.staged
            .entry(stream.to_owned())
            .or_default()
            .insert(day, epoch);
    }

    pub fn staged_through(&self, stream: &str, day: i64) -> u64 {
        self.staged
            .get(stream)
            .and_then(|days| days.get(&day))
            .copied()
            .unwrap_or(0)
    }

    pub fn clear_staged(&mut self, stream: &str, day: i64) {
        if let Some(days) = self.staged.get_mut(stream) {
            days.remove(&day);
            if days.is_empty() {
                self.staged.remove(stream);
            }
        }
    }

    pub fn next_candidate(&self, from: u64) -> Option<u64> {
        self.streams
            .values()
            .flat_map(|days| days.values())
            .filter_map(|block| {
                let (first, last) = block.epochs();
                (last >= from).then_some(from.max(first))
            })
            .min()
    }

    pub fn next_staged_candidate(&self, from: u64) -> Option<u64> {
        self.staged
            .iter()
            .flat_map(|(stream, days)| days.keys().map(move |day| &self.streams[stream][day]))
            .filter_map(|block| {
                let (first, last) = block.epochs();
                (last >= from).then_some(from.max(first))
            })
            .min()
    }

    /// Keys whose version is covered by a staged file, in feed order.
    pub fn staged_slots(&self, epoch: u64) -> impl Iterator<Item = Result<(&str, Slot)>> {
        self.staged.iter().flat_map(move |(stream, coverage)| {
            coverage
                .iter()
                .filter(move |(_, through)| epoch <= **through)
                .flat_map(move |(day, _)| {
                    let block = &self.streams[stream][day];
                    block
                        .summary
                        .groups
                        .iter()
                        .enumerate()
                        .filter(move |(_, summary)| {
                            (summary.first_epoch..=summary.last_epoch).contains(&epoch)
                        })
                        .flat_map(move |(index, _)| match block.load_group(index) {
                            Ok(rows) => rows
                                .iter()
                                .filter_map(|(slot, history)| {
                                    history
                                        .versions()
                                        .any(|(version, _)| version.since == epoch)
                                        .then_some(Ok((stream.as_str(), *slot)))
                                })
                                .collect(),
                            Err(error) => vec![Err(error)],
                        })
                })
        })
    }

    pub fn keys(
        &self,
        first: u64,
        last: u64,
        only_stream: Option<&str>,
    ) -> Result<BTreeMap<u64, EpochKeys>> {
        let mut epochs = BTreeMap::new();
        for (stream, days) in &self.streams {
            if only_stream.is_some_and(|name| name != stream) {
                continue;
            }
            for block in days.values() {
                let (from, through) = block.epochs();
                if through < first || last < from {
                    continue;
                }
                for (group, summary) in block.summary.groups.iter().enumerate() {
                    if summary.last_epoch < first || last < summary.first_epoch {
                        continue;
                    }
                    let rows = block.load_group(group)?;
                    for (slot, history) in rows.iter() {
                        for (version, _) in history.versions() {
                            if (first..=last).contains(&version.since) {
                                add_epoch_key(
                                    epochs.entry(version.since).or_default(),
                                    stream,
                                    *slot,
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(epochs)
    }
}

fn group_rows(chunk: &Chunk, day: i64, sealed: u64) -> Result<(GroupSummary, BlockRows)> {
    let mut rows: BlockRows = Vec::new();
    for index in 0..chunk.len() {
        let version = chunk.version(index);
        if bucket(version.slot) != day || version.since == 0 || version.since > sealed {
            return Err(invalid("block version outside its day or sealed epoch"));
        }
        if let Some((slot, history)) = rows.last_mut()
            && *slot == version.slot
        {
            history.write(version.since, version.row);
        } else {
            rows.push((version.slot, RowHistory::new(version.since, version.row)));
        }
    }
    Ok((
        GroupSummary::from_bounds(chunk.group_bounds(0..chunk.len())),
        rows,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_evicts_the_least_recently_used_group_by_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let file = BlockFile::pin(directory.path().join("cache.parquet"));
        let cache = BlockCache::default();
        let rows = Arc::new(Vec::new());
        cache.insert(&file, 0, rows.clone(), CACHE_BYTES / 2);
        cache.insert(&file, 1, rows.clone(), CACHE_BYTES / 2);
        assert!(cache.get(&file, 0).is_some());
        cache.insert(&file, 2, rows.clone(), CACHE_BYTES / 2);
        assert!(cache.get(&file, 1).is_none());
        assert!(cache.get(&file, 0).is_some());
        assert!(cache.get(&file, 2).is_some());
        cache.insert(&file, 3, rows, CACHE_BYTES + 1);
        assert!(cache.get(&file, 3).is_none());
    }
}
