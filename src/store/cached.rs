//! Durable private refresh results. Only a logged request can publish them.
use super::{
    archive::{BlockSummary, SealedBlock},
    seal,
    stage::Staging,
};
use crate::{
    CachedPublication, CachedRun, CachedState, Error, Executor, Limits, Result, Snapshot, invalid,
    scheduler,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{BufReader, BufWriter, ErrorKind, Write},
    path::{Path, PathBuf},
};

#[derive(Deserialize, Serialize)]
struct Manifest {
    run: CachedRun,
    blocks: Vec<ManifestBlock>,
}

#[derive(Deserialize, Serialize)]
struct ManifestBlock {
    stream: String,
    day: i64,
    file: String,
    summary: BlockSummary,
}

fn root(blocks: &Path) -> PathBuf {
    blocks.join("refresh")
}

pub(crate) fn managed_run(id: &str) -> bool {
    id.strip_prefix("run-")
        .is_some_and(|id| id.len() == 16 && id.bytes().all(|b| b.is_ascii_alphanumeric()))
}

fn manifest(blocks: &Path, id: &str) -> Result<Manifest> {
    if !managed_run(id) {
        return Err(invalid("invalid cached refresh identity"));
    }
    Ok(serde_json::from_reader(BufReader::new(File::open(
        root(blocks).join(id).join("manifest.json"),
    )?))?)
}

fn current(snapshot: &Snapshot, run: &CachedRun) -> bool {
    run.generation <= run.input_epoch
        && run.input_epoch <= snapshot.epoch
        && snapshot.cached.get(&run.operator).is_some_and(|state| {
            state.generation == run.generation
                && state.published.as_ref().is_none_or(|published| {
                    published.generation != run.generation
                        || published.input_epoch < run.input_epoch
                })
        })
}

pub(crate) fn activate(old: &Snapshot, candidate: &mut Snapshot) {
    candidate.cached = candidate
        .plan
        .iter()
        .flat_map(|plan| &plan.operators)
        .filter(|operator| operator.cached.is_some())
        .map(|operator| {
            let previous = old.cached.get(&operator.id);
            let prior = old
                .plan
                .iter()
                .flat_map(|plan| &plan.operators)
                .find(|op| op.id == operator.id);
            let generation = previous
                .filter(|_| prior == Some(operator))
                .map_or(candidate.epoch, |state| state.generation);
            let published = previous
                .and_then(|state| state.published.clone())
                .filter(|_| {
                    prior.is_some_and(|op| {
                        op.outputs
                            .values()
                            .any(|s| operator.outputs.values().any(|new| new == s))
                    })
                });
            (
                operator.id.clone(),
                CachedState {
                    generation,
                    published,
                },
            )
        })
        .collect();
}

/// Keep a committed pending run, or a completed run whose request has yet
/// to be admitted. Incomplete and superseded runs are reclaimable.
pub(super) fn recover(blocks: &Path, snapshot: &Snapshot, pending: Option<&str>) -> Result<()> {
    if let Some(id) = pending {
        manifest(blocks, id)?;
    }
    ready_except(blocks, snapshot, pending).map(|_| ())
}

pub(crate) fn ready(blocks: &Path, snapshot: &Snapshot) -> Result<Option<String>> {
    ready_except(blocks, snapshot, None)
}

fn ready_except(
    blocks: &Path,
    snapshot: &Snapshot,
    pending: Option<&str>,
) -> Result<Option<String>> {
    let directory = root(blocks);
    let entries = match directory.read_dir() {
        Ok(entries) => entries,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    let mut ready = None;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name.to_str().filter(|id| managed_run(id)) else {
            continue;
        };
        if !entry.file_type()?.is_dir() || pending == Some(id) {
            continue;
        }
        let complete = match manifest(blocks, id) {
            Ok(manifest) => current(snapshot, &manifest.run),
            Err(Error::Io(error)) if error.kind() == ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        if complete && pending.is_none() && ready.is_none() {
            ready = Some(id.to_owned());
        } else {
            remove(blocks, id)?;
        }
    }
    Ok(ready)
}

pub(crate) fn remove(blocks: &Path, id: &str) -> Result<()> {
    if !managed_run(id) {
        return Err(invalid("invalid cached refresh identity"));
    }
    match fs::remove_dir_all(root(blocks).join(id)) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => {
            result?;
            super::archive::prune_leases();
            Ok(())
        }
    }
}

pub(crate) fn compute(
    staging: &Staging,
    snapshot: &Snapshot,
    index: usize,
    run: CachedRun,
    executor: &dyn Executor,
    limits: &Limits,
) -> Result<String> {
    staging.prepare()?;
    let directory = root(&staging.directory);
    seal::ensure_directory(&directory)?;
    let private = tempfile::Builder::new()
        .prefix("run-")
        .rand_bytes(16)
        .tempdir_in(&directory)?;
    let mut files = scheduler::rebuild::refresh(
        snapshot,
        index,
        executor,
        limits,
        &Staging {
            directory: private.path().to_owned(),
            cache: staging.cache.clone(),
        },
    )?;
    if files
        .iter()
        .map(|block| block.summary.live_rows)
        .sum::<usize>()
        > limits.max_output_rows
    {
        return Err(Error::Capacity("cached refresh publication rows".into()));
    }
    let blocks = files
        .iter_mut()
        .map(|block| {
            block.file.disable_cleanup(true);
            ManifestBlock {
                stream: block.stream.clone(),
                day: block.day,
                file: block
                    .file
                    .file_name()
                    .and_then(|name| name.to_str())
                    .expect("managed block path")
                    .to_owned(),
                summary: block.summary.clone(),
            }
        })
        .collect();
    let table = private.path().join("manifest.tmp");
    let file = File::create(&table)?;
    let mut writer = BufWriter::new(&file);
    serde_json::to_writer(&mut writer, &Manifest { run, blocks })?;
    writer.flush()?;
    file.sync_all()?;
    fs::rename(&table, private.path().join("manifest.json"))?;
    File::open(private.path())?.sync_all()?;
    File::open(directory)?.sync_all()?;
    let id = private
        .path()
        .file_name()
        .and_then(|name| name.to_str())
        .expect("managed run path")
        .to_owned();
    let _ = private.keep();
    Ok(id)
}

/// The foreground epoch compares the replacement with its own current
/// outputs, so revisions and consumer invalidation use the publication cut.
pub(crate) fn apply(
    staging: &Staging,
    id: &str,
    candidate: &mut Snapshot,
    delta: &mut scheduler::Delta,
) -> Result<bool> {
    let Manifest { run, blocks } = manifest(&staging.directory, id)?;
    if !current(candidate, &run) {
        return Ok(false);
    }
    let op = candidate
        .plan
        .iter()
        .flat_map(|plan| &plan.operators)
        .find(|op| op.id == run.operator && op.cached.is_some())
        .expect("active cached operator");
    let outputs: BTreeSet<_> = op.outputs.values().cloned().collect();
    let mut replacement = Snapshot {
        epoch: run.input_epoch,
        ..Snapshot::default()
    };
    let mut seen = BTreeSet::new();
    for block in blocks {
        if !seal::managed_block(&block.file)
            || !outputs.contains(&block.stream)
            || !seen.insert((block.stream.clone(), block.day))
            || block.summary.first_epoch != run.input_epoch
        {
            return Err(invalid("invalid cached refresh block"));
        }
        block.summary.check(block.day, run.input_epoch)?;
        let file = root(&staging.directory).join(id).join(&block.file);
        replacement
            .streams
            .entry(block.stream)
            .or_default()
            .add_sealed(
                block.day,
                SealedBlock::new(file, staging.cache.clone(), block.day, block.summary),
            );
    }
    let before = candidate.clone();
    for stream in outputs {
        for slot in before.slots(&stream, None, None) {
            let slot = slot?;
            if replacement
                .row_at(&stream, slot, run.input_epoch)?
                .is_none()
            {
                let key = crate::Key::at(&stream, slot);
                candidate.delete(&key)?;
                scheduler::record(delta, &key);
            }
        }
        for row in replacement.range(&stream, None, None) {
            let mut row = row?;
            if before
                .row(&row.key)?
                .is_none_or(|previous| previous.data != row.data)
            {
                row.revision = candidate.epoch;
                scheduler::record(delta, &row.key);
                candidate.put(row)?;
            }
        }
    }
    candidate
        .cached
        .get_mut(&run.operator)
        .expect("active cached state")
        .published = Some(CachedPublication {
        generation: run.generation,
        input_epoch: run.input_epoch,
        epoch: candidate.epoch,
    });
    Ok(true)
}
