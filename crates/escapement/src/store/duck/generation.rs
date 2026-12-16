//! A DuckDB snapshot keeps old manifest rows readable, but cannot keep the
//! files they name on disk. Readers pin their snapshot's physical generation
//! before a swap can retire it. The maintenance writer durably queues retired
//! paths with the swap and unlinks them only after all older pins drain.

use super::recovery::{self, Retirement};
use super::segments::{self, PreparedSet};
use crate::series::{Error, Result, StreamKind};
use crate::store::{Gate, Hooks, UpkeepStats, lock};
use duckdb::{Connection, Transaction, params, params_from_iter};
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[cfg(test)]
mod tests;

/// All connections of one exclusively owned directory share this gate.
#[derive(Clone, Default)]
pub(super) struct Generations(Arc<State>);

#[derive(Default)]
struct State {
    gate: Gate,
    stats: Mutex<UpkeepStats>,
    readers: Mutex<BTreeMap<u64, usize>>,
}

/// One registration for a read, including a reader running on a stream worker.
/// Keep this alive until the transaction and all consumers of its files end.
#[must_use]
pub(super) struct Pin {
    owner: Generations,
    generation: u64,
}

impl Drop for Pin {
    fn drop(&mut self) {
        // A swap never waits for old readers to finish. Releasing a pin
        // requires only the map mutex, even if a swap is publishing.
        let mut readers = lock(&self.owner.0.readers);
        let count = readers
            .get_mut(&self.generation)
            .expect("registered file pin");
        *count -= 1;
        if *count == 0 {
            readers.remove(&self.generation);
        }
    }
}

/// Read the authoritative generation in this connection's current snapshot.
fn current(db: &Connection) -> Result<u64> {
    db.query_row("SELECT generation FROM upkeep_state", [], |row| row.get(0))
        .map_err(Error::backend)
}

/// Drop the transaction before unregistering the generation. A caller
/// cannot extract the pin or replace it with a later generation.
pub(super) struct Snapshot<'a> {
    tx: Transaction<'a>,
    pin: Pin,
}

impl std::ops::Deref for Snapshot<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.tx
    }
}

impl Snapshot<'_> {
    /// The generation to compare at publication after preparing replacements.
    pub(super) fn generation(&self) -> u64 {
        self.pin.generation
    }

    /// Preserve temporary staging tables for the subsequent swap.
    pub(super) fn finish(self) -> Result<()> {
        self.tx.commit().map_err(Error::backend)
    }
}

impl Generations {
    /// Only the serialized maintenance writer updates these counters.
    /// Keep the stats lock independent of the generation gate and file I/O.
    pub(super) fn stats(&self) -> std::sync::MutexGuard<'_, UpkeepStats> {
        lock(&self.0.stats)
    }

    /// Hold the gate from before BEGIN until registration so even a
    /// connection that fixes its snapshot at BEGIN cannot miss a swap.
    pub(super) fn snapshot<'a>(&self, db: &'a Connection, hooks: &Hooks) -> Result<Snapshot<'a>> {
        let _gate = self.0.gate.read();
        let tx = db.unchecked_transaction().map_err(Error::backend)?;
        let generation = current(&tx)?;
        hooks.at("read.snapshot").map_err(Error::backend)?;
        *lock(&self.0.readers).entry(generation).or_default() += 1;
        Ok(Snapshot {
            tx,
            pin: Pin {
                owner: self.clone(),
                generation,
            },
        })
    }

    /// Publish pre-synced output and retire exactly the expected inputs.
    /// The caller serializes maintenance and stages all heavy work first.
    /// Its callback validates logical preconditions and updates S, history
    /// and log rows in this transaction without taking any engine lock.
    pub(super) fn swap(
        &self,
        db: &mut Connection,
        expected_v: u64,
        retiring: &[Retirement],
        prepared: &PreparedSet,
        hooks: &Hooks,
        apply: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<u64> {
        // The maintenance writer still owns all file changes. Keep the
        // final filesystem checks outside the reader registration gate.
        prepared.validate_files()?;
        let mut expected_ids = Vec::with_capacity(retiring.len());
        for old in retiring {
            if !recovery::same_file(Path::new(&old.path), &old.token)? {
                return Err(Error::Conflict(format!(
                    "retiring segment changed at {}",
                    old.path
                )));
            }
            expected_ids.push(old.id.clone());
        }
        let waiting = Instant::now();
        let gate = self.0.gate.write();
        let acquired = Instant::now();
        let tx = db.transaction().map_err(Error::backend)?;
        let version = current(&tx)?;
        if version != expected_v {
            return Err(Error::Conflict(format!(
                "stale segment generation {expected_v}, current is {version}"
            )));
        }
        let next = version
            .checked_add(1)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or_else(|| Error::Invalid("segment generations exhausted".into()))?;
        if !expected_ids.is_empty() {
            // Queue the original relative paths before install removes their
            // manifest rows. A failed install rolls back this insertion too.
            let marks = vec!["?"; expected_ids.len()].join(",");
            tx.execute(
                &format!(
                    "INSERT INTO retired_segments(file_id, path, kind, retired_at)
                    SELECT file_id, path, kind, {next} FROM segments WHERE file_id IN ({marks})"
                ),
                params_from_iter(&expected_ids),
            )
            .map_err(Error::backend)?;
            // Pair every retirement with its original file identity. The
            // orphan collector excludes these IDs even while a pin delays GC.
            let mut journal = tx.appender("staged_segments").map_err(Error::backend)?;
            for old in retiring {
                journal
                    .append_row(params![old.id, old.kind.as_str(), old.token])
                    .map_err(Error::backend)?;
            }
            journal.flush().map_err(Error::backend)?;
        }
        segments::install(&tx, &expected_ids, prepared, next)?;
        hooks.at("swap.index").map_err(Error::backend)?;
        apply(&tx)?;
        tx.execute("UPDATE upkeep_state SET generation=?", [next])
            .map_err(Error::backend)?;
        hooks.at("swap.before_commit").map_err(Error::backend)?;
        // On an ambiguous commit outcome neither set may be unlinked based
        // on our assumptions. Collection always rereads the durable queue.
        tx.commit().map_err(Error::backend)?;
        drop(gate);
        let held = acquired.elapsed().as_nanos() as u64;
        // Count the footer metadata only once the manifest is durable.
        // No extra scan or filesystem call is needed to measure rewrites.
        {
            let mut stats = self.stats();
            stats.swaps += 1;
            stats.swap_wait_ns += (acquired - waiting).as_nanos() as u64;
            stats.swap_hold_ns += held;
            stats.max_swap_hold_ns = stats.max_swap_hold_ns.max(held);
            let mut bytes = 0;
            for file in prepared.files() {
                stats.parquet_rows += file.n as u64;
                bytes += file.bytes as u64;
                stats.max_group_rows = stats.max_group_rows.max(file.n as u64);
            }
            stats.parquet_bytes += bytes;
            stats.max_swap_bytes = stats.max_swap_bytes.max(bytes);
        }
        let _ = hooks.at("swap.committed");
        Ok(next)
    }

    /// Enough to collect two spans of both kinds at the default grouping.
    /// Each maintenance turn bounds its unlink count even after a long pin.
    pub(super) const GC_BATCH: usize = 32;

    /// Startup and explicit collection drain all eligible files. Automatic
    /// maintenance yields between batches to check for shutdown and work.
    pub(super) fn collect(&self, db: &Connection, root: &Path, hooks: &Hooks) -> Result<usize> {
        let mut total = 0;
        loop {
            let removed = self.collect_batch(db, root, hooks)?;
            total += removed;
            if removed < Self::GC_BATCH {
                return Ok(total);
            }
        }
    }

    /// Run on the sole maintenance writer outside a transaction. The
    /// generation and manifest cannot change here. Avoid the gate and
    /// manifest lookup entirely on native-only cuts with no retirements.
    pub(super) fn collect_batch(
        &self,
        db: &Connection,
        root: &Path,
        hooks: &Hooks,
    ) -> Result<usize> {
        let (current, first): (u64, Option<u64>) = db
            .query_row(
                "SELECT generation, (SELECT min(retired_at) FROM retired_segments) FROM upkeep_state",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(Error::backend)?;
        let Some(first) = first else {
            return Ok(0);
        };
        // A file retired at V can still be used by any older reader.
        // Finish in-flight registrations before sampling the oldest pin.
        // Later readers can only pin the current view, so neither the
        // manifest check nor file I/O needs to block their registration.
        let cutoff = {
            let _gate = self.0.gate.write();
            lock(&self.0.readers)
                .keys()
                .next()
                .copied()
                .unwrap_or(current)
                .min(current)
        };
        if first > cutoff {
            return Ok(0);
        }
        let candidates = {
            let mut statement = db
                .prepare(
                    "SELECT r.file_id, r.path, r.kind, t.identity FROM retired_segments r
                 LEFT JOIN staged_segments t ON r.file_id=t.file_id AND r.kind=t.kind
                 WHERE r.retired_at > 0 AND r.retired_at <= ?
                   AND NOT EXISTS (SELECT 1 FROM segments s WHERE s.file_id=r.file_id)
                   AND NOT EXISTS (SELECT 1 FROM segments s WHERE s.path=r.path)
                 ORDER BY r.retired_at, r.file_id LIMIT ?",
                )
                .map_err(Error::backend)?;
            statement
                .query_map([cutoff, Self::GC_BATCH as u64], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                })
                .map_err(Error::backend)?
                .collect::<duckdb::Result<Vec<_>>>()
                .map_err(Error::backend)?
        };
        if candidates.is_empty() {
            return Ok(0);
        }
        // Sync each affected directory once before forgetting any tickets.
        // Failed batches leave the complete queue intact. A retry accepts
        // missing leaves and repeats the directory barriers for them too.
        let mut parents = std::collections::BTreeSet::new();
        for (id, path, kind, token) in &candidates {
            let kind = StreamKind::parse(kind)?;
            let full = segments::segment_path(root, id, path, kind)?;
            // Earlier layout 10 builds queued only filenames. Drain those
            // rows without touching any bytes whose identity is unknown.
            let Some(token) = token else { continue };
            hooks.at("gc.before_unlink").map_err(Error::backend)?;
            recovery::unlink_owned(root, &full, token)?;
            hooks.at("gc.unlinked").map_err(Error::backend)?;
            parents.insert(segments::directory(kind));
        }
        for parent in parents {
            File::open(root.join(parent))
                .and_then(|dir| dir.sync_all())
                .map_err(Error::backend)?;
        }
        hooks.at("gc.dir_synced").map_err(Error::backend)?;
        let marks = vec!["?"; candidates.len()].join(",");
        // A leftover identity without its retirement barrier would look
        // like an orphan on restart. Forget both rows in one transaction.
        let tx = db.unchecked_transaction().map_err(Error::backend)?;
        for table in ["staged_segments", "retired_segments"] {
            let removed = tx
                .execute(
                    &format!("DELETE FROM {table} WHERE file_id IN ({marks})"),
                    params_from_iter(candidates.iter().map(|(id, _, _, _)| id)),
                )
                .map_err(Error::backend)?;
            if table == "retired_segments" && removed != candidates.len() {
                return Err(Error::Conflict("retired segment set changed".into()));
            }
        }
        tx.commit().map_err(Error::backend)?;
        Ok(candidates.len())
    }
}
