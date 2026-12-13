//! A DuckDB snapshot keeps old manifest rows readable, but cannot keep the
//! files they name on disk. Readers pin their snapshot's physical generation
//! before a swap can retire it. The maintenance writer durably queues retired
//! paths with the swap and unlinks them only after all older pins drain.

use super::segments::{self, PreparedSet};
use crate::series::{Error, Result, StreamKind};
use crate::store::{Gate, Hooks, lock};
use duckdb::{Connection, Transaction, params_from_iter};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// All connections of one exclusively owned directory share this gate.
#[derive(Clone, Default)]
pub(super) struct Generations(Arc<State>);

#[derive(Default)]
struct State {
    gate: Gate,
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
    /// Hold the gate from before BEGIN until registration so even a
    /// connection that fixes its snapshot at BEGIN cannot miss a swap.
    pub(super) fn snapshot<'a>(
        &self,
        db: &'a mut Connection,
        hooks: &Hooks,
    ) -> Result<Snapshot<'a>> {
        let _gate = self.0.gate.read();
        let tx = db.transaction().map_err(Error::backend)?;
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
        expected_ids: &[String],
        prepared: &PreparedSet,
        hooks: &Hooks,
        apply: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<u64> {
        let _gate = self.0.gate.write();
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
                params_from_iter(expected_ids),
            )
            .map_err(Error::backend)?;
        }
        segments::install(&tx, expected_ids, prepared, next)?;
        hooks.at("swap.index").map_err(Error::backend)?;
        apply(&tx)?;
        tx.execute("UPDATE upkeep_state SET generation=?", [next])
            .map_err(Error::backend)?;
        hooks.at("swap.before_commit").map_err(Error::backend)?;
        // On an ambiguous commit outcome neither set may be unlinked based
        // on our assumptions. Collection always rereads the durable queue.
        tx.commit().map_err(Error::backend)?;
        drop(_gate);
        let _ = hooks.at("swap.committed");
        Ok(next)
    }

    /// Run on the maintenance writer, outside a transaction. A file retired
    /// at V could still be referenced at V-2 or earlier. After taking this
    /// snapshot of eligible paths, later readers can only pin newer views.
    pub(super) fn collect(&self, db: &Connection, root: &Path, hooks: &Hooks) -> Result<usize> {
        let candidates = {
            let _gate = self.0.gate.write();
            let current = current(db)?;
            let cutoff = lock(&self.0.readers)
                .keys()
                .next()
                .copied()
                .unwrap_or(current)
                .min(current);
            let mut statement = db
                .prepare(
                    "SELECT r.file_id, r.path, r.kind FROM retired_segments r
                 WHERE r.retired_at > 0 AND r.retired_at <= ?
                   AND NOT EXISTS (SELECT 1 FROM segments s
                                   WHERE s.file_id=r.file_id OR s.path=r.path)
                 ORDER BY r.retired_at, r.file_id",
                )
                .map_err(Error::backend)?;
            statement
                .query_map([cutoff], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })
                .map_err(Error::backend)?
                .collect::<duckdb::Result<Vec<_>>>()
                .map_err(Error::backend)?
        };
        // The single maintenance writer and unique names keep this set
        // retired while the gate is open. No engine lock spans file I/O.
        for (id, path, kind) in &candidates {
            let kind = StreamKind::parse(kind)?;
            hooks.at("gc.before_unlink").map_err(Error::backend)?;
            match segments::checked_path(root, id, path, kind) {
                Ok(checked) => fs::remove_file(checked).map_err(Error::backend)?,
                // A crash can leave the queue entry in place after unlink.
                Err(error) if missing(&error) => (),
                Err(error) => return Err(error),
            }
            hooks.at("gc.unlinked").map_err(Error::backend)?;
            let full = root.join(path);
            File::open(full.parent().expect("checked segment parent"))
                .and_then(|dir| dir.sync_all())
                .map_err(Error::backend)?;
            db.execute("DELETE FROM retired_segments WHERE file_id=?", [id])
                .map_err(Error::backend)?;
        }
        Ok(candidates.len())
    }
}

/// Follow backend wrappers to distinguish an already unlinked path from
/// corruption, permissions errors or a malformed manifest entry.
fn missing(error: &Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            return io.kind() == std::io::ErrorKind::NotFound;
        }
        source = cause.source();
    }
    false
}
