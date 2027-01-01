//! Give the space that sealing frees back to the file system.
//!
//! DuckDB reuses free blocks but returns only those at the end of the file.
//! After a bulk import, sealing drops native tables of many gigabytes, while
//! the small tables it updates meanwhile are written behind them. One used
//! block at the end then keeps the whole file. Copying the tables that remain
//! moves them into the free blocks near the start, since DuckDB fills the
//! lowest first, and the next checkpoint cuts the rest of the file off.

use super::directory::Directory;
use super::{DuckStore, catalog, sql_identifier};
use crate::series::{Error, Result};
use crate::store::lock;
use duckdb::Connection;

/// The free space worth copying the remaining tables for.
pub(super) const LEAST_FREE: u64 = 1 << 30;

/// The most rows and bytes of payloads outside native tables to copy.
/// Publication and admission wait for that copy, which takes about a second
/// for this much.
const MOST_HELD_ROWS: u64 = 5_000_000;
const MOST_HELD_BYTES: u64 = 64 << 20;

/// The most requests that may wait in the log for that copy. A longer queue
/// is left to publish first.
const MOST_WAITING: u64 = 16;

/// How far a shrink has come. The maintenance writer owns it and copies one
/// table a turn, so that new work and an immediate stop wait for one table at
/// most. A flush or a draining close runs every turn before it returns.
#[derive(Default)]
pub(super) struct Progress {
    /// A seal has dropped a table since the last checkpoint, which alone
    /// turns its blocks into free ones.
    pub sealed: bool,
    /// The native tables still to copy, once one has begun.
    left: Option<Vec<String>>,
    /// The blocks of the file when it was last copied whole.
    tried: u64,
}

/// The catalog file at the last checkpoint.
struct Usage {
    blocks: u64,
    used_bytes: u64,
    free_bytes: u64,
}

fn usage(db: &Connection) -> Result<Usage> {
    db.query_row(
        "SELECT total_blocks, used_blocks * block_size, free_blocks * block_size
         FROM pragma_database_size() WHERE database_name = current_database()",
        [],
        |r| {
            Ok(Usage {
                blocks: r.get(0)?,
                used_bytes: r.get(1)?,
                free_bytes: r.get(2)?,
            })
        },
    )
    .map_err(Error::backend)
}

/// A table, also one with no rows: DuckDB keeps a little about each in its
/// metadata blocks, and one of those at the end holds the file as well.
struct Table {
    name: String,
    /// The statement that creates it, with its constraints.
    definition: String,
    rows: u64,
}

fn tables(db: &Connection) -> Result<Vec<Table>> {
    let mut found = db
        .prepare(
            "SELECT table_name, sql FROM duckdb_tables()
             WHERE database_name = current_database() AND schema_name = 'main'
               AND NOT temporary ORDER BY table_name",
        )
        .map_err(Error::backend)?
        .query_map([], |r| {
            Ok(Table {
                name: r.get(0)?,
                definition: r.get(1)?,
                rows: 0,
            })
        })
        .map_err(Error::backend)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(Error::backend)?;
    for table in &mut found {
        let sql = format!("SELECT count(*) FROM {}", sql_identifier(&table.name));
        table.rows = db
            .query_row(&sql, [], |r| r.get(0))
            .map_err(Error::backend)?;
    }
    Ok(found)
}

/// The rows of a table and a digest of them that ignores their order.
fn digest(db: &Connection, name: &str) -> Result<(u64, Option<u64>)> {
    db.query_row(
        &format!("SELECT count(*), bit_xor(hash(t)) FROM {name} t"),
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .map_err(Error::backend)
}

/// Replaces a table by a copy of itself in the caller's transaction.
fn copy(tx: &Connection, table: &Table) -> Result<()> {
    let name = sql_identifier(&table.name);
    let moved = sql_identifier(&format!("{}__moved", table.name));
    let columns = table
        .definition
        .strip_prefix("CREATE TABLE ")
        .and_then(|rest| rest.strip_prefix(&table.name).or(rest.strip_prefix(&name)))
        .filter(|rest| rest.starts_with('('))
        .ok_or_else(|| Error::Invalid(format!("unexpected definition of {}", table.name)))?;
    tx.execute_batch(&format!("CREATE TABLE {moved}{columns}"))
        .map_err(Error::backend)?;
    // DuckDB 2.0 can omit the rows of an INSERT that follows an empty one in
    // the same transaction (`end_previous` in settle.rs). Run no empty one,
    // and read the rows back: this drops the only copy of unsealed readings.
    if table.rows > 0 {
        tx.execute_batch(&format!("INSERT INTO {moved} SELECT * FROM {name}"))
            .map_err(Error::backend)?;
    }
    if digest(tx, &name)? != digest(tx, &moved)? {
        return Err(Error::Invalid(format!(
            "the copy of {} differs from it",
            table.name
        )));
    }
    tx.execute_batch(&format!(
        "DROP TABLE {name}; ALTER TABLE {moved} RENAME TO {name};"
    ))
    .map_err(Error::backend)
}

/// Whether the tables outside the native ones are small enough to copy while
/// publication and admission wait.
fn brief(db: &Connection) -> Result<bool> {
    let waiting: u64 = db
        .query_row(
            "SELECT accepted - applied FROM log_state, store_state",
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    // Counted first: the sum below reads the payloads of those waiting.
    if waiting > MOST_WAITING {
        return Ok(false);
    }
    let bytes: u64 = db
        .query_row(
            "SELECT (SELECT coalesce(sum(octet_length(payload)), 0) FROM log)
                  + (SELECT coalesce(sum(octet_length(bytes)), 0) FROM modules)
                  + (SELECT coalesce(sum(octet_length(bytes)), 0) FROM catalogs)",
            [],
            |r| r.get(0),
        )
        .map_err(Error::backend)?;
    let rows: u64 = tables(db)?
        .iter()
        .filter(|table| !catalog::valid_native(&table.name))
        .map(|table| table.rows)
        .sum();
    Ok(bytes <= MOST_HELD_BYTES && rows <= MOST_HELD_ROWS)
}

/// Frees the blocks of dropped tables, and then cuts those at the end of the
/// file off. Returns whether it did: DuckDB refuses while another
/// transaction is open.
fn checkpoint(db: &Connection) -> Result<bool> {
    for _ in 0..2 {
        match db.execute_batch("CHECKPOINT") {
            Err(e) if e.to_string().contains("Cannot CHECKPOINT") => return Ok(false),
            done => done.map_err(Error::backend)?,
        }
    }
    Ok(true)
}

impl DuckStore {
    /// Copies the remaining tables if that returns at least `least_free`
    /// bytes, and twice what it writes: one native table a call, and then
    /// all the others at once. Returns whether it did any work. The caller
    /// has nothing left to settle, seal or collect, and holds the directory.
    ///
    /// A snapshot opened before keeps reading the tables it began with, and
    /// keeps their blocks. The file then shrinks once it ends, with no second
    /// copy: the others are copied once for each size the file grows to.
    pub(super) fn shrink(&self, directory: &mut Directory, least_free: u64) -> Result<bool> {
        let Directory {
            db,
            shrink: progress,
            ..
        } = directory;
        if progress.sealed {
            // An idle store may not reach its next checkpoint for days.
            if !checkpoint(db)? {
                return Ok(false);
            }
            progress.sealed = false;
        }
        let before = usage(db)?;
        if before.blocks < progress.tried {
            progress.tried = 0;
        }
        // An import in progress defers its seals and will fill the space.
        let importing: bool = db
            .query_row("SELECT count(*) > 0 FROM pending_imports", [], |r| r.get(0))
            .map_err(Error::backend)?;
        if importing || before.free_bytes < least_free {
            progress.left = None;
            return Ok(false);
        }
        let Some(left) = &mut progress.left else {
            if before.blocks == progress.tried {
                // Copied already, but a snapshot held the old blocks.
                checkpoint(db)?;
                return Ok(false);
            }
            if before.free_bytes < before.used_bytes.saturating_mul(2) || !brief(db)? {
                return Ok(false);
            }
            let native = tables(db)?.into_iter().map(|table| table.name);
            progress.left = Some(native.filter(|t| catalog::valid_native(t)).collect());
            return Ok(true);
        };
        if let Some(name) = left.pop() {
            // Only this writer changes native tables, so publication
            // continues. One sealed or retired since then is gone.
            if let Some(table) = tables(db)?.iter().find(|table| table.name == name) {
                let tx = db.unchecked_transaction().map_err(Error::backend)?;
                copy(&tx, table)?;
                self.hooks.at("shrink.native").map_err(Error::backend)?;
                tx.commit().map_err(Error::backend)?;
            }
            return Ok(true);
        }
        // The other tables also change with each publication and admission,
        // which may have filled them since the first look.
        let _owner = lock(&self.owner);
        let _logger = lock(&self.logger);
        if !brief(db)? {
            return Ok(false);
        }
        progress.left = None;
        progress.tried = before.blocks;
        let tx = db.unchecked_transaction().map_err(Error::backend)?;
        for table in tables(&tx)?
            .iter()
            .filter(|table| !catalog::valid_native(&table.name))
        {
            copy(&tx, table)?;
        }
        self.hooks.at("shrink.others").map_err(Error::backend)?;
        tx.commit().map_err(Error::backend)?;
        checkpoint(db)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Interval;
    use crate::series::view::apply_and_publish;
    use crate::series::{Op, Store, StreamId, StreamInfo, StreamKind, Value, Version};
    use crate::store::{DAY, Hooks, Options, PARTITION_ORIGIN, StoragePolicy, Upkeep};
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    const STREAMS: u32 = 4;
    const SPANS: i64 = 8;
    /// Enough that a native table holds more than one row group.
    const PER_SPAN: i64 = 40_000;

    /// Spans of a day, the last of which is too young to seal. `failing`
    /// makes the named phase fail.
    fn open(path: &Path, failing: Option<&'static str>) -> DuckStore {
        let options = Options {
            storage: StoragePolicy {
                partition_interval: DAY,
                seal_after: Some(0),
                stream_groups: 2,
                ..StoragePolicy::default()
            },
            hooks: Hooks::new(
                Arc::new(|| PARTITION_ORIGIN + SPANS * DAY - 1),
                Arc::new(move |phase| match failing {
                    Some(f) if f == phase => Err(std::io::Error::other("injected")),
                    _ => Ok(()),
                }),
            ),
            retention: None,
            ..Options::default()
        };
        DuckStore::open(path, &options).unwrap()
    }

    /// Readings that do not compress, so that the tables take space.
    fn puts(span: i64, step: i64, salt: u64) -> Vec<Op> {
        let mut state = 0x9e37_79b9_7f4a_7c15 ^ salt ^ span as u64;
        (0..STREAMS)
            .flat_map(|s| (0..PER_SPAN).step_by(step as usize).map(move |i| (s, i)))
            .map(|(s, i)| {
                state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
                Op::Put {
                    stream: StreamId(s),
                    time: PARTITION_ORIGIN + span * DAY + i * 1_000_000_007,
                    value: if i % 97 == 0 {
                        Value::Text(format!("fault {i}"))
                    } else {
                        Value::Number((state >> 11) as f64)
                    },
                }
            })
            .collect()
    }

    fn settle(store: &DuckStore) {
        while store
            .maintain_once(store.published().unwrap(), false)
            .unwrap()
        {}
    }

    /// An import of every span, sealed but for the last, and reopened.
    fn loaded(path: &Path, failing: Option<&'static str>) -> DuckStore {
        let store = importing(path);
        seal(&store);
        drop(store);
        open(path, failing)
    }

    /// Every span loaded and none sealed yet. Some readings of the last are
    /// corrected, so that native, history and catalog tables all hold rows.
    fn importing(path: &Path) -> DuckStore {
        let store = open(path, None);
        let streams: Vec<StreamInfo> = (0..STREAMS)
            .map(|i| StreamInfo {
                id: StreamId(i),
                name: format!("s{i}"),
                kind: StreamKind::Source,
            })
            .collect();
        store
            .begin_import(StreamKind::Source, Interval::ALL)
            .unwrap();
        for span in 0..SPANS {
            let new = if span == 0 { &streams[..] } else { &[] };
            apply_and_publish(&store, new, &puts(span, 1, 0)).unwrap();
        }
        apply_and_publish(&store, &[], &puts(SPANS - 1, 50, 1)).unwrap();
        settle(&store);
        assert_eq!(store.physical().unwrap().sealed_files, 0);
        // A load of this size stays in the write-ahead log. A real one is
        // checkpointed many times before it seals.
        lock(&store.directory)
            .db
            .execute_batch("CHECKPOINT")
            .unwrap();
        store
    }

    /// Ends the import, which seals every span but the last.
    fn seal(store: &DuckStore) {
        store
            .advance_import(StreamKind::Source, Interval::ALL.end)
            .unwrap();
        settle(store);
        assert_eq!(
            store.physical().unwrap().sealed_files as i64,
            (SPANS - 1) * 2
        );
    }

    fn all(store: &DuckStore) -> Vec<Version> {
        let through = store.published().unwrap();
        store.versions(through, None, Interval::ALL, None).unwrap()
    }

    fn definitions(store: &DuckStore) -> Vec<(String, String)> {
        let conn = store.reader().unwrap();
        conn.prepare("SELECT table_name, sql FROM duckdb_tables() WHERE NOT temporary ORDER BY 1")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    }

    fn step(store: &DuckStore) -> Result<bool> {
        store.shrink(&mut lock(&store.directory), 0)
    }

    /// Every step, and whether there was any.
    fn shrink(store: &DuckStore) -> Result<bool> {
        let mut any = false;
        while step(store)? {
            any = true;
        }
        Ok(any)
    }

    fn blocks(store: &DuckStore) -> u64 {
        usage(&lock(&store.directory).db).unwrap().blocks
    }

    #[test]
    fn sealed_space_returns_to_the_file_system() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("store");
        let store = loaded(&path, None);
        let file = path.join("catalog.duckdb");
        let (before, held, tables) = (all(&store), blocks(&store), definitions(&store));
        let size = file.metadata().unwrap().len();
        assert!(shrink(&store).unwrap());
        assert_eq!(all(&store), before);
        assert_eq!(definitions(&store), tables);
        assert!(blocks(&store) * 2 < held, "{held} to {}", blocks(&store));
        assert!(file.metadata().unwrap().len() * 3 < size * 2);
        // Nothing is left to return.
        assert!(!shrink(&store).unwrap());

        // The copies take corrections, settlement and a reopened store.
        apply_and_publish(&store, &[], &puts(SPANS - 1, 3, 2)).unwrap();
        apply_and_publish(&store, &[], &puts(1, 7, 3)).unwrap();
        settle(&store);
        let after = all(&store);
        assert_ne!(after, before);
        drop(store);
        let store = open(&path, None);
        assert_eq!(all(&store), after);
        assert_eq!(definitions(&store).len(), tables.len());
    }

    /// Requests waiting in the log can carry far more than the tables do. The
    /// last step looks again, as they may have arrived since the first.
    #[test]
    fn a_long_queue_publishes_first() {
        use crate::series::{Changes, Entry, Publication, Request, RequestId, Row, Sequence};

        let parent = tempfile::tempdir().unwrap();
        let store = loaded(&parent.path().join("store"), None);
        let send = |from: u64, n: u64| {
            let entries: Vec<Entry> = (from..from + n)
                .map(|i| {
                    let row = Row {
                        stream: "s0".into(),
                        time: i as i64,
                        value: Some(Value::Number(1.0)),
                    };
                    let request = Request::Write {
                        deletes: Vec::new(),
                        rows: vec![row],
                    };
                    Entry::new(RequestId::new("test", format!("r{i}")), request).unwrap()
                })
                .collect();
            store.append(&entries, &[], &[], 1000).unwrap();
        };
        let publish = |through: Sequence| {
            let epoch = store.published().unwrap();
            let changes = Changes::new(epoch);
            let publication = Publication::new(&[], &changes).through(through);
            store.publish(epoch + 1, &publication).unwrap();
        };
        let held = blocks(&store);
        send(1, MOST_WAITING + 1);
        assert!(!step(&store).unwrap());
        publish(1);
        // The first step only decides, and the second copies the one native
        // table there is.
        assert!(step(&store).unwrap());
        assert!(step(&store).unwrap());
        send(MOST_WAITING + 2, 1);
        assert!(!step(&store).unwrap());
        assert_eq!(blocks(&store), held);
        publish(2);
        let waiting = store.pending(2, 100).unwrap();
        assert_eq!(waiting.len() as u64, MOST_WAITING);
        assert!(step(&store).unwrap());
        assert!(blocks(&store) < held);
        assert_eq!(store.pending(2, 100).unwrap(), waiting);
        assert!(!step(&store).unwrap());
    }

    /// The space of dropped tables counts as free only after a checkpoint,
    /// which must not wait for a restart or for much more to be written.
    #[test]
    fn a_seal_is_followed_without_a_restart() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("store");
        let store = importing(&path);
        let file = path.join("catalog.duckdb");
        let before = all(&store);
        // This snapshot still needs the tables the seals are about to drop.
        let reader = store.reader().unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let spans = "SELECT count(*) FROM spans";
        let _: u64 = reader.query_row(spans, [], |r| r.get(0)).unwrap();
        seal(&store);
        assert!(!shrink(&store).unwrap());
        let size = file.metadata().unwrap().len();
        reader.execute_batch("COMMIT").unwrap();
        assert!(shrink(&store).unwrap());
        assert_eq!(all(&store), before);
        assert!(file.metadata().unwrap().len() * 2 < size);
    }

    /// Small stores, and stores still loading, are left alone.
    #[test]
    fn little_space_or_an_open_import_is_not_worth_a_copy() {
        let parent = tempfile::tempdir().unwrap();
        let store = loaded(&parent.path().join("store"), None);
        let held = blocks(&store);
        assert!(
            !store
                .shrink(&mut lock(&store.directory), LEAST_FREE)
                .unwrap()
        );
        store
            .begin_import(StreamKind::Source, Interval::ALL)
            .unwrap();
        assert!(!shrink(&store).unwrap());
        assert_eq!(blocks(&store), held);
    }

    /// A reader keeps its snapshot, and the file shrinks once it is done,
    /// with no second copy.
    #[test]
    fn an_open_snapshot_only_delays_the_shrink() {
        let parent = tempfile::tempdir().unwrap();
        let store = loaded(&parent.path().join("store"), None);
        let held = blocks(&store);
        let native: String = store
            .reader()
            .unwrap()
            .query_row(
                "SELECT native_table FROM spans WHERE native_table IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let count = |conn: &Connection| -> u64 {
            conn.query_row(&format!("SELECT count(*) FROM {native}"), [], |r| r.get(0))
                .unwrap()
        };
        let reader = store.reader().unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let rows = count(&reader);
        assert!(shrink(&store).unwrap());
        assert_eq!(count(&reader), rows);
        assert_eq!(blocks(&store), held);
        assert!(!shrink(&store).unwrap());
        reader.execute_batch("COMMIT").unwrap();
        // No table is copied again, but the file is cut.
        assert!(!shrink(&store).unwrap());
        assert!(blocks(&store) * 2 < held);
        assert_eq!(count(&reader), rows);
    }

    /// A failure rolls that copy back, is reported once, and leaves a store
    /// that works.
    #[test]
    fn a_failed_copy_changes_nothing() {
        for phase in ["shrink.native", "shrink.others"] {
            let parent = tempfile::tempdir().unwrap();
            let path = parent.path().join("store");
            let store = loaded(&path, Some(phase));
            let (before, tables) = (all(&store), definitions(&store));
            // A table that failed is passed over. It is tried again only if
            // the file became smaller without it, so this ends.
            let mut failures = 0;
            loop {
                match shrink(&store) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => {
                        assert!(e.to_string().contains("injected"), "{e}");
                        failures += 1;
                        assert!(failures < 5, "{phase} repeats");
                    }
                }
                assert_eq!(all(&store), before);
                assert_eq!(definitions(&store), tables);
            }
            assert!(failures > 0);
            apply_and_publish(&store, &[], &puts(SPANS - 1, 9, 4)).unwrap();
            let after = all(&store);
            drop(store);
            let store = open(&path, None);
            assert_eq!(all(&store), after);
            assert!(shrink(&store).unwrap());
            assert_eq!(all(&store), after);
        }
    }

    /// Publication and reads continue on other threads meanwhile.
    #[test]
    fn publication_and_reads_run_beside_the_copy() {
        let parent = tempfile::tempdir().unwrap();
        let store = loaded(&parent.path().join("store"), None);
        let first = store.published().unwrap();
        let before = all(&store);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let publisher = scope.spawn(|| {
                let mut epochs = 0;
                while !done.load(Ordering::Acquire) || epochs < 5 {
                    let ops = puts(SPANS - 1, 200, 10 + epochs);
                    apply_and_publish(&store, &[], &ops).unwrap();
                    epochs += 1;
                }
                epochs
            });
            let reader = scope.spawn(|| {
                let mut reads = 0;
                while !done.load(Ordering::Acquire) || reads < 3 {
                    let seen = store.versions(first, None, Interval::ALL, None).unwrap();
                    assert_eq!(seen.len(), before.len());
                    reads += 1;
                }
            });
            // Stop the threads before looking at the result, or a failure
            // would leave them running and the scope waiting.
            let shrunk = shrink(&store);
            done.store(true, Ordering::Release);
            assert!(shrunk.unwrap());
            assert_eq!(
                first + publisher.join().unwrap(),
                store.published().unwrap()
            );
            reader.join().unwrap();
        });
        settle(&store);
        assert!(all(&store).len() > before.len());
    }
}
