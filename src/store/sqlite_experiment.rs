//! Private storage experiment for two streams with one slot apiece.
//! Admission, evaluation and publication are driven directly by the tests.

use crate::{
    Value,
    chunk::{Chunk, Version},
    model::{Row, Slot},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{
    fs::{File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    time::Duration,
};

const SLOT: Slot = (10, 0);
const STREAMS: [&str; 2] = ["source", "derived"];
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
enum ExperimentError {
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error(transparent)]
    Block(#[from] crate::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("database owner lock unavailable: {0}")]
    Owner(#[source] TryLockError),
    #[error("{0}")]
    Invalid(&'static str),
}

type Result<T> = std::result::Result<T, ExperimentError>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Published {
    epoch: u64,
    applied: u64,
}

fn published(db: &Connection) -> Result<Published> {
    Ok(db
        .query_row(
            "SELECT epoch, applied FROM epochs ORDER BY epoch DESC LIMIT 1",
            [],
            |row| {
                Ok(Published {
                    epoch: row.get(0)?,
                    applied: row.get(1)?,
                })
            },
        )
        .optional()?
        .unwrap_or_default())
}

fn database_id(db: &Connection) -> Result<[u8; 16]> {
    Ok(
        db.query_row("SELECT token FROM store_identity WHERE id = 1", [], |row| {
            row.get(0)
        })?,
    )
}

fn current_block(db: &Connection, stream: &str) -> Result<(i64, Vec<u8>)> {
    Ok(db.query_row(
        "SELECT blocks.id, blocks.parquet FROM block_directory
         JOIN blocks ON blocks.id = block_directory.block_id WHERE stream = ?1",
        [stream],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

fn reader(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(BUSY_TIMEOUT)?;
    Ok(db)
}

struct Snapshot {
    path: PathBuf,
    database_id: [u8; 16],
    epoch: u64,
}

impl Snapshot {
    fn capture(path: &Path, db: &Connection) -> Result<Self> {
        Ok(Self {
            path: path.to_path_buf(),
            database_id: database_id(db)?,
            epoch: published(db)?.epoch,
        })
    }

    fn values(&self) -> Result<[f64; 2]> {
        // Both directory entries and their bytes come from one committed cut.
        // Release it before decoding the owned buffers.
        let [source, derived] = {
            let mut db = reader(&self.path)?;
            let read = db.transaction()?;
            if database_id(&read)? != self.database_id {
                return Err(ExperimentError::Invalid("snapshot database was replaced"));
            }
            [
                current_block(&read, STREAMS[0])?.1,
                current_block(&read, STREAMS[1])?.1,
            ]
        };
        let value = |bytes: Vec<u8>| -> Result<f64> {
            Chunk::decode(bytes.into())?
                .get(&SLOT, Some(self.epoch))
                .and_then(|row| row.data.value.number())
                .ok_or(ExperimentError::Invalid(
                    "snapshot is missing a numeric value",
                ))
        };
        Ok([value(source)?, value(derived)?])
    }
}

struct PreparedBlock {
    stream: &'static str,
    previous: Option<i64>,
    parquet: Vec<u8>,
}

struct Prepared {
    base: Published,
    next: Published,
    blocks: [PreparedBlock; 2],
}

struct Engine {
    path: PathBuf,
    db: Connection,
    // Match DuckDB's advisory owner lock. Drop it after the SQLite handle.
    _owner: File,
}

impl Engine {
    fn open(path: &Path) -> Result<Self> {
        let path = match path.canonicalize() {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let parent = path
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                parent.canonicalize()?.join(
                    path.file_name()
                        .ok_or(ExperimentError::Invalid("database path must name a file"))?,
                )
            }
            Err(error) => return Err(error.into()),
        };
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".owner.lock");
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        owner.try_lock().map_err(ExperimentError::Owner)?;

        let db = Connection::open(&path)?;
        db.busy_timeout(BUSY_TIMEOUT)?;
        let mode: String = db.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        if mode != "wal" {
            return Err(ExperimentError::Invalid("SQLite refused WAL mode"));
        }
        db.execute_batch(
            "PRAGMA synchronous = FULL;
             PRAGMA fullfsync = ON;
             PRAGMA foreign_keys = ON;
             PRAGMA wal_autocheckpoint = 0;
             BEGIN IMMEDIATE;
             CREATE TABLE IF NOT EXISTS store_identity (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 token BLOB NOT NULL
             );
             INSERT OR IGNORE INTO store_identity VALUES (1, randomblob(16));
             CREATE TABLE IF NOT EXISTS inbox (
                 sequence INTEGER PRIMARY KEY,
                 source REAL NOT NULL
             );
             CREATE TABLE IF NOT EXISTS epochs (
                 epoch INTEGER PRIMARY KEY,
                 applied INTEGER UNIQUE NOT NULL REFERENCES inbox(sequence)
             );
             CREATE TABLE IF NOT EXISTS blocks (
                 id INTEGER PRIMARY KEY,
                 parquet BLOB NOT NULL
             );
             CREATE TABLE IF NOT EXISTS block_directory (
                 stream TEXT PRIMARY KEY,
                 block_id INTEGER UNIQUE NOT NULL REFERENCES blocks(id)
             );
             COMMIT;",
        )?;
        Ok(Self {
            path,
            db,
            _owner: owner,
        })
    }

    fn snapshot(&self) -> Result<Snapshot> {
        Snapshot::capture(&self.path, &self.db)
    }

    fn accept(&mut self, source: f64) -> Result<u64> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let sequence = tx.query_row(
            "INSERT INTO inbox(source) VALUES (?1) RETURNING sequence",
            [source],
            |row| row.get(0),
        )?;
        tx.commit()?;
        Ok(sequence)
    }

    fn prepare(&self) -> Result<Option<Prepared>> {
        let base = published(&self.db)?;
        let Some((sequence, source)) = self
            .db
            .query_row(
                "SELECT sequence, source FROM inbox WHERE sequence > ?1 ORDER BY sequence LIMIT 1",
                [base.applied],
                |row| Ok((row.get::<_, u64>(0)?, row.get::<_, f64>(1)?)),
            )
            .optional()?
        else {
            return Ok(None);
        };
        let next = Published {
            epoch: base.epoch + 1,
            applied: sequence,
        };
        let repack = |stream, value| -> Result<PreparedBlock> {
            let (previous, mut versions) = if base.epoch == 0 {
                (None, Vec::new())
            } else {
                let (id, parquet) = current_block(&self.db, stream)?;
                let chunk = Chunk::decode(parquet.into())?;
                (
                    Some(id),
                    (0..chunk.len()).map(|i| chunk.version(i)).collect(),
                )
            };
            versions.push(Version {
                slot: SLOT,
                since: next.epoch,
                row: Some(Row {
                    data: Value::new(value),
                    revision: sequence,
                }),
            });
            Ok(PreparedBlock {
                stream,
                previous,
                parquet: Chunk::from_versions(versions)?.encode()?,
            })
        };
        Ok(Some(Prepared {
            base,
            next,
            blocks: [
                repack(STREAMS[0], source)?,
                repack(STREAMS[1], source * 2.0)?,
            ],
        }))
    }

    fn publish(&mut self, prepared: Prepared, before_commit: impl FnOnce()) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if published(&tx)? != prepared.base {
            return Err(ExperimentError::Invalid("publication base changed"));
        }
        for block in &prepared.blocks {
            let id: i64 = tx.query_row(
                "INSERT INTO blocks(parquet) VALUES (?1) RETURNING id",
                [&block.parquet],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT INTO block_directory VALUES (?1, ?2)
                 ON CONFLICT(stream) DO UPDATE SET block_id = excluded.block_id",
                params![block.stream, id],
            )?;
        }
        tx.execute(
            "INSERT INTO epochs VALUES (?1, ?2)",
            params![prepared.next.epoch, prepared.next.applied],
        )?;
        for previous in prepared
            .blocks
            .into_iter()
            .filter_map(|block| block.previous)
        {
            tx.execute("DELETE FROM blocks WHERE id = ?1", [previous])?;
        }
        before_commit();
        tx.commit()?;
        Ok(())
    }
}

mod tests;
