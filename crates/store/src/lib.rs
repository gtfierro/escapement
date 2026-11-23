//! The Escapement storage interface on DuckDB and on PostgreSQL.
//!
//! Published readings live in two ordinary tables, `readings` (the current
//! value of every key) and `history` (every version that has been replaced
//! or deleted), with `streams` naming the integers in their `stream` column.
//! Publishing an epoch is one transaction that moves the replaced rows from
//! `readings` to `history` and inserts the new ones. Every read is one SQL
//! query as of an epoch. Where TimescaleDB is installed, both tables are
//! hypertables and closed chunks are compressed.
//!
//! All SQL in the engine lives in this crate. The meaning of every call is
//! [`escapement_series::Store`]'s; the contract suite in that crate checks
//! both implementations against the reference store.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod duck;
#[cfg(feature = "postgres")]
mod pg;
mod sql;

pub use duck::DuckStore;
#[cfg(feature = "postgres")]
pub use pg::PostgresStore;

use escapement_series::{Error, Result, Store};
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// The layout version this crate writes. Opening a store with another one is
/// refused.
pub const LAYOUT: i32 = 1;

/// Settings for opening a store.
#[derive(Clone, Debug)]
pub struct Options {
    /// PostgreSQL only: the schema that holds the tables, created if
    /// missing. `None` uses the connection's current schema.
    pub schema: Option<String>,
    /// TimescaleDB only: the width of a chunk in event time, in nanoseconds.
    /// Seven days by default. Used when the tables are created.
    pub chunk_interval: i64,
    /// TimescaleDB only: before publishing an epoch, the store compresses
    /// the chunks whose event time ended more than this long before the
    /// engine's clock, in nanoseconds, and, at most once an hour, recompresses
    /// those that corrections have left partly compressed. The store's reads
    /// wait meanwhile. Seven days by default; `None` compresses only when
    /// `PostgresStore::compress` is called. No TimescaleDB policy is used.
    pub compress_after: Option<i64>,
    /// Replaced readings closer together than this, in event time, are moved
    /// to `history` by one statement covering them all. One hour by default.
    pub run_gap: i64,
}

/// One day, in nanoseconds.
pub const DAY: i64 = 86_400_000_000_000;

impl Default for Options {
    fn default() -> Self {
        Self {
            schema: None,
            chunk_interval: 7 * DAY,
            compress_after: Some(7 * DAY),
            run_gap: DAY / 24,
        }
    }
}

/// Opens a store: PostgreSQL for a `postgres://` or `postgresql://` URL,
/// otherwise the DuckDB file at that path. Creates the tables in an empty
/// database.
pub fn open(target: &str, options: &Options) -> Result<Box<dyn Store>> {
    if target.starts_with("postgres://") || target.starts_with("postgresql://") {
        #[cfg(feature = "postgres")]
        return Ok(Box::new(PostgresStore::open(target, options)?));
        #[cfg(not(feature = "postgres"))]
        return Err(Error::Invalid(
            "this build has no PostgreSQL support".to_owned(),
        ));
    }
    Ok(Box::new(DuckStore::open(target.as_ref(), options)?))
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Backend(Box::new(Causes(Box::new(e))))
}

/// A backend error that prints its causes: the PostgreSQL client's own
/// message is only "db error", with the server's message in its source.
#[derive(Debug)]
struct Causes(Box<dyn std::error::Error + Send + Sync>);

impl std::fmt::Display for Causes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)?;
        let mut cause = self.0.source();
        while let Some(e) = cause {
            write!(f, ": {e}")?;
            cause = e.source();
        }
        Ok(())
    }
}

impl std::error::Error for Causes {}

/// Shared by readers, or held by one writer. Readers that arrive while a
/// writer waits queue behind it: with an `RwLock` alone, a reader that
/// reads in a loop can take the lock again each time it is released and
/// hold a writer off for seconds.
#[derive(Default)]
struct Gate {
    turnstile: Mutex<()>,
    lock: RwLock<()>,
}

/// A writer's hold on the [`Gate`].
struct Writing<'a> {
    _lock: RwLockWriteGuard<'a, ()>,
    _turnstile: MutexGuard<'a, ()>,
}

impl Gate {
    fn read(&self) -> RwLockReadGuard<'_, ()> {
        let _turnstile = self.turnstile.lock().unwrap_or_else(|e| e.into_inner());
        self.lock.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> Writing<'_> {
        let turnstile = self.turnstile.lock().unwrap_or_else(|e| e.into_inner());
        Writing {
            _lock: self.lock.write().unwrap_or_else(|e| e.into_inner()),
            _turnstile: turnstile,
        }
    }
}
