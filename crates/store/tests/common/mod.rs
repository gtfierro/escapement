//! Test servers and fixtures shared by the store's tests.
//!
//! PostgreSQL: `ESCAPEMENT_TEST_POSTGRES` names a database, for example
//! `postgres://postgres@localhost:5432/escapement_test`; without it the tests
//! start a throwaway server with `postgresql_embedded`, whose binaries are
//! downloaded once into `~/.theseus`.
//!
//! TimescaleDB: `ESCAPEMENT_TEST_TIMESCALE` names a database with the
//! extension available. Without it the TimescaleDB tests print that they
//! were skipped.
//!
//! Each fixture uses a new schema, dropped when the fixture is.

#![allow(dead_code)]

use escapement_series::contract::Fixture;
use escapement_series::{Changes, Epoch, NewStream, Store};
use escapement_store::{DuckStore, Options, PostgresStore};
use postgres::{Client, NoTls};
use postgresql_embedded::{VersionReq, blocking::PostgreSQL};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// The embedded server's version, exact so a cached install is used offline.
/// The root package's tests use the same one.
const EMBEDDED_VERSION: &str = "=18.7.0";

/// Where the tests' schemas live. An embedded server stops with its last
/// user.
pub enum Server {
    External(String),
    Embedded {
        url: String,
        _server: Box<PostgreSQL>,
    },
}

impl Server {
    pub fn url(&self) -> &str {
        match self {
            Server::External(url) | Server::Embedded { url, .. } => url,
        }
    }
}

/// The PostgreSQL server shared by the tests running now.
pub fn postgres() -> Arc<Server> {
    static CURRENT: Mutex<Weak<Server>> = Mutex::new(Weak::new());
    let mut current = CURRENT.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(server) = current.upgrade() {
        return server;
    }
    let server = Arc::new(match std::env::var("ESCAPEMENT_TEST_POSTGRES") {
        Ok(url) => Server::External(url),
        Err(_) => {
            let settings = postgresql_embedded::Settings {
                version: VersionReq::parse(EMBEDDED_VERSION).unwrap(),
                ..Default::default()
            };
            let mut server = PostgreSQL::new(settings);
            server
                .setup()
                .expect("install the embedded PostgreSQL server");
            server
                .start()
                .expect("start the embedded PostgreSQL server");
            Server::Embedded {
                url: server.settings().url("postgres"),
                _server: Box::new(server),
            }
        }
    });
    *current = Arc::downgrade(&server);
    server
}

/// The TimescaleDB server, if one is named.
pub fn timescale() -> Option<Arc<Server>> {
    std::env::var("ESCAPEMENT_TEST_TIMESCALE")
        .ok()
        .map(|url| Arc::new(Server::External(url)))
}

/// A schema name no other test in any process uses.
pub fn schema_name() -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    format!(
        "t_{}_{}_{}",
        std::process::id(),
        nanos,
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// A store in its own schema, dropped with the fixture.
pub struct Pg {
    pub store: Option<PostgresStore>,
    pub options: Options,
    pub server: Arc<Server>,
}

impl Pg {
    pub fn new(server: Arc<Server>, options: Options) -> Self {
        let options = Options {
            schema: Some(schema_name()),
            ..options
        };
        let store = PostgresStore::open(server.url(), &options).expect("open the store");
        Self {
            store: Some(store),
            options,
            server,
        }
    }

    pub fn schema(&self) -> &str {
        self.options.schema.as_deref().unwrap()
    }

    /// A plain connection with the store's schema on its search path.
    pub fn client(&self) -> Client {
        let mut client = Client::connect(self.server.url(), NoTls).expect("connect");
        client
            .batch_execute(&format!("SET search_path TO \"{}\", public", self.schema()))
            .expect("search path");
        client
    }

    /// Compresses every chunk of both tables but the newest, through the
    /// store, so that its reads wait.
    pub fn compress_closed_chunks(&self) {
        let mut client = self.client();
        let newest: Option<i64> = client
            .query_one(
                "SELECT max(range_start_integer) FROM timescaledb_information.chunks
                 WHERE hypertable_schema = $1",
                &[&self.schema()],
            )
            .expect("list chunks")
            .get(0);
        if let Some(newest) = newest {
            self.pg().compress(newest).expect("compress closed chunks");
        }
    }
}

impl Drop for Pg {
    fn drop(&mut self) {
        self.store = None;
        if let Ok(mut client) = Client::connect(self.server.url(), NoTls) {
            let _ = client.batch_execute(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
                self.schema()
            ));
        }
    }
}

/// A TimescaleDB store that compresses every chunk but the newest after each
/// publication, so the contract runs against compressed chunks.
pub struct Compressed(pub Pg);

type R<T> = escapement_series::Result<T>;
use escapement_series::{Edge, Interval, IntervalSet, RecordBatch, StreamId, StreamInfo};

impl Store for Compressed {
    fn published(&self) -> R<Epoch> {
        self.0.pg().published()
    }
    fn retention(&self) -> R<Epoch> {
        self.0.pg().retention()
    }
    fn streams(&self) -> R<Vec<StreamInfo>> {
        self.0.pg().streams()
    }
    fn stream_ids(&self, names: &[&str]) -> R<Vec<Option<StreamId>>> {
        self.0.pg().stream_ids(names)
    }
    fn range(&self, epoch: Epoch, requests: &[(StreamId, Interval)]) -> R<RecordBatch> {
        self.0.pg().range(epoch, requests)
    }
    fn edges(&self, epoch: Epoch, requests: &[Edge]) -> R<RecordBatch> {
        self.0.pg().edges(epoch, requests)
    }
    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> R<RecordBatch> {
        self.0.pg().extent(epoch, streams, interval)
    }
    fn changed(&self, streams: &[StreamId], after: Epoch, through: Epoch) -> R<Vec<IntervalSet>> {
        self.0.pg().changed(streams, after, through)
    }
    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> R<RecordBatch> {
        self.0.pg().versions(through, streams, interval, after)
    }
    fn publish(&self, epoch: Epoch, streams: &[NewStream], changes: &Changes) -> R<()> {
        self.0.pg().publish(epoch, streams, changes)?;
        self.0.compress_closed_chunks();
        Ok(())
    }
    fn prune(&self, before: Epoch) -> R<()> {
        self.0.pg().prune(before)
    }
}

impl Fixture for Compressed {
    fn store(&self) -> &dyn Store {
        self
    }

    fn reopen(&mut self) -> bool {
        self.0.reopen()
    }
}

impl Pg {
    pub fn pg(&self) -> &PostgresStore {
        self.store.as_ref().expect("open")
    }
}

impl Fixture for Pg {
    fn store(&self) -> &dyn Store {
        self.pg()
    }

    fn reopen(&mut self) -> bool {
        self.store = None;
        self.store = Some(PostgresStore::open(self.server.url(), &self.options).expect("reopen"));
        true
    }
}

/// Opens a DuckDB store in a temporary directory.
pub struct Duck {
    pub store: Option<DuckStore>,
    pub path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

impl Duck {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().expect("temporary directory");
        let path = dir.path().join("store.duckdb");
        let store = DuckStore::open(&path, &Options::default()).expect("open");
        Self {
            store: Some(store),
            path,
            _dir: dir,
        }
    }

    pub fn duck(&self) -> &DuckStore {
        self.store.as_ref().expect("open")
    }
}

impl Fixture for Duck {
    fn store(&self) -> &dyn Store {
        self.duck()
    }

    fn reopen(&mut self) -> bool {
        self.store = None;
        self.store = Some(DuckStore::open(&self.path, &Options::default()).expect("reopen"));
        true
    }
}
