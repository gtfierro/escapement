//! PostgreSQL and TimescaleDB servers and fixtures.

use escapement::series::contract::Fixture;
use escapement::series::{Epoch, Store};
use escapement::store::{Options, PostgresStore};
use postgres::{Client, NoTls};
use postgresql_embedded::{VersionReq, blocking::PostgreSQL};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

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
                // initdb can exceed the default five seconds on busy CI runners.
                timeout: Some(Duration::from_secs(30)),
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

/// The TimescaleDB server, or `None` after saying that `test` was skipped.
pub fn timescale_or_skip(test: &str) -> Option<Arc<Server>> {
    let server = timescale();
    if server.is_none() {
        eprintln!("{test}: skipped, ESCAPEMENT_TEST_TIMESCALE is not set");
    }
    server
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

type R<T> = escapement::series::Result<T>;
use escapement::series::plan::Plan;
use escapement::series::{
    Edge, Entry, EpochRecord, FeedKey, Interval, IntervalSet, Module, Publication, RecordBatch,
    Request, RequestId, Sequence, StreamId, StreamInfo,
};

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
    fn feed(
        &self,
        after: Epoch,
        through: Epoch,
        from: Option<FeedKey>,
        skip: u64,
        limit: u64,
    ) -> R<RecordBatch> {
        self.0.pg().feed(after, through, from, skip, limit)
    }
    fn publish(&self, epoch: Epoch, publication: &Publication) -> R<()> {
        self.0.pg().publish(epoch, publication)?;
        self.0.compress_closed_chunks();
        Ok(())
    }
    fn plan(&self, epoch: Epoch) -> R<Plan> {
        self.0.pg().plan(epoch)
    }
    fn plan_versions(
        &self,
        through: Epoch,
        after: Option<Epoch>,
    ) -> R<escapement::series::PlanHistory> {
        self.0.pg().plan_versions(through, after)
    }
    fn prune(&self, before: Epoch) -> R<()> {
        self.0.pg().prune(before)
    }
    fn maintenance(&self, epoch: Epoch) -> R<escapement::series::Records> {
        self.0.pg().maintenance(epoch)
    }
    fn staging(
        &self,
    ) -> R<
        std::collections::BTreeMap<
            escapement::series::plan::InstanceId,
            escapement::series::Staging,
        >,
    > {
        self.0.pg().staging()
    }
    fn staged(&self, instance: &escapement::series::plan::InstanceId) -> R<RecordBatch> {
        self.0.pg().staged(instance)
    }
    fn stage(
        &self,
        instance: &escapement::series::plan::InstanceId,
        staging: &escapement::series::Staging,
        rows: &[escapement::series::Reading],
    ) -> R<()> {
        self.0.pg().stage(instance, staging, rows)
    }
    fn discard(&self, instance: &escapement::series::plan::InstanceId) -> R<()> {
        self.0.pg().discard(instance)
    }
    fn accepted(&self) -> R<Sequence> {
        self.0.pg().accepted()
    }
    fn applied(&self) -> R<Sequence> {
        self.0.pg().applied()
    }
    fn identities(&self, ids: &[RequestId]) -> R<Vec<Option<(Sequence, String)>>> {
        self.0.pg().identities(ids)
    }
    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[escapement::series::Catalog],
        keep: u64,
    ) -> R<Sequence> {
        self.0.pg().append(entries, modules, catalogs, keep)
    }
    fn pending(&self, after: Sequence, limit: usize) -> R<Vec<(Sequence, Request)>> {
        self.0.pg().pending(after, limit)
    }
    fn epochs(&self, after: Epoch, limit: usize) -> R<Vec<EpochRecord>> {
        self.0.pg().epochs(after, limit)
    }
    fn applied_at(&self, epoch: Epoch) -> R<Sequence> {
        self.0.pg().applied_at(epoch)
    }
    fn epochs_of(&self, sequences: &[Sequence]) -> R<Vec<Option<Epoch>>> {
        self.0.pg().epochs_of(sequences)
    }
    fn module(&self, module: &str, digest: &str) -> R<Option<Module>> {
        self.0.pg().module(module, digest)
    }
    fn catalog(&self, digest: &str) -> R<Option<Vec<u8>>> {
        self.0.pg().catalog(digest)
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
