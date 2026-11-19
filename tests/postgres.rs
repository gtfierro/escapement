//! The PostgreSQL store against the DuckDB one. Each test runs in a new
//! schema. ESCAPEMENT_TEST_POSTGRES names an existing database, for example
//! postgres://postgres@localhost:5432/escapement_test; without it the tests
//! start a throwaway server with postgresql_embedded, whose binaries are
//! downloaded once into ~/.theseus (set GITHUB_TOKEN to lift the download rate
//! limit).
#![cfg(feature = "postgres")]
#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use postgresql_embedded::{VersionReq, blocking::PostgreSQL};
use std::{
    ops::Deref,
    process::Command,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};
use support::*;

/// The embedded server's version, exact so a cached install is used offline.
const EMBEDDED_VERSION: &str = "=18.7.0";

/// Where the tests' schemas live; an embedded server stops with its last user.
enum Server {
    External(String),
    Embedded {
        url: String,
        _server: Box<PostgreSQL>,
    },
}

impl Server {
    fn url(&self) -> &str {
        match self {
            Server::External(url) | Server::Embedded { url, .. } => url,
        }
    }
}

/// The server shared by the tests running now. Holding it in a Weak lets the
/// last test to finish drop, and so stop, an embedded server.
fn server() -> Arc<Server> {
    static CURRENT: Mutex<Weak<Server>> = Mutex::new(Weak::new());
    let mut current = CURRENT.lock().unwrap_or_else(|error| error.into_inner());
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

/// A URL whose search_path is a new, empty schema, valid while it is held.
struct Database {
    url: String,
    _server: Arc<Server>,
}

impl Deref for Database {
    type Target = str;
    fn deref(&self) -> &str {
        &self.url
    }
}

fn with_search_path(base: &str, schema: &str) -> String {
    let separator = if base.contains('?') { '&' } else { '?' };
    format!("{base}{separator}options=-csearch_path%3D{schema}")
}

fn database() -> Database {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let server = server();
    let schema = format!(
        "escapement_test_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let mut client = postgres::Client::connect(server.url(), postgres::NoTls).unwrap();
    client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}"
        ))
        .unwrap();
    Database {
        url: with_search_path(server.url(), &schema),
        _server: server,
    }
}

fn connect(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

fn open(location: &str, limits: Limits) -> Engine {
    Engine::open(location, limits, Arc::new(NativeExecutor)).unwrap()
}

fn json(value: impl serde::Serialize) -> serde_json::Value {
    serde_json::to_value(value).unwrap()
}

const STREAMS: [&str; 8] = [A, B, C, R, S, RA, SA, TOTAL];

/// Activations, corrections, deletes and a rebinding, one epoch each.
fn workload(engine: &Engine) {
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(
        engine,
        "initial",
        vec![put(A, 1, 20.0), put(B, 3, 30.0), put(C, 2, 10.0)],
    );
    engine.step().unwrap();
    ingest(engine, "correct", vec![put(B, 3, 20.0), put(A, 4, 21.0)]);
    engine.step().unwrap();
    engine
        .submit(
            "admin",
            "rebind",
            Request::Activate {
                plan: graph_without_b(plan(false)),
            },
        )
        .unwrap();
    engine.step().unwrap();
    ingest(engine, "delete", vec![delete(A, 1), put(C, 7, 40.0)]);
    engine.step().unwrap();
    // Identical values change nothing; the epoch still publishes.
    ingest(engine, "same", vec![put(C, 7, 40.0)]);
    engine.step().unwrap();
    // Text readings, one replacing a number, are stored and read back as text.
    ingest(
        engine,
        "fault",
        vec![put(B, 3, "Bad"), put(C, 8, "Offline")],
    );
    engine.step().unwrap();
}

/// Everything a consumer can read back, at every epoch.
fn history(engine: &Engine) -> serde_json::Value {
    let latest = engine.snapshot().unwrap().epoch;
    let mut at_epoch = Vec::new();
    for epoch in 1..=latest {
        let rows: Vec<_> = STREAMS
            .iter()
            .map(|s| json(engine.query(s, Range::default(), Some(epoch)).unwrap()))
            .collect();
        let explained = json(engine.explain(&Key::new(R, BASE), Some(epoch)).unwrap());
        at_epoch.push(serde_json::json!({"rows": rows, "explain": explained}));
    }
    let snapshot = engine.snapshot().unwrap();
    serde_json::json!({
        "changes": json(engine.changes(0, 0, usize::MAX).unwrap()),
        "epochs": json(engine.epochs(0, usize::MAX).unwrap()),
        "epochs_of": json(engine.epochs_of(&(0..=snapshot.applied + 1).collect::<Vec<_>>()).unwrap()),
        "versions": STREAMS.iter().map(|s| json(engine.versions(s, Range::default()).unwrap())).collect::<Vec<_>>(),
        "latest": STREAMS.iter().map(|s| json(snapshot.readings(s).unwrap())).collect::<Vec<_>>(),
        "pages": json(engine.changes(2, 1, 3).unwrap()),
        "descending": json(engine.versions(C, Range { start: Some(BASE), end: Some(BASE + 8 * MINUTE), limit: 2, descending: true }).unwrap()),
        "at_epoch": at_epoch,
        "status": [snapshot.epoch, snapshot.applied],
    })
}

fn same_history(engine: &Engine, expected: &serde_json::Value) {
    let actual = history(engine);
    for (part, expected) in expected.as_object().unwrap() {
        assert_eq!(&actual[part], expected, "{part}");
    }
}

#[test]
fn postgres_history_matches_duckdb_and_survives_reopening() {
    let directory = tempfile::tempdir().unwrap();
    let duckdb = directory.path().join("data.duckdb");
    let postgres = database();
    let expected = {
        let engine = open(duckdb.to_str().unwrap(), Limits::default());
        workload(&engine);
        history(&engine)
    };
    let engine = open(&postgres, Limits::default());
    workload(&engine);
    same_history(&engine, &expected);
    drop(engine);
    let reopened = open(&postgres, Limits::default());
    same_history(&reopened, &expected);
    // A retried request keeps its receipt across the restart.
    let retried = ingest(&reopened, "delete", vec![delete(A, 1), put(C, 7, 40.0)]);
    assert_eq!(retried.sequence, 5);
    assert!(reopened.step().unwrap().is_none());
}

#[test]
fn one_engine_owns_a_postgres_schema() {
    let url = database();
    let engine = open(&url, Limits::default());
    let second = Engine::open(&*url, Limits::default(), Arc::new(NativeExecutor));
    assert!(
        matches!(&second, Err(Error::Invalid(message)) if message.contains("already owned")),
        "{:?}",
        second.err()
    );
    // Another schema in the same database is a separate store.
    let other = open(&database(), Limits::default());
    drop((engine, other));
    open(&url, Limits::default());
}

#[test]
fn a_missing_schema_is_an_error() {
    let server = server();
    let url = with_search_path(server.url(), "escapement_no_such_schema");
    let error = Engine::open(&url, Limits::default(), Arc::new(NativeExecutor)).err();
    assert!(
        matches!(&error, Some(Error::Invalid(message)) if message.contains("no existing schema")),
        "{error:?}"
    );
}

#[test]
fn crash_worker() {
    let Ok(url) = std::env::var("ESCAPEMENT_TEST_POSTGRES_STORE") else {
        return;
    };
    let engine = open(&url, Limits::default());
    if std::env::var("ESCAPEMENT_TEST_PHASE").unwrap() == "before" {
        engine.step_at_commit(|| std::process::exit(73)).unwrap();
    } else {
        engine.step().unwrap();
        std::process::exit(74);
    }
}

#[test]
fn process_exit_before_and_after_commit_recovers_one_complete_epoch() {
    for phase in ["before", "after"] {
        let url = database();
        let engine = open(&url, Limits::default());
        engine
            .submit("admin", "plan", Request::Activate { plan: plan(false) })
            .unwrap();
        ingest(&engine, "initial", vec![put(A, 1, 20.0), put(B, 3, 30.0)]);
        engine.step().unwrap();
        let receipt = ingest(&engine, "correct", vec![put(B, 3, 20.0)]);
        drop(engine);
        let result = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crash_worker", "--nocapture"])
            .env("ESCAPEMENT_TEST_POSTGRES_STORE", &*url)
            .env("ESCAPEMENT_TEST_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(if phase == "before" { 73 } else { 74 }),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        // The exited session's advisory lock is released with its connection.
        let engine = open(&url, Limits::default());
        assert_eq!(ingest(&engine, "correct", vec![put(B, 3, 20.0)]), receipt);
        if phase == "before" {
            assert_eq!(engine.snapshot().unwrap().epoch, 1);
            assert_eq!(value(&engine.snapshot().unwrap(), R), Some(25.0));
            assert_eq!(engine.epochs(0, 1000).unwrap().len(), 1);
            engine.step().unwrap();
        } else {
            assert!(engine.step().unwrap().is_none());
        }
        assert_eq!(engine.snapshot().unwrap().epoch, 2);
        assert_eq!(engine.snapshot().unwrap().applied, receipt.sequence);
        assert_eq!(value(&engine.snapshot().unwrap(), R), Some(20.0));
    }
}

#[test]
fn retry_identities_and_payloads_are_bounded() {
    let url = database();
    let limits = Limits {
        max_pending_requests: 4,
        retry_window: 4,
        ..Limits::default()
    };
    let mutations = |index: i64| vec![put(A, index, index as f64)];
    let mut engine = open(&url, limits.clone());
    let mut receipts = Vec::new();
    for index in 0..30 {
        receipts.push(ingest(&engine, &format!("r-{index}"), mutations(index)));
        engine.step().unwrap();
        if index == 13 {
            drop(engine);
            engine = open(&url, limits.clone());
        }
    }
    for index in 26..30 {
        assert_eq!(
            ingest(&engine, &format!("r-{index}"), mutations(index)),
            receipts[index as usize]
        );
    }
    for index in [0, 14] {
        let again = ingest(&engine, &format!("r-{index}"), mutations(index));
        assert!(again.sequence > receipts[29].sequence, "r-{index}");
    }
    engine.step().unwrap();
    let mut db = connect(&url);
    let row = db
        .query_one(
            "SELECT (SELECT count(*) FROM retries_0) + (SELECT count(*) FROM retries_1),
                    (SELECT count(*) FROM pending)",
            &[],
        )
        .unwrap();
    let (kept, pending): (i64, i64) = (row.get(0), row.get(1));
    assert!((4..=8).contains(&kept), "{kept} identities kept");
    assert_eq!(pending, 0);
}
