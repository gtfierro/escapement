//! What the engine's tests share: stores that can be reopened, requests
//! from `repair`'s random writes, and the model of the source streams that
//! the log's order defines.

use crate::support::MemoryStore;
pub mod store;

pub mod faulty;
pub mod fixture;

use crate::support::plan::source;
use crate::support::repair::{Series, Write, check_maintenance, functions, stored};
use escapement::exec::reference::Reference;
use escapement::geometry::{Interval, Time};
use escapement::plan::Plan;
use escapement::series::{Epoch, Request, Store, StreamKind, Value};
use escapement::store::{DuckStore, Options};
use escapement::{Engine, Executors, Module, RequestId, Row, Settings};
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use std::collections::BTreeMap;
use std::sync::Arc;

/// End a test's child process with `code`, as a crash would: nothing is
/// closed, flushed or destroyed.
///
/// `std::process::exit` is not that. It runs the C++ static destructors
/// while DuckDB's threads still run, and a thread that then uses a destroyed
/// object kills the child with a signal instead of `code`. That failed a few
/// percent of runs at random.
pub fn exit_now(code: i32) -> ! {
    // SAFETY: `_exit` takes no pointers and never returns.
    unsafe { libc::_exit(code) }
}

/// A store the tests can close and open again from what it saved.
pub struct Backend {
    store: Option<Arc<dyn Store>>,
    open: Box<dyn Fn() -> Arc<dyn Store> + Send + Sync>,
    _keep: Box<dyn std::any::Any + Send + Sync>,
    /// References to the store that `open` holds.
    held: usize,
    pub name: &'static str,
}

impl Backend {
    /// The memory store: reopening keeps the same store, so only the
    /// engine starts again.
    pub fn memory() -> Self {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let same = store.clone();
        Self {
            store: Some(store),
            open: Box::new(move || same.clone()),
            _keep: Box::new(()),
            held: 1,
            name: "memory",
        }
    }

    pub fn duckdb() -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("store.duckdb");
        let open = move || -> Arc<dyn Store> {
            Arc::new(DuckStore::open(&path, &Options::default()).expect("open DuckDB"))
        };
        Self {
            store: Some(open()),
            open: Box::new(open),
            _keep: Box::new(dir),
            held: 0,
            name: "duckdb",
        }
    }

    #[cfg(feature = "postgres")]
    pub fn postgres() -> Self {
        let mut fixture = store::Pg::new(store::postgres(), Options::default());
        fixture.store = None;
        let (url, options) = (fixture.server.url().to_owned(), fixture.options.clone());
        let open = move || -> Arc<dyn Store> {
            Arc::new(
                escapement::store::PostgresStore::open(&url, &options).expect("open PostgreSQL"),
            )
        };
        Self {
            store: Some(open()),
            open: Box::new(open),
            // Drops the schema with the backend.
            _keep: Box::new(std::sync::Mutex::new(fixture)),
            held: 0,
            name: "postgres",
        }
    }

    pub fn store(&self) -> Arc<dyn Store> {
        self.store.clone().expect("open")
    }

    /// Closes the store and opens it again. Every engine on it must be
    /// closed first.
    pub fn reopen(&mut self) {
        let old = self.store.take().expect("open");
        assert_eq!(
            Arc::strong_count(&old),
            1 + self.held,
            "{}: something still holds the store",
            self.name
        );
        drop(old);
        self.store = Some((self.open)());
    }

    /// An engine on the store, with the reference executor.
    pub fn engine(&self, settings: Settings) -> Engine {
        Engine::open(self.store(), reference(), settings).expect("open the engine")
    }
}

/// The reference executor.
pub fn reference() -> Executors {
    let functions: Reference = functions();
    Executors::shared(Arc::new(functions))
}

/// Settings for tests: small epochs and a short backoff after a fault.
pub fn settings(manual: bool) -> Settings {
    Settings {
        repair: escapement::repair::Settings {
            threads: 2,
            row_budget: 8,
            ..escapement::repair::Settings::default()
        },
        fault_backoff: std::time::Duration::from_millis(50),
        manual,
        ..Settings::default()
    }
}

/// `writes` as one write request: the deletes, then the puts. A delete of
/// one key goes as a row with no value.
pub fn request(writes: &[Write]) -> Request {
    let mut deletes = Vec::new();
    let mut rows = Vec::new();
    for w in writes {
        match w {
            Write::Put(n, time, value) => rows.push(Row {
                stream: source(*n),
                time: *time,
                value: Some(value.clone()),
            }),
            Write::Delete(n, t, 1) => rows.push(Row {
                stream: source(*n),
                time: *t,
                value: None,
            }),
            Write::Delete(n, t, len) => deletes.push((source(*n), Interval::new(*t, t + len))),
        }
    }
    Request::Write { deletes, rows }
}

/// Submits `request`, a write, under `id`.
pub fn write(
    engine: &Engine,
    id: RequestId,
    request: Request,
) -> escapement::Result<escapement::Receipt> {
    let Request::Write { deletes, rows } = request else {
        panic!("not a write");
    };
    engine.write(id, deletes, rows)
}

/// The source streams, as the log's order makes them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Model(pub BTreeMap<String, BTreeMap<Time, Value>>);

impl Model {
    pub fn apply(&mut self, request: &Request) {
        let Request::Write { deletes, rows } = request else {
            return;
        };
        for (stream, interval) in deletes {
            if let Some(series) = self.0.get_mut(stream) {
                series.retain(|t, _| !interval.contains(*t));
            }
        }
        for row in rows {
            match &row.value {
                Some(v) => {
                    self.0
                        .entry(row.stream.clone())
                        .or_default()
                        .insert(row.time, v.clone());
                }
                None => {
                    if let Some(series) = self.0.get_mut(&row.stream) {
                        series.remove(&row.time);
                    }
                }
            }
        }
    }
}

/// Every source stream's readings at `epoch`.
pub fn sources_at(store: &dyn Store, epoch: Epoch) -> Model {
    Model(
        store
            .streams()
            .unwrap()
            .list()
            .into_iter()
            .filter(|s| s.kind == StreamKind::Source)
            .map(|s| (s.name.clone(), stored(store, epoch, &s.name)))
            .filter(|(_, r)| !r.is_empty())
            .collect(),
    )
}

/// Every stream with readings at `epoch`, and its readings: the streams of
/// the catalog then, a stream retired since among them.
pub fn everything(store: &dyn Store, epoch: Epoch) -> BTreeMap<String, Series> {
    store
        .streams()
        .unwrap()
        .at(epoch)
        .list()
        .into_iter()
        .map(|s| (s.name.clone(), stored(store, epoch, &s.name)))
        .filter(|(_, r)| !r.is_empty())
        .collect()
}

/// `plan`'s outputs as stored at `epoch`.
pub fn outputs(store: &dyn Store, plan: &Plan, epoch: Epoch) -> BTreeMap<String, Series> {
    plan.outputs()
        .map(|(stream, _, _)| (stream.to_owned(), stored(store, epoch, stream)))
        .collect()
}

/// A runner of `cases` cases, the same ones every time.
pub fn runner(cases: u32) -> TestRunner {
    let config = Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    };
    TestRunner::new_with_rng(config, TestRng::deterministic_rng(RngAlgorithm::ChaCha))
}

/// `bytes` as the test functions' module, from `file`.
pub fn module(bytes: &[u8], file: &str) -> Module {
    Module {
        module: crate::support::exec::MODULE.into(),
        digest: escapement::plan::sha256_hex(bytes),
        file: file.into(),
        package: false,
        bytes: bytes.to_vec(),
    }
}

/// With no records at `epoch`, every derived stream is what the oracle
/// computes from the source streams then.
pub fn current(store: &dyn Store, epoch: Epoch) -> Result<(), String> {
    if !store.maintenance(epoch).unwrap().is_empty() {
        return Err(format!("records at epoch {epoch}"));
    }
    check_maintenance(store, &functions(), epoch)
}

/// Waits up to `seconds` for `done`.
pub fn eventually(seconds: u64, mut done: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(seconds);
    while std::time::Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    done()
}

/// The rows of one batch a read returned: stream, time and value.
pub fn decode(batch: &arrow_array::RecordBatch) -> Vec<(String, Time, Value)> {
    use arrow_array::types::Int32Type;
    use arrow_array::{
        Array, DictionaryArray, Float64Array, StringArray, TimestampNanosecondArray,
    };
    let column = |i: usize| batch.column(i).as_any();
    let stream = column(0)
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    let names = stream
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let time = column(1)
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    let number = column(2).downcast_ref::<Float64Array>().unwrap();
    let text = column(3).downcast_ref::<StringArray>().unwrap();
    (0..batch.num_rows())
        .map(|i| {
            let value = match number.is_null(i) {
                true => Value::Text(text.value(i).to_owned()),
                false => Value::Number(number.value(i)),
            };
            let name = names.value(stream.keys().value(i) as usize).to_owned();
            (name, time.value(i), value)
        })
        .collect()
}

type Version = (String, i64, Value, Epoch, Option<Epoch>);

pub fn versions(
    snapshot: &escapement::Snapshot,
    streams: Option<&[&str]>,
    after: Option<Epoch>,
) -> Vec<Version> {
    use arrow_array::{Array, UInt64Array};
    snapshot
        .versions(streams, escapement::Range::ALL, after)
        .unwrap()
        .flat_map(|b| {
            let b = b.unwrap();
            let since = b.column(4).as_any().downcast_ref::<UInt64Array>().unwrap();
            let until = b.column(5).as_any().downcast_ref::<UInt64Array>().unwrap();
            decode(&b)
                .into_iter()
                .enumerate()
                .map(|(i, (s, t, v))| {
                    (
                        s,
                        t,
                        v,
                        since.value(i),
                        until.is_valid(i).then(|| until.value(i)),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect()
}
