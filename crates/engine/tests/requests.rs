//! Fixed cases: what admission refuses, resent requests, module bytes,
//! retries, faults, waiting for a receipt, and closing.

mod common;

use common::{Backend, eventually, module, settings};
use escapement_engine::{Engine, Error, Executors, Module, Receipt, RequestId, Row, Settings};
use escapement_exec::reference::{PerWindow, Raise, Reference};
use escapement_exec::testing::MODULE;
use escapement_exec::{Attempt, Executor, Run};
use escapement_geometry::{Interval, Window};
use escapement_plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
};
use escapement_repair::testing::stored;
use escapement_series::{Entry, MemoryStore, Request, Store, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

fn group_identities_survive_until_acknowledged(backend: Backend) {
    let settings = Settings {
        epoch_requests: 1,
        identities: 1,
        ..settings(true)
    };
    let engine = Engine::open(backend.store(), executors(Arc::default()), settings).unwrap();
    let id = RequestId::new("app", "recording");
    let rows = vec![Row {
        stream: "s".into(),
        time: 1,
        value: Some(Value::Number(2.0)),
    }];
    let grouped = engine.write_group(id.clone(), rows.clone()).unwrap();
    engine.step().unwrap();
    assert!(matches!(
        engine.write(id.clone(), vec![], rows.clone()),
        Err(Error::Refused(_))
    ));

    engine
        .write(RequestId::new("driver", "newer"), vec![], rows.clone())
        .unwrap();
    engine.step().unwrap();
    assert_eq!(
        engine.write_group(id.clone(), rows.clone()).unwrap(),
        grouped
    );
    engine.acknowledge_group(id.clone(), grouped).unwrap();
    engine
        .write(RequestId::new("driver", "newest"), vec![], rows.clone())
        .unwrap();
    assert_ne!(engine.write_group(id, rows).unwrap(), grouped);
}

#[test]
fn memory_and_duckdb_keep_group_identities_until_acknowledged() {
    group_identities_survive_until_acknowledged(Backend::memory());
    group_identities_survive_until_acknowledged(Backend::duckdb());
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_keeps_group_identities_until_acknowledged() {
    group_identities_survive_until_acknowledged(Backend::postgres());
}

/// `p` is the sum of what a window reads, at the body's start; raising
/// while `RAISING` is set.
fn sum(raising: Arc<AtomicBool>) -> PerWindow {
    Arc::new(move |call| {
        if raising.load(Ordering::Relaxed) {
            return Err(Raise::Raised("raising".into()));
        }
        let total: f64 = call.rows.iter().filter_map(|r| r.value.number()).sum();
        Ok([(
            "p".to_string(),
            vec![(call.body.start, escapement_exec::Value::Number(total))],
        )]
        .into())
    })
}

fn executors(raising: Arc<AtomicBool>) -> Executors {
    Executors::shared(Arc::new(Reference::new().per_window(
        MODULE,
        "sum",
        sum(raising),
    )))
}

/// One instance, `t/a`, summing `src` into `out` in buckets of 10.
fn plan(digest: &str) -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "t".into(),
        Template {
            function: Function {
                module: MODULE.into(),
                name: "sum".into(),
                digest: digest.into(),
                mode: Mode::PerWindow,
            },
            window: Window::buckets(0, 10).unwrap(),
            roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["p".to_string()].into(),
            freshness: Freshness::Synchronous,
            annotations: Json::Null,
        },
    );
    let id = InstanceId::new("t", "a");
    plan.instances.insert(
        id.clone(),
        Instance {
            outputs: [("p".to_string(), "out".to_string())].into(),
            ..Instance::default()
        },
    );
    plan.bindings.insert(Binding::new(id, "x", "src"));
    plan
}

fn put(stream: &str, time: i64, x: f64) -> Row {
    Row {
        stream: stream.into(),
        time,
        value: Some(Value::Number(x)),
    }
}

fn id(n: &str) -> RequestId {
    RequestId::new("test", n)
}

fn manual(
    store: Arc<dyn Store>,
    raising: &Arc<AtomicBool>,
    edit: impl FnOnce(&mut Settings),
) -> Engine {
    let mut s = settings(true);
    edit(&mut s);
    Engine::open(store, executors(raising.clone()), s).unwrap()
}

fn refused(r: escapement_engine::Result<Receipt>) -> String {
    match r {
        Err(Error::Refused(why)) => why,
        other => panic!("not refused: {other:?}"),
    }
}

#[test]
fn admission_refuses_what_would_fail() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let raising = Arc::new(AtomicBool::new(false));
    let engine = manual(store.clone(), &raising, |s| {
        s.max_request_rows = 3;
        s.max_request_bytes = 2048;
    });
    engine.activate(id("plan"), plan("0"), Vec::new()).unwrap();
    // Settled at admission, before any epoch: `out` is derived.
    let why = refused(engine.write(id("w1"), vec![], vec![put("out", 1, 1.0)]));
    assert!(why.contains("derived"), "{why}");
    let why = refused(engine.write(id("w2"), vec![("out".into(), Interval::ALL)], vec![]));
    assert!(why.contains("derived"), "{why}");
    // A source stream written first cannot become an output.
    engine
        .write(id("w3"), vec![], vec![put("other", 1, 1.0)])
        .unwrap();
    let mut bad = plan("0");
    bad.instances
        .get_mut(&InstanceId::new("t", "a"))
        .unwrap()
        .outputs = [("p".to_string(), "other".to_string())].into();
    let why = refused(engine.activate(id("p2"), bad, Vec::new()));
    assert!(why.contains("source"), "{why}");
    let why = refused(engine.retry(id("r1"), [InstanceId::new("t", "zz")].into()));
    assert!(why.contains("t/zz"), "{why}");
    let why = refused(engine.write(id("w4"), vec![], vec![put("src", i64::MAX, 1.0)]));
    assert!(why.contains("unbounded"), "{why}");
    let why = refused(engine.write(id("w5"), vec![], vec![put("src", 1, f64::NAN)]));
    assert!(why.contains("finite"), "{why}");
    let rows = (0..4).map(|t| put("src", t, 1.0)).collect();
    let why = refused(engine.write(id("w6"), vec![], rows));
    assert!(why.contains("rows"), "{why}");
    let long = "s".repeat(2048);
    let why = refused(engine.write(id("w7"), vec![], vec![put(&long, 1, 1.0)]));
    assert!(why.contains("bytes"), "{why}");
    // Nothing refused was appended; a refused identity is free to use.
    assert_eq!(engine.status().accepted, 2);
    engine
        .write(id("w1"), vec![], vec![put("src", 1, 1.0)])
        .unwrap();
    while engine.step().unwrap().is_some() {}
    let n = engine.status().published;
    assert_eq!(stored(&*store, n, "out"), [(0, Value::Number(1.0))].into());
}

#[test]
fn a_full_inbox_refuses_until_an_epoch_applies() {
    let raising = Arc::new(AtomicBool::new(false));
    let engine = manual(Arc::new(MemoryStore::new()), &raising, |s| {
        s.max_pending = 2
    });
    engine
        .write(id("1"), vec![], vec![put("src", 1, 1.0)])
        .unwrap();
    engine
        .write(id("2"), vec![], vec![put("src", 2, 1.0)])
        .unwrap();
    let full = engine.write(id("3"), vec![], vec![put("src", 3, 1.0)]);
    assert!(
        matches!(full, Err(Error::Capacity { pending: 2 })),
        "{full:?}"
    );
    // A resent request is answered, full or not.
    assert_eq!(
        engine
            .write(id("1"), vec![], vec![put("src", 1, 1.0)])
            .unwrap(),
        Receipt { sequence: 1 }
    );
    engine.step().unwrap();
    engine
        .write(id("3"), vec![], vec![put("src", 3, 1.0)])
        .unwrap();
}

#[test]
fn a_resent_request_gets_its_receipt_while_its_identity_is_kept() {
    let raising = Arc::new(AtomicBool::new(false));
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = manual(store.clone(), &raising, |s| s.identities = 3);
    let one = || vec![put("src", 1, 1.0)];
    let first = engine.write(id("a"), vec![], one()).unwrap();
    assert_eq!(engine.write(id("a"), vec![], one()).unwrap(), first);
    let why = refused(engine.write(id("a"), vec![], vec![put("src", 1, 2.0)]));
    assert!(why.contains("another payload"), "{why}");
    engine.step().unwrap();
    assert_eq!(
        engine.write(id("a"), vec![], one()).unwrap(),
        first,
        "once applied"
    );
    for n in 0..3 {
        engine
            .write(
                id(&n.to_string()),
                vec![],
                vec![put("src", 2, f64::from(n))],
            )
            .unwrap();
    }
    engine.step().unwrap();
    // Three requests later, the identity is forgotten: a new request.
    let again = engine.write(id("a"), vec![], one()).unwrap();
    assert_eq!(again, Receipt { sequence: 5 });
}

fn encoded_request_limits_and_retries(backend: Backend) {
    let one = || vec![put("src", 1, 1.0)];
    let bytes = Entry::new(
        id("a"),
        Request::Write {
            deletes: vec![],
            rows: one(),
        },
    )
    .unwrap()
    .payload()
    .len();
    let engine = backend.engine(Settings {
        max_request_rows: 1,
        max_request_bytes: bytes,
        ..settings(true)
    });
    let first = engine.write(id("a"), vec![], one()).unwrap();
    assert_eq!(engine.write(id("a"), vec![], one()).unwrap(), first);

    let changed = f64::from_bits(1.0_f64.to_bits() + 1);
    let why = refused(engine.write(id("a"), vec![], vec![put("src", 1, changed)]));
    assert!(why.contains("another payload"), "{why}");
    let why = refused(engine.write(id("rows"), vec![], vec![put("src", 1, 1.0); 2]));
    assert!(why.contains("rows"), "{why}");
    let why = refused(engine.write(id("bytes"), vec![], vec![put(&"s".repeat(bytes), 1, 1.0)]));
    assert!(why.contains("bytes"), "{why}");
    assert_eq!(engine.status().accepted, first.sequence);

    engine.step().unwrap();
    assert_eq!(engine.write(id("a"), vec![], one()).unwrap(), first);
    engine.close(false).unwrap();
}

#[test]
fn duckdb_enforces_encoded_request_limits_and_retry_identity() {
    encoded_request_limits_and_retries(Backend::duckdb());
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_enforces_encoded_request_limits_and_retry_identity() {
    encoded_request_limits_and_retries(Backend::postgres());
}

#[test]
fn identities_are_shared_by_concurrent_callers() {
    let raising = Arc::new(AtomicBool::new(false));
    let engine = manual(Arc::new(MemoryStore::new()), &raising, |s| {
        s.admission_requests = 3
    });
    let receipts: Vec<Receipt> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..16)
            .map(|k| {
                let engine = &engine;
                scope.spawn(move || {
                    let n = k % 4;
                    engine
                        .write(id(&n.to_string()), vec![], vec![put("src", n, 1.0)])
                        .unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let distinct: BTreeSet<Receipt> = receipts.iter().copied().collect();
    assert_eq!(distinct.len(), 4, "{receipts:?}");
    assert_eq!(engine.status().accepted, 4);
}

#[test]
fn an_activation_brings_the_bytes_of_its_modules() {
    let backend = Backend::duckdb();
    let raising = Arc::new(AtomicBool::new(false));
    let mut executors = executors(raising);
    executors.loads_modules = true;
    let engine = Engine::open(backend.store(), executors, settings(true)).unwrap();
    let m = module(b"def sum(rows, context): ...\n", "/srv/functions.py");
    let why = refused(engine.activate(id("p1"), plan(&m.digest), Vec::new()));
    assert!(why.contains("neither given nor stored"), "{why}");
    let wrong = Module {
        bytes: b"other".to_vec(),
        ..m.clone()
    };
    let why = refused(engine.activate(id("p1"), plan(&m.digest), vec![wrong]));
    assert!(why.contains("not at digest"), "{why}");
    engine
        .activate(id("p1"), plan(&m.digest), vec![m.clone()])
        .unwrap();
    assert_eq!(
        backend.store().module(&m.module, &m.digest).unwrap(),
        Some(m.clone()),
        "stored with the request"
    );
    // The store has it now: a plan naming it needs no bytes.
    let mut again = plan(&m.digest);
    again
        .instances
        .get_mut(&InstanceId::new("t", "a"))
        .unwrap()
        .parameters
        .insert("k".into(), Json::from(1));
    engine.activate(id("p2"), again, Vec::new()).unwrap();
    engine.close(true).unwrap();
}

#[test]
fn an_empty_retry_retries_every_failed_instance() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let raising = Arc::new(AtomicBool::new(true));
    let engine = manual(store.clone(), &raising, |_| {});
    engine.activate(id("plan"), plan("0"), Vec::new()).unwrap();
    engine
        .write(id("w1"), vec![], vec![put("src", 1, 2.0)])
        .unwrap();
    engine.step().unwrap();
    let n = engine.step().unwrap().unwrap();
    let a = InstanceId::new("t", "a");
    assert!(store.maintenance(n).unwrap()[&a].error.is_some(), "failed");
    raising.store(false, Ordering::Relaxed);
    // An unrelated write leaves the failure kept.
    engine
        .write(id("w2"), vec![], vec![put("elsewhere", 1, 2.0)])
        .unwrap();
    let n = engine.step().unwrap().unwrap();
    assert!(store.maintenance(n).unwrap().contains_key(&a), "kept");
    engine.retry(id("r"), BTreeSet::new()).unwrap();
    let n = engine.step().unwrap().unwrap();
    assert!(store.maintenance(n).unwrap().is_empty(), "retried");
    assert_eq!(stored(&*store, n, "out"), [(0, Value::Number(2.0))].into());
}

/// An executor that cannot attempt runs while `failing` is set.
struct Broken {
    inner: Reference,
    failing: Arc<AtomicBool>,
}

impl Executor for Broken {
    fn evaluate(&self, run: &Run) -> escapement_exec::Result<Attempt> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(escapement_exec::Error::Worker("no workers".into()));
        }
        self.inner.evaluate(run)
    }
}

#[test]
fn a_fault_keeps_requests_pending_until_an_epoch_can_be_built() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let failing = Arc::new(AtomicBool::new(true));
    let raising = Arc::new(AtomicBool::new(false));
    let broken = Broken {
        inner: Reference::new().per_window(MODULE, "sum", sum(raising)),
        failing: failing.clone(),
    };
    let engine = Engine::open(
        store.clone(),
        Executors::shared(Arc::new(broken)),
        settings(false),
    )
    .unwrap();
    engine.activate(id("plan"), plan("0"), Vec::new()).unwrap();
    let w = engine
        .write(id("w"), vec![], vec![put("src", 1, 2.0)])
        .unwrap();
    assert!(
        eventually(10, || engine.status().fault.is_some()),
        "a fault"
    );
    let status = engine.status();
    assert!(status.pending() >= 1, "{status:?}");
    assert!(matches!(
        engine.snapshot_after(w, Duration::from_millis(20)),
        Err(Error::Timeout)
    ));
    failing.store(false, Ordering::Relaxed);
    let snapshot = engine.snapshot_after(w, Duration::from_secs(10)).unwrap();
    assert_eq!(engine.status().fault, None);
    assert_eq!(
        stored(&*store, snapshot.epoch(), "out"),
        [(0, Value::Number(2.0))].into()
    );
    engine.close(true).unwrap();
}

#[test]
fn closing_without_draining_keeps_requests_pending() {
    let mut backend = Backend::duckdb();
    let raising = Arc::new(AtomicBool::new(false));
    let engine = manual(backend.store(), &raising, |_| {});
    engine.activate(id("plan"), plan("0"), Vec::new()).unwrap();
    engine.step().unwrap();
    let w = engine
        .write(id("w"), vec![], vec![put("src", 1, 2.0)])
        .unwrap();
    assert!(matches!(
        engine.snapshot_after(w, Duration::ZERO),
        Err(Error::Timeout)
    ));
    engine.close(false).unwrap();
    backend.reopen();
    let engine = manual(backend.store(), &raising, |_| {});
    assert_eq!(engine.status().pending(), 1);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(false));
    let snapshot = engine.snapshot_after(w, Duration::from_secs(10)).unwrap();
    assert_eq!(engine.status().pending(), 0);
    assert_eq!(
        common::fixture::numbers_of(&snapshot, "out"),
        vec![(0, 2.0)]
    );
    assert!(engine.step().is_err(), "the threads build epochs");
    engine.close(true).unwrap();
}

#[test]
fn draining_tries_a_paused_epoch_again() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let failing = Arc::new(AtomicBool::new(true));
    let broken = Broken {
        inner: Reference::new().per_window(MODULE, "sum", sum(Arc::new(AtomicBool::new(false)))),
        failing: failing.clone(),
    };
    let mut s = settings(false);
    s.fault_backoff = Duration::from_secs(3600);
    let engine = Engine::open(store.clone(), Executors::shared(Arc::new(broken)), s).unwrap();
    engine.activate(id("plan"), plan("0"), Vec::new()).unwrap();
    engine
        .write(id("w"), vec![], vec![put("src", 1, 2.0)])
        .unwrap();
    assert!(
        eventually(10, || engine.status().fault.is_some()),
        "a fault"
    );
    // Paused for an hour; a drain tries at once.
    failing.store(false, Ordering::Relaxed);
    engine.close(true).unwrap();
    assert_eq!(store.applied().unwrap(), store.accepted().unwrap());
}
