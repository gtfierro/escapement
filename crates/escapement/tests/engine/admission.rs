//! The current engine's `tests/admission.rs`, translated: group commit,
//! admission limits, identities and failed admissions (decisions 3 and 15).

use crate::common::faulty::Faulty;
use crate::common::fixture::{Raising, executors, numbers_of, put, sums};
use crate::common::{Backend, module, settings};
use escapement::exec::reference::{PerWindow, Raise, Reference};
use escapement::exec::testing::MODULE;
use escapement::geometry::{Interval, Window};
use escapement::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
};
use escapement::repair::testing::stored;
use escapement::series::{Entry, MemoryStore, Request, Store, Value};
use escapement::{Engine, Error, Executors, Module, Receipt, RequestId, Row, Settings};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

fn id(source: &str, key: &str) -> RequestId {
    RequestId::new(source, key)
}

fn engine(backend: &Backend, settings: Settings) -> Engine {
    Engine::open(backend.store(), executors(&Raising::default()), settings).unwrap()
}

fn sequence(r: &escapement::Result<Receipt>) -> Option<u64> {
    r.as_ref().ok().map(|r| r.sequence)
}

/// Sends each request from a thread of its own, all at once.
fn at_once(
    engine: &Engine,
    requests: Vec<(RequestId, Vec<Row>)>,
) -> Vec<escapement::Result<Receipt>> {
    let barrier = Barrier::new(requests.len());
    std::thread::scope(|scope| {
        let handles: Vec<_> = requests
            .into_iter()
            .map(|(id, rows)| {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    engine.write(id, Vec::new(), rows)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

/// Requests sent at once get what each would alone: a resent identity its
/// receipt, a refused request its refusal. A write may put one key twice:
/// the later row wins (the old engine refused it).
#[test]
fn a_batch_gives_each_request_the_result_it_would_get_alone_in_one_transaction() {
    let backend = Backend::duckdb();
    let e = engine(&backend, settings(true));
    e.activate(id("admin", "plan"), sums(), Vec::new()).unwrap();
    let results = at_once(
        &e,
        vec![
            (id("sensors", "a"), vec![put("a", 0, 1.0)]),
            (id("sensors", "a"), vec![put("a", 0, 1.0)]),
            (
                id("sensors", "twice"),
                vec![put("c", 0, 1.0), put("c", 0, 2.0)],
            ),
            (id("sensors", "derived"), vec![put("out", 0, 1.0)]),
            (id("sensors", "b"), vec![put("b", 0, 2.0)]),
        ],
    );
    assert_eq!(sequence(&results[0]), sequence(&results[1]));
    assert!(sequence(&results[0]).is_some());
    assert!(sequence(&results[2]).is_some());
    assert!(
        matches!(results[3], Err(Error::Refused(_))),
        "{:?}",
        results[3]
    );
    let accepted: BTreeSet<u64> = results.iter().filter_map(sequence).collect();
    assert_eq!(accepted, (2..=4).collect());
    assert_eq!(e.status().accepted, 4);
    assert!(e.status().admissions <= 4);
    // The same identity with another payload is refused; resending gets
    // the same receipt.
    let other = e.write(id("sensors", "a"), Vec::new(), vec![put("a", 0, 9.0)]);
    assert!(matches!(other, Err(Error::Refused(_))), "{other:?}");
    let again = e.write(id("sensors", "b"), Vec::new(), vec![put("b", 0, 2.0)]);
    assert_eq!(sequence(&again), sequence(&results[4]));
    while e.step().unwrap().is_some() {}
    let s = e.snapshot();
    assert_eq!(numbers_of(&s, "a"), [(0, 1.0)]);
    assert_eq!(numbers_of(&s, "b"), [(0, 2.0)]);
    assert_eq!(numbers_of(&s, "c"), [(0, 2.0)]);
}

/// A transaction holds at most `admission_requests` requests, and a
/// request larger than `admission_bytes` goes alone.
#[test]
fn admission_limits_split_a_batch_into_transactions() {
    for (requests, bytes, least) in [(2, 16 << 20, 3), (128, 1, 5)] {
        let backend = Backend::memory();
        let s = Settings {
            admission_requests: requests,
            admission_bytes: bytes,
            ..settings(true)
        };
        let e = engine(&backend, s);
        let sent = (0..5)
            .map(|i| (id("sensors", &format!("r{i}")), vec![put("a", i, 1.0)]))
            .collect();
        let results = at_once(&e, sent);
        let accepted: BTreeSet<u64> = results.iter().filter_map(sequence).collect();
        assert_eq!(accepted, (1..=5).collect());
        let admissions = e.status().admissions;
        assert!(
            admissions >= least,
            "{admissions} transactions for {requests} and {bytes} B"
        );
        if bytes == 1 {
            assert_eq!(admissions, 5);
        }
    }
}

/// Requests after an activation are checked against the streams it adds:
/// a write to its output is refused. (The old engine also admitted an
/// activation in a transaction of its own; it now shares one, in order.)
#[test]
fn an_activation_is_admitted_alone_and_later_requests_see_its_streams() {
    let backend = Backend::memory();
    let e = engine(&backend, settings(true));
    let a = e.write(id("admin", "a"), Vec::new(), vec![put("src", 1, 1.0)]);
    let plan = e.activate(id("admin", "plan"), sums(), Vec::new());
    let r = e.write(id("admin", "r"), Vec::new(), vec![put("out", 1, 1.0)]);
    let b = e.write(id("admin", "b"), Vec::new(), vec![put("b", 1, 1.0)]);
    assert_eq!(
        [sequence(&a), sequence(&plan), sequence(&r), sequence(&b)],
        [Some(1), Some(2), None, Some(3)]
    );
    assert!(matches!(r, Err(Error::Refused(_))), "{r:?}");
}

/// A full inbox refuses what comes after, in the same transaction too.
#[test]
fn the_inbox_limit_can_fall_inside_a_batch() {
    let backend = Backend::memory();
    let e = engine(
        &backend,
        Settings {
            max_pending: 2,
            ..settings(true)
        },
    );
    let results: Vec<_> = (0..4)
        .map(|i| {
            e.write(
                id("sensors", &format!("r{i}")),
                Vec::new(),
                vec![put("a", i, 1.0)],
            )
        })
        .collect();
    assert_eq!(
        results.iter().map(sequence).collect::<Vec<_>>(),
        [Some(1), Some(2), None, None]
    );
    assert!(
        matches!(results[2], Err(Error::Capacity { pending: 2 })),
        "{:?}",
        results[2]
    );
    let concurrent = at_once(
        &e,
        (4..8)
            .map(|i| (id("sensors", &format!("r{i}")), vec![put("a", i, 1.0)]))
            .collect(),
    );
    assert!(
        concurrent
            .iter()
            .all(|r| matches!(r, Err(Error::Capacity { .. })))
    );
}

/// Identities are kept for the `identities` most recent requests and for
/// every request not yet applied, across reopening. The old engine forgot
/// them a generation at a time; the new one forgets an applied request's
/// once it is more than `identities` sequences older than the last
/// accepted, so the sequences differ from the old case's.
#[test]
fn a_retry_generation_can_rotate_inside_a_batch_and_survives_reopening() {
    let mut backend = Backend::duckdb();
    let s = Settings {
        identities: 2,
        ..settings(true)
    };
    let send = |e: &Engine, key: &str, minute: i64| {
        sequence(&e.write(id("sensors", key), Vec::new(), vec![put("a", minute, 1.0)]))
    };
    {
        let e = engine(&backend, s.clone());
        assert_eq!([send(&e, "a", 1), send(&e, "b", 2)], [Some(1), Some(2)]);
        e.step().unwrap();
        // Appending d forgets a, applied and three requests back.
        assert_eq!([send(&e, "c", 3), send(&e, "d", 4)], [Some(3), Some(4)]);
        e.step().unwrap();
        assert_eq!([send(&e, "e", 5), send(&e, "b", 2)], [Some(5), Some(6)]);
        // Not yet applied, b's new identity and e's are kept.
        assert_eq!(send(&e, "a", 1), Some(7));
        e.close(false).unwrap();
    }
    backend.reopen();
    let e = engine(&backend, s);
    assert_eq!(
        [
            send(&e, "e", 5),
            send(&e, "b", 2),
            send(&e, "a", 1),
            send(&e, "c", 3)
        ],
        [Some(5), Some(6), Some(7), Some(8)]
    );
}

/// A transaction that fails admits none of its requests: none is pending,
/// no identity is kept, and no stream it would create is reserved.
#[test]
fn a_failed_transaction_admits_none_of_its_requests() {
    let mut backend = Backend::duckdb();
    {
        let faulty = Faulty::new(backend.store());
        let e = Engine::open(
            faulty.clone(),
            executors(&Raising::default()),
            settings(true),
        )
        .unwrap();
        e.write(id("sensors", "a"), Vec::new(), vec![put("src", 1, 1.0)])
            .unwrap();
        faulty.fail("append", 2);
        let x = e.write(id("sensors", "x"), Vec::new(), vec![put("c", 0, 1.0)]);
        // `out` would be a source stream.
        let r = e.write(id("sensors", "r"), Vec::new(), vec![put("out", 1, 1.0)]);
        assert!(matches!(x, Err(Error::Fault(_))), "{x:?}");
        assert!(matches!(r, Err(Error::Fault(_))), "{r:?}");
        assert_eq!(e.status().accepted, 1);
        e.activate(id("admin", "plan"), sums(), Vec::new()).unwrap();
        let again = [
            e.write(id("sensors", "r"), Vec::new(), vec![put("b", 1, 1.0)]),
            e.write(id("sensors", "x"), Vec::new(), vec![put("c", 0, 2.0)]),
        ];
        assert_eq!(
            again.iter().map(sequence).collect::<Vec<_>>(),
            [Some(3), Some(4)]
        );
        e.close(false).unwrap();
    }
    backend.reopen();
    let e = engine(&backend, settings(true));
    assert_eq!(e.status().accepted, 4);
    while e.step().unwrap().is_some() {}
    assert_eq!(numbers_of(&e.snapshot(), "c"), [(0, 2.0)]);
}

/// Callers at once share transactions, and take consecutive sequences; each
/// caller's requests keep their order.
#[test]
fn concurrent_submissions_share_transactions_and_take_consecutive_sequences() {
    let backend = Backend::duckdb();
    let e = Arc::new(engine(&backend, settings(true)));
    let (threads, each) = (8i64, 40i64);
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let e = e.clone();
            std::thread::spawn(move || {
                (0..each)
                    .map(|i| {
                        let rows = vec![put("a", t * each + i, 1.0)];
                        e.write(id(&format!("sender-{t}"), &i.to_string()), Vec::new(), rows)
                            .unwrap()
                            .sequence
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut all = BTreeSet::new();
    for handle in handles {
        let sequences = handle.join().unwrap();
        assert!(sequences.is_sorted());
        all.extend(sequences);
    }
    let total = (threads * each) as u64;
    assert_eq!(all, (1..=total).collect());
    let status = e.status();
    assert_eq!(status.accepted, total);
    assert!(status.admissions < total, "{status:?}");
}

// ---------------------------------------------------------------------------
// Request validation, capacity, retry identities, grouped writes & modules

fn group_identities_survive_until_acknowledged(backend: Backend) {
    let settings = Settings {
        epoch_requests: 1,
        identities: 1,
        ..settings(true)
    };
    let engine = Engine::open(backend.store(), ref_executors(Arc::default()), settings).unwrap();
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

fn sum_fn(raising: Arc<AtomicBool>) -> PerWindow {
    Arc::new(move |call| {
        if raising.load(Ordering::Relaxed) {
            return Err(Raise::Raised("raising".into()));
        }
        let total: f64 = call.rows.iter().filter_map(|r| r.value.number()).sum();
        Ok([(
            "p".to_string(),
            vec![(call.body.start, escapement::exec::Value::Number(total))],
        )]
        .into())
    })
}

fn ref_executors(raising: Arc<AtomicBool>) -> Executors {
    Executors::shared(Arc::new(Reference::new().per_window(
        MODULE,
        "sum",
        sum_fn(raising),
    )))
}

fn single_bucket_plan(digest: &str) -> Plan {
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

fn row(stream: &str, time: i64, x: f64) -> Row {
    Row {
        stream: stream.into(),
        time,
        value: Some(Value::Number(x)),
    }
}

fn req_id(n: &str) -> RequestId {
    RequestId::new("test", n)
}

fn manual(
    store: Arc<dyn Store>,
    raising: &Arc<AtomicBool>,
    edit: impl FnOnce(&mut Settings),
) -> Engine {
    let mut s = settings(true);
    edit(&mut s);
    Engine::open(store, ref_executors(raising.clone()), s).unwrap()
}

fn refused(r: escapement::Result<Receipt>) -> String {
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
    engine
        .activate(req_id("plan"), single_bucket_plan("0"), Vec::new())
        .unwrap();
    // Settled at admission, before any epoch: `out` is derived.
    let why = refused(engine.write(req_id("w1"), vec![], vec![row("out", 1, 1.0)]));
    assert!(why.contains("derived"), "{why}");
    let why = refused(engine.write(req_id("w2"), vec![("out".into(), Interval::ALL)], vec![]));
    assert!(why.contains("derived"), "{why}");
    // A source stream written first cannot become an output.
    engine
        .write(req_id("w3"), vec![], vec![row("other", 1, 1.0)])
        .unwrap();
    let mut bad = single_bucket_plan("0");
    bad.instances
        .get_mut(&InstanceId::new("t", "a"))
        .unwrap()
        .outputs = [("p".to_string(), "other".to_string())].into();
    let why = refused(engine.activate(req_id("p2"), bad, Vec::new()));
    assert!(why.contains("source"), "{why}");
    let why = refused(engine.retry(req_id("r1"), [InstanceId::new("t", "zz")].into()));
    assert!(why.contains("t/zz"), "{why}");
    let why = refused(engine.write(req_id("w4"), vec![], vec![row("src", i64::MAX, 1.0)]));
    assert!(why.contains("unbounded"), "{why}");
    let why = refused(engine.write(req_id("w5"), vec![], vec![row("src", 1, f64::NAN)]));
    assert!(why.contains("finite"), "{why}");
    let rows = (0..4).map(|t| row("src", t, 1.0)).collect();
    let why = refused(engine.write(req_id("w6"), vec![], rows));
    assert!(why.contains("rows"), "{why}");
    let long = "s".repeat(2048);
    let why = refused(engine.write(req_id("w7"), vec![], vec![row(&long, 1, 1.0)]));
    assert!(why.contains("bytes"), "{why}");
    // Nothing refused was appended; a refused identity is free to use.
    assert_eq!(engine.status().accepted, 2);
    engine
        .write(req_id("w1"), vec![], vec![row("src", 1, 1.0)])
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
        .write(req_id("1"), vec![], vec![row("src", 1, 1.0)])
        .unwrap();
    engine
        .write(req_id("2"), vec![], vec![row("src", 2, 1.0)])
        .unwrap();
    let full = engine.write(req_id("3"), vec![], vec![row("src", 3, 1.0)]);
    assert!(
        matches!(full, Err(Error::Capacity { pending: 2 })),
        "{full:?}"
    );
    // A resent request is answered, full or not.
    assert_eq!(
        engine
            .write(req_id("1"), vec![], vec![row("src", 1, 1.0)])
            .unwrap(),
        Receipt { sequence: 1 }
    );
    engine.step().unwrap();
    engine
        .write(req_id("3"), vec![], vec![row("src", 3, 1.0)])
        .unwrap();
}

#[test]
fn a_resent_request_gets_its_receipt_while_its_identity_is_kept() {
    let raising = Arc::new(AtomicBool::new(false));
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = manual(store.clone(), &raising, |s| s.identities = 3);
    let one = || vec![row("src", 1, 1.0)];
    let first = engine.write(req_id("a"), vec![], one()).unwrap();
    assert_eq!(engine.write(req_id("a"), vec![], one()).unwrap(), first);
    let why = refused(engine.write(req_id("a"), vec![], vec![row("src", 1, 2.0)]));
    assert!(why.contains("another payload"), "{why}");
    engine.step().unwrap();
    assert_eq!(
        engine.write(req_id("a"), vec![], one()).unwrap(),
        first,
        "once applied"
    );
    for n in 0..3 {
        engine
            .write(
                req_id(&n.to_string()),
                vec![],
                vec![row("src", 2, f64::from(n))],
            )
            .unwrap();
    }
    engine.step().unwrap();
    // Three requests later, the identity is forgotten: a new request.
    let again = engine.write(req_id("a"), vec![], one()).unwrap();
    assert_eq!(again, Receipt { sequence: 5 });
}

fn encoded_request_limits_and_retries(backend: Backend) {
    let one = || vec![row("src", 1, 1.0)];
    let bytes = Entry::new(
        req_id("a"),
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
    let first = engine.write(req_id("a"), vec![], one()).unwrap();
    assert_eq!(engine.write(req_id("a"), vec![], one()).unwrap(), first);

    let changed = f64::from_bits(1.0_f64.to_bits() + 1);
    let why = refused(engine.write(req_id("a"), vec![], vec![row("src", 1, changed)]));
    assert!(why.contains("another payload"), "{why}");
    let why = refused(engine.write(req_id("rows"), vec![], vec![row("src", 1, 1.0); 2]));
    assert!(why.contains("rows"), "{why}");
    let why = refused(engine.write(
        req_id("bytes"),
        vec![],
        vec![row(&"s".repeat(bytes), 1, 1.0)],
    ));
    assert!(why.contains("bytes"), "{why}");
    assert_eq!(engine.status().accepted, first.sequence);

    engine.step().unwrap();
    assert_eq!(engine.write(req_id("a"), vec![], one()).unwrap(), first);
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
                        .write(req_id(&n.to_string()), vec![], vec![row("src", n, 1.0)])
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
    let mut executors = ref_executors(raising);
    executors.loads_modules = true;
    let engine = Engine::open(backend.store(), executors, settings(true)).unwrap();
    let m = module(b"def sum(rows, context): ...\n", "/srv/functions.py");
    let why = refused(engine.activate(req_id("p1"), single_bucket_plan(&m.digest), Vec::new()));
    assert!(why.contains("neither given nor stored"), "{why}");
    let wrong = Module {
        bytes: b"other".to_vec(),
        ..m.clone()
    };
    let why = refused(engine.activate(req_id("p1"), single_bucket_plan(&m.digest), vec![wrong]));
    assert!(why.contains("not at digest"), "{why}");
    engine
        .activate(req_id("p1"), single_bucket_plan(&m.digest), vec![m.clone()])
        .unwrap();
    assert_eq!(
        backend.store().module(&m.module, &m.digest).unwrap(),
        Some(m.clone()),
        "stored with the request"
    );
    // The store has it now: a plan naming it needs no bytes.
    let mut again = single_bucket_plan(&m.digest);
    again
        .instances
        .get_mut(&InstanceId::new("t", "a"))
        .unwrap()
        .parameters
        .insert("k".into(), Json::from(1));
    engine.activate(req_id("p2"), again, Vec::new()).unwrap();
    engine.close(true).unwrap();
}
