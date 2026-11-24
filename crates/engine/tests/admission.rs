//! The current engine's `tests/admission.rs`, translated: group commit,
//! admission limits, identities and failed admissions (decisions 3 and 15).

mod common;

use common::faulty::Faulty;
use common::fixture::{Raising, executors, numbers_of, put, sums};
use common::{Backend, settings};
use escapement_engine::{Engine, Error, Receipt, RequestId, Row, Settings};
use std::collections::BTreeSet;
use std::sync::{Arc, Barrier};

fn id(source: &str, key: &str) -> RequestId {
    RequestId::new(source, key)
}

fn engine(backend: &Backend, settings: Settings) -> Engine {
    Engine::open(backend.store(), executors(&Raising::default()), settings).unwrap()
}

fn sequence(r: &escapement_engine::Result<Receipt>) -> Option<u64> {
    r.as_ref().ok().map(|r| r.sequence)
}

/// Sends each request from a thread of its own, all at once.
fn at_once(
    engine: &Engine,
    requests: Vec<(RequestId, Vec<Row>)>,
) -> Vec<escapement_engine::Result<Receipt>> {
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
