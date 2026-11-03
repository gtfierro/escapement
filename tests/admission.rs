#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{collections::BTreeSet, path::Path, sync::Arc, thread};
use support::*;

fn engine(path: &Path, limits: Limits) -> Engine {
    Engine::open(path.join("data.duckdb"), limits, Arc::new(NativeExecutor)).unwrap()
}

fn mutations(mutations: Vec<Mutation>) -> Request {
    Request::Mutations { mutations }
}

fn batch(requests: &[(&str, Vec<Mutation>)]) -> Vec<(String, Request)> {
    requests
        .iter()
        .map(|(id, m)| (id.to_string(), mutations(m.clone())))
        .collect()
}

fn sequences(results: &[Result<Receipt>]) -> Vec<Option<u64>> {
    results
        .iter()
        .map(|result| result.as_ref().ok().map(|receipt| receipt.sequence))
        .collect()
}

#[test]
fn a_batch_gives_each_request_the_result_it_would_get_alone_in_one_transaction() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(directory.path(), Limits::default());
    let results = e.submit_many(
        "sensors",
        batch(&[
            ("a", vec![put(A, 0, 1.0)]),
            ("a", vec![put(A, 0, 1.0)]),
            ("a", vec![put(A, 0, 9.0)]),
            ("dupe", vec![put(B, 0, 1.0), put(B, 0, 2.0)]),
            ("b", vec![put(B, 0, 2.0)]),
        ]),
    );
    assert_eq!(sequences(&results), [Some(1), Some(1), None, None, Some(2)]);
    assert!(matches!(results[2], Err(Error::RetryConflict)));
    assert!(matches!(results[3], Err(Error::Invalid(_))));
    let status = e.status().unwrap();
    assert_eq!((status.accepted, status.admission_commits), (2, 1));
    assert_eq!(status.admitted_requests, 2);
    // A retry of the batch returns the same receipts.
    let retried = e.submit_many("sensors", batch(&[("b", vec![put(B, 0, 2.0)])]));
    assert_eq!(sequences(&retried), [Some(2)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    assert_eq!(
        (value(&snapshot, A), value(&snapshot, B)),
        (Some(1.0), Some(2.0))
    );
}

#[test]
fn admission_limits_split_a_batch_into_transactions() {
    let directory = tempfile::tempdir().unwrap();
    let limits = Limits {
        admission_requests: 2,
        ..Limits::default()
    };
    let e = engine(directory.path(), limits);
    let requests: Vec<_> = (0..5)
        .map(|i| (format!("r{i}"), mutations(vec![put(A, i, 1.0)])))
        .collect();
    let results = e.submit_many("sensors", requests);
    assert_eq!(sequences(&results), (1..=5).map(Some).collect::<Vec<_>>());
    assert_eq!(e.status().unwrap().admission_commits, 3);
}

#[test]
fn an_activation_is_admitted_alone_and_later_requests_see_its_streams() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(directory.path(), Limits::default());
    let results = e.submit_many(
        "admin",
        vec![
            ("a".into(), mutations(vec![put(A, 1, 1.0)])),
            ("plan".into(), Request::Activate { plan: plan(false) }),
            ("r".into(), mutations(vec![put(R, 1, 1.0)])),
            ("b".into(), mutations(vec![put(B, 1, 1.0)])),
        ],
    );
    assert_eq!(sequences(&results), [Some(1), Some(2), None, Some(3)]);
    assert!(matches!(results[2], Err(Error::Invalid(_))));
    assert_eq!(e.status().unwrap().admission_commits, 3);
}

#[test]
fn the_inbox_limit_can_fall_inside_a_batch() {
    let directory = tempfile::tempdir().unwrap();
    let limits = Limits {
        max_pending_requests: 2,
        ..Limits::default()
    };
    let e = engine(directory.path(), limits);
    let requests: Vec<_> = (0..4)
        .map(|i| (format!("r{i}"), mutations(vec![put(A, i, 1.0)])))
        .collect();
    let results = e.submit_many("sensors", requests);
    assert_eq!(sequences(&results), [Some(1), Some(2), None, None]);
    assert!(matches!(results[2], Err(Error::Capacity(_))));
}

#[test]
fn a_retry_generation_can_rotate_inside_a_batch_and_survives_reopening() {
    let directory = tempfile::tempdir().unwrap();
    let limits = Limits {
        max_pending_requests: 2,
        retry_window: 2,
        ..Limits::default()
    };
    fn one(id: &str, minute: i64) -> (&str, Vec<Mutation>) {
        (id, vec![put(A, minute, 1.0)])
    }
    {
        let e = engine(directory.path(), limits.clone());
        let first = e.submit_many("sensors", batch(&[one("a", 1), one("b", 2)]));
        assert_eq!(sequences(&first), [Some(1), Some(2)]);
        e.step().unwrap();
        let second = e.submit_many("sensors", batch(&[one("c", 3), one("d", 4)]));
        assert_eq!(sequences(&second), [Some(3), Some(4)]);
        e.step().unwrap();
        // e starts a generation, which forgets a and b, so a is new again.
        let third = e.submit_many("sensors", batch(&[one("e", 5), one("a", 1)]));
        assert_eq!(sequences(&third), [Some(5), Some(6)]);
    }
    let e = engine(directory.path(), limits);
    let retried = e.submit_many("sensors", batch(&[one("a", 1), one("c", 3), one("e", 5)]));
    assert_eq!(sequences(&retried), [Some(6), Some(3), Some(5)]);
}

#[test]
fn a_failed_transaction_admits_none_of_its_requests() {
    let directory = tempfile::tempdir().unwrap();
    {
        let e = engine(directory.path(), Limits::default());
        e.submit("sensors", "a", mutations(vec![put(A, 1, 1.0)]))
            .unwrap();
        e.fail_next_admission().unwrap();
        let failed = e.submit_many(
            "sensors",
            batch(&[
                ("x", vec![put(C, 0, 1.0)]),
                ("r", vec![put(R, 1, 1.0)]),
                ("x", vec![put(C, 0, 1.0)]),
                ("x", vec![put(C, 0, 2.0)]),
            ]),
        );
        assert!(
            failed
                .iter()
                .all(|result| matches!(result, Err(Error::Storage(_))))
        );
        assert_eq!(e.status().unwrap().accepted, 1);
        // Neither the retry identities nor R's ownership as a source remain.
        e.submit("admin", "plan", Request::Activate { plan: plan(false) })
            .unwrap();
        let again = e.submit_many(
            "sensors",
            batch(&[("r", vec![put(B, 1, 1.0)]), ("x", vec![put(C, 0, 2.0)])]),
        );
        assert_eq!(sequences(&again), [Some(3), Some(4)]);
    }
    let e = engine(directory.path(), Limits::default());
    assert_eq!(e.status().unwrap().accepted, 4);
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), C), Some(2.0));
}

#[test]
fn concurrent_submissions_share_transactions_and_take_consecutive_sequences() {
    let directory = tempfile::tempdir().unwrap();
    let e = Arc::new(engine(directory.path(), Limits::default()));
    let (threads, each): (i64, i64) = (8, 40);
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let e = e.clone();
            thread::spawn(move || {
                (0..each)
                    .map(|i| {
                        let request = mutations(vec![put(A, t * each + i, 1.0)]);
                        e.submit(&format!("sender-{t}"), &i.to_string(), request)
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
        // One caller's requests keep their order.
        assert!(sequences.is_sorted());
        all.extend(sequences);
    }
    let total = (threads * each) as u64;
    assert_eq!(all, (1..=total).collect());
    let status = e.status().unwrap();
    assert_eq!(status.admitted_requests, total);
    assert!(status.admission_commits < total, "{status:?}");
}
