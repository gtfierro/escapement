//! A process that stops around a commit: aborted inside the publishing
//! transaction, the store reopens at the epoch before; aborted just after
//! the commit, at the new one. Either way the tables match the reference,
//! the plan is the old one or the new one entirely, the requests the epoch
//! applies are all still pending or all applied, and the next epoch
//! publishes.
//!
//! The parent test runs this test binary again as a child, naming the store
//! and the moment to stop in the environment.

use crate::common::store::{Duck, all_versions, small_plan, streams, timescale_options};
#[cfg(feature = "postgres")]
use crate::common::store::{Pg, postgres, timescale_or_skip};
use crate::support::MemoryStore;
use crate::support::contract::Fixture;
use escapement::geometry::Interval;
use escapement::series::view::{apply, apply_and_publish};
use escapement::series::{
    Changes, Entry, NewStream, Op, Publication, Request, RequestId, Result, Row, Store, StreamId,
    Value, plan_streams,
};
#[cfg(feature = "postgres")]
use escapement::store::PostgresStore;
use escapement::store::{DuckStore, Options};
use std::process::Command;
#[cfg(feature = "postgres")]
use std::time::{Duration, Instant};

const CHILD: &str = "ESCAPEMENT_STOP_CHILD";
const AT: &str = "ESCAPEMENT_STOP_AT";

fn first() -> Vec<Op> {
    (0..50)
        .map(|t| Op::Put {
            stream: StreamId(t as u32 % 2),
            time: t,
            value: Value::Number(t as f64),
        })
        .collect()
}

/// Replaces some readings, deletes others and adds new ones.
fn second() -> Vec<Op> {
    vec![
        Op::Put {
            stream: StreamId(0),
            time: 4,
            value: Value::text("corrected"),
        },
        Op::Delete {
            stream: StreamId(1),
            interval: Interval::new(10, 20),
        },
        Op::Put {
            stream: StreamId(1),
            time: 100,
            value: Value::Number(-1.0),
        },
    ]
}

fn third() -> Vec<Op> {
    vec![Op::Put {
        stream: StreamId(0),
        time: 4,
        value: Value::Number(9.0),
    }]
}

/// Three requests, appended after the first epoch. The second applies two.
fn entries() -> Vec<Entry> {
    (0..3)
        .map(|i| {
            Entry::new(
                RequestId::new("writer", format!("r{i}")),
                Request::Write {
                    deletes: vec![],
                    rows: vec![Row {
                        stream: "s0".into(),
                        time: i,
                        value: Some(Value::Number(i as f64)),
                    }],
                },
            )
            .unwrap()
        })
        .collect()
}

/// The log's frontiers, the encodings of its pending requests, its epoch
/// records and the epoch of each request.
fn log_of(store: &dyn Store) -> impl PartialEq + std::fmt::Debug {
    let pending: Vec<(u64, String)> = store
        .pending(0, usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(s, r)| (s, r.encode().unwrap()))
        .collect();
    (
        store.accepted().unwrap(),
        store.applied().unwrap(),
        pending,
        store.epochs(0, usize::MAX).unwrap(),
        store.epochs_of(&[1, 2, 3]).unwrap(),
    )
}

/// The child: publishes the first epoch, then stops while publishing the
/// second.
#[test]
fn child() {
    let Ok(target) = std::env::var(CHILD) else {
        return;
    };
    let before = std::env::var(AT).unwrap() == "before";
    let options = Options {
        schema: std::env::var("ESCAPEMENT_STOP_SCHEMA").ok(),
        ..timescale_options(16)
    };
    if target.contains("://") {
        #[cfg(feature = "postgres")]
        {
            let store = PostgresStore::open(&target, &options).unwrap();
            stop(&store, &|p, f| store.publish_with(2, p, f), before);
        }
        #[cfg(not(feature = "postgres"))]
        unreachable!("postgres feature disabled");
    } else {
        let store = DuckStore::open(target.as_ref(), &options).unwrap();
        stop(&store, &|p, f| store.publish_with(2, p, f), before);
    }
}

type PublishWith<'a> = dyn Fn(&Publication, &mut dyn FnMut() -> Result<()>) -> Result<()> + 'a;

/// The streams the second epoch's plan adds.
fn plan_added(store: &dyn Store) -> Vec<NewStream> {
    let known = store.streams().unwrap();
    plan_streams(
        &small_plan(),
        |name| known.get(name).map(|(_, kind)| kind),
        StreamId(10),
    )
    .unwrap()
}

fn stop(store: &dyn Store, publish_with: &PublishWith<'_>, before: bool) {
    apply_and_publish(store, &streams(2), &first()).unwrap();
    store.append(&entries(), &[], &[], 100).unwrap();
    let mut changes = Changes::new(1);
    apply(store, &mut changes, &second()).unwrap();
    let (plan, added) = (small_plan(), plan_added(store));
    let publication = Publication::new(&added, &changes)
        .activating(&plan)
        .through(2);
    publish_with(&publication, &mut || {
        if before {
            std::process::abort();
        }
        Ok(())
    })
    .unwrap();
    std::process::abort();
}

/// Runs the child against `target`, stopping `at` "before" or "after".
fn run_child(target: &str, schema: Option<&str>, at: &str) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "store::stopping::child",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, target)
        .env(AT, at);
    if let Some(schema) = schema {
        command.env("ESCAPEMENT_STOP_SCHEMA", schema);
    }
    let status = command.status().unwrap();
    assert!(!status.success(), "the child should have stopped itself");
}

/// Checks the reopened store against the reference, then publishes on.
fn check(store: &dyn Store, at: &str) {
    let reference = MemoryStore::new();
    apply_and_publish(&reference, &streams(2), &first()).unwrap();
    reference.append(&entries(), &[], &[], 100).unwrap();
    if at == "after" {
        let mut changes = Changes::new(1);
        apply(&reference, &mut changes, &second()).unwrap();
        let (plan, added) = (small_plan(), plan_added(&reference));
        let publication = Publication::new(&added, &changes)
            .activating(&plan)
            .through(2);
        reference.publish(2, &publication).unwrap();
    }
    let expected = if at == "after" { 2 } else { 1 };
    assert_eq!(
        store.published().unwrap(),
        expected,
        "stopped {at} the commit"
    );
    assert_eq!(all_versions(store), all_versions(&reference));
    assert_eq!(
        store.streams().unwrap().list(),
        reference.streams().unwrap().list()
    );
    for epoch in 0..=expected {
        assert_eq!(store.plan(epoch).unwrap(), reference.plan(epoch).unwrap());
    }
    let active = if at == "after" {
        small_plan()
    } else {
        Default::default()
    };
    assert_eq!(store.plan(expected).unwrap(), active);
    assert_eq!(log_of(store), log_of(&reference));
    for s in [store, &reference as &dyn Store] {
        let mut changes = Changes::new(expected);
        apply(s, &mut changes, &third()).unwrap();
        s.publish(expected + 1, &Publication::new(&[], &changes).through(3))
            .unwrap();
    }
    assert_eq!(all_versions(store), all_versions(&reference));
    assert_eq!(log_of(store), log_of(&reference));
    assert!(store.pending(0, usize::MAX).unwrap().is_empty());
}

/// Reopens, waiting a little for a stopped session's lock to go.
#[cfg(feature = "postgres")]
fn reopen(fixture: &mut Pg) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match PostgresStore::open(fixture.server.url(), &fixture.options) {
            Ok(store) => {
                fixture.store = Some(store);
                return;
            }
            Err(e) if Instant::now() < deadline => {
                eprintln!("reopening: {e}");
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("reopen: {e}"),
        }
    }
}

fn duck(at: &str) {
    let mut fixture = Duck::new();
    fixture.store = None;
    run_child(fixture.path.to_str().unwrap(), None, at);
    assert!(fixture.reopen());
    check(fixture.store(), at);
}

#[cfg(feature = "postgres")]
fn pg(mut fixture: Pg, at: &str) {
    fixture.store = None;
    let url = fixture.server.url().to_owned();
    run_child(&url, Some(fixture.schema()), at);
    reopen(&mut fixture);
    check(fixture.store(), at);
}

#[test]
fn duckdb_stopped_before_commit() {
    duck("before");
}

#[test]
fn duckdb_stopped_after_commit() {
    duck("after");
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_stopped_before_commit() {
    pg(Pg::new(postgres(), Options::default()), "before");
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_stopped_after_commit() {
    pg(Pg::new(postgres(), Options::default()), "after");
}

#[cfg(feature = "postgres")]
#[test]
fn timescale_stopped_around_commit() {
    let Some(server) = timescale_or_skip("timescale_stopped_around_commit") else {
        return;
    };
    for at in ["before", "after"] {
        pg(Pg::new(server.clone(), timescale_options(16)), at);
    }
}
