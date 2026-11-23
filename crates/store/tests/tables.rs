//! The tables are the snapshot: after each epoch, `readings` and `history`
//! read with plain SQL on a separate connection hold exactly the reference
//! store's versions. Also: reads with more requests than fit in one
//! predicate agree with the reference.

#![cfg(feature = "postgres")]

mod common;

use common::{Duck, Pg, postgres, timescale};
use escapement_series::batch::{edges_rows, readings_rows, versions_rows};
use escapement_series::contract::Fixture;
use escapement_series::view::apply_and_publish;
use escapement_series::{
    Edge, End, Interval, MemoryStore, Op, Store, StreamId, StreamInfo, StreamKind, Value, Version,
};
use escapement_store::Options;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};

fn streams() -> Vec<StreamInfo> {
    (0..3)
        .map(|i| StreamInfo {
            id: StreamId(i),
            name: format!("s{i}"),
            kind: StreamKind::Source,
        })
        .collect()
}

fn op() -> impl Strategy<Value = Op> {
    let value = prop_oneof![
        (0..4i32).prop_map(|x| Value::Number(x as f64 / 2.0)),
        Just(Value::text("t")),
    ];
    prop_oneof![
        4 => (0..3u32, 0i64..30, value).prop_map(|(s, time, value)| Op::Put {
            stream: StreamId(s),
            time,
            value
        }),
        1 => (0..3u32, 0i64..30, 0i64..6).prop_map(|(s, a, l)| Op::Delete {
            stream: StreamId(s),
            interval: Interval::new(a, a + l)
        }),
    ]
}

fn history() -> impl Strategy<Value = Vec<Vec<Op>>> {
    prop::collection::vec(prop::collection::vec(op(), 0..10), 1..10)
}

/// Every version the reference holds through its published epoch.
fn reference_versions(reference: &MemoryStore) -> Vec<Version> {
    let p = reference.published().unwrap();
    versions_rows(&reference.versions(p, None, Interval::ALL, None).unwrap()).unwrap()
}

/// Versions from rows of (stream, event_time, value, text, since, until).
fn sorted(mut rows: Vec<Version>) -> Vec<Version> {
    rows.sort_by_key(|v| (v.stream, v.time, v.since));
    rows
}

const TABLES_SQL: &str = "SELECT stream, event_time, value, text, since, until FROM history
     UNION ALL SELECT stream, event_time, value, text, since, NULL FROM readings";

fn value(number: Option<f64>, text: Option<String>) -> Value {
    match (number, text) {
        (Some(x), None) => Value::Number(x),
        (None, Some(t)) => Value::Text(t),
        other => panic!("a row must hold a number or text, not {other:?}"),
    }
}

fn duck_tables(fixture: &Duck) -> Vec<Version> {
    let conn = fixture.duck().connection().unwrap();
    let mut statement = conn.prepare(TABLES_SQL).unwrap();
    let rows = statement
        .query_map([], |r| {
            Ok(Version {
                stream: StreamId(r.get(0)?),
                time: r.get(1)?,
                value: value(r.get(2)?, r.get(3)?),
                since: r.get::<_, i64>(4)? as u64,
                until: r.get::<_, Option<i64>>(5)?.map(|u| u as u64),
            })
        })
        .unwrap();
    sorted(rows.map(Result::unwrap).collect())
}

fn pg_tables(fixture: &Pg) -> Vec<Version> {
    let mut client = fixture.client();
    let rows = client.query(TABLES_SQL, &[]).unwrap();
    sorted(
        rows.iter()
            .map(|r| Version {
                stream: StreamId(r.get::<_, i32>(0) as u32),
                time: r.get(1),
                value: value(r.get(2), r.get(3)),
                since: r.get::<_, i64>(4) as u64,
                until: r.get::<_, Option<i64>>(5).map(|u| u as u64),
            })
            .collect(),
    )
}

fn check_tables(fixture: &dyn Fixture, tables: &dyn Fn() -> Vec<Version>) {
    let mut runner = TestRunner::new(Config {
        cases: 24,
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&history(), |history| {
            let reference = MemoryStore::new();
            let base = fixture.store().published().unwrap();
            // Each case continues the same store; the reference replays it.
            let replay = reference_history(fixture.store(), base);
            // The streams were created in epoch 1.
            for (i, ops) in replay.iter().enumerate() {
                let created = if i == 0 { streams() } else { Vec::new() };
                apply_and_publish(&reference, &created, ops).unwrap();
            }
            for ops in &history {
                apply_and_publish(fixture.store(), &[], ops).unwrap();
                apply_and_publish(&reference, &[], ops).unwrap();
                prop_assert_eq!(tables(), reference_versions(&reference));
            }
            Ok(())
        })
        .unwrap();
}

/// The operations that rebuild `store`'s history, epoch by epoch, from its
/// feed: what a fresh reference must replay to match a store that earlier
/// cases already wrote to.
fn reference_history(store: &dyn Store, through: u64) -> Vec<Vec<Op>> {
    let rows = versions_rows(&store.versions(through, None, Interval::ALL, None).unwrap()).unwrap();
    (1..=through)
        .map(|e| {
            let mut ops = Vec::new();
            for v in &rows {
                if v.until == Some(e) {
                    ops.push(Op::Delete {
                        stream: v.stream,
                        interval: Interval::point(v.time),
                    });
                }
            }
            for v in &rows {
                if v.since == e {
                    ops.push(Op::Put {
                        stream: v.stream,
                        time: v.time,
                        value: v.value.clone(),
                    });
                }
            }
            ops
        })
        .collect()
}

#[test]
fn duckdb_tables_are_the_snapshot() {
    let fixture = Duck::new();
    apply_and_publish(fixture.store(), &streams(), &[]).unwrap();
    check_tables(&fixture, &|| duck_tables(&fixture));
}

#[test]
fn postgres_tables_are_the_snapshot() {
    let fixture = Pg::new(postgres(), Options::default());
    apply_and_publish(fixture.store(), &streams(), &[]).unwrap();
    check_tables(&fixture, &|| pg_tables(&fixture));
}

#[test]
fn timescale_tables_are_the_snapshot() {
    let Some(server) = timescale() else {
        eprintln!(
            "timescale_tables_are_the_snapshot: skipped, ESCAPEMENT_TEST_TIMESCALE is not set"
        );
        return;
    };
    let fixture = Pg::new(
        server,
        Options {
            chunk_interval: 8,
            compress_after: None,
            ..Options::default()
        },
    );
    apply_and_publish(fixture.store(), &streams(), &[]).unwrap();
    check_tables(&fixture, &|| {
        fixture.compress_closed_chunks();
        pg_tables(&fixture)
    });
}

/// More intervals than one predicate holds: the backends join them.
fn many_requests(store: &dyn Store) {
    let reference = MemoryStore::new();
    let ops: Vec<Op> = (0..2)
        .flat_map(|s| {
            (0..600).map(move |t| Op::Put {
                stream: StreamId(s),
                time: t * 10,
                value: Value::Number(t as f64),
            })
        })
        .collect();
    for target in [store, &reference as &dyn Store] {
        apply_and_publish(target, &streams(), &ops).unwrap();
        apply_and_publish(
            target,
            &[],
            &[Op::Delete {
                stream: StreamId(0),
                interval: Interval::new(1000, 2000),
            }],
        )
        .unwrap();
    }
    // 300 disjoint intervals per stream, some holding readings and some not,
    // and overlapping duplicates.
    let mut requests: Vec<(StreamId, Interval)> = (0..2)
        .flat_map(|s| (0..300).map(move |k| (StreamId(s), Interval::new(k * 20 - 3, k * 20 + 4))))
        .collect();
    requests.push((StreamId(1), Interval::new(0, 500)));
    let edges: Vec<Edge> = (0..200)
        .map(|k| Edge {
            stream: StreamId((k % 2) as u32),
            interval: Interval::new(k * 25, k * 25 + 120),
            limit: (k % 4) as u64,
            end: if k % 3 == 0 { End::Oldest } else { End::Newest },
        })
        .collect();
    for epoch in [1, 2] {
        assert_eq!(
            readings_rows(&store.range(epoch, &requests).unwrap()).unwrap(),
            readings_rows(&reference.range(epoch, &requests).unwrap()).unwrap()
        );
        assert_eq!(
            edges_rows(&store.edges(epoch, &edges).unwrap(), &edges).unwrap(),
            edges_rows(&reference.edges(epoch, &edges).unwrap(), &edges).unwrap()
        );
    }
}

#[test]
fn duckdb_many_requests() {
    many_requests(Duck::new().store());
}

#[test]
fn postgres_many_requests() {
    many_requests(Pg::new(postgres(), Options::default()).store());
}

#[test]
fn timescale_many_requests() {
    let Some(server) = timescale() else {
        eprintln!("timescale_many_requests: skipped, ESCAPEMENT_TEST_TIMESCALE is not set");
        return;
    };
    let fixture = Pg::new(
        server,
        Options {
            chunk_interval: 1000,
            compress_after: None,
            ..Options::default()
        },
    );
    many_requests(fixture.store());
}
