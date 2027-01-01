//! After each epoch, reconstruct DuckDB log versions or PostgreSQL
//! table versions with independent SQL. They must match the reference
//! store's versions, and the plan tables exactly its plan rows, with their
//! epochs. Activating the active plan again writes no row, and the design's
//! join of `bindings`, `instances` and `streams` gives each instance's
//! inputs and outputs. Also: reads with more requests than fit in one
//! predicate agree with the reference.

use crate::common::store::{Duck, all_versions, streams};
#[cfg(feature = "postgres")]
use crate::common::store::{Pg, postgres, timescale_options, timescale_or_skip};
use crate::support::MemoryStore;
use crate::support::contract::Fixture;
use crate::support::plan::{apply as edit, edits, fit, plans};
use escapement::geometry::Interval;
use escapement::plan::{BindingRow, Canonical, InstanceRow, Json, Plan, TemplateRow};
use escapement::series::view::{self, apply_and_publish};
use escapement::series::{
    Changes, Dated, Edge, End, Op, PlanHistory, Publication, Store, StreamId, StreamInfo, Value,
    Values, Version, plan_streams,
};
#[cfg(feature = "postgres")]
use escapement::store::Options;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};
use std::collections::BTreeSet;

/// Reverse the output names relative to the owning keys and ports.
/// Reusing one derived name must leave the remaining IDs consecutive.
#[test]
fn allocation_orders_only_missing_streams() {
    use escapement::plan::{Binding, InstanceId};
    use escapement::series::StreamKind;

    let mut plan = crate::common::store::small_plan();
    plan.templates
        .get_mut("mean")
        .unwrap()
        .ports
        .insert("extra".into());
    let a = InstanceId::new("mean", "a");
    let b = InstanceId::new("mean", "b");
    let first = plan.instances.get_mut(&a).unwrap();
    first.outputs.insert("extra".into(), "z".into());
    let mut second = first.clone();
    second.outputs = [("extra".into(), "b".into()), ("mean".into(), "a".into())].into();
    plan.instances.insert(b.clone(), second);
    plan.bindings.insert(Binding::new(b, "x", "derived:a"));
    let known = |name: &str| (name == "derived:a").then_some(StreamKind::Derived);
    let streams = plan_streams(&plan, known, StreamId(10)).unwrap();
    let names = ["s0", "s1", "z", "b", "a"];
    assert_eq!(streams.len(), names.len());
    for (i, (stream, name)) in streams.iter().zip(names).enumerate() {
        assert_eq!(stream.id, StreamId(10 + i as u32));
        assert_eq!(stream.name, name);
    }
    assert!(plan_streams(&plan, |_| Some(StreamKind::Source), StreamId(10)).is_err());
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

/// One epoch: its operations, and a plan it activates.
#[derive(Clone, Debug)]
struct Step {
    ops: Vec<Op>,
    plan: Option<Plan>,
}

/// Epochs of readings, some activating an edit of the plan before.
fn history() -> impl Strategy<Value = Vec<Step>> {
    let epoch = (
        prop::collection::vec(op(), 0..10),
        prop::option::weighted(0.4, edits()),
    );
    (prop::collection::vec(epoch, 1..10), plans()).prop_map(|(raw, mut active)| {
        raw.into_iter()
            .map(|(ops, e)| {
                let plan = e.map(|e| {
                    active = fit(edit(&active, &e));
                    active.clone()
                });
                Step { ops, plan }
            })
            .collect()
    })
}

/// Publishes `step`, adding the streams its plan needs from id 100.
fn publish(store: &dyn Store, step: &Step) {
    let base = store.published().unwrap();
    let mut changes = Changes::new(base);
    view::apply(store, &mut changes, &step.ops).unwrap();
    let added = match &step.plan {
        Some(plan) => {
            let known = store.streams().unwrap();
            let next = known.next().0.max(100);
            let kind = |name: &str| known.get(name).map(|(_, kind)| kind);
            plan_streams(plan, kind, StreamId(next)).unwrap()
        }
        None => Vec::new(),
    };
    let publication = Publication::new(&added, &changes);
    let publication = match &step.plan {
        Some(plan) => publication.activating(plan),
        None => publication,
    };
    store.publish(base + 1, &publication).unwrap();
}

/// A row of the design's join: (template, key, input, role, port, output).
type Joined = (String, String, String, String, String, String);

/// The join of the active plan's bindings, instances and streams.
fn expected_join(plan: &Plan) -> BTreeSet<Joined> {
    let mut out = BTreeSet::new();
    for b in &plan.bindings {
        for (port, output) in &plan.instances[&b.instance].outputs {
            out.insert((
                b.instance.template.clone(),
                b.instance.key.clone(),
                b.stream.clone(),
                b.role.clone(),
                port.clone(),
                output.clone(),
            ));
        }
    }
    out
}

/// The design's promise: which streams feed which outputs is a SQL join.
/// `{each}` is the dialect's JSON object expansion.
fn join_sql(each: &str) -> String {
    format!(
        "SELECT i.template, i.key, s_in.name, b.role, o.key, s_out.name
         FROM bindings b
         JOIN instances i ON i.template = b.template AND i.key = b.instance
         JOIN streams s_in ON s_in.id = b.stream
         {each}
         JOIN streams s_out ON s_out.id = o.value::INTEGER
         WHERE b.until IS NULL AND i.until IS NULL"
    )
}

/// What the SQL of one backend reads.
struct Sql<'a> {
    versions: &'a dyn Fn() -> Vec<Version>,
    plan: &'a dyn Fn() -> PlanHistory,
    join: &'a dyn Fn() -> BTreeSet<Joined>,
}

/// Plan history from rows of the three tables, as SQL returns them: JSON as
/// text, binding streams by name, outputs by id.
#[allow(clippy::type_complexity)]
fn plan_history(
    store: &dyn Store,
    templates: Vec<(String, String, String, i64, Option<i64>)>,
    instances: Vec<(String, String, String, String, String, i64, Option<i64>)>,
    bindings: Vec<(BindingRow, i64, Option<i64>)>,
) -> PlanHistory {
    // The current name may designate a newer lifetime. Decode each
    // historical instance by its immutable output ID.
    let names = store.streams().unwrap();
    let dated = |since: i64, until: Option<i64>| (since as u64, until.map(|u| u as u64));
    let json = |text: &str| Canonical::parse(text).unwrap();
    PlanHistory {
        templates: templates
            .into_iter()
            .map(|(id, definition, annotations, since, until)| {
                let (since, until) = dated(since, until);
                Dated {
                    row: TemplateRow {
                        id,
                        definition: json(&definition),
                        annotations: json(&annotations),
                    },
                    since,
                    until,
                }
            })
            .collect(),
        instances: instances
            .into_iter()
            .map(
                |(template, key, parameters, outputs, annotations, since, until)| {
                    let Json::Object(outputs) = json(&outputs).value() else {
                        panic!("outputs is not an object");
                    };
                    let (since, until) = dated(since, until);
                    Dated {
                        row: InstanceRow {
                            template,
                            key,
                            parameters: json(&parameters),
                            outputs: outputs
                                .into_iter()
                                .map(|(port, id)| {
                                    (
                                        port,
                                        names
                                            .name(StreamId(id.as_u64().unwrap() as u32))
                                            .unwrap()
                                            .to_string(),
                                    )
                                })
                                .collect(),
                            annotations: json(&annotations),
                            active_from: None,
                            active_until: None,
                        },
                        since,
                        until,
                    }
                },
            )
            .collect(),
        bindings: bindings
            .into_iter()
            .map(|(row, since, until)| {
                let (since, until) = dated(since, until);
                Dated { row, since, until }
            })
            .collect(),
    }
    .sorted()
}

const TEMPLATES_SQL: &str =
    "SELECT id, definition::text, annotations::text, since, until FROM templates";
const INSTANCES_SQL: &str = "SELECT template, key, parameters::text, outputs::text, \
     annotations::text, since, until FROM instances";
const BINDINGS_SQL: &str = "SELECT b.template, b.instance, b.role, s.name, b.valid_from, \
     b.valid_to, b.context, b.since, b.until FROM bindings b JOIN streams s ON s.id = b.stream";

/// Versions from rows of (stream, event_time, value, text, since, until).
fn sorted(mut rows: Vec<Version>) -> Vec<Version> {
    rows.sort_by_key(|v| (v.stream, v.time, v.since));
    rows
}

#[cfg(feature = "postgres")]
const TABLES_SQL: &str = "SELECT stream, event_time, value, text, since, until FROM history
     UNION ALL SELECT stream, event_time, value, text, since, NULL FROM readings";

fn value(number: Option<f64>, text: Option<String>) -> Value {
    match (number, text) {
        (Some(x), None) => Value::Number(x),
        (None, Some(t)) => Value::Text(t),
        other => panic!("a row must hold a number or text, not {other:?}"),
    }
}

fn duck_plan(fixture: &Duck) -> PlanHistory {
    let conn = fixture.duck().connection().unwrap();
    let query = |sql: &str| conn.prepare(sql).unwrap();
    let templates = query(TEMPLATES_SQL)
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let instances = query(INSTANCES_SQL)
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let bindings = query(BINDINGS_SQL)
        .query_map([], |r| {
            Ok((
                BindingRow {
                    template: r.get(0)?,
                    instance: r.get(1)?,
                    role: r.get(2)?,
                    stream: r.get(3)?,
                    valid_from: r.get(4)?,
                    valid_to: r.get(5)?,
                    context: r.get(6)?,
                },
                r.get(7)?,
                r.get(8)?,
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    plan_history(fixture.store(), templates, instances, bindings)
}

fn duck_join(fixture: &Duck) -> BTreeSet<Joined> {
    let conn = fixture.duck().connection().unwrap();
    let mut statement = conn.prepare(&join_sql(", json_each(i.outputs) o")).unwrap();
    statement
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[cfg(feature = "postgres")]
fn pg_plan(fixture: &Pg) -> PlanHistory {
    let mut client = fixture.client();
    let templates = client
        .query(TEMPLATES_SQL, &[])
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
        .collect();
    let instances = client
        .query(INSTANCES_SQL, &[])
        .unwrap()
        .iter()
        .map(|r| {
            (
                r.get(0),
                r.get(1),
                r.get(2),
                r.get(3),
                r.get(4),
                r.get(5),
                r.get(6),
            )
        })
        .collect();
    let bindings = client
        .query(BINDINGS_SQL, &[])
        .unwrap()
        .iter()
        .map(|r| {
            (
                BindingRow {
                    template: r.get(0),
                    instance: r.get(1),
                    role: r.get(2),
                    stream: r.get(3),
                    valid_from: r.get(4),
                    valid_to: r.get(5),
                    context: r.get(6),
                },
                r.get(7),
                r.get(8),
            )
        })
        .collect();
    plan_history(fixture.store(), templates, instances, bindings)
}

#[cfg(feature = "postgres")]
fn pg_join(fixture: &Pg) -> BTreeSet<Joined> {
    let mut client = fixture.client();
    client
        .query(
            &join_sql("CROSS JOIN LATERAL json_each_text(i.outputs) o"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)))
        .collect()
}

fn duck_tables(fixture: &Duck) -> Vec<Version> {
    let conn = fixture.duck().connection().unwrap();
    let mut statement = conn
        .prepare(crate::common::store::DUCK_LOG_VERSIONS)
        .unwrap();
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

#[cfg(feature = "postgres")]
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

fn check_tables(fixture: &dyn Fixture, sql: &Sql) {
    let mut runner = TestRunner::new(Config {
        cases: 24,
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&history(), |history| {
            let store = fixture.store();
            let reference = MemoryStore::new();
            let base = store.published().unwrap();
            // Each case continues the same store; the reference replays it.
            let replay = reference_history(store, base);
            // The streams were created in epoch 1.
            for (i, step) in replay.iter().enumerate() {
                if i == 0 {
                    apply_and_publish(&reference, &streams(3), &step.ops).unwrap();
                } else {
                    publish(&reference, step);
                }
            }
            for step in &history {
                publish(store, step);
                publish(&reference, step);
                prop_assert_eq!((sql.versions)(), all_versions(&reference));
                prop_assert_eq!((sql.plan)(), reference.plan_history().sorted());
                let p = reference.published().unwrap();
                prop_assert_eq!((sql.join)(), expected_join(&reference.plan(p).unwrap()));
                if let Some(plan) = &step.plan {
                    // Again: no row is written.
                    let before = (sql.plan)();
                    let again = Step {
                        ops: Vec::new(),
                        plan: Some(plan.clone()),
                    };
                    publish(store, &again);
                    publish(&reference, &again);
                    prop_assert_eq!((sql.plan)(), before);
                    prop_assert_eq!(store.plan(p + 1).unwrap(), plan.clone());
                }
            }
            Ok(())
        })
        .unwrap();
}

/// The epochs that rebuild `store`'s history from its feed and its plans:
/// what a fresh reference must replay to match a store that earlier cases
/// already wrote to. An epoch activates its plan when it differs from the
/// one before, which writes the same rows.
fn reference_history(store: &dyn Store, through: u64) -> Vec<Step> {
    let rows = store.versions(through, None, Interval::ALL, None).unwrap();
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
            let plan = store.plan(e).unwrap();
            let changed = plan != store.plan(e - 1).unwrap();
            Step {
                ops,
                plan: changed.then_some(plan),
            }
        })
        .collect()
}

#[test]
fn duckdb_tables_are_the_snapshot() {
    let fixture = Duck::new();
    apply_and_publish(fixture.store(), &streams(3), &[]).unwrap();
    let sql = Sql {
        versions: &|| duck_tables(&fixture),
        plan: &|| duck_plan(&fixture),
        join: &|| duck_join(&fixture),
    };
    check_tables(&fixture, &sql);
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_tables_are_the_snapshot() {
    let fixture = Pg::new(postgres(), Options::default());
    apply_and_publish(fixture.store(), &streams(3), &[]).unwrap();
    let sql = Sql {
        versions: &|| pg_tables(&fixture),
        plan: &|| pg_plan(&fixture),
        join: &|| pg_join(&fixture),
    };
    check_tables(&fixture, &sql);
}

#[cfg(feature = "postgres")]
#[test]
fn timescale_tables_are_the_snapshot() {
    let Some(server) = timescale_or_skip("timescale_tables_are_the_snapshot") else {
        return;
    };
    let fixture = Pg::new(server, timescale_options(8));
    apply_and_publish(fixture.store(), &streams(3), &[]).unwrap();
    let sql = Sql {
        versions: &|| {
            fixture.compress_closed_chunks();
            pg_tables(&fixture)
        },
        plan: &|| pg_plan(&fixture),
        join: &|| pg_join(&fixture),
    };
    check_tables(&fixture, &sql);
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
        apply_and_publish(target, &streams(3), &ops).unwrap();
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
            store.range(epoch, &requests, None).unwrap(),
            reference.range(epoch, &requests, None).unwrap()
        );
        assert_eq!(
            store.edges(epoch, &edges, None).unwrap(),
            reference.edges(epoch, &edges, None).unwrap()
        );
    }
}

#[test]
fn duckdb_many_requests() {
    many_requests(Duck::new().store());
}

/// Batches that mix distant times, as an import beside current readings, or
/// one late reading beside many current ones: single readings, whole
/// intervals and range deletes, over keys that hold a value, held one before
/// or never did, read back as the reference does at every epoch.
#[test]
fn duckdb_requests_far_apart() {
    const DAY: i64 = 86_400_000_000_000;
    const YEAR: i64 = 365 * DAY;
    let duck = Duck::new();
    let store = duck.store();
    let reference = MemoryStore::new();
    let put = |s: u32, time: i64, v: f64| Op::Put {
        stream: StreamId(s),
        time,
        value: Value::Number(v),
    };
    // Twelve streams with a week of readings in each of four distant years,
    // one of them before 1970, and text among the numbers.
    let starts = [-3 * YEAR, 0, 20 * YEAR, 50 * YEAR];
    let mut first: Vec<Op> = Vec::new();
    for s in 0..12 {
        for (y, start) in starts.iter().enumerate() {
            for d in 0..7 {
                first.push(put(s, start + d * DAY, (y * 100) as f64 + d as f64));
            }
        }
    }
    first.push(Op::Put {
        stream: StreamId(4),
        time: 20 * YEAR + DAY / 2,
        value: Value::Text("fault".into()),
    });
    // An import and current readings in one batch: new, corrected, repeated
    // and deleted readings, one of them late.
    let mut mixed: Vec<Op> = (0..12)
        .flat_map(|s| {
            [
                put(s, 50 * YEAR + 8 * DAY, 1.0),
                put(s, 50 * YEAR + DAY, 301.0),
                put(s, 20 * YEAR + 2 * DAY, -1.0),
            ]
        })
        .collect();
    mixed.push(put(3, -3 * YEAR + 5 * DAY + 1, 7.0));
    mixed.push(Op::Delete {
        stream: StreamId(5),
        interval: Interval::point(-3 * YEAR + DAY),
    });
    mixed.push(Op::Delete {
        stream: StreamId(6),
        interval: Interval::new(20 * YEAR + DAY, 50 * YEAR + 2 * DAY),
    });
    // An import across a span boundary (every 56 days) beside a current day.
    for s in 0..12 {
        for h in 0..100 {
            mixed.push(put(s, 55 * DAY + h * DAY / 50, h as f64));
            mixed.push(put(s, 50 * YEAR + 9 * DAY + h * DAY / 100, h as f64));
        }
    }
    let again = [
        put(6, 20 * YEAR + 3 * DAY, 9.0),
        put(5, -3 * YEAR + DAY, 8.0),
        put(3, 50 * YEAR + 8 * DAY, 2.0),
    ];
    for ops in [&first[..], &mixed[..], &again[..]] {
        for target in [store, &reference as &dyn Store] {
            let new = if target.published().unwrap() == 0 {
                streams(12)
            } else {
                Vec::new()
            };
            apply_and_publish(target, &new, ops).unwrap();
        }
    }
    // Every key touched above, beside others that never held a reading, and
    // intervals from within one span to several decades.
    let mut requests: Vec<(StreamId, Interval)> = (0..12)
        .flat_map(|s| {
            starts.iter().flat_map(move |start| {
                (0..9).flat_map(move |d| {
                    [0, 1, DAY / 2].map(|t| (StreamId(s), Interval::point(start + d * DAY + t)))
                })
            })
        })
        .collect();
    let points = requests.clone();
    requests.push((StreamId(2), Interval::new(DAY, 3 * DAY)));
    requests.push((StreamId(6), Interval::new(-4 * YEAR, 50 * YEAR)));
    requests.push((StreamId(7), Interval::ALL));
    for epoch in 1..=3 {
        for asked in [&points, &requests] {
            for values in [None, Some(Values::Number), Some(Values::Text)] {
                let found = store.range(epoch, asked, values).unwrap();
                assert!(epoch == 3 || values == Some(Values::Text) || found.len() > 300);
                assert_eq!(found, reference.range(epoch, asked, values).unwrap());
            }
        }
    }
}

/// A long interval and thousands of single readings of the same stream in one
/// call: the readings in both are returned once.
#[test]
fn duckdb_dense_requests_beside_a_long_one() {
    const MINUTE: i64 = 60_000_000_000;
    const DAY: i64 = 1440 * MINUTE;
    let duck = Duck::new();
    let store = duck.store();
    let reference = MemoryStore::new();
    // A span starts four days into 1970, and each is 56 days wide.
    let span = 4 * DAY + 5 * 56 * DAY;
    let mut ops: Vec<Op> = (0..500)
        .map(|h| Op::Put {
            stream: StreamId(0),
            time: span - 100 * DAY + h * 6 * 60 * MINUTE,
            value: Value::Number(h as f64),
        })
        .collect();
    ops.push(Op::Put {
        stream: StreamId(1),
        time: span + DAY,
        value: Value::Number(-1.0),
    });
    for target in [store, &reference as &dyn Store] {
        apply_and_publish(target, &streams(2), &ops).unwrap();
    }
    // Two spans and ten days, a reading ten days after it, and another
    // stream's many times in between.
    let long = Interval::new(span - 112 * DAY, span + 10 * DAY);
    let mut asked = vec![
        (StreamId(0), long),
        (StreamId(0), Interval::point(span + 20 * DAY)),
        (StreamId(0), Interval::new(span + 11 * DAY, span + 12 * DAY)),
    ];
    asked.extend((0..5000).map(|i| (StreamId(1), Interval::point(span + DAY + i * 5 * MINUTE))));
    let found = store.range(1, &asked, None).unwrap();
    assert!(
        found
            .iter()
            .any(|r| r.time > span + 2 * DAY && r.time < long.end)
    );
    assert!(found.windows(2).all(|w| w[0].key() < w[1].key()));
    assert_eq!(found, reference.range(1, &asked, None).unwrap());
}

/// Thousands of single readings in one stretch, against as many stored
/// readings, against several times as many, and against none.
#[test]
fn duckdb_dense_requests() {
    const MINUTE: i64 = 60_000_000_000;
    let duck = Duck::new();
    let store = duck.store();
    let reference = MemoryStore::new();
    let every = |step: usize, shift: i64| {
        (0..8u32).flat_map(move |s| {
            (0..2000)
                .step_by(step)
                .map(move |m| (StreamId(s), m as i64 * MINUTE + shift))
        })
    };
    let puts = |step, shift, v: f64| -> Vec<Op> {
        every(step, shift)
            .map(|(stream, time)| Op::Put {
                stream,
                time,
                value: Value::Number(v + (time / MINUTE % 7) as f64),
            })
            .collect()
    };
    // A load, corrections of every second and of every third reading, some
    // of which repeat what is stored, and readings between the stored ones.
    let batches = [
        puts(1, 0, 0.0),
        puts(2, 0, 1.0),
        puts(3, 0, 1.0),
        puts(1, MINUTE / 2, 5.0),
    ];
    for (i, ops) in batches.iter().enumerate() {
        for target in [store, &reference as &dyn Store] {
            let new = if i == 0 { streams(8) } else { Vec::new() };
            apply_and_publish(target, &new, ops).unwrap();
        }
    }
    for epoch in 1..=4 {
        for (step, shift) in [(1, 0), (2, 0), (3, 0), (1, MINUTE / 2), (1, 1)] {
            let asked: Vec<_> = every(step, shift)
                .map(|(s, t)| (s, Interval::point(t)))
                .collect();
            for values in [None, Some(Values::Number), Some(Values::Text)] {
                assert_eq!(
                    store.range(epoch, &asked, values).unwrap(),
                    reference.range(epoch, &asked, values).unwrap()
                );
            }
        }
    }
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_many_requests() {
    many_requests(Pg::new(postgres(), Options::default()).store());
}

#[cfg(feature = "postgres")]
#[test]
fn timescale_many_requests() {
    let Some(server) = timescale_or_skip("timescale_many_requests") else {
        return;
    };
    let fixture = Pg::new(server, timescale_options(1000));
    many_requests(fixture.store());
}

/// Reads from an unbounded end, newest and oldest first, of one stream and
/// of three, with limits below, at and above each stream's row count:
/// after the first publication, after one that writes later and earlier
/// readings than any before, after one that deletes the newest, and at
/// every epoch, all agree with the reference.
fn unbounded_edges(store: &dyn Store) {
    let reference = MemoryStore::new();
    let puts = |times: &[i64]| -> Vec<Op> {
        (0..3)
            .flat_map(|s| {
                times.iter().map(move |&t| Op::Put {
                    stream: StreamId(s),
                    time: t * (s as i64 + 1),
                    value: Value::Number(t as f64),
                })
            })
            .collect()
    };
    let check = |epoch: u64| {
        let edges: Vec<Edge> = [vec![0], vec![0, 1, 2]]
            .iter()
            .flat_map(|streams| {
                [0u64, 1, 4, 5, 6, 1000].into_iter().flat_map(move |limit| {
                    [End::Newest, End::Oldest].into_iter().flat_map(move |end| {
                        streams.iter().map(move |&s| Edge {
                            stream: StreamId(s),
                            interval: Interval::ALL,
                            limit,
                            end,
                        })
                    })
                })
            })
            .collect();
        for one in edges.chunks(1).chain([edges.as_slice()]) {
            assert_eq!(
                store.edges(epoch, one, None).unwrap(),
                reference.edges(epoch, one, None).unwrap(),
                "{one:?} at {epoch}"
            );
        }
    };
    let steps: Vec<(Vec<StreamInfo>, Vec<Op>)> = vec![
        (streams(3), puts(&[10, 20, 30, 40, 50])),
        (Vec::new(), puts(&[-7_000_000_000_000, 9_000_000_000_000])),
        (
            Vec::new(),
            vec![Op::Delete {
                stream: StreamId(2),
                interval: Interval::new(20_000_000_000_000, i64::MAX),
            }],
        ),
    ];
    // Before any reading: every read is empty.
    for target in [store, &reference as &dyn Store] {
        apply_and_publish(target, &streams(0), &[]).unwrap();
    }
    check(1);
    for (streams, ops) in &steps {
        for target in [store, &reference as &dyn Store] {
            apply_and_publish(target, streams, ops).unwrap();
        }
        for epoch in 1..=store.published().unwrap() {
            check(epoch);
        }
    }
}

#[test]
fn duckdb_unbounded_edges() {
    unbounded_edges(Duck::new().store());
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_unbounded_edges() {
    unbounded_edges(Pg::new(postgres(), Options::default()).store());
}

/// DuckDB's JSON functions are linked in, and the store's connections
/// never download an extension.
#[test]
fn duckdb_json_is_linked_in() {
    let fixture = Duck::new();
    let conn = fixture.duck().connection().unwrap();
    for setting in ["autoinstall_known_extensions", "autoload_known_extensions"] {
        let on: bool = conn
            .query_row(&format!("SELECT current_setting('{setting}')"), [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(!on, "{setting}");
    }
    let x: String = conn
        .query_row(
            r#"SELECT json_extract_string('{"a": "x"}'::JSON, '$.a')"#,
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(x, "x");
    let loaded: bool = conn
        .query_row(
            "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'json'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(loaded);
}

#[test]
fn duckdb_stream_range_survives_prune_and_early_drop() {
    use escapement::series::{StreamInfo, StreamKind, Values};
    use escapement::store::{DuckStore, Options};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream.duckdb");
    {
        let store = DuckStore::open(&path, &Options::default()).unwrap();
        let streams = [StreamInfo {
            id: StreamId(0),
            name: "s0".into(),
            kind: StreamKind::Source,
        }];
        let ep1: Vec<Op> = (0..100)
            .map(|t| Op::Put {
                stream: StreamId(0),
                time: t,
                value: Value::Number(t as f64),
            })
            .collect();
        apply_and_publish(&store, &streams, &ep1).unwrap();

        let ep2: Vec<Op> = (0..100)
            .map(|t| Op::Put {
                stream: StreamId(0),
                time: t,
                value: Value::Number((t + 1000) as f64),
            })
            .collect();
        apply_and_publish(&store, &[], &ep2).unwrap();

        // Start a streaming read at epoch 1, then prune history up through
        // epoch 2 before taking a single page. The read must neither block
        // pruning nor lose epoch 1's rows.
        let pages = store
            .stream_range(
                1,
                &[StreamId(0)],
                Interval::ALL,
                false,
                Some(Values::Number),
                10,
            )
            .unwrap()
            .expect("DuckStore supports stream_range");
        store.prune(2).unwrap();
        let rows: Vec<_> = pages.flat_map(|p| p.unwrap()).collect();
        assert_eq!(rows.len(), 100);
        for (i, r) in rows.iter().enumerate() {
            assert_eq!(r.time, i as i64);
            assert_eq!(r.value, Value::Number(i as f64));
        }

        // Dropping a stream after one page must interrupt and join the worker
        // so reopening the file immediately afterwards succeeds.
        let mut partial = store
            .stream_range(2, &[StreamId(0)], Interval::ALL, true, None, 5)
            .unwrap()
            .unwrap();
        let first = partial.next().unwrap().unwrap();
        assert!(!first.is_empty());
        assert_eq!(first[0].time, 99);
        drop(partial);
    }

    let reopened = DuckStore::open(&path, &Options::default()).unwrap();
    assert_eq!(reopened.published().unwrap(), 2);
}

#[test]
fn duckdb_stream_range_many_unsorted_streams() {
    use escapement::series::{StreamInfo, StreamKind, Values};

    let fixture = Duck::new();
    let store = fixture.store();
    let n = 1030u32;
    let streams: Vec<StreamInfo> = (0..n)
        .map(|i| StreamInfo {
            id: StreamId(i),
            name: format!("s{i:04}"),
            kind: StreamKind::Source,
        })
        .collect();
    let mut ops = Vec::with_capacity(n as usize * 2);
    for i in 0..n {
        ops.push(Op::Put {
            stream: StreamId(i),
            time: 10,
            value: Value::Number(i as f64),
        });
        ops.push(Op::Put {
            stream: StreamId(i),
            time: 20,
            value: Value::text(format!("t{i}")),
        });
    }
    apply_and_publish(store, &streams, &ops).unwrap();

    // Reverse id order with > 1024 streams exercises the temp.requests join.
    let reversed: Vec<StreamId> = (0..n).rev().map(StreamId).collect();
    let rows: Vec<_> = store
        .stream_range(1, &reversed, Interval::ALL, true, Some(Values::Text), 64)
        .unwrap()
        .expect("DuckStore supports stream_range")
        .flat_map(|p| p.unwrap())
        .collect();
    assert_eq!(rows.len(), n as usize);
    for (idx, r) in rows.iter().enumerate() {
        let expected_id = n - 1 - idx as u32;
        assert_eq!(r.stream, StreamId(expected_id));
        assert_eq!(r.time, 20);
        assert_eq!(r.value, Value::text(format!("t{expected_id}")));
    }
}

#[test]
fn duckdb_memory_limit_applies_and_validates() {
    use escapement::store::{DuckStore, Options, parse_memory_limit};

    assert_eq!(parse_memory_limit("512MiB").unwrap(), 512 << 20);
    assert_eq!(parse_memory_limit("8GB").unwrap(), 8_000_000_000);
    assert_eq!(parse_memory_limit("1048576").unwrap(), 1_048_576);
    assert!(parse_memory_limit("0").is_err());
    assert!(parse_memory_limit("8XB").is_err());
    assert!(parse_memory_limit("").is_err());

    let dir = tempfile::tempdir().unwrap();
    let opts = Options {
        memory_limit: Some(256 << 20),
        spill_limit: Some(512 << 20),
        ..Options::default()
    };
    let store = DuckStore::open(&dir.path().join("mem.duckdb"), &opts).unwrap();
    let conn = store.connection().unwrap();
    let setting: String = conn
        .query_row("SELECT current_setting('memory_limit')", [], |r| r.get(0))
        .unwrap();
    assert_eq!(setting, "256.0 MiB");
    let spill: String = conn
        .query_row(
            "SELECT current_setting('max_temp_directory_size')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(spill, "512.0 MiB");
    for opts in [
        Options {
            spill_limit: Some(0),
            ..Options::default()
        },
        Options {
            staging_reserve: Some(0),
            ..Options::default()
        },
    ] {
        let path = dir.path().join("invalid");
        assert!(DuckStore::open(&path, &opts).is_err());
        assert!(!path.exists());
    }

    let zero = Options {
        memory_limit: Some(0),
        ..Options::default()
    };
    assert!(DuckStore::open(&dir.path().join("zero.duckdb"), &zero).is_err());
}
