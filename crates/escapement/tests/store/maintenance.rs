//! The maintenance and staging tables, read with plain SQL on a separate
//! connection: after each epoch `maintenance` holds exactly the history of
//! records the epochs set, with their epochs, and an error's message can be
//! read with each dialect's JSON operators. `staged` holds exactly the
//! store's staged rows.

use crate::common::store::{Duck, small_plan, streams};
#[cfg(feature = "postgres")]
use crate::common::store::{Pg, postgres};
use escapement::geometry::{Interval, IntervalSet};
use escapement::plan::{Binding, Instance, InstanceId, Plan};
use escapement::series::contract::Fixture;
use escapement::series::view::{activate, apply_and_publish};
use escapement::series::{
    Changes, Epoch, Publication, Reading, Record, RecordChanges, RecordError, Staging, Value,
};
#[cfg(feature = "postgres")]
use escapement::store::Options;
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};

/// `small_plan` with instances `a`, `b` and `c`, each reading `s0`.
fn plan() -> Plan {
    let mut plan = small_plan();
    for key in ["b", "c"] {
        let id = InstanceId::new("mean", key);
        plan.instances.insert(
            id.clone(),
            Instance {
                outputs: [("mean".to_string(), format!("derived:{key}"))].into(),
                ..Instance::default()
            },
        );
        plan.bindings.insert(Binding::new(id, "x", "s0"));
    }
    plan
}

fn ids() -> Vec<InstanceId> {
    ["a", "b", "c"]
        .into_iter()
        .map(|k| InstanceId::new("mean", k))
        .collect()
}

fn error() -> impl Strategy<Value = RecordError> {
    let message = prop_oneof![
        Just(String::new()),
        Just("ü, 'quoted' \"text\"\n\t\\ end".to_owned()),
        Just("ValueError: raised at mean/a/60".to_owned()),
    ];
    let windows = prop::collection::vec((-50i64..50, 1i64..20), 0..3).prop_map(|v| {
        let mut set: IntervalSet = v
            .into_iter()
            .map(|(a, l)| Interval::new(a, a + l))
            .collect();
        set.insert(Interval::new(i64::MAX - 5, i64::MAX));
        set
    });
    prop_oneof![
        (message.clone(), windows).prop_map(|(message, windows)| RecordError::Failed {
            kind: "raised".into(),
            message,
            windows,
        }),
        message.prop_map(|message| RecordError::Rejected {
            reader: InstanceId::new("mean", "b"),
            message,
        }),
    ]
}

/// Epochs of record changes: (instance, a record or a clearing) each.
type Epochs = Vec<Vec<(usize, Option<(u8, u64, Option<RecordError>)>)>>;

fn epochs() -> impl Strategy<Value = Epochs> {
    let change = (
        0usize..3,
        prop::option::weighted(
            0.7,
            (0u8..2, any::<u64>(), prop::option::weighted(0.6, error())),
        ),
    );
    prop::collection::vec(prop::collection::vec(change, 0..4), 1..8)
}

/// A row of `maintenance`: instance, record, since, until.
type Row = (InstanceId, Record, Epoch, Option<Epoch>);

const MAINTENANCE_SQL: &str = "SELECT template, instance, definition, reflects, error, since, \
     until FROM maintenance ORDER BY template, instance, since";

fn row(
    template: String,
    instance: String,
    definition: String,
    reflects: i64,
    error: Option<String>,
    since: i64,
    until: Option<i64>,
) -> Row {
    (
        InstanceId::new(template, instance),
        Record {
            definition,
            reflects: reflects as u64,
            error: error.map(|e| RecordError::from_text(&e).expect("stored error")),
        },
        since as u64,
        until.map(|u| u as u64),
    )
}

/// A staged row as SQL reads it: instance, time, number, text.
type StagedRow = (String, i64, Option<f64>, Option<String>);

/// What one backend's SQL reads.
struct Sql<'a> {
    maintenance: &'a dyn Fn() -> Vec<Row>,
    /// Each failed record's message, extracted by SQL, by (instance, since).
    messages: &'a dyn Fn() -> Vec<(String, i64, String)>,
    staged: &'a dyn Fn() -> Vec<StagedRow>,
}

fn check(fixture: &dyn Fixture, sql: &Sql) {
    let store = fixture.store();
    apply_and_publish(store, &streams(2), &[]).unwrap();
    activate(store, &plan()).unwrap();
    let mut runner = TestRunner::new(Config {
        cases: 16,
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&epochs(), |epochs| {
            // Each case continues the same store, and the model with it.
            let mut model: Vec<Row> = (sql.maintenance)();
            for changes in epochs {
                let base = store.published().unwrap();
                let e = base + 1;
                let records: RecordChanges = changes
                    .into_iter()
                    .map(|(i, record)| {
                        let record = record.map(|(d, r, error)| Record {
                            definition: format!("d{d}"),
                            reflects: r % e,
                            error,
                        });
                        (ids()[i].clone(), record)
                    })
                    .collect();
                store
                    .publish(
                        e,
                        &Publication::new(&[], &Changes::new(base)).recording(&records),
                    )
                    .unwrap();
                for (id, change) in &records {
                    let current = model
                        .iter_mut()
                        .find(|(i, _, _, until)| i == id && until.is_none());
                    if current.as_ref().map(|r| &r.1) == change.as_ref() {
                        continue;
                    }
                    if let Some(current) = current {
                        current.3 = Some(e);
                    }
                    if let Some(record) = change {
                        model.push((id.clone(), record.clone(), e, None));
                    }
                }
                model.sort_by(|a, b| (&a.0, a.2).cmp(&(&b.0, b.2)));
                prop_assert_eq!(&(sql.maintenance)(), &model);
                let mut want: Vec<(String, i64, String)> = model
                    .iter()
                    .filter_map(|(id, record, since, _)| match &record.error {
                        Some(RecordError::Failed { message, .. }) => {
                            Some((id.key.clone(), *since as i64, message.clone()))
                        }
                        _ => None,
                    })
                    .collect();
                want.sort();
                prop_assert_eq!((sql.messages)(), want);
            }
            Ok(())
        })
        .unwrap();

    // Staged rows, read back with SQL.
    let a = InstanceId::new("mean", "a");
    let stream = store.stream_ids(&["derived:a"]).unwrap()[0].unwrap();
    let staging = Staging {
        pinned: store.published().unwrap(),
        definition: "d".into(),
        finished: Interval::new(0, 30).into(),
        region: Interval::new(0, 30).into(),
    };
    let rows: Vec<Reading> = (0..30)
        .map(|t| Reading {
            stream,
            time: t,
            value: if t % 3 == 0 {
                Value::text(format!("ü'{t}\""))
            } else {
                Value::Number(t as f64 / 4.0)
            },
        })
        .collect();
    store.stage(&a, &staging, &rows[..20]).unwrap();
    store.stage(&a, &staging, &rows[10..]).unwrap();
    let want: Vec<StagedRow> = rows
        .iter()
        .map(|r| {
            (
                "a".to_owned(),
                r.time,
                r.value.as_number(),
                r.value.as_text().map(str::to_owned),
            )
        })
        .collect();
    assert_eq!((sql.staged)(), want);
    assert_eq!(store.staging().unwrap()[&a], staging);
}

#[test]
fn duckdb_maintenance_tables() {
    let fixture = Duck::new();
    let conn = || fixture.duck().connection().unwrap();
    check(
        &fixture,
        &Sql {
            maintenance: &|| {
                let conn = conn();
                let mut s = conn.prepare(MAINTENANCE_SQL).unwrap();
                s.query_map([], |r| {
                    Ok(row(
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
                .collect()
            },
            messages: &|| {
                let conn = conn();
                let mut s = conn
                    .prepare(
                        "SELECT instance, since, json_extract_string(error, '$.failed.message') \
                         FROM maintenance WHERE (error->'failed') IS NOT NULL ORDER BY 1, 2, 3",
                    )
                    .unwrap();
                s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect()
            },
            staged: &|| {
                let conn = conn();
                let mut s = conn
                    .prepare(
                        "SELECT instance, event_time, value, text FROM staged \
                         ORDER BY instance, event_time",
                    )
                    .unwrap();
                s.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect()
            },
        },
    );
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_maintenance_tables() {
    let fixture = Pg::new(postgres(), Options::default());
    check(
        &fixture,
        &Sql {
            maintenance: &|| {
                fixture
                    .client()
                    .query(&MAINTENANCE_SQL.replace("error,", "error::text,"), &[])
                    .unwrap()
                    .iter()
                    .map(|r| {
                        row(
                            r.get(0),
                            r.get(1),
                            r.get(2),
                            r.get(3),
                            r.get(4),
                            r.get(5),
                            r.get(6),
                        )
                    })
                    .collect()
            },
            messages: &|| {
                fixture
                    .client()
                    .query(
                        "SELECT instance, since, error->'failed'->>'message' FROM maintenance \
                         WHERE (error->'failed') IS NOT NULL ORDER BY 1, 2, 3",
                        &[],
                    )
                    .unwrap()
                    .iter()
                    .map(|r| (r.get(0), r.get(1), r.get(2)))
                    .collect()
            },
            staged: &|| {
                fixture
                    .client()
                    .query(
                        "SELECT instance, event_time, value, text FROM staged \
                         ORDER BY instance, event_time",
                        &[],
                    )
                    .unwrap()
                    .iter()
                    .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
                    .collect()
            },
        },
    );
}
