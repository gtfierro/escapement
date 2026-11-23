//! The laws on DuckDB and PostgreSQL, and on TimescaleDB where
//! ESCAPEMENT_TEST_TIMESCALE names a database: each history runs on the
//! backend and on the memory store in step, with the backend reopened
//! between random epochs. After each epoch both build the same epoch, the
//! backend's `readings`, `history` and `maintenance` tables, read with SQL,
//! hold what the memory store does, and the maintenance law holds. A
//! refresh interrupted after any run resumes on the reopened store and
//! stages what one that ran straight through does.

#[path = "../../store/tests/common/mod.rs"]
mod common;

use common::{Duck, all_versions};
use escapement_plan::testing::plans;
use escapement_plan::{Freshness, InstanceId};
use escapement_repair::testing::{
    Flavor, History, Interrupting, Step, check_maintenance, epoch, functions, prepare_with,
    prepared_plans, recompute, refreshing_steps, steps, stored, writes,
};
use escapement_repair::{Built, Epoch, Refresh, Settings, Status, refresh};
use escapement_series::batch::readings_rows;
use escapement_series::contract::Fixture;
use escapement_series::{MemoryStore, Record, RecordError, Records, Store, Version};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};

fn settings(row_budget: usize) -> Settings {
    Settings {
        threads: 2,
        row_budget,
        ..Settings::default()
    }
}

/// Every version, from `readings` and `history`.
const TABLES_SQL: &str = "SELECT stream, event_time, value, text, since, until FROM history
     UNION ALL SELECT stream, event_time, value, text, since, NULL FROM readings";

/// The records as of epoch `$1`.
const RECORDS_SQL: &str = "SELECT template, instance, definition, reflects, error FROM maintenance
     WHERE since <= $1 AND (until IS NULL OR until > $1)";

/// What SQL reads from a backend's tables.
trait Tables: Fixture {
    /// Every version.
    fn versions(&self) -> Vec<Version>;
    /// The records as of `epoch`.
    fn records(&self, epoch: u64) -> Records;
}

fn version(
    stream: u32,
    time: i64,
    number: Option<f64>,
    text: Option<String>,
    since: i64,
    until: Option<i64>,
) -> Version {
    let value = match (number, text) {
        (Some(x), None) => escapement_series::Value::Number(x),
        (None, Some(t)) => escapement_series::Value::Text(t),
        other => panic!("a row must hold a number or text, not {other:?}"),
    };
    Version {
        stream: escapement_series::StreamId(stream),
        time,
        value,
        since: since as u64,
        until: until.map(|u| u as u64),
    }
}

fn record(
    template: String,
    instance: String,
    definition: String,
    reflects: i64,
    error: Option<String>,
) -> (InstanceId, Record) {
    (
        InstanceId::new(template, instance),
        Record {
            definition,
            reflects: reflects as u64,
            error: error.map(|e| RecordError::from_text(&e).expect("a stored error")),
        },
    )
}

fn sorted(mut rows: Vec<Version>) -> Vec<Version> {
    rows.sort_by_key(|v| (v.stream, v.time, v.since));
    rows
}

impl Tables for Duck {
    fn versions(&self) -> Vec<Version> {
        let conn = self.duck().connection().unwrap();
        let mut statement = conn.prepare(TABLES_SQL).unwrap();
        let rows = statement
            .query_map([], |r| {
                Ok(version(
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .unwrap();
        sorted(rows.map(Result::unwrap).collect())
    }

    fn records(&self, epoch: u64) -> Records {
        let conn = self.duck().connection().unwrap();
        let mut statement = conn.prepare(RECORDS_SQL).unwrap();
        let rows = statement
            .query_map([epoch as i64], |r| {
                Ok(record(
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                ))
            })
            .unwrap();
        rows.map(Result::unwrap).collect()
    }
}

#[cfg(feature = "postgres")]
impl Tables for common::Pg {
    fn versions(&self) -> Vec<Version> {
        let rows = self.client().query(TABLES_SQL, &[]).unwrap();
        sorted(
            rows.iter()
                .map(|r| {
                    version(
                        r.get::<_, i32>(0) as u32,
                        r.get(1),
                        r.get(2),
                        r.get(3),
                        r.get(4),
                        r.get(5),
                    )
                })
                .collect(),
        )
    }

    fn records(&self, epoch: u64) -> Records {
        let sql = RECORDS_SQL.replace("error FROM", "error::text FROM");
        let rows = self.client().query(&sql, &[&(epoch as i64)]).unwrap();
        rows.iter()
            .map(|r| record(r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
            .collect()
    }
}

/// `built` without the work counts, which depend on the row budget.
fn without_work(mut built: Built) -> Built {
    for r in built.report.instances.values_mut() {
        r.runs = 0;
        r.input_rows = 0;
        r.output_rows = 0;
    }
    built
}

/// Runs `steps` on `fixture` and on the memory store in step, reopening
/// the backend after the epochs `reopen` marks. With `failures` the
/// maintenance law is checked after every epoch, and otherwise the
/// function law.
fn in_step(
    fixture: &mut dyn Tables,
    plan: escapement_plan::Plan,
    steps: &[Step],
    flavor: Flavor,
    reopen: &[bool],
    failures: bool,
) -> Result<(), TestCaseError> {
    let functions = functions();
    let settings = settings(7);
    let memory = MemoryStore::new();
    let check = |fixture: &dyn Tables,
                 plan: &escapement_plan::Plan,
                 n: u64,
                 ours: Built,
                 theirs: Built|
     -> Result<(), TestCaseError> {
        prop_assert_eq!(without_work(ours), without_work(theirs), "epoch {}", n);
        prop_assert_eq!(fixture.versions(), all_versions(&memory), "epoch {}", n);
        prop_assert_eq!(
            fixture.records(n),
            memory.maintenance(n).unwrap(),
            "epoch {}",
            n
        );
        let store = fixture.store();
        if failures {
            check_maintenance(store, &functions, n).map_err(TestCaseError::fail)?;
        } else {
            let expected = recompute(store, &functions, plan, n).expect("the oracle");
            for (stream, series) in expected {
                prop_assert_eq!(stored(store, n, &stream), series, "{} at {}", stream, n);
            }
        }
        Ok(())
    };
    let (mut ours, built, n) =
        History::start(fixture.store(), &functions, &settings, plan.clone(), flavor).unwrap();
    let (mut theirs, reference, _) =
        History::start(&memory, &functions, &settings, plan, flavor).unwrap();
    check(fixture, ours.plan(), n, built, reference)?;
    for (step, reopen) in steps
        .iter()
        .zip(reopen.iter().chain(std::iter::repeat(&false)))
    {
        if *reopen {
            fixture.reopen();
        }
        let (built, n) = ours.step(fixture.store(), step).unwrap();
        let (reference, _) = theirs.step(&memory, step).unwrap();
        check(fixture, ours.plan(), n, built, reference)?;
    }
    Ok(())
}

/// A history with no failures, and one with failures and refreshes, on
/// fresh backends from `open`.
fn laws(open: &dyn Fn() -> Box<dyn Tables>, cases: u32) {
    let mut runner = TestRunner::new(Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    });
    let reopen = || prop::collection::vec(prop::bool::weighted(0.3), 8);
    runner
        .run(
            &(prepared_plans(), steps(5), reopen()),
            |(plan, steps, reopen)| {
                in_step(&mut *open(), plan, &steps, Flavor::PLAIN, &reopen, false)
            },
        )
        .unwrap();
    let asynchronous = plans().prop_map(|p| prepare_with(p, Flavor::ASYNCHRONOUS));
    runner
        .run(
            &(asynchronous, refreshing_steps(8), reopen()),
            |(plan, steps, reopen)| {
                in_step(
                    &mut *open(),
                    plan,
                    &steps,
                    Flavor::ASYNCHRONOUS,
                    &reopen,
                    true,
                )
            },
        )
        .unwrap();
}

/// What is staged for `id`: its progress and rows.
fn staged(
    store: &dyn Store,
    id: &InstanceId,
) -> (escapement_series::Staging, Vec<escapement_series::Reading>) {
    let staging = store
        .staging()
        .unwrap()
        .remove(id)
        .expect("a staged refresh");
    (staging, readings_rows(&store.staged(id).unwrap()).unwrap())
}

/// A refresh of every asynchronous instance that has a record, interrupted
/// after `k` runs for each `k` it takes, then resumed on the reopened
/// store, stages what one that ran straight through does; and the epoch
/// that applies it builds the same.
fn resumes(open: &dyn Fn() -> Box<dyn Tables>, cases: u32) {
    let mut runner = TestRunner::new(Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    });
    let asynchronous = plans()
        .prop_map(|p| prepare_with(p, Flavor::ASYNCHRONOUS))
        .prop_filter("an asynchronous instance", |p| {
            p.templates
                .values()
                .any(|t| t.freshness == Freshness::Asynchronous)
        });
    let history = prop::collection::vec(writes(24).prop_map(Step::Write), 2..5);
    let count = std::sync::atomic::AtomicUsize::new(0);
    runner
        .run(&(asynchronous, history), |(plan, history)| {
            let functions = functions();
            let settings = settings(2);
            let memory = MemoryStore::new();
            let (mut theirs, _, _) = History::start(
                &memory,
                &functions,
                &settings,
                plan.clone(),
                Flavor::ASYNCHRONOUS,
            )
            .unwrap();
            for step in &history {
                theirs.step(&memory, step).unwrap();
            }
            let n = memory.published().unwrap();
            for id in escapement_repair::testing::asynchronous_instances(theirs.plan()) {
                if !memory.maintenance(n).unwrap().contains_key(&id) {
                    continue;
                }
                let straight = refresh(&memory, &functions, &settings, &id, n).unwrap();
                if straight.request != Some(Refresh::Apply(id.clone())) {
                    continue;
                }
                let expected = staged(&memory, &id);
                for k in 0..straight.report.runs as usize {
                    let mut fixture = open();
                    let (mut ours, _, _) = History::start(
                        fixture.store(),
                        &functions,
                        &settings,
                        plan.clone(),
                        Flavor::ASYNCHRONOUS,
                    )
                    .unwrap();
                    for step in &history {
                        ours.step(fixture.store(), step).unwrap();
                    }
                    let interrupting = Interrupting::new(&functions, k);
                    prop_assert!(
                        refresh(fixture.store(), &interrupting, &settings, &id, n).is_err()
                    );
                    fixture.reopen();
                    let resumed = refresh(fixture.store(), &functions, &settings, &id, n).unwrap();
                    prop_assert_eq!(&resumed.request, &straight.request);
                    prop_assert_eq!(
                        staged(fixture.store(), &id),
                        expected.clone(),
                        "after {} runs",
                        k
                    );
                    let e = Epoch::refreshing(n, Refresh::Apply(id.clone()));
                    let (built, _) = epoch(fixture.store(), &functions, &settings, e).unwrap();
                    prop_assert_eq!(built.report.instances[&id].status, Status::Applied);
                    count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            Ok(())
        })
        .unwrap();
    let resumed = count.into_inner();
    println!("{resumed} refreshes resumed");
    assert!(resumed >= 3 * cases as usize, "{resumed} refreshes resumed");
}

fn duck() -> Box<dyn Tables> {
    Box::new(Duck::new())
}

#[test]
fn duckdb_laws() {
    laws(&duck, 24);
}

#[test]
fn duckdb_refreshes_resume() {
    resumes(&duck, 6);
}

#[cfg(feature = "postgres")]
mod postgres {
    use super::*;
    use common::{Pg, postgres, timescale_options, timescale_or_skip};
    use escapement_store::Options;

    fn pg() -> Box<dyn Tables> {
        Box::new(Pg::new(postgres(), Options::default()))
    }

    #[test]
    fn postgres_laws() {
        laws(&pg, 12);
    }

    #[test]
    fn postgres_refreshes_resume() {
        resumes(&pg, 6);
    }

    #[test]
    fn timescale_laws() {
        let Some(server) = timescale_or_skip("timescale_laws") else {
            return;
        };
        laws(
            &|| Box::new(Pg::new(server.clone(), timescale_options(16))),
            8,
        );
    }
}
