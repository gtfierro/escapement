//! Failure, holds and recovery through the public engine and snapshot APIs.

use crate::common::faulty::Faulty;
use crate::common::fixture::{
    Builder, Raising, activate, delete, executors, numbers_of, put, write,
};
use crate::common::{Backend, settings};
use escapement::geometry::Window;
use escapement::plan::{InstanceId, Json, Plan, RoleSpec};
use escapement::series::RecordError;
use escapement::{Behind, Engine, Reason, RequestId, Snapshot};

fn instance(key: &str) -> InstanceId {
    InstanceId::new("sum", key)
}

fn graph() -> Plan {
    Builder::new()
        .template(
            "sum",
            "sum",
            Window::buckets(0, 10).unwrap(),
            &[("x", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance("sum", "left", &[("p", "left")], &[("x", "a")])
        .instance("sum", "child", &[("p", "child")], &[("x", "left")])
        .instance("sum", "right", &[("p", "right")], &[("x", "b")])
        .instance(
            "sum",
            "join",
            &[("p", "join")],
            &[("x", "child"), ("x", "right")],
        )
        .build()
}

fn open(backend: &Backend, raising: &Raising) -> Engine {
    Engine::open(backend.store(), executors(raising), settings(true)).unwrap()
}

fn seed(engine: &Engine) -> Snapshot {
    activate(engine, "plan", graph());
    engine.step().unwrap();
    write(
        engine,
        "initial",
        vec![put("a", 1, 20.0), put("b", 1, 24.0)],
    );
    engine.step().unwrap();
    engine.snapshot()
}

fn behind(snapshot: &Snapshot, stream: &str) -> Option<Behind> {
    let row = snapshot.describe(Some(&[stream])).unwrap().pop().unwrap();
    if let Some(id) = row.instance {
        assert_eq!(snapshot.behind().unwrap().get(&id), row.behind.as_ref());
    }
    row.behind
}

/// `stream`'s instance is held by `by`, at its cap: the first anchor whose
/// window reads one of their stale sides.
fn held(snapshot: &Snapshot, stream: &str, reflects: u64, by: &[&str]) {
    let behind = behind(snapshot, stream).expect("a record");
    assert_eq!(
        (behind.reflects, behind.reason),
        (
            reflects,
            Reason::Held {
                by: by.iter().copied().map(instance).collect()
            }
        )
    );
}

fn failed(snapshot: &Snapshot, stream: &str) {
    assert!(matches!(
        behind(snapshot, stream).unwrap().reason,
        Reason::Error(RecordError::Failed { message, .. }) if message.contains("raised")
    ));
}

#[test]
fn sequential_recovery_rebuilds_state_and_discards_partial_attempts() {
    let plan = Builder::new()
        .template(
            "totals",
            "total",
            Window::instant(),
            &[
                ("x", RoleSpec::span(0, 0)),
                ("prev", RoleSpec::latest(None).own_ports(["p"])),
            ],
            &["p"],
        )
        .instance("totals", "running", &[("p", "out")], &[("x", "src")])
        .build();
    let engine = open(&Backend::memory(), &Raising::default());
    activate(&engine, "plan", plan.clone());
    engine.step().unwrap();
    write(
        &engine,
        "initial",
        [10.0, 20.0, 30.0]
            .into_iter()
            .enumerate()
            .map(|(i, value)| put("src", i as i64 + 1, value))
            .collect(),
    );
    engine.step().unwrap();
    let broken = Builder(plan.clone())
        .parameter(
            "totals",
            "running",
            "raise_in",
            Json::Array(vec![2.into(), 4.into()]),
        )
        .build();
    write(
        &engine,
        "bad",
        vec![put("src", 1, 100.0), put("src", 2, 200.0)],
    );
    activate(&engine, "broken", broken);
    engine.step().unwrap();
    failed(&engine.snapshot(), "out");
    // The build keeps the window before the one that failed, with the new
    // definition and the bad write; from the frontier at 2 on, the output
    // is the good one.
    assert_eq!(behind(&engine.snapshot(), "out").unwrap().frontier, 2);
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        vec![(1, 100.0), (2, 30.0), (3, 60.0)]
    );
    write(
        &engine,
        "missed",
        vec![put("src", 0, 1.0), delete("src", 2)],
    );
    engine.step().unwrap();
    // The delete at 2 dirties the failed window, so the instance is
    // retried from the start: window 2 has no reading left, and the
    // failure moves to 3, where the old output stays.
    assert_eq!(behind(&engine.snapshot(), "out").unwrap().frontier, 3);
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        vec![(0, 1.0), (1, 101.0), (3, 60.0)]
    );
    write(&engine, "last", vec![put("src", 4, 40.0)]);
    activate(&engine, "recover", plan);
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert!(behind(&snapshot, "out").is_none());
    assert_eq!(
        numbers_of(&snapshot, "out"),
        vec![(0, 1.0), (1, 101.0), (3, 131.0), (4, 171.0)]
    );
}

#[test]
fn failure_status_and_raw_data_roll_back_together_on_commit_error() {
    let backend = Backend::memory();
    let faulty = Faulty::new(backend.store());
    let raising = Raising::default();
    raising.set("left", true);
    let engine = Engine::open(faulty.clone(), executors(&raising), settings(true)).unwrap();
    write(&engine, "initial", vec![put("a", 1, 20.0)]);
    activate(&engine, "plan", graph());
    faulty.fail("publish", 1);
    assert!(engine.step().is_err());
    assert_eq!(engine.snapshot().epoch(), 0);
    assert!(engine.snapshot().describe(None).unwrap().is_empty());
    assert_eq!(engine.status().pending(), 2);
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert_eq!(numbers_of(&snapshot, "a"), vec![(1, 20.0)]);
    failed(&snapshot, "left");
    held(&snapshot, "join", 0, &["left"]);
    assert_eq!(engine.status().pending(), 0);
}

#[test]
fn reopening_restores_failed_operators_and_their_retained_results() {
    let mut backend = Backend::duckdb();
    let raising = Raising::default();
    let engine = open(&backend, &raising);
    drop(seed(&engine));
    raising.set("left", true);
    write(&engine, "fail", vec![put("a", 1, 40.0)]);
    engine.step().unwrap();
    let descriptions = engine.snapshot().describe(None).unwrap();
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, &Raising::default());
    let snapshot = engine.snapshot();
    assert_eq!(snapshot.describe(None).unwrap(), descriptions);
    failed(&snapshot, "left");
    assert_eq!(numbers_of(&snapshot, "left"), vec![(0, 20.0)]);
    assert_eq!(numbers_of(&snapshot, "a"), vec![(1, 40.0)]);
}

#[test]
fn a_join_waits_for_every_failed_ancestor_before_recovery() {
    let raising = Raising::default();
    let engine = open(&Backend::memory(), &raising);
    let good = seed(&engine);
    raising.set("left", true);
    raising.set("right", true);
    write(
        &engine,
        "broken",
        vec![put("a", 1, 30.0), put("b", 1, 40.0)],
    );
    engine.step().unwrap();
    let broken = engine.snapshot();
    held(&broken, "child", good.evaluated().unwrap(), &["left"]);
    held(
        &broken,
        "join",
        good.evaluated().unwrap(),
        &["left", "right"],
    );
    raising.set("left", false);
    write(&engine, "left-fixed", vec![put("a", 1, 35.0)]);
    engine.step().unwrap();
    let half = engine.snapshot();
    assert!(behind(&half, "child").is_none());
    held(&half, "join", good.evaluated().unwrap(), &["right"]);
    assert_eq!(numbers_of(&half, "join"), vec![(0, 44.0)]);
    raising.set("right", false);
    write(&engine, "right-fixed", vec![put("b", 1, 50.0)]);
    engine.step().unwrap();
    let recovered = engine.snapshot();
    assert!(behind(&recovered, "join").is_none());
    assert_eq!(numbers_of(&recovered, "join"), vec![(0, 85.0)]);
    held(
        &broken,
        "join",
        good.evaluated().unwrap(),
        &["left", "right"],
    );
}

#[test]
fn failures_preserve_outputs_and_provenance_while_independent_branches_advance() {
    let mut backend = Backend::duckdb();
    let raising = Raising::default();
    let engine = open(&backend, &raising);
    let good = seed(&engine);
    raising.set("left", true);
    write(
        &engine,
        "fail-left",
        vec![put("a", 1, 60.0), put("b", 1, 50.0)],
    );
    engine.step().unwrap();
    let stale = engine.snapshot();
    for stream in ["left", "child", "join"] {
        assert_eq!(numbers_of(&stale, stream), numbers_of(&good, stream));
        assert_eq!(
            behind(&stale, stream).unwrap().reflects,
            good.evaluated().unwrap()
        );
    }
    assert_eq!(numbers_of(&stale, "right"), vec![(0, 50.0)]);
    held(&stale, "join", good.evaluated().unwrap(), &["left"]);
    assert_eq!(
        numbers_of(&engine.snapshot_at(good.epoch()).unwrap(), "a"),
        vec![(1, 20.0)]
    );
    activate(
        &engine,
        "replacement",
        Builder(graph()).version("sum", "sum-2").build(),
    );
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "left"), vec![(0, 20.0)]);
    write(&engine, "delete", vec![delete("a", 1), put("b", 2, 60.0)]);
    engine.step().unwrap();
    let descriptions = engine.snapshot().describe(None).unwrap();
    drop((good, stale));
    engine.close(false).unwrap();
    backend.reopen();
    let engine = open(&backend, &Raising::default());
    assert_eq!(engine.snapshot().describe(None).unwrap(), descriptions);
    engine
        .retry(RequestId::new("admin", "recover"), Default::default())
        .unwrap();
    engine.step().unwrap();
    let recovered = engine.snapshot();
    assert!(numbers_of(&recovered, "left").is_empty());
    assert!(numbers_of(&recovered, "child").is_empty());
    assert_eq!(numbers_of(&recovered, "join"), vec![(0, 110.0)]);
    assert!(
        recovered
            .describe(None)
            .unwrap()
            .iter()
            .all(|d| d.behind.is_none())
    );
}

#[test]
fn first_failure_publishes_raw_and_healthy_results_and_new_inputs_retry_the_branch() {
    let raising = Raising::default();
    raising.set("left", true);
    let engine = open(&Backend::memory(), &raising);
    let first = seed(&engine);
    assert!(numbers_of(&first, "left").is_empty());
    assert_eq!(numbers_of(&first, "a"), vec![(1, 20.0)]);
    assert_eq!(numbers_of(&first, "right"), vec![(0, 24.0)]);
    failed(&first, "left");
    raising.set("left", false);
    write(&engine, "unrelated", vec![put("b", 1, 50.0)]);
    engine.step().unwrap();
    failed(&engine.snapshot(), "left");
    write(&engine, "fix", vec![put("a", 1, 40.0)]);
    engine.step().unwrap();
    let recovered = engine.snapshot();
    assert!(
        recovered
            .describe(None)
            .unwrap()
            .iter()
            .all(|d| d.behind.is_none())
    );
    assert_eq!(numbers_of(&recovered, "join"), vec![(0, 90.0)]);
}
