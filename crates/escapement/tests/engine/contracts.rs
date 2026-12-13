//! Public engine contracts for plans, admission, repair and reads.

use crate::common::fixture::{
    Builder, Raising, activate, delete, executors, numbers_of, put, series, sums, text, write,
};
use crate::common::{Backend, decode, settings};
use escapement::geometry::{Interval, Role, Window};
use escapement::plan::{Binding, Class, InstanceId, Json, Plan, RoleSpec};
use escapement::series::{RecordError, Value};
use escapement::store::{DuckStore, Options};
use escapement::{
    Engine, Error, Range, Read, Reason, RequestId, Row, Settings, Values, readings_schema,
};

fn open(backend: &Backend, settings: Settings) -> Engine {
    Engine::open(backend.store(), executors(&Raising::default()), settings).unwrap()
}

fn manual() -> Engine {
    open(&Backend::memory(), settings(true))
}

fn id() -> InstanceId {
    InstanceId::new("t", "a")
}

fn admin(key: &str) -> RequestId {
    RequestId::new("admin", key)
}

#[test]
fn rejects_cycles_conflicting_outputs_and_ambiguous_context() {
    let engine = manual();
    let same = sums();
    let cycle = Builder(same.clone())
        .instance("t", "a", &[("p", "out")], &[("x", "out")])
        .build();
    let shared = Builder(same.clone())
        .instance("t", "b", &[("p", "out")], &[("x", "b")])
        .build();
    let mut ambiguous = same;
    ambiguous
        .bindings
        .insert(Binding::new(id(), "x", "src").with_context("K"));
    for plan in [cycle, shared, ambiguous] {
        assert!(matches!(
            engine.activate(admin("invalid"), plan, vec![]),
            Err(Error::Refused(_))
        ));
    }
    assert!(engine.step().unwrap().is_none());
}

#[test]
fn admission_identity_limits_and_released_ownership_are_durable() {
    let mut backend = Backend::duckdb();
    let limits = Settings {
        max_pending: 1,
        ..settings(true)
    };
    let engine = open(&backend, limits.clone());
    let first = activate(&engine, "plan", sums());
    assert_eq!(activate(&engine, "plan", sums()), first);
    assert!(matches!(
        engine.write(admin("full"), vec![], vec![]),
        Err(Error::Capacity { .. })
    ));
    engine.step().unwrap();
    assert!(
        engine
            .write(admin("owned"), vec![], vec![put("out", 1, 2.0)])
            .is_err()
    );
    assert!(
        engine
            .write(admin("nan"), vec![], vec![put("src", 1, f64::NAN)])
            .is_err()
    );
    write(
        &engine,
        "same-key",
        vec![put("src", 1, 2.0), put("src", 1, 3.0)],
    );
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 3.0)]);
    activate(&engine, "remove", Plan::default());
    engine.close(true).unwrap();
    backend.reopen();
    let engine = open(&backend, limits);
    assert_eq!(activate(&engine, "plan", sums()), first);
    // Replaying the original receipt must not resurrect its ownership.
    write(&engine, "released", vec![put("out", 1, 2.0)]);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(1, 2.0)]);
}

#[test]
fn rejected_admission_reserves_no_stream_ownership() {
    let engine = manual();
    let proposed = Builder(sums())
        .instance("t", "z", &[("p", "existing")], &[("x", "src")])
        .build();
    write(&engine, "source", vec![put("existing", 1, 1.0)]);
    assert!(
        engine
            .activate(admin("conflict"), proposed, vec![])
            .is_err()
    );
    write(&engine, "no-reservation", vec![put("out", 1, 1.0)]);
    assert_eq!(engine.status().pending(), 2);
}

#[test]
fn single_owner_prevents_multiple_private_snapshot_caches() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.duckdb");
    let options = Options::default();
    let first = DuckStore::open(&path, &options).unwrap();
    assert!(DuckStore::open(&path, &options).is_err());
    #[cfg(unix)]
    {
        let alias = directory.path().join("alias.duckdb");
        std::os::unix::fs::symlink(&path, &alias).unwrap();
        assert!(DuckStore::open(&alias, &options).is_err());
    }
    drop(first);
    DuckStore::open(&path, &options).unwrap();
}

#[test]
fn plan_activations_are_admitted_whole_above_the_write_byte_limit() {
    let engine = open(
        &Backend::memory(),
        Settings {
            max_request_bytes: 64,
            admission_bytes: 64,
            ..settings(true)
        },
    );
    assert!(matches!(
        engine.write(
            admin("oversized-write"),
            vec![],
            vec![put(&"x".repeat(128), 1, 1.0)]
        ),
        Err(Error::Refused(_))
    ));
    let activated = engine.activate(admin("activate"), sums(), vec![]).unwrap();
    engine.step().unwrap();
    let published = engine
        .publish_catalog(admin("catalog"), b"catalog".to_vec(), Some(sums()), vec![])
        .unwrap();
    assert_eq!(published.sequence, activated.sequence + 1);
    engine.step().unwrap();
    assert_eq!(engine.status().applied, published.sequence);
}

#[test]
fn request_and_computation_limits_fail_without_partial_publication() {
    for limits in [
        Settings {
            max_request_rows: 1,
            ..settings(true)
        },
        Settings {
            max_request_bytes: 10,
            ..settings(true)
        },
    ] {
        let engine = open(&Backend::memory(), limits);
        assert!(matches!(
            engine.write(
                admin("oversize"),
                vec![],
                vec![put("src", 1, 1.0), put("src", 11, 2.0)]
            ),
            Err(Error::Refused(_))
        ));
        assert!(engine.step().unwrap().is_none());
    }
    for limits in [
        escapement::repair::Limits {
            windows: 1,
            ..Default::default()
        },
        escapement::repair::Limits {
            input_rows: 1,
            ..Default::default()
        },
    ] {
        let mut s = settings(true);
        s.repair.limits = limits;
        let engine = open(&Backend::memory(), s);
        write(
            &engine,
            "src",
            vec![put("src", 1, 1.0), put("src", 11, 2.0)],
        );
        activate(&engine, "plan", sums());
        engine.step().unwrap();
        let snapshot = engine.snapshot();
        assert_eq!(numbers_of(&snapshot, "src").len(), 2);
        assert!(numbers_of(&snapshot, "out").is_empty());
        assert!(matches!(
            snapshot.describe(Some(&["out"])).unwrap()[0].behind.as_ref().unwrap().reason,
            Reason::Error(RecordError::Failed { ref kind, .. }) if kind == "limit"
        ));
    }
}

#[test]
fn rolling_groups_are_the_grid_points_whose_inclusive_span_holds_a_time() {
    let groups = |origin, step, role, time| {
        let window = Window::grid_points(origin, step).unwrap();
        window
            .anchors_in(window.readers(&role, Interval::new(time, time + 1)))
            .into_iter()
            .flat_map(|a| a.iter().collect::<Vec<_>>())
            .collect::<Vec<_>>()
    };
    assert_eq!(groups(0, 5, Role::span(10, 0), 12), [15, 20]);
    assert_eq!(groups(0, 5, Role::span(10, 0), 10), [10, 15, 20]);
    assert_eq!(groups(0, 5, Role::span(10, 0), -3), [0, 5]);
    assert_eq!(groups(1, 5, Role::span(2, 3), 9), [6, 11]);
    assert!(groups(0, 10, Role::span(1, 0), 5).is_empty());
    assert!(Window::grid_points(0, 0).is_err());
}

#[test]
fn buckets_use_floor_half_open_edges_and_checked_arithmetic() {
    let window = Window::buckets(0, 5).unwrap();
    assert_eq!(
        [-1, 0, 4, 5].map(|t| window.owner(t)),
        [Some(-5), Some(0), Some(0), Some(5)]
    );
    assert_eq!(window.body(-5), Interval::new(-5, 0));
    assert_eq!(Window::buckets(2, 5).unwrap().owner(1), Some(-3));
    assert!(Window::buckets(0, 0).is_err());
    let engine = manual();
    let mut plan = sums();
    plan.templates.get_mut("t").unwrap().window = window;
    write(
        &engine,
        "src",
        [-1, 0, 4, 5].map(|t| put("src", t, 1.0)).into(),
    );
    activate(&engine, "plan", plan);
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        [(-5, 1.0), (0, 2.0), (5, 1.0)]
    );
}

#[test]
fn plan_rebuild_clears_old_geometry_and_removed_outputs() {
    let engine = manual();
    let sum_plan = Builder(sums())
        .instance("t", "remove", &[("p", "other")], &[("x", "src")])
        .build();
    write(
        &engine,
        "src",
        vec![put("src", 1, 10.0), put("src", 3, 20.0)],
    );
    activate(&engine, "wide", sum_plan.clone());
    engine.step().unwrap();
    let old = engine.snapshot();
    assert_eq!(numbers_of(&old, "out"), [(0, 30.0)]);
    let mut new = sum_plan;
    new.templates.get_mut("t").unwrap().window = Window::instant();
    new.instances.retain(|id, _| id.key != "remove");
    new.bindings.retain(|b| b.instance.key != "remove");
    activate(&engine, "redefine", new);
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "out"),
        [(1, 10.0), (3, 20.0)]
    );
    assert!(numbers_of(&engine.snapshot(), "other").is_empty());
    assert_eq!(numbers_of(&old, "other"), [(0, 30.0)]);
}

#[test]
fn operator_without_inputs_can_gain_them_at_next_plan_boundary() {
    let engine = manual();
    let mut empty = sums();
    empty.bindings.clear();
    write(&engine, "src", vec![put("src", 1, 42.0)]);
    activate(&engine, "empty", empty);
    engine.step().unwrap();
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    activate(&engine, "bound", sums());
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 42.0)]);
}

#[test]
fn one_to_many_results_replace_complete_groups_across_ports() {
    let role = [("x", RoleSpec::span(0, 0))];
    let plan = Builder::new()
        .template(
            "split",
            "split",
            Window::buckets(0, 10).unwrap(),
            &role,
            &["lo", "hi"],
        )
        .instance(
            "split",
            "a",
            &[("lo", "sum"), ("hi", "count")],
            &[("x", "src")],
        )
        .template(
            "copy",
            "copy",
            Window::buckets(0, 10).unwrap(),
            &role,
            &["p"],
        )
        .instance("copy", "a", &[("p", "copy")], &[("x", "src")])
        .build();
    let engine = manual();
    write(
        &engine,
        "src",
        vec![put("src", 1, 10.0), put("src", 2, 20.0)],
    );
    activate(&engine, "plan", plan);
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "copy"),
        [(1, 10.0), (2, 20.0)]
    );
    write(
        &engine,
        "correct",
        vec![delete("src", 1), put("src", 2, 4.0)],
    );
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert_eq!(numbers_of(&snapshot, "copy"), [(2, 4.0)]);
    assert_eq!(numbers_of(&snapshot, "count"), [(0, 1.0)]);
    assert_eq!(numbers_of(&snapshot, "sum"), [(0, 4.0)]);
}

#[test]
fn operator_versions_name_definitions_not_inputs() {
    let engine = manual();
    let plan = Builder(sums())
        .instance("t", "a", &[("p", "out")], &[("x", "second")])
        .build();
    write(
        &engine,
        "data",
        vec![put("src", 1, 20.0), put("second", 2, 30.0)],
    );
    activate(&engine, "plan", plan);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 50.0)]);
    let mut new = sums();
    assert_eq!(
        engine.preview(&new).unwrap().instances[&id()].change,
        Class::Rebound
    );
    activate(&engine, "rebind", new.clone());
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.0)]);
    new.templates.get_mut("t").unwrap().window = Window::instant();
    assert_eq!(
        engine.preview(&new).unwrap().instances[&id()].change,
        Class::Redefined
    );
    activate(&engine, "redefine", new);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(1, 20.0)]);
}

#[test]
fn roles_name_input_sets_and_a_stream_may_take_two_roles() {
    let plan = Builder::new()
        .template(
            "t",
            "sum",
            Window::instant(),
            &[("x", RoleSpec::span(0, 0)), ("y", RoleSpec::span(0, 0))],
            &["p"],
        )
        .instance(
            "t",
            "a",
            &[("p", "out")],
            &[("x", "a"), ("x", "b"), ("x", "a"), ("y", "a")],
        )
        .build();
    let engine = manual();
    write(
        &engine,
        "inputs",
        vec![put("a", 0, 20.0), put("b", 0, 30.0)],
    );
    activate(&engine, "plan", plan);
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 70.0)]);
    assert_eq!(engine.snapshot().plan().unwrap().bindings.len(), 3);
}

#[test]
fn operator_parameters_are_part_of_its_immutable_definition() {
    let engine = manual();
    let original = Builder(sums())
        .parameter("t", "a", "scale", Json::from(2.5))
        .build();
    activate(&engine, "first", original.clone());
    engine.step().unwrap();
    assert_eq!(engine.snapshot().plan().unwrap(), original);
    let edited = Builder(original.clone())
        .parameter("t", "a", "scale", Json::from(3))
        .build();
    assert_eq!(
        engine.preview(&edited).unwrap().instances[&id()].change,
        Class::Redefined
    );
    activate(&engine, "edit", edited.clone());
    engine.step().unwrap();
    assert_eq!(engine.snapshot().plan().unwrap(), edited);
    assert_eq!(engine.snapshot_at(1).unwrap().plan().unwrap(), original);
    let invalid = Builder(edited)
        .parameter("t", "a", "", Json::from(1))
        .build();
    assert!(
        engine
            .activate(admin("empty-key"), invalid, vec![])
            .is_err()
    );
}

#[test]
fn stream_stats_follow_writes_deletes_and_reopening() {
    let mut backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    assert!(
        engine
            .snapshot()
            .extent(None, Range::ALL)
            .unwrap()
            .is_empty()
    );
    write(
        &engine,
        "data",
        vec![
            put("src", 3, 1.0),
            put("src", 1, 2.0),
            text("src", 7, "Bad"),
        ],
    );
    engine.step().unwrap();
    let extent = |engine: &Engine| engine.snapshot().extent(None, Range::ALL).unwrap();
    assert_eq!(
        (
            extent(&engine)[0].count,
            extent(&engine)[0].first,
            extent(&engine)[0].last
        ),
        (3, 1, 7)
    );
    write(
        &engine,
        "correct",
        vec![put("src", 3, 5.0), delete("src", 7)],
    );
    engine.step().unwrap();
    let expected = extent(&engine);
    assert_eq!(
        (expected[0].count, expected[0].first, expected[0].last),
        (2, 1, 3)
    );
    engine.close(false).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(true));
    assert_eq!(extent(&engine), expected);
    write(&engine, "delete", vec![delete("src", 1), delete("src", 3)]);
    engine.step().unwrap();
    assert!(extent(&engine).is_empty());
}

#[test]
fn arrow_queries_match_reading_queries() {
    let engine = open(
        &Backend::memory(),
        Settings {
            batch_rows: 2,
            ..settings(true)
        },
    );
    write(
        &engine,
        "data",
        vec![put("b", 2, 2.0), text("a", 3, "offline"), put("a", 1, 1.0)],
    );
    engine.step().unwrap();
    let old = engine.snapshot();
    let batches = old
        .read(&Read {
            streams: &["b", "a", "a"],
            range: Range::ALL,
            limit: None,
            newest_first: true,
            values: None,
        })
        .unwrap();
    assert_eq!(batches.schema(), readings_schema());
    write(&engine, "correct", vec![delete("a", 3), put("b", 2, 20.0)]);
    engine.step().unwrap();
    let batches = batches.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
        [2, 1]
    );
    assert_eq!(
        batches.iter().flat_map(decode).collect::<Vec<_>>(),
        [
            ("a".into(), 3, Value::text("offline")),
            ("a".into(), 1, Value::Number(1.0)),
            ("b".into(), 2, Value::Number(2.0)),
        ]
    );
    let empty = old
        .read(&Read {
            streams: &["a"],
            range: Range::new(0, 0),
            limit: None,
            newest_first: false,
            values: None,
        })
        .unwrap();
    assert_eq!(empty.schema(), readings_schema());
    assert_eq!(empty.count(), 0);
}

#[test]
fn epoch_and_version_reads_accept_any_limit() {
    let engine = manual();
    write(&engine, "write", vec![put("a", 1, 1.0)]);
    engine.step().unwrap();
    // The write's source epoch, and the pass that moves the cursor past it.
    assert_eq!(engine.epochs(0, usize::MAX).unwrap().len(), 2);
    let batches = engine
        .snapshot()
        .versions(Some(&["a"]), Range::ALL, Some(0))
        .unwrap();
    assert_eq!(batches.map(|b| b.unwrap().num_rows()).sum::<usize>(), 1);
}

#[test]
fn text_readings_are_kept_and_native_functions_read_only_numbers() {
    let engine = manual();
    write(
        &engine,
        "mixed",
        vec![put("src", 1, 20.0), text("src", 2, "Bad")],
    );
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.0)]);
    write(&engine, "text-only", vec![text("src", 1, "Offline")]);
    engine.step().unwrap();
    assert_eq!(
        series(&engine.snapshot(), "src"),
        [(1, Value::text("Offline")), (2, Value::text("Bad"))]
    );
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
}

#[test]
fn preview_reports_each_operators_direct_work_without_accepting_the_plan() {
    let engine = manual();
    let active = Builder(sums())
        .instance("t", "child", &[("p", "child")], &[("x", "out")])
        .instance("t", "removed", &[("p", "gone")], &[("x", "src")])
        .build();
    write(
        &engine,
        "data",
        vec![put("src", 1, 20.0), put("src", 2, 30.0)],
    );
    activate(&engine, "plan", active.clone());
    engine.step().unwrap();
    let status = engine.status();
    let same = engine.preview(&active).unwrap();
    assert!(
        same.instances
            .values()
            .all(|r| r.change == Class::Unchanged && r.windows == 0 && !r.may_change)
    );
    let mut proposed = active.clone();
    proposed.instances.retain(|i, _| i.key != "removed");
    proposed
        .bindings
        .retain(|b| b.instance.key != "removed" && b.instance != id());
    let preview = engine.preview(&proposed).unwrap();
    assert_eq!(preview.base, status.published);
    let rebound = &preview.instances[&id()];
    assert_eq!(rebound.change, Class::Rebound);
    assert_eq!(
        (rebound.windows, rebound.input_rows, rebound.output_rows),
        (0, 0, 1)
    );
    let child = &preview.instances[&InstanceId::new("t", "child")];
    assert!(child.may_change && child.windows == 0);
    let removed = &preview.instances[&InstanceId::new("t", "removed")];
    assert_eq!((removed.change, removed.output_rows), (Class::Removed, 1));
    assert!(preview.instances.values().all(|r| r.within_limits));
    assert_eq!(engine.status(), status);
    assert_eq!(engine.snapshot().plan().unwrap(), active);
    assert!(
        engine
            .preview(
                &Builder(sums())
                    .instance("t", "bad", &[("p", "src")], &[])
                    .build()
            )
            .is_err()
    );
}

#[test]
fn preview_counts_the_groups_and_rows_the_activation_evaluates() {
    let engine = manual();
    write(
        &engine,
        "data",
        vec![put("src", 1, 20.0), put("src", 11, 30.0)],
    );
    engine.step().unwrap();
    let proposed = sums();
    let preview = engine.preview(&proposed).unwrap();
    activate(&engine, "rebuild", proposed);
    engine.step().unwrap();
    // The last epoch is the pass over the step's source epoch.
    let history = engine.epochs(engine.status().published - 1, 1).unwrap();
    let report = history[0]
        .note
        .as_ref()
        .unwrap()
        .report
        .as_object()
        .unwrap()["instances"]
        .as_object()
        .unwrap()[&id().to_string()]
        .as_object()
        .unwrap();
    assert_eq!(
        report["evaluated"].as_u64(),
        Some(preview.instances[&id()].windows)
    );
    assert_eq!(
        report["input_rows"].as_u64(),
        Some(preview.instances[&id()].input_rows)
    );
}

#[test]
fn operators_whose_inputs_did_not_change_report_no_groups() {
    let engine = manual();
    let plan = Builder(sums())
        .instance("t", "second", &[("p", "other")], &[("x", "second")])
        .build();
    write(
        &engine,
        "data",
        vec![put("src", 1, 20.0), put("second", 1, 35.0)],
    );
    activate(&engine, "plan", plan);
    engine.step().unwrap();
    write(&engine, "correct", vec![put("src", 1, 30.0)]);
    engine.step().unwrap();
    // The last epoch is the pass over the step's source epoch.
    let history = engine.epochs(engine.status().published - 1, 1).unwrap();
    let report = history[0]
        .note
        .as_ref()
        .unwrap()
        .report
        .as_object()
        .unwrap()["instances"]
        .as_object()
        .unwrap();
    assert_eq!(report.keys().collect::<Vec<_>>(), [&id().to_string()]);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 30.0)]);
    assert_eq!(numbers_of(&engine.snapshot(), "other"), [(0, 35.0)]);
}

#[test]
fn a_range_delete_removes_one_streams_half_open_span_in_request_order() {
    let mut backend = Backend::duckdb();
    let engine = backend.engine(settings(true));
    write(
        &engine,
        "data",
        (1..=5)
            .map(|t| put("a", t, t as f64))
            .chain([put("b", 2, 0.0)])
            .collect(),
    );
    engine.step().unwrap();
    let erase =
        |e: &Engine, key, interval, rows| e.write(admin(key), vec![("a".into(), interval)], rows);
    erase(
        &engine,
        "partial",
        Interval::new(2, 4),
        vec![put("a", 3, 9.0)],
    )
    .unwrap();
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert_eq!(
        numbers_of(&snapshot, "a"),
        [(1, 1.0), (3, 9.0), (4, 4.0), (5, 5.0)]
    );
    assert_eq!(numbers_of(&snapshot, "b"), [(2, 0.0)]);
    assert_eq!(
        snapshot.changed_since(1, Some(&["a"])).unwrap()["a"]
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        [Interval::new(2, 4)]
    );
    erase(&engine, "empty", Interval::new(4, 2), vec![]).unwrap();
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "a"),
        numbers_of(&snapshot, "a")
    );
    drop(snapshot);
    engine.close(false).unwrap();
    backend.reopen();
    let engine = backend.engine(settings(true));
    erase(&engine, "prefix", Interval::new(i64::MIN, 4), vec![]).unwrap();
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "a"), [(4, 4.0), (5, 5.0)]);
    erase(&engine, "all", Interval::ALL, vec![]).unwrap();
    engine.step().unwrap();
    assert!(
        engine
            .snapshot()
            .extent(Some(&["a"]), Range::ALL)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_range_delete_cannot_touch_a_derived_stream() {
    let engine = manual();
    activate(&engine, "plan", sums());
    assert!(matches!(
        engine.write(admin("delete"), vec![("out".into(), Interval::ALL)], vec![]),
        Err(Error::Refused(_))
    ));
}

#[test]
fn unknown_streams_hold_no_readings_and_snapshots_know_what_they_applied() {
    let engine = manual();
    assert_eq!(engine.snapshot().applied(), 0);
    assert!(
        engine
            .snapshot()
            .extent(Some(&["never"]), Range::ALL)
            .unwrap()
            .is_empty()
    );
    write(&engine, "first", vec![put("a", 1, 1.0), put("a", 3, 2.0)]);
    write(&engine, "second", vec![put("b", 2, 0.0)]);
    let one = engine.step().unwrap().unwrap();
    write(&engine, "third", vec![put("a", 5, 3.0)]);
    let two = engine.step().unwrap().unwrap();
    let snapshot = engine.snapshot();
    let extent = snapshot
        .extent(Some(&["never", "a", "also-never", "a"]), Range::ALL)
        .unwrap();
    assert_eq!(
        extent
            .iter()
            .map(|e| (e.stream.as_str(), e.count, e.first, e.last))
            .collect::<Vec<_>>(),
        [("a", 3, 1, 5)]
    );
    // Only describe refuses a name no stream has: it has no kind.
    assert!(matches!(
        snapshot.describe(Some(&["never"])),
        Err(Error::NotFound(_))
    ));
    assert_eq!(snapshot.applied(), 3);
    assert_eq!(engine.snapshot_at(two).unwrap().applied(), 3);
    assert_eq!(engine.snapshot_at(one).unwrap().applied(), 2);
    assert_eq!(engine.snapshot_at(0).unwrap().applied(), 0);
}

/// The readings of `streams` a read returns, as (stream, time, value).
fn read_all(
    snapshot: &escapement::Snapshot,
    streams: &[&str],
    limit: Option<usize>,
    newest_first: bool,
    values: Option<Values>,
) -> Vec<(String, i64, Value)> {
    let batches = snapshot
        .read(&Read {
            streams,
            range: Range::ALL,
            limit,
            newest_first,
            values,
        })
        .unwrap();
    assert_eq!(batches.schema(), readings_schema());
    batches.flat_map(|b| decode(&b.unwrap())).collect()
}

#[test]
fn a_stream_never_written_reads_as_one_with_no_readings() {
    let engine = manual();
    let empty = engine.snapshot();
    for limit in [None, Some(1)] {
        for values in [None, Some(Values::Number), Some(Values::Text)] {
            assert!(read_all(&empty, &["never"], limit, true, values).is_empty());
        }
    }
    write(&engine, "first", vec![put("a", 1, 1.0), text("a", 2, "x")]);
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert_eq!(
        read_all(&snapshot, &["never", "a"], None, false, None),
        [
            ("a".into(), 1, Value::Number(1.0)),
            ("a".into(), 2, Value::text("x"))
        ]
    );
    // The other reads of readings agree: no versions, no changes.
    assert_eq!(
        snapshot
            .versions(Some(&["never"]), Range::ALL, None)
            .unwrap()
            .map(|b| b.unwrap().num_rows())
            .sum::<usize>(),
        0
    );
    assert!(
        snapshot
            .changed_since(0, Some(&["never"]))
            .unwrap()
            .is_empty()
    );
    // A deleted-only name stays unknown and reads the same way; an epoch
    // that is not published is still missing.
    write(&engine, "delete", vec![delete("gone", 1)]);
    engine.step().unwrap();
    assert!(read_all(&engine.snapshot(), &["gone"], Some(1), false, None).is_empty());
    assert!(matches!(engine.snapshot_at(99), Err(Error::Store(_))));
}

/// Readings of `stream` alternating numbers and text for `n` times, then a
/// run of `run` texts: one kind's readings far from the other's.
fn mixed(stream: &str, n: i64, run: i64) -> Vec<Row> {
    let mut rows: Vec<Row> = (0..n)
        .map(|t| {
            if t % 2 == 0 {
                put(stream, t, t as f64)
            } else {
                text(stream, t, &t.to_string())
            }
        })
        .collect();
    rows.extend((n..n + run).map(|t| text(stream, t, "late")));
    rows
}

/// With `batch_rows` of 1 every reading is a page; with a few, limited reads
/// of several streams share a call and a stream that comes up short goes on
/// alone; with many, each read is one call. Each store call is slow on the
/// debug builds of the databases, so they try fewer sizes.
fn reads_of_one_kind_fill_their_limit(backend: fn() -> Backend, sizes: &[usize]) {
    for &batch_rows in sizes {
        let backend = backend();
        let engine = open(
            &backend,
            Settings {
                batch_rows,
                ..settings(true)
            },
        );
        let mut rows = mixed("dense", 12, 0);
        rows.extend(mixed("sparse", 3, 40));
        rows.push(text("words", 5, "only"));
        write(&engine, "seed", rows);
        engine.step().unwrap();
        let snapshot = engine.snapshot();
        let streams = ["words", "sparse", "never", "dense"];
        let every = read_all(&snapshot, &streams, None, false, None);
        for values in [None, Some(Values::Number), Some(Values::Text)] {
            for newest_first in [false, true] {
                for limit in [None, Some(0), Some(1), Some(2), Some(5), Some(9), Some(60)] {
                    // The model: every reading, filtered, then limited per
                    // stream.
                    let mut expected = Vec::new();
                    for name in ["dense", "sparse", "words"] {
                        let mut found: Vec<_> = every
                            .iter()
                            .filter(|(s, _, v)| s == name && values.is_none_or(|k| k.keeps(v)))
                            .cloned()
                            .collect();
                        if newest_first {
                            found.reverse();
                        }
                        found.truncate(limit.unwrap_or(usize::MAX));
                        expected.extend(found);
                    }
                    assert_eq!(
                        read_all(&snapshot, &streams, limit, newest_first, values),
                        expected,
                        "{} batch_rows {batch_rows}, {values:?}, newest {newest_first}, \
                         limit {limit:?}",
                        backend.name
                    );
                }
            }
        }
        // The newest number of the sparse stream lies past 40 texts.
        assert_eq!(
            read_all(&snapshot, &["sparse"], Some(1), true, Some(Values::Number)),
            [("sparse".into(), 2, Value::Number(2.0))]
        );
    }
}

#[test]
fn reads_of_one_kind_fill_their_limit_on_memory() {
    reads_of_one_kind_fill_their_limit(Backend::memory, &[1, 3, 8, 65_536]);
}

#[test]
fn reads_of_one_kind_fill_their_limit_on_duckdb() {
    reads_of_one_kind_fill_their_limit(Backend::duckdb, &[8, 65_536]);
}

#[cfg(feature = "postgres")]
#[test]
fn reads_of_one_kind_fill_their_limit_on_postgres() {
    reads_of_one_kind_fill_their_limit(Backend::postgres, &[8, 65_536]);
}

fn read_times(
    snapshot: &escapement::Snapshot,
    range: Range,
    limit: usize,
    newest_first: bool,
) -> Vec<i64> {
    snapshot
        .read(&Read {
            streams: &["src"],
            range,
            limit: Some(limit),
            newest_first,
            values: None,
        })
        .unwrap()
        .flat_map(|batch| decode(&batch.unwrap()))
        .map(|(_, time, _)| time)
        .collect()
}

#[test]
fn range_queries_preserve_boundaries_order_samples_and_snapshot_epoch() {
    let engine = Backend::memory().engine(settings(true));
    write(
        &engine,
        "range",
        [i64::MIN + 1, 10, 15, 20, i64::MAX - 1]
            .map(|t| put("src", t, 1.0))
            .into(),
    );
    engine.step().unwrap();
    let pinned = engine.snapshot();
    assert_eq!(read_times(&pinned, Range::new(10, 20), 10, false), [10, 15]);
    assert_eq!(read_times(&pinned, Range::new(10, 20), 10, true), [15, 10]);
    assert_eq!(read_times(&pinned, Range::ALL, 1, false), [i64::MIN + 1]);
    assert_eq!(read_times(&pinned, Range::ALL, 1, true), [i64::MAX - 1]);
    assert!(read_times(&pinned, Range::new(10, 10), 10, false).is_empty());
    assert!(read_times(&pinned, Range::ALL, 0, false).is_empty());
    // A name no stream has holds no readings.
    assert_eq!(
        pinned
            .read(&Read {
                streams: &["missing"],
                range: Range::new(20, 10),
                limit: Some(10),
                newest_first: false,
                values: None,
            })
            .unwrap()
            .count(),
        0
    );
    write(&engine, "delete", vec![delete("src", 10)]);
    engine.step().unwrap();
    assert_eq!(read_times(&pinned, Range::new(10, 20), 10, true), [15, 10]);
    assert_eq!(
        read_times(&engine.snapshot(), Range::new(10, 20), 10, true),
        [15]
    );
}
