#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{collections::BTreeMap, sync::Arc};
use support::*;

fn engine(directory: &tempfile::TempDir, limits: Limits) -> Engine {
    Engine::open(
        directory.path().join("data.duckdb"),
        limits,
        Arc::new(NativeExecutor),
    )
    .unwrap()
}

#[test]
fn rejects_cycles_conflicting_outputs_and_ambiguous_context() {
    let mut p = plan(false);
    p.operators[0].outputs.insert("other".into(), S.into());
    assert!(validate_plan(&p).is_err());
    let mut p = plan(false);
    p.operators[0].inputs = vec![Input::new(TOTAL, "feedback")];
    assert!(validate_plan(&p).is_err());
    let mut p = plan(false);
    let mut m = p.operators[0].inputs[0].clone();
    m.context.insert("unit".into(), "K".into());
    p.operators[0].inputs.push(m);
    assert!(validate_plan(&p).is_err());
}

#[test]
fn admission_identity_limits_and_reserved_ownership_are_durable() {
    let directory = tempfile::tempdir().unwrap();
    let limits = Limits {
        max_pending_requests: 1,
        ..Limits::default()
    };
    let e = engine(&directory, limits.clone());
    let initial_plan = plan(false);
    let first = e
        .submit(
            "admin",
            "plan",
            Request::Activate {
                plan: initial_plan.clone(),
            },
        )
        .unwrap();
    assert_eq!(
        e.submit("admin", "plan", Request::Activate { plan: initial_plan })
            .unwrap(),
        first
    );
    assert!(matches!(
        e.submit("sensors", "full", Request::Mutations { mutations: vec![] }),
        Err(Error::Capacity(_))
    ));
    e.step().unwrap();
    assert!(
        e.submit(
            "sensors",
            "owned",
            Request::Mutations {
                mutations: vec![put(R, 1, 2.0)]
            }
        )
        .is_err()
    );
    assert!(
        e.submit(
            "sensors",
            "dupe",
            Request::Mutations {
                mutations: vec![put(A, 1, 2.0), put(A, 1, 3.0)]
            }
        )
        .is_err()
    );
    assert!(
        e.submit(
            "sensors",
            "nan",
            Request::Mutations {
                mutations: vec![put(A, 1, f64::NAN)]
            }
        )
        .is_err()
    );
    let mut reuse = plan(false);
    reuse.operators[0].inputs[0]
        .context
        .insert("unit".into(), "K".into());
    assert!(
        e.submit("admin", "changed", Request::Activate { plan: reuse })
            .is_err()
    );
    let mut remove = plan(false);
    remove.id = "empty".into();
    remove.operators.clear();
    e.submit("admin", "remove", Request::Activate { plan: remove })
        .unwrap();
    e.step().unwrap();
    drop(e);
    let e = engine(&directory, limits);
    assert!(
        e.submit(
            "sensors",
            "still-owned",
            Request::Mutations {
                mutations: vec![put(R, 1, 2.0)]
            }
        )
        .is_err()
    );
}

#[test]
fn rejected_admission_reserves_no_stream_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit(
        "sensors",
        "total",
        Request::Mutations {
            mutations: vec![put(TOTAL, 1, 1.0)],
        },
    )
    .unwrap();
    // The plan derives R, S, RA and SA before reaching its conflicting TOTAL output.
    assert!(
        e.submit("admin", "plan", Request::Activate { plan: plan(false) })
            .is_err()
    );
    for (index, stream) in [R, S, RA, SA].into_iter().enumerate() {
        e.submit(
            "sensors",
            &format!("source-{index}"),
            Request::Mutations {
                mutations: vec![put(stream, 1, 1.0)],
            },
        )
        .unwrap();
    }
}

#[test]
fn single_owner_prevents_multiple_private_snapshot_caches() {
    let directory = tempfile::tempdir().unwrap();
    let first = engine(&directory, Limits::default());
    assert!(
        Engine::open(
            directory.path().join("data.duckdb"),
            Limits::default(),
            Arc::new(NativeExecutor)
        )
        .is_err()
    );
    #[cfg(unix)]
    {
        let alias = directory.path().join("alias.duckdb");
        std::os::unix::fs::symlink(directory.path().join("data.duckdb"), &alias).unwrap();
        assert!(Engine::open(alias, Limits::default(), Arc::new(NativeExecutor)).is_err());
    }
    drop(first);
    engine(&directory, Limits::default());
}

#[test]
fn request_and_computation_limits_fail_without_partial_publication() {
    for limits in [
        Limits {
            max_mutations: 1,
            ..Limits::default()
        },
        Limits {
            max_request_bytes: 10,
            ..Limits::default()
        },
    ] {
        let directory = tempfile::tempdir().unwrap();
        let e = engine(&directory, limits);
        assert!(matches!(
            e.submit(
                "source",
                "oversized",
                Request::Mutations {
                    mutations: vec![put(A, 1, 1.0), put(A, 6, 2.0)]
                }
            ),
            // Retrying cannot help an oversized request.
            Err(Error::Invalid(_))
        ));
        assert!(e.step().unwrap().is_none());
    }
    for limits in [
        Limits {
            max_input_rows: 1,
            stage_rebuilds: false,
            isolate_failures: false,
            ..Limits::default()
        },
        Limits {
            max_groups_per_operator: 1,
            stage_rebuilds: false,
            isolate_failures: false,
            ..Limits::default()
        },
    ] {
        let directory = tempfile::tempdir().unwrap();
        let e = engine(&directory, limits);
        e.submit("admin", "plan", Request::Activate { plan: plan(false) })
            .unwrap();
        ingest(
            &e,
            "over-compute-limit",
            vec![put(A, 1, 1.0), put(A, 6, 2.0)],
        );
        assert!(matches!(e.step(), Err(Error::Capacity(_))));
        assert_eq!(e.snapshot().unwrap().epoch, 0);
        assert!(e.changes(0, 0, 10).unwrap().is_empty());
    }
}

#[test]
fn rolling_groups_are_the_grid_points_whose_inclusive_span_holds_a_time() {
    let rolling = |step_ns, origin_ns, lookback_ns, lookahead_ns| Window::Rolling {
        step_ns,
        origin_ns,
        lookback_ns,
        lookahead_ns,
    };
    let groups = |w: &Window, t| -> Vec<i64> { w.groups(t).unwrap().collect() };
    // Lookback 10, step 5: a reading at 12 is in the spans of 15, 20 (and not 25).
    let trailing = rolling(5, 0, 10, 0);
    assert_eq!(groups(&trailing, 12), [15, 20]);
    // Both span edges are inclusive: 10 is read by groups 10, 15 and 20.
    assert_eq!(groups(&trailing, 10), [10, 15, 20]);
    assert_eq!(trailing.span(20), (10, 20));
    assert_eq!(groups(&trailing, -3), [0, 5]);
    // Lookahead shifts the support forward: [t-2, t+3] around grid points.
    let centered = rolling(5, 1, 2, 3);
    assert_eq!(groups(&centered, 10), [11]);
    assert_eq!(groups(&centered, 9), [6, 11]);
    assert_eq!(centered.span(11), (9, 14));
    // A step longer than the span leaves gaps no group reads.
    let sparse = rolling(10, 0, 2, 0);
    assert_eq!(groups(&sparse, 5), Vec::<i64>::new());
    assert_eq!(groups(&sparse, 9), [10]);
    // Groups past the ends of time are refused, spans saturate.
    assert!(trailing.groups(i64::MAX).is_err());
    assert_eq!(trailing.span(i64::MIN + 3), (i64::MIN, i64::MIN + 3));
    for bad in [
        rolling(0, 0, 1, 0),
        rolling(1, 0, -1, 0),
        rolling(1, 0, 0, -1),
    ] {
        assert!(matches!(bad.validate(), Err(Error::Invalid(_))));
    }
}

#[test]
fn buckets_use_floor_half_open_edges_and_checked_arithmetic() {
    let window = Window::Fixed {
        width_ns: 5,
        origin_ns: 0,
    };
    let one = |w: &Window, t| -> Vec<i64> { w.groups(t).unwrap().collect() };
    assert_eq!(one(&window, -1), [-5]);
    assert_eq!(one(&window, 0), [0]);
    assert_eq!(one(&window, 4), [0]);
    assert_eq!(one(&window, 5), [5]);
    assert!(window.groups(i64::MAX).is_err());
    assert!(window.groups(i64::MIN).is_err());
    let shifted = Window::Fixed {
        width_ns: 5,
        origin_ns: 2,
    };
    assert_eq!(one(&shifted, 1), [-3]);
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&e, "edges", vec![put(A, 4, 20.0), put(A, 5, 40.0)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    assert_eq!(
        snapshot
            .get(&Key::new(R, BASE))
            .unwrap()
            .unwrap()
            .data
            .value,
        20.0
    );
    assert_eq!(
        snapshot
            .get(&Key::new(R, BASE + 5 * MINUTE))
            .unwrap()
            .unwrap()
            .data
            .value,
        40.0
    );
}

#[test]
fn plan_rebuild_clears_old_geometry_and_removed_outputs() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    let mut p = plan(false);
    e.submit("admin", "plan", Request::Activate { plan: p.clone() })
        .unwrap();
    ingest(
        &e,
        "readings",
        vec![put(A, 1, 20.0), put(A, 6, 40.0), put(C, 1, 70.0)],
    );
    e.step().unwrap();
    p.id = "wide-window".into();
    p.operators[0].version = "2".into();
    p.operators[0].window = Window::Fixed {
        width_ns: 10 * MINUTE,
        origin_ns: 0,
    };
    e.submit("admin", "wide", Request::Activate { plan: p.clone() })
        .unwrap();
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(30.0));
    assert!(
        e.snapshot()
            .unwrap()
            .get(&Key::new(R, BASE + 5 * MINUTE))
            .unwrap()
            .is_none()
    );
    // Change the DAG: building now reads raw C and R; S's producer is removed.
    p.id = "new-dependencies".into();
    p.operators
        .retain(|o| !["S-mean", "S-alarm"].contains(&o.id.as_str()));
    let building = p.operators.iter_mut().find(|o| o.id == "building").unwrap();
    building.version = "2".into();
    building.inputs = vec![Input::new(R, "rooms"), Input::new(C, "rooms")];
    e.submit("admin", "rewire", Request::Activate { plan: p })
        .unwrap();
    e.step().unwrap();
    assert!(e.snapshot().unwrap().readings(S).unwrap().is_empty());
    assert!(e.snapshot().unwrap().readings(SA).unwrap().is_empty());
    assert_eq!(value(&e.snapshot().unwrap(), TOTAL), Some(30.0));
    assert_eq!(
        e.snapshot()
            .unwrap()
            .get(&Key::new(TOTAL, BASE + MINUTE))
            .unwrap()
            .unwrap()
            .data
            .value,
        70.0
    );
}

#[test]
fn operator_without_inputs_can_gain_them_at_next_plan_boundary() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    let mut p = plan(false);
    rebind(&mut p, &[]);
    e.submit("admin", "empty", Request::Activate { plan: p.clone() })
        .unwrap();
    ingest(&e, "before-selection", vec![put(A, 1, 42.0)]);
    e.step().unwrap();
    assert!(e.snapshot().unwrap().readings(R).unwrap().is_empty());
    p.id = "resolved".into();
    rebind(&mut p, &resolve_turtle(TURTLE, QUERY, BASE).unwrap());
    e.submit("admin", "resolved", Request::Activate { plan: p })
        .unwrap();
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(42.0));
}

#[test]
fn one_to_many_results_replace_complete_groups_across_ports() {
    struct Expand;
    impl Executor for Expand {
        fn evaluate(&self, _: &Operator, input: &GroupInput) -> Result<Output> {
            let rows = input
                .rows
                .first()
                .map(|r| {
                    vec![
                        OutputRow {
                            time: input.group,
                            sample: 0,
                            data: r.reading.data.clone(),
                        },
                        OutputRow {
                            time: input.group,
                            sample: 1,
                            data: Value::new(r.reading.data.value.number().unwrap() * 2.0),
                        },
                    ]
                })
                .unwrap_or_default();
            Ok(BTreeMap::from([
                ("expanded".into(), rows),
                ("empty".into(), vec![]),
            ]))
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let e = Engine::open(
        directory.path().join("expand.duckdb"),
        Limits::default(),
        Arc::new(Expand),
    )
    .unwrap();
    let mut p = plan(false);
    p.operators.truncate(1);
    let op = &mut p.operators[0];
    op.outputs = BTreeMap::from([("expanded".into(), R.into()), ("empty".into(), RA.into())]);
    // The function declaration is an external immutable artifact; Expand supplies
    // the test execution implementation of this valid multi-port contract.
    op.function = Function::Python {
        path: "fixture.py".into(),
        sha256: "0".repeat(64),
        entrypoint: "expand".into(),
        batch: false,
        sequential: false,
    };
    e.submit("admin", "plan", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "put", vec![put(A, 1, 20.0)]);
    e.step().unwrap();
    assert_eq!(e.snapshot().unwrap().readings(R).unwrap().len(), 2);
    ingest(&e, "delete", vec![delete(A, 1)]);
    e.step().unwrap();
    assert!(e.snapshot().unwrap().readings(R).unwrap().is_empty());
    assert!(e.snapshot().unwrap().readings(RA).unwrap().is_empty());
}

#[test]
fn operator_versions_name_definitions_not_inputs() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit("admin", "p1", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(&e, "readings", vec![put(A, 1, 20.0), put(B, 1, 30.0)]);
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(25.0));
    // New inputs under the same version: accepted, and only R's groups move.
    let mut rebound = graph_without_b(plan(false));
    rebound.id = "rebound".into();
    e.submit(
        "admin",
        "rebound",
        Request::Activate {
            plan: rebound.clone(),
        },
    )
    .unwrap();
    e.step().unwrap();
    assert_eq!(value(&e.snapshot().unwrap(), R), Some(20.0));
    // A changed definition under the same version is refused.
    let mut redefined = rebound;
    redefined.id = "redefined".into();
    redefined.operators[0].window = Window::Pointwise;
    assert!(
        e.submit("admin", "redefined", Request::Activate { plan: redefined })
            .is_err()
    );
}

#[test]
fn roles_name_input_sets_and_a_stream_may_take_two_roles() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    let op = Operator {
        id: "roles".into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs: vec![
            // Two streams sharing a role: both arrive under "x".
            Input::new(A, "x"),
            Input::new(B, "x"),
            // A listed again under "x": the same input, so it collapses.
            Input::new(A, "x"),
            // A under a second role: each of its readings arrives twice.
            Input::new(A, "y"),
        ],
        outputs: BTreeMap::from([("sum".into(), TOTAL.into())]),
        window: Window::Pointwise,
        function: Function::Sum { port: "sum".into() },
    };
    let p = Plan {
        id: "roles".into(),
        operators: vec![op],
    };
    e.submit("admin", "roles", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "readings", vec![put(A, 0, 20.0), put(B, 0, 30.0)]);
    e.step().unwrap();
    // A as x, B as x, A as y: 20 + 30 + 20.
    assert_eq!(value(&e.snapshot().unwrap(), TOTAL), Some(70.0));
    let why = e.explain(&Key::new(TOTAL, BASE), None).unwrap().unwrap();
    let rows: Vec<_> = why
        .derivation
        .unwrap()
        .rows
        .iter()
        .map(|r| (r.role.clone(), r.reading.key.stream.clone()))
        .collect();
    assert_eq!(
        rows,
        [("x", A), ("x", B), ("y", A)].map(|(r, s)| (r.to_owned(), s.to_owned()))
    );
}

#[test]
fn python_flags_are_omitted_when_false_so_existing_plans_keep_their_form() {
    let function = |batch, sequential| Function::Python {
        path: "fixture.py".into(),
        sha256: "0".repeat(64),
        entrypoint: "run".into(),
        batch,
        sequential,
    };
    let plain = serde_json::to_value(function(false, false)).unwrap();
    assert!(plain.get("batch").is_none());
    assert!(plain.get("sequential").is_none());
    assert_eq!(
        serde_json::from_value::<Function>(plain).unwrap(),
        function(false, false)
    );
    for (batch, sequential, key) in [(true, false, "batch"), (false, true, "sequential")] {
        let json = serde_json::to_value(function(batch, sequential)).unwrap();
        assert_eq!(json[key], true);
        assert_eq!(
            serde_json::from_value::<Function>(json).unwrap(),
            function(batch, sequential)
        );
    }
    assert!(function(false, true).is_sequential());
    assert!(!function(true, false).is_sequential());
}

#[test]
fn operator_parameters_are_part_of_its_immutable_definition() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    assert!(
        serde_json::to_value(&plan(false).operators[0])
            .unwrap()
            .get("parameters")
            .is_none()
    );
    let mut p = plan(false);
    p.operators[0].parameters = BTreeMap::from([("scale".into(), serde_json::json!(2.5))]);
    assert_eq!(
        serde_json::to_value(&p.operators[0]).unwrap()["parameters"]["scale"],
        2.5
    );
    e.submit("admin", "p1", Request::Activate { plan: p.clone() })
        .unwrap();
    e.step().unwrap();

    // A new value under the same version is a different definition: rejected.
    let mut changed = p.clone();
    changed.id = "P2".into();
    changed.operators[0]
        .parameters
        .insert("scale".into(), serde_json::json!(3.0));
    let reused = e
        .submit(
            "admin",
            "p2",
            Request::Activate {
                plan: changed.clone(),
            },
        )
        .and_then(|_| e.step().map(|_| ()));
    assert!(reused.unwrap_err().to_string().contains("immutable"));

    let mut empty = p.clone();
    empty.operators[0]
        .parameters
        .insert(String::new(), serde_json::json!(1));
    assert!(validate_plan(&empty).is_err());
}

#[test]
fn native_max_min_and_count_cover_a_window_and_retract_when_it_empties() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    let operator = |id: &str, function: Function| Operator {
        id: id.into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs: vec![Input::new(A, "x"), Input::new(B, "x")],
        outputs: BTreeMap::from([("out".into(), format!("urn:derived:{id}"))]),
        window: Window::Pointwise,
        function,
    };
    let p = Plan {
        id: "extrema".into(),
        operators: vec![
            operator("max", Function::Max { port: "out".into() }),
            operator("min", Function::Min { port: "out".into() }),
            operator("count", Function::Count { port: "out".into() }),
        ],
    };
    e.submit("admin", "extrema", Request::Activate { plan: p })
        .unwrap();
    ingest(&e, "readings", vec![put(A, 0, 20.0), put(B, 0, -30.0)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    assert_eq!(value(&snapshot, "urn:derived:max"), Some(20.0));
    assert_eq!(value(&snapshot, "urn:derived:min"), Some(-30.0));
    assert_eq!(value(&snapshot, "urn:derived:count"), Some(2.0));

    ingest(&e, "remove", vec![delete(A, 0), delete(B, 0)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    for id in ["max", "min", "count"] {
        assert_eq!(value(&snapshot, &format!("urn:derived:{id}")), None);
    }
}

#[test]
fn stream_stats_follow_writes_deletes_and_reopening() {
    let directory = tempfile::tempdir().unwrap();
    {
        let e = engine(&directory, Limits::default());
        assert_eq!(e.snapshot().unwrap().stats(A).unwrap(), None);
        ingest(
            &e,
            "a",
            vec![put(A, 3, 1.0), put(A, 1, 2.0), put(A, 7, "Bad")],
        );
        e.step().unwrap();
        let expected = StreamStats {
            count: 3,
            first: BASE + MINUTE,
            last: BASE + 7 * MINUTE,
        };
        assert_eq!(e.snapshot().unwrap().stats(A).unwrap(), Some(expected));
        // A correction changes no count; a delete at the edge moves it.
        ingest(&e, "b", vec![put(A, 3, 5.0), delete(A, 7)]);
        e.step().unwrap();
        let expected = StreamStats {
            count: 2,
            first: BASE + MINUTE,
            last: BASE + 3 * MINUTE,
        };
        assert_eq!(e.snapshot().unwrap().stats(A).unwrap(), Some(expected));
    }
    // Reopened, the rows are a loaded base; writes go over it.
    let e = engine(&directory, Limits::default());
    assert_eq!(e.snapshot().unwrap().stats(A).unwrap().unwrap().count, 2);
    ingest(&e, "c", vec![delete(A, 1), delete(A, 3)]);
    e.step().unwrap();
    assert_eq!(e.snapshot().unwrap().stats(A).unwrap(), None);
}

#[test]
fn arrow_queries_match_reading_queries() {
    use duckdb::arrow::{
        array::{Array, AsArray},
        datatypes::{Float64Type, Int64Type, UInt32Type},
    };
    // Each reading's key, number, text and quality.
    type Row = (i64, i64, Option<f64>, Option<String>, u32);
    fn rows(batch: &duckdb::arrow::record_batch::RecordBatch) -> Vec<Row> {
        let (times, samples) = (
            batch.column(0).as_primitive::<Int64Type>(),
            batch.column(1).as_primitive::<Int64Type>(),
        );
        let (values, texts) = (
            batch.column(2).as_primitive::<Float64Type>(),
            batch.column(3).as_string::<i32>(),
        );
        let qualities = batch.column(4).as_primitive::<UInt32Type>();
        (0..batch.num_rows())
            .map(|i| {
                let value = values.is_valid(i).then(|| values.value(i));
                let text = texts.is_valid(i).then(|| texts.value(i).to_owned());
                (
                    times.value(i),
                    samples.value(i),
                    value,
                    text,
                    qualities.value(i),
                )
            })
            .collect()
    }
    fn expected(readings: Vec<Reading>) -> Vec<Row> {
        readings
            .into_iter()
            .map(|r| {
                (
                    r.key.time,
                    r.key.sample,
                    r.data.value.number(),
                    r.data.value.text().map(str::to_owned),
                    r.data.quality,
                )
            })
            .collect()
    }
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    let mut flagged = put(A, 2, 3.5);
    if let Mutation::Put { data, .. } = &mut flagged {
        data.quality = 7;
    }
    ingest(
        &e,
        "a",
        vec![put(A, 1, 1.0), flagged, put(A, 3, "Bad"), put(B, 1, 9.0)],
    );
    e.step().unwrap();
    ingest(&e, "b", vec![put(A, 1, 4.0), delete(A, 3)]);
    e.step().unwrap();
    let snapshot = e.snapshot().unwrap();
    let range = |start, end, limit, descending| Range {
        start,
        end,
        limit,
        descending,
    };
    for (start, end, limit, descending) in [
        (None, None, 10, false),
        (None, None, 1, true),
        (Some(BASE + 2 * MINUTE), None, 10, false),
        (None, Some(BASE + 2 * MINUTE), 10, true),
    ] {
        let batch = snapshot
            .query_batch(A, start, end, limit, descending)
            .unwrap();
        let readings = snapshot.query(A, start, end, limit, descending).unwrap();
        assert_eq!(rows(&batch), expected(readings));
        let batch = e
            .query_batch(A, range(start, end, limit, descending), None)
            .unwrap();
        assert_eq!(
            rows(&batch),
            expected(
                e.query(A, range(start, end, limit, descending), None)
                    .unwrap()
            )
        );
    }
    // Epoch 1 still holds the text reading and the uncorrected value.
    let historical = e
        .query_batch(A, range(None, None, 10, false), Some(1))
        .unwrap();
    assert_eq!(
        rows(&historical),
        vec![
            (BASE + MINUTE, 0, Some(1.0), None, 0),
            (BASE + 2 * MINUTE, 0, Some(3.5), None, 7),
            (BASE + 3 * MINUTE, 0, None, Some("Bad".into()), 0),
        ]
    );
    let empty = snapshot
        .query_batch("urn:missing", None, None, 10, false)
        .unwrap();
    assert_eq!((empty.num_rows(), empty.num_columns()), (0, 5));
    assert!(
        snapshot
            .query_batch(A, Some(2), Some(1), 10, false)
            .is_err()
    );
    assert!(
        e.query_batch(A, range(Some(2), Some(1), 10, false), Some(1))
            .is_err()
    );
    assert!(
        e.query_batch(A, range(None, None, 10, false), Some(3))
            .is_err()
    );
    let ipc = ipc_stream(&historical).unwrap();
    let mut reader = arrow_ipc::reader::StreamReader::try_new(ipc.as_slice(), None).unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), historical);
}

#[test]
fn feed_reads_accept_any_limit() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    ingest(&e, "one", vec![put(A, 0, 1.0)]);
    e.step().unwrap();
    assert_eq!(e.changes(0, 0, usize::MAX).unwrap().len(), 1);
    assert_eq!(e.epochs(0, usize::MAX).unwrap().len(), 1);
    let range = Range {
        limit: usize::MAX - 1,
        ..Range::default()
    };
    assert_eq!(e.versions(A, range).unwrap().len(), 1);
}

#[test]
fn text_readings_are_kept_and_native_functions_read_only_numbers() {
    let directory = tempfile::tempdir().unwrap();
    let operator = |id: &str, function: Function| Operator {
        id: id.into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs: vec![Input::new(A, "x"), Input::new(B, "x")],
        outputs: BTreeMap::from([("out".into(), format!("urn:derived:{id}"))]),
        window: Window::Pointwise,
        function,
    };
    let p = Plan {
        id: "numbers".into(),
        operators: vec![
            operator(
                "mean",
                Function::Mean {
                    port: "out".into(),
                    per_stream: false,
                },
            ),
            operator("count", Function::Count { port: "out".into() }),
            operator(
                "alarm",
                Function::Threshold {
                    port: "out".into(),
                    above: 0.0,
                },
            ),
        ],
    };
    {
        let e = engine(&directory, Limits::default());
        e.submit("admin", "numbers", Request::Activate { plan: p })
            .unwrap();
        ingest(&e, "fault", vec![put(A, 0, 20.0), put(B, 0, "Bad")]);
        e.step().unwrap();
        let snapshot = e.snapshot().unwrap();
        assert_eq!(value(&snapshot, "urn:derived:mean"), Some(20.0));
        assert_eq!(value(&snapshot, "urn:derived:count"), Some(1.0));
        // One number in the group: the text reading does not count against
        // threshold's single-row rule.
        assert_eq!(value(&snapshot, "urn:derived:alarm"), Some(20.0));

        // A window holding only text has no numeric result.
        ingest(&e, "all text", vec![put(A, 0, "Offline")]);
        e.step().unwrap();
        let snapshot = e.snapshot().unwrap();
        for id in ["mean", "count", "alarm"] {
            assert_eq!(value(&snapshot, &format!("urn:derived:{id}")), None);
        }
    }
    // Text survives reopening, in the current readings and in history.
    let e = engine(&directory, Limits::default());
    let snapshot = e.snapshot().unwrap();
    let text = |stream| {
        snapshot
            .get(&Key::new(stream, BASE))
            .unwrap()
            .map(|r| r.data.value.clone())
    };
    assert_eq!(text(A), Some(Scalar::Text("Offline".into())));
    assert_eq!(text(B), Some(Scalar::Text("Bad".into())));
    let history: Vec<_> = e
        .versions(A, Range::default())
        .unwrap()
        .into_iter()
        .map(|v| v.reading.data.value)
        .collect();
    assert_eq!(
        history,
        [Scalar::Number(20.0), Scalar::Text("Offline".into())]
    );
    assert!(matches!(
        e.submit(
            "sensors",
            "nan",
            Request::Mutations {
                mutations: vec![put(A, 1, f64::NAN)]
            }
        ),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn preview_reports_each_operators_direct_work_without_accepting_the_plan() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit("admin", "p1", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(
        &e,
        "readings",
        vec![put(A, 1, 20.0), put(B, 1, 30.0), put(C, 1, 40.0)],
    );
    e.step().unwrap();
    let summary =
        |preview: &PlanPreview| -> Vec<(String, OperatorChange, usize, usize, usize, bool)> {
            preview
                .operators
                .iter()
                .map(|op| {
                    let OperatorPreview {
                        id,
                        change,
                        groups,
                        input_rows,
                        cleared_rows,
                        downstream,
                    } = op.clone();
                    (id, change, groups, input_rows, cleared_rows, downstream)
                })
                .collect()
        };
    let row = |id: &str, change, groups, input_rows, cleared_rows, downstream| {
        (
            id.to_owned(),
            change,
            groups,
            input_rows,
            cleared_rows,
            downstream,
        )
    };
    use OperatorChange::*;

    let mut same = plan(false);
    same.id = "same".into();
    let preview = e.preview(same).unwrap();
    assert!(preview.within_limits && preview.removed.is_empty());
    assert!(
        preview
            .operators
            .iter()
            .all(|op| op.change == Unchanged && op.groups == 0 && !op.downstream)
    );

    // B moves from R to S: both means repair their one bucket, and everything
    // reading them may follow.
    let mut rebound = summary(&e.preview(graph_without_b(plan(false))).unwrap());
    rebound.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        rebound,
        [
            row("R-alarm", Unchanged, 0, 0, 0, true),
            row("R-mean", Rebound, 1, 1, 0, false),
            row("S-alarm", Unchanged, 0, 0, 0, true),
            row("S-mean", Rebound, 1, 2, 0, false),
            row("building", Unchanged, 0, 0, 0, true),
        ]
    );

    // A new definition of R-mean, without S-alarm: R-mean is cleared and
    // rebuilt at its readings' minute and its old output's 10:00, and
    // S-alarm's alarm is retracted.
    let mut redefined = plan(false);
    redefined.id = "redefined".into();
    redefined.operators[0].version = "2".into();
    redefined.operators[0].window = Window::Pointwise;
    redefined.operators.retain(|op| op.id != "S-alarm");
    let preview = e.preview(redefined.clone()).unwrap();
    assert_eq!(preview.operators[0].id, "R-mean");
    assert_eq!(
        summary(&preview)[0],
        row("R-mean", Redefined, 2, 2, 1, false)
    );
    assert_eq!(
        preview.removed,
        [RemovedOperator {
            id: "S-alarm".into(),
            retracted_rows: 1
        }]
    );

    // Nothing was accepted: the epoch and inbox are unchanged, and version 2
    // of R-mean can still be defined differently.
    assert_eq!(e.status().unwrap().accepted, 2);
    redefined.operators[0].window = Window::Fixed {
        width_ns: MINUTE,
        origin_ns: 0,
    };
    e.submit(
        "admin",
        "redefined",
        Request::Activate {
            plan: redefined.clone(),
        },
    )
    .unwrap();
    // A changed definition under an existing version fails as submit would.
    redefined.id = "conflict".into();
    redefined.operators[0].window = Window::Pointwise;
    assert!(e.preview(redefined).is_err());
}

#[test]
fn preview_counts_the_groups_and_rows_the_activation_evaluates() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit("admin", "p1", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(
        &e,
        "readings",
        vec![put(A, 1, 20.0), put(B, 1, 30.0), put(C, 7, 40.0)],
    );
    e.step().unwrap();
    let mut next = graph_without_b(plan(false));
    next.operators[0].version = "2".into();
    next.operators[0].window = Window::Pointwise;
    let preview = e.preview(next.clone()).unwrap();
    e.submit("admin", "p2", Request::Activate { plan: next })
        .unwrap();
    let report = e.step().unwrap().unwrap();
    // Downstream operators also repair the times R-mean's rebuilt rows move
    // to, which only running it shows.
    for op in preview.operators.iter().filter(|op| !op.downstream) {
        let execution = report
            .executions
            .iter()
            .find(|execution| execution.operator == op.id)
            .unwrap();
        assert_eq!(op.groups, execution.groups, "{}", op.id);
        assert_eq!(
            op.input_rows, report.operator_input_rows[&op.id],
            "{}",
            op.id
        );
    }
}

#[test]
fn operators_whose_inputs_did_not_change_report_no_groups() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit("admin", "p1", Request::Activate { plan: plan(false) })
        .unwrap();
    ingest(
        &e,
        "readings",
        vec![put(A, 1, 20.0), put(B, 1, 30.0), put(C, 1, 40.0)],
    );
    e.step().unwrap();
    let groups = |report: EpochReport| -> Vec<(String, usize)> {
        report
            .executions
            .into_iter()
            .map(|execution| (execution.operator, execution.groups))
            .collect()
    };
    let row = |id: &str, groups| (id.to_owned(), groups);

    // Only room R's sensors changed; S's operators are listed, idle.
    ingest(&e, "a", vec![put(A, 2, 40.0)]);
    let report = e.step().unwrap().unwrap();
    assert_eq!(report.operator_input_rows["S-mean"], 0);
    assert_eq!(
        groups(report),
        [
            row("R-alarm", 1),
            row("R-mean", 1),
            row("S-alarm", 0),
            row("S-mean", 0),
            row("building", 1),
        ]
    );

    // Rebinding B to S changes no reading, but both means' inputs moved. R's
    // mean stays 30 without B, so its alarm has nothing new to read.
    e.submit(
        "admin",
        "p2",
        Request::Activate {
            plan: graph_without_b(plan(false)),
        },
    )
    .unwrap();
    let report = e.step().unwrap().unwrap();
    assert_eq!(
        groups(report),
        [
            row("R-alarm", 0),
            row("R-mean", 1),
            row("S-alarm", 1),
            row("S-mean", 1),
            row("building", 1),
        ]
    );
    let snapshot = e.snapshot().unwrap();
    assert_eq!(value(&snapshot, R), Some(30.0));
    assert_eq!(value(&snapshot, S), Some(35.0));
}

fn delete_range(stream: &str, start: Option<i64>, end: Option<i64>) -> Mutation {
    let at = |minute: i64| BASE + minute * MINUTE;
    Mutation::DeleteRange {
        stream: stream.into(),
        start: start.map(at),
        end: end.map(at),
    }
}

fn minutes(e: &Engine, stream: &str) -> Vec<(i64, f64)> {
    e.snapshot()
        .unwrap()
        .readings(stream)
        .unwrap()
        .iter()
        .map(|r| ((r.key.time - BASE) / MINUTE, r.data.value.number().unwrap()))
        .collect()
}

#[test]
fn a_range_delete_removes_one_streams_half_open_span_in_request_order() {
    let directory = tempfile::tempdir().unwrap();
    {
        let e = engine(&directory, Limits::default());
        ingest(
            &e,
            "a",
            (1..=5)
                .map(|m| put(A, m, m as f64))
                .chain([put(B, 2, 0.0)])
                .collect(),
        );
        e.step().unwrap();
        // Writes apply in order: a put after the range survives it.
        ingest(
            &e,
            "b",
            vec![delete_range(A, Some(2), Some(4)), put(A, 3, 9.0)],
        );
        let epoch = e.step().unwrap().unwrap().epoch;
        assert_eq!(minutes(&e, A), [(1, 1.0), (3, 9.0), (4, 4.0), (5, 5.0)]);
        assert_eq!(minutes(&e, B), [(2, 0.0)]);
        // Each removed reading is a retraction in the change feed.
        let retracted: Vec<_> = e
            .changes(epoch - 1, u64::MAX, usize::MAX)
            .unwrap()
            .into_iter()
            .filter(|c| c.epoch == epoch && c.weight == -1)
            .map(|c| (c.row.key.time - BASE) / MINUTE)
            .collect();
        assert_eq!(retracted, [2, 3]);
        assert!(
            e.submit(
                "sensors",
                "c",
                Request::Mutations {
                    mutations: vec![delete_range(A, Some(4), Some(2))]
                }
            )
            .is_err()
        );
    }
    // Reopened, the rows are a loaded base; an unbounded range clears it.
    let e = engine(&directory, Limits::default());
    ingest(&e, "d", vec![delete_range(A, None, Some(4))]);
    e.step().unwrap();
    assert_eq!(minutes(&e, A), [(4, 4.0), (5, 5.0)]);
    ingest(&e, "e", vec![delete_range(A, None, None)]);
    e.step().unwrap();
    assert_eq!(e.snapshot().unwrap().stats(A).unwrap(), None);
    drop(e);
    assert_eq!(
        engine(&directory, Limits::default())
            .snapshot()
            .unwrap()
            .stats(A)
            .unwrap(),
        None
    );
}

#[test]
fn a_range_delete_cannot_touch_a_derived_stream() {
    let directory = tempfile::tempdir().unwrap();
    let e = engine(&directory, Limits::default());
    e.submit("admin", "p", Request::Activate { plan: plan(false) })
        .unwrap();
    let derived = Request::Mutations {
        mutations: vec![delete_range(R, None, None)],
    };
    assert!(e.submit("sensors", "r", derived).is_err());
}
