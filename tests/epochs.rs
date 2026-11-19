#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};
use support::*;

fn open(path: &std::path::Path, workers: usize) -> Engine {
    Engine::open(
        path,
        Limits {
            workers,
            ..Limits::default()
        },
        Arc::new(NativeExecutor),
    )
    .unwrap()
}

fn setup(engine: &Engine) -> Receipt {
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let receipt = ingest(
        engine,
        "initial",
        vec![
            put(A, 1, 20.0),
            put(A, 2, 24.0),
            put(B, 3, 30.0),
            put(C, 1, 100.0),
        ],
    );
    engine.step().unwrap();
    receipt
}

#[test]
fn correction_input_change_deletion_and_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let mut engine = open(&path, 4);
    let receipt = setup(&engine);
    let pinned = engine.read_after(receipt, Duration::ZERO).unwrap();
    assert_eq!(value(&pinned, R), Some(26.0));
    assert_eq!(value(&pinned, RA), Some(26.0));
    let same = ingest(
        &engine,
        "initial",
        vec![
            put(A, 1, 20.0),
            put(A, 2, 24.0),
            put(B, 3, 30.0),
            put(C, 1, 100.0),
        ],
    );
    assert_eq!(same, receipt);
    assert!(engine.step().unwrap().is_none());
    assert!(matches!(
        engine.submit(
            "sensors",
            "initial",
            Request::Mutations { mutations: vec![] }
        ),
        Err(Error::RetryConflict)
    ));
    let correction = ingest(&engine, "correction", vec![put(B, 3, 20.0)]);
    assert!(matches!(
        engine.read_after(correction, Duration::ZERO),
        Err(Error::Pending(_))
    ));
    engine.step().unwrap();
    assert_eq!(value(&engine.snapshot().unwrap(), R), Some(21.0));
    assert_eq!(value(&engine.snapshot().unwrap(), RA), None);
    assert_eq!(value(&pinned, R), Some(26.0));
    drop(engine);
    engine = open(&path, 4);
    assert_eq!(value(&engine.snapshot().unwrap(), R), Some(21.0));
    let graph = graph_without_b(plan(false));
    engine
        .submit("admin", "graph", Request::Activate { plan: graph })
        .unwrap();
    engine.step().unwrap();
    assert_eq!(value(&engine.snapshot().unwrap(), R), Some(22.0));
    for (id, mutations, expected, alarm) in [
        ("late", vec![put(A, 4, 40.0)], Some(28.0), Some(28.0)),
        ("remove-late", vec![delete(A, 4)], Some(22.0), None),
        ("remove-last", vec![delete(A, 1), delete(A, 2)], None, None),
    ] {
        let receipt = ingest(&engine, id, mutations);
        engine.step().unwrap();
        let snapshot = engine.read_after(receipt, Duration::ZERO).unwrap();
        assert_eq!(value(&snapshot, R), expected);
        assert_eq!(value(&snapshot, RA), alarm);
    }
    let feed = engine.changes(0, 0, 10000).unwrap();
    assert!(
        feed.iter()
            .any(|c| c.weight == -1 && c.row.key.stream == RA && c.row.data.value == 26.0)
    );
    // One history record per epoch, surviving restart: two activations, and
    // the alarm's retraction recorded as a change by its operator.
    let history = engine.epochs(0, 1000).unwrap();
    let epoch = engine.snapshot().unwrap().epoch;
    assert_eq!(
        history.iter().map(|r| r.epoch).collect::<Vec<_>>(),
        (1..=epoch).collect::<Vec<_>>()
    );
    let plans: Vec<_> = history
        .iter()
        .filter_map(|r| r.activated.as_ref())
        .collect();
    assert_eq!(
        plans.iter().map(|a| a.plan.id.as_str()).collect::<Vec<_>>(),
        ["P1", "P2"]
    );
    assert_ne!(plans[0].digest, plans[1].digest);
    assert!(history.iter().any(|r| {
        r.executions
            .iter()
            .any(|e| e.operator == "R-alarm" && e.changed_rows > 0)
    }));
    drop(engine);
    assert_eq!(open(&path, 2).epochs(0, 1000).unwrap(), history);
}

// Independent oracle: regroup every source reading from scratch, with no engine
// affected-key methods or native executor. Exact fixture functions only.
fn oracle(source: &BTreeMap<Key, f64>, plan: &Plan) -> BTreeMap<Key, f64> {
    let mut expected = BTreeMap::new();
    let mut room_buckets = BTreeMap::<(String, i64), BTreeMap<String, Vec<f64>>>::new();
    for (key, value) in source {
        let mut seen = std::collections::BTreeSet::new();
        let rooms = [(ROOM_R, "R-mean"), (ROOM_S, "S-mean")];
        let inputs = rooms.iter().flat_map(|&(room, id)| {
            plan.operators
                .iter()
                .filter(move |o| o.id == id)
                .flat_map(move |o| o.inputs.iter().map(move |m| (room, m)))
        });
        for (room, m) in inputs {
            if key.stream == m.stream
                && key.time >= m.valid_from
                && m.valid_to.is_none_or(|end| key.time < end)
                && seen.insert(room)
            {
                let start = key.time.div_euclid(5 * MINUTE) * 5 * MINUTE;
                room_buckets
                    .entry((room.to_owned(), start))
                    .or_default()
                    .entry(key.stream.clone())
                    .or_default()
                    .push(*value);
            }
        }
    }
    let mut totals = BTreeMap::<i64, f64>::new();
    for ((room, start), sensors) in room_buckets {
        let mean = sensors
            .values()
            .map(|v| v.iter().sum::<f64>() / v.len() as f64)
            .sum::<f64>()
            / sensors.len() as f64;
        let (output, alarm) = if room == ROOM_R { (R, RA) } else { (S, SA) };
        expected.insert(Key::new(output, start), mean);
        if mean > 25.0 {
            expected.insert(Key::new(alarm, start), mean);
        }
        *totals.entry(start).or_default() += mean;
    }
    for (t, total) in totals {
        expected.insert(Key::new(TOTAL, t), total);
    }
    expected
}

fn assert_outputs(engine: &Engine, expected: &BTreeMap<Key, f64>) {
    let snapshot = engine.snapshot().unwrap();
    let actual: BTreeMap<_, _> = snapshot
        .all_readings()
        .map(Result::unwrap)
        .filter(|r| [R, S, RA, SA, TOTAL].contains(&r.key.stream.as_str()))
        .map(|r| (r.key.clone(), r.data.value.number().unwrap()))
        .collect();
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (key, value) in expected {
        assert!(
            (actual[key] - value).abs() < 1e-10,
            "{key:?}: {} != {value}",
            actual[key]
        );
    }
}

#[test]
fn randomized_incremental_matches_serial_and_full_recompute() {
    let directory = tempfile::tempdir().unwrap();
    let paths = [
        directory.path().join("serial.duckdb"),
        directory.path().join("parallel.duckdb"),
    ];
    let mut engines = [open(&paths[0], 1), open(&paths[1], 4)];
    let mut plan = plan(false);
    let mut placements = resolve_turtle(TURTLE, QUERY, BASE).unwrap();
    for engine in &engines {
        engine
            .submit(
                "admin",
                "initial-plan",
                Request::Activate { plan: plan.clone() },
            )
            .unwrap();
    }
    let mut source = BTreeMap::new();
    let mut random = 42_u64;
    for index in 0..120 {
        random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
        let stream = [A, B, C][(random as usize >> 9) % 3];
        let minute = ((random >> 22) % 20) as i64;
        let key = Key::new(stream, BASE + minute * MINUTE);
        let mutation = if random.is_multiple_of(5) {
            source.remove(&key);
            Mutation::Delete { key }
        } else {
            let value = ((random >> 35) % 50) as f64;
            source.insert(key.clone(), value);
            Mutation::Put {
                key,
                data: Value::new(value),
            }
        };
        for engine in &engines {
            ingest(engine, &format!("reading-{index}"), vec![mutation.clone()]);
        }
        if index % 13 == 0 {
            plan.id = format!("P-{index}");
            for p in &mut placements {
                if p.input.stream == B {
                    p.group = if index % 2 == 0 { ROOM_S } else { ROOM_R }.into();
                    p.input.valid_from = BASE + (index % 7) * MINUTE;
                    p.input.valid_to = (index % 3 == 0).then_some(BASE + 17 * MINUTE);
                }
            }
            rebind(&mut plan, &placements);
            for engine in &engines {
                engine
                    .submit(
                        "admin",
                        &format!("plan-{index}"),
                        Request::Activate { plan: plan.clone() },
                    )
                    .unwrap();
            }
        }
        let expected = oracle(&source, &plan);
        for engine in &engines {
            engine.step().unwrap();
            assert_outputs(engine, &expected);
        }
        if index % 29 == 0 {
            drop(engines);
            engines = [open(&paths[0], 1), open(&paths[1], 4)];
            for engine in &engines {
                assert_outputs(engine, &expected);
            }
        }
    }
    assert_eq!(
        engines[0].changes(0, 0, usize::MAX).unwrap(),
        engines[1].changes(0, 0, usize::MAX).unwrap(),
    );
}

struct ObservedExecutor {
    first_pair: Barrier,
    active: AtomicUsize,
    max: AtomicUsize,
    done: Mutex<Vec<String>>,
}
impl Executor for ObservedExecutor {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(active, Ordering::SeqCst);
        if op.id.ends_with("mean") {
            self.first_pair.wait(); // Test would deadlock if the scheduler serialized the roots.
            if op.id == "S-mean" {
                thread::sleep(Duration::from_millis(10));
            }
        }
        if op.id == "building" {
            let done = self.done.lock().unwrap();
            assert!(done.contains(&"R-mean".into()) && done.contains(&"S-mean".into()));
        }
        let result = NativeExecutor.evaluate(op, input);
        self.done.lock().unwrap().push(op.id.clone());
        self.active.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

#[test]
fn shared_sources_run_in_parallel_and_diamond_waits() {
    let directory = tempfile::tempdir().unwrap();
    let executor = Arc::new(ObservedExecutor {
        first_pair: Barrier::new(2),
        active: AtomicUsize::new(0),
        max: AtomicUsize::new(0),
        done: Mutex::new(Vec::new()),
    });
    let engine = Engine::open(
        directory.path().join("data.duckdb"),
        Limits::default(),
        executor.clone(),
    )
    .unwrap();
    let mut plan = plan(false);
    // Two room operators share raw A, but own disjoint outputs.
    let shared = plan.operators[0]
        .inputs
        .iter()
        .find(|m| m.stream == A)
        .unwrap()
        .clone();
    plan.operators
        .iter_mut()
        .find(|o| o.id == "S-mean")
        .unwrap()
        .inputs
        .push(shared);
    engine
        .submit("admin", "plan", Request::Activate { plan })
        .unwrap();
    ingest(&engine, "initial", vec![put(A, 1, 20.0)]);
    engine.step().unwrap();
    assert!(executor.max.load(Ordering::SeqCst) >= 2);
    assert_eq!(value(&engine.snapshot().unwrap(), TOTAL), Some(40.0));
    // Change R inputs but preserve R's average; the building still runs from S's
    // delta, after BOTH predecessors complete, one of which emitted no delta.
    executor.done.lock().unwrap().clear();
    ingest(&engine, "second", vec![put(B, 3, 20.0), put(C, 1, 40.0)]);
    let report = engine.step().unwrap().unwrap();
    let groups = |id: &str| {
        report
            .executions
            .iter()
            .find(|e| e.operator == id)
            .unwrap()
            .groups
    };
    assert_eq!(groups("building"), 1);
    assert_eq!(value(&engine.snapshot().unwrap(), R), Some(20.0));
    assert_eq!(value(&engine.snapshot().unwrap(), TOTAL), Some(50.0));
}

#[test]
fn independent_groups_publish_once_across_executor_batches() {
    #[derive(Default)]
    struct Batches(Mutex<Vec<usize>>);

    impl Executor for Batches {
        fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
            NativeExecutor.evaluate(op, input)
        }

        fn evaluate_groups(&self, op: &Operator, inputs: &[GroupInput]) -> Result<Vec<Output>> {
            self.0.lock().unwrap().push(inputs.len());
            inputs
                .iter()
                .map(|input| self.evaluate(op, input))
                .collect()
        }
    }

    let executor = Arc::new(Batches::default());
    let engine = Engine::open(
        ":memory:",
        Limits {
            workers: 2,
            ..Limits::default()
        },
        executor.clone(),
    )
    .unwrap();
    let mut plan = plan(false);
    plan.operators.retain(|op| op.id == "R-mean");
    plan.operators[0].window = Window::Pointwise;
    engine
        .submit("admin", "plan", Request::Activate { plan })
        .unwrap();
    let count = 5000;
    ingest(
        &engine,
        "initial",
        (1..=count).map(|i| put(A, i, 20.0)).collect(),
    );
    let report = engine.step().unwrap().unwrap();
    let batches = executor.0.lock().unwrap();
    assert!(batches.len() > 1);
    assert_eq!(batches.iter().sum::<usize>(), count as usize);
    assert_eq!(report.epoch, 1);
    assert_eq!(report.executions[0].groups, count as usize);
    assert_eq!(
        engine.snapshot().unwrap().stats(R).unwrap().unwrap().count,
        count as usize
    );
}

#[test]
fn ingestion_during_work_is_deferred_and_reads_pin_previous_epoch() {
    struct Blocking {
        entered: Barrier,
        release: Barrier,
    }
    impl Executor for Blocking {
        fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
            if op.id == "R-mean" {
                self.entered.wait();
                self.release.wait();
            }
            NativeExecutor.evaluate(op, input)
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let blocker = Arc::new(Blocking {
        entered: Barrier::new(2),
        release: Barrier::new(2),
    });
    let engine = Engine::open(
        directory.path().join("data.duckdb"),
        Limits::default(),
        blocker.clone(),
    )
    .unwrap();
    engine
        .submit("admin", "plan", Request::Activate { plan: plan(false) })
        .unwrap();
    let initial = ingest(&engine, "initial", vec![put(A, 1, 20.0)]);
    thread::scope(|scope| {
        let worker = scope.spawn(|| engine.step().unwrap());
        blocker.entered.wait();
        let status = engine.status().unwrap();
        assert_eq!(status.epoch, 0);
        assert!(status.oldest_pending_ms.is_some());
        let active = status.active_epoch.unwrap();
        assert_eq!(active.epoch, 1);
        assert!(matches!(
            active.operators["R-mean"].phase,
            OperatorPhase::Running
        ));
        assert_eq!(active.operators["R-mean"].groups_found, 1);
        assert_eq!(active.operators["R-mean"].groups_evaluated, 0);
        assert!(matches!(
            active.operators["R-alarm"].phase,
            OperatorPhase::Waiting
        ));
        assert_eq!(engine.snapshot().unwrap().epoch, 0);
        let next = ingest(&engine, "next", vec![put(A, 1, 40.0)]);
        assert!(matches!(engine.step(), Err(Error::Busy)));
        assert!(matches!(
            engine.read_after(initial, Duration::ZERO),
            Err(Error::Pending(_))
        ));
        blocker.release.wait();
        worker.join().unwrap();
        assert!(engine.status().unwrap().active_epoch.is_none());
        assert_eq!(engine.snapshot().unwrap().applied, initial.sequence);
        assert_eq!(value(&engine.snapshot().unwrap(), R), Some(20.0));
        assert!(matches!(
            engine.read_after(next, Duration::ZERO),
            Err(Error::Pending(_))
        ));
        let next_worker = scope.spawn(|| engine.step().unwrap());
        blocker.entered.wait();
        blocker.release.wait();
        next_worker.join().unwrap();
        assert!(engine.status().unwrap().oldest_pending_ms.is_none());
        assert_eq!(
            value(&engine.read_after(next, Duration::ZERO).unwrap(), R),
            Some(40.0)
        );
    });
}

#[test]
fn rollback_preserves_frontier_feed_outbox_and_replay() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let engine = open(&path, 4);
    setup(&engine);
    let before = engine.snapshot().unwrap();
    let feed_len = engine.changes(0, 0, 1000).unwrap().len();
    let history_len = engine.epochs(0, 1000).unwrap().len();
    let receipt = ingest(&engine, "correction", vec![put(B, 3, 20.0)]);
    assert!(matches!(
        engine.step_at_commit(|| Err(Error::Execution("injected".into()))),
        Err(Error::Execution(_))
    ));
    assert_eq!(engine.snapshot().unwrap().epoch, before.epoch);
    assert_eq!(engine.changes(0, 0, 1000).unwrap().len(), feed_len);
    assert_eq!(engine.epochs(0, 1000).unwrap().len(), history_len);
    drop(engine);
    let engine = open(&path, 4);
    assert_eq!(value(&engine.snapshot().unwrap(), R), Some(26.0));
    let report = engine.step().unwrap().unwrap();
    assert_eq!(
        value(&engine.read_after(receipt, Duration::ZERO).unwrap(), R),
        Some(21.0)
    );
    assert_eq!(report.executions.len(), 5);
}

#[test]
fn no_op_epochs_keep_revisions_stable_across_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let engine = open(&path, 4);
    setup(&engine);
    let before: Vec<_> = engine
        .snapshot()
        .unwrap()
        .all_readings()
        .map(Result::unwrap)
        .collect();
    ingest(&engine, "up", vec![put(A, 1, 99.0)]);
    ingest(&engine, "down", vec![put(A, 1, 20.0)]);
    let report = engine.step().unwrap().unwrap();
    assert_eq!(report.changes, 0);
    assert!(
        report
            .executions
            .iter()
            .all(|record| record.changed_rows == 0)
    );
    assert_eq!(
        engine
            .snapshot()
            .unwrap()
            .all_readings()
            .map(Result::unwrap)
            .collect::<Vec<_>>(),
        before
    );
    let mut replacement = plan(false);
    replacement.id = "same-content-new-id".into();
    engine
        .submit("admin", "rebuild", Request::Activate { plan: replacement })
        .unwrap();
    let report = engine.step().unwrap().unwrap();
    assert_eq!(report.changes, 0);
    let rebuilt_lineage = report.executions;
    assert_eq!(rebuilt_lineage.len(), 5);
    assert!(
        rebuilt_lineage
            .iter()
            .all(|record| record.changed_rows == 0)
    );
    assert_eq!(
        engine
            .snapshot()
            .unwrap()
            .all_readings()
            .map(Result::unwrap)
            .collect::<Vec<_>>(),
        before
    );
    drop(engine);
    assert_eq!(
        open(&path, 4)
            .snapshot()
            .unwrap()
            .all_readings()
            .map(Result::unwrap)
            .collect::<Vec<_>>(),
        before
    );
}

#[test]
fn shuffled_distinct_readings_and_epoch_batch_sizes_converge() {
    let directory = tempfile::tempdir().unwrap();
    let mut source = BTreeMap::new();
    let mutations: Vec<_> = (0..24)
        .map(|i| {
            let stream = [A, B, C][(i % 3) as usize];
            let key = Key::new(stream, BASE + (i % 19) * MINUTE);
            let value = (i + 10) as f64;
            source.insert(key.clone(), value);
            Mutation::Put {
                key,
                data: Value::new(value),
            }
        })
        .collect();
    let p = plan(false);
    let expected = oracle(&source, &p);
    for size in [1, 3, 128] {
        let e = Engine::open(
            directory.path().join(format!("batch-{size}.duckdb")),
            Limits {
                epoch_requests: size,
                ..Limits::default()
            },
            Arc::new(NativeExecutor),
        )
        .unwrap();
        e.submit("admin", "plan", Request::Activate { plan: p.clone() })
            .unwrap();
        let mut shuffled = mutations.clone();
        if size == 3 {
            shuffled.reverse();
        }
        if size == 128 {
            shuffled.rotate_left(7);
        }
        for (index, mutation) in shuffled.into_iter().enumerate() {
            ingest(&e, &format!("{index}"), vec![mutation]);
        }
        while e.step().unwrap().is_some() {}
        assert_outputs(&e, &expected);
    }
}

/// Keeps every group input an operator's function receives, by operator,
/// group and epoch, so explanations can be checked against what really ran.
#[derive(Default)]
struct Recording {
    inputs: Mutex<BTreeMap<(String, i64, u64), GroupInput>>,
}

impl Executor for Recording {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        self.inputs
            .lock()
            .unwrap()
            .insert((op.id.clone(), input.group, input.epoch), input.clone());
        NativeExecutor.evaluate(op, input)
    }
}

#[test]
fn explain_recomputes_the_inputs_each_reading_was_computed_from() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let recording = Arc::new(Recording::default());
    let open = || Engine::open(&path, Limits::default(), recording.clone()).unwrap();
    let engine = open();
    setup(&engine);
    let mut snapshots = vec![engine.snapshot().unwrap()];
    // Corrections, late data, a deletion and an input change all alter
    // which rows a group sees, so history differs from the latest state.
    // A sensor without readings joining room R changes only the inputs R's
    // mean sees, not its rows; that group must still be re-evaluated.
    let mut idle = graph_without_b(plan(false));
    idle.id = "P3".into();
    let mut joined = idle.operators[0].inputs[0].clone();
    joined.stream = "urn:example:D".into();
    idle.operators[0].inputs.push(joined);
    let mutations = |mutations| Request::Mutations { mutations };
    let steps = [
        (
            "sensors",
            "correct",
            mutations(vec![put(B, 3, 20.0), put(C, 4, 90.0)]),
        ),
        ("sensors", "delete", mutations(vec![delete(A, 1)])),
        (
            "admin",
            "regraph",
            Request::Activate {
                plan: graph_without_b(plan(false)),
            },
        ),
        ("admin", "idle-sensor", Request::Activate { plan: idle }),
        (
            "sensors",
            "more",
            mutations(vec![put(B, 4, 50.0), put(A, 7, 10.0)]),
        ),
    ];
    for (source, id, request) in steps {
        engine.submit(source, id, request).unwrap();
        engine.step().unwrap();
        snapshots.push(engine.snapshot().unwrap());
    }
    // Restart so history comes from disk, including the earlier plan.
    drop(engine);
    let engine = open();
    let recorded = recording.inputs.lock().unwrap().clone();
    assert!(recorded.contains_key(&("R-mean".to_owned(), BASE, 5)));
    assert!(!recorded.contains_key(&("S-mean".to_owned(), BASE, 5)));
    let json = |rows: &[InputRow]| serde_json::to_value(rows).unwrap();
    let mut derived = 0;
    for snapshot in &snapshots {
        for reading in snapshot.all_readings().map(Result::unwrap) {
            let explanation = engine
                .explain(&reading.key, Some(snapshot.epoch))
                .unwrap()
                .unwrap();
            assert_eq!(explanation.reading, reading);
            let Some(derivation) = explanation.derivation else {
                assert!([A, B, C].contains(&reading.key.stream.as_str()));
                continue;
            };
            derived += 1;
            // A group is re-evaluated whenever its inputs change, so its last
            // evaluation at or before the epoch saw exactly these inputs.
            let operator = derivation.operator.clone();
            let (_, input) = recorded
                .range(
                    (operator.clone(), derivation.group, 0)
                        ..=(operator, derivation.group, snapshot.epoch),
                )
                .next_back()
                .expect("group was evaluated");
            assert_eq!(json(&derivation.rows), json(&input.rows));
            assert_eq!(derivation.inputs, input.inputs);
            // An unchanged group keeps its evaluation across activations that
            // leave its operator as is, so only the epoch's own plan is named.
            let active = engine
                .epochs(0, 100)
                .unwrap()
                .into_iter()
                .filter(|r| r.epoch <= snapshot.epoch)
                .filter_map(|r| r.activated)
                .next_back()
                .unwrap();
            assert_eq!(derivation.plan_id, active.plan.id);
        }
    }
    // Both room means and the building total exist at every epoch.
    assert!(derived >= 3 * snapshots.len());
    // B left room R at epoch 4; history still shows it as an input there.
    let room = Key::new(R, BASE);
    let inputs = |epoch| -> Vec<String> {
        let explanation = engine.explain(&room, Some(epoch)).unwrap().unwrap();
        let rows = explanation.derivation.unwrap().rows;
        rows.into_iter().map(|row| row.reading.key.stream).collect()
    };
    assert!(inputs(3).contains(&B.to_owned()));
    assert!(!inputs(5).contains(&B.to_owned()));
    let deleted = Key::new(A, BASE + MINUTE);
    assert!(engine.explain(&deleted, None).unwrap().is_none());
    assert!(engine.explain(&deleted, Some(2)).unwrap().is_some());
    assert!(engine.explain(&room, Some(99)).is_err());
}

#[test]
fn queries_at_past_epochs_match_the_snapshots_published_then() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("data.duckdb");
    let engine = open(&path, 4);
    setup(&engine);
    let mut snapshots = vec![engine.snapshot().unwrap()];
    for (source, id, request) in [
        (
            "sensors",
            "correct",
            Request::Mutations {
                mutations: vec![put(B, 3, 20.0)],
            },
        ),
        (
            "sensors",
            "delete",
            Request::Mutations {
                mutations: vec![delete(A, 1)],
            },
        ),
        (
            "admin",
            "regraph",
            Request::Activate {
                plan: graph_without_b(plan(false)),
            },
        ),
        (
            "sensors",
            "late",
            Request::Mutations {
                mutations: vec![put(A, 4, 40.0)],
            },
        ),
    ] {
        engine.submit(source, id, request).unwrap();
        engine.step().unwrap();
        snapshots.push(engine.snapshot().unwrap());
    }
    drop(engine);
    let engine = open(&path, 4);
    let all = Range::default();
    for snapshot in &snapshots {
        for stream in [A, B, C, R, S, RA, SA, TOTAL] {
            let at = engine.query(stream, all, Some(snapshot.epoch)).unwrap();
            assert_eq!(
                at,
                snapshot.readings(stream).unwrap(),
                "{stream} at {}",
                snapshot.epoch
            );
        }
    }
    let latest = engine.query(R, all, None).unwrap();
    assert_eq!(latest, snapshots.last().unwrap().readings(R).unwrap());
    assert!(engine.query(R, all, Some(99)).is_err());
    // B's correction closes one version and opens the next in the same epoch;
    // A's deletion only closes one.
    let history = |stream, minute| -> Vec<_> {
        let time = BASE + minute * MINUTE;
        let range = Range {
            start: Some(time),
            end: Some(time + 1),
            ..Range::default()
        };
        let versions = engine.versions(stream, range).unwrap();
        versions
            .into_iter()
            .map(|v| {
                (
                    v.reading.data.value.number().unwrap(),
                    v.since_epoch,
                    v.until_epoch,
                )
            })
            .collect()
    };
    assert_eq!(history(B, 3), [(30.0, 1, Some(2)), (20.0, 2, None)]);
    assert_eq!(history(A, 1), [(20.0, 1, Some(3))]);
    // R's 10:00 mean through every correction, deletion and input change.
    assert_eq!(
        history(R, 0),
        [
            (26.0, 1, Some(2)),
            (21.0, 2, Some(3)),
            (22.0, 3, Some(4)),
            (24.0, 4, Some(5)),
            (32.0, 5, None),
        ]
    );
}

#[test]
fn a_request_sequence_maps_to_the_epoch_that_published_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.duckdb");
    let engine = open(&path, 1);
    let first = ingest(&engine, "r1", vec![put(A, 1, 1.0)]);
    engine.step().unwrap();
    ingest(&engine, "r2", vec![put(A, 2, 2.0)]);
    let third = ingest(&engine, "r3", vec![put(A, 3, 3.0)]);
    engine.step().unwrap();
    // Accepted but not yet published.
    let pending = ingest(&engine, "r4", vec![put(A, 4, 4.0)]);
    let sequences = [0, first.sequence, 2, third.sequence, pending.sequence];
    let expected = vec![Some(0), Some(1), Some(2), Some(2), None];
    assert_eq!(engine.epochs_of(&sequences).unwrap(), expected);
    drop(engine);
    assert_eq!(open(&path, 1).epochs_of(&sequences).unwrap(), expected);
}
