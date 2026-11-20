#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{collections::BTreeMap, sync::Arc};
use support::{A, B, BASE, MINUTE, ingest};

const SECOND: i64 = 1_000_000_000;
const TOTAL: &str = "urn:derived:total";
const BUCKETS: &str = "urn:derived:buckets";
const DAILY: &str = "urn:derived:daily";
const VOLUME: &str = "urn:derived:volume";

fn open(path: &std::path::Path, workers: usize) -> Engine {
    open_with(path, workers, Arc::new(NativeExecutor))
}

fn open_with(path: &std::path::Path, workers: usize, executor: Arc<dyn Executor>) -> Engine {
    Engine::open(
        path,
        Limits {
            workers,
            ..Limits::default()
        },
        executor,
    )
    .unwrap()
}

/// Evaluates runs natively, each group building on the outputs before it,
/// and returns a pseudo-random prefix: sometimes one group, sometimes past
/// where results stopped changing. The scheduler must come out the same.
#[derive(Default)]
struct Prefix(std::sync::atomic::AtomicU64);

impl Executor for Prefix {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        NativeExecutor.evaluate(op, input)
    }
    fn batches_sequences(&self) -> bool {
        true
    }
    fn evaluate_run(&self, op: &Operator, run: &SequenceRun) -> Result<Vec<Output>> {
        let draw = self
            .0
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .wrapping_mul(2654435761);
        let count = 1 + (draw >> 7) as usize % run.inputs.len();
        let mut previous = run.inputs[0].previous.clone();
        let mut outputs = Vec::new();
        for input in &run.inputs[..count] {
            let input = GroupInput {
                previous: previous.clone(),
                ..input.clone()
            };
            let output = NativeExecutor.evaluate(op, &input)?;
            if output.values().any(|rows| !rows.is_empty()) {
                previous = Some(Previous {
                    group: input.group,
                    rows: input.rows.clone(),
                    outputs: output.clone(),
                });
            }
            outputs.push(output);
        }
        Ok(outputs)
    }
}

fn operator(
    id: &str,
    inputs: Vec<Input>,
    output: &str,
    window: Window,
    function: Function,
) -> Operator {
    Operator {
        id: id.into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs,
        outputs: BTreeMap::from([("out".into(), output.into())]),
        window,
        function,
    }
}

fn reset(width_ns: i64) -> Option<Reset> {
    Some(Reset {
        width_ns,
        origin_ns: 0,
    })
}

fn cumulative(reset: Option<Reset>) -> Function {
    Function::CumulativeSum {
        port: "out".into(),
        reset,
    }
}

fn integral(reset: Option<Reset>, max_gap_ns: Option<i64>) -> Function {
    Function::Integral {
        port: "out".into(),
        per_ns: MINUTE,
        reset,
        max_gap_ns,
    }
}

fn fixed(width_ns: i64) -> Window {
    Window::Fixed {
        width_ns,
        origin_ns: 0,
    }
}

/// total:   a running total of A and B at each reading time.
/// buckets: A's sum per five minutes.
/// daily:   a running total of buckets, restarting every twenty minutes.
/// volume:  A integrated per minute, restarting every twenty minutes and
///          skipping steps over seven minutes.
fn plan(id: &str) -> Plan {
    let a = || vec![Input::new(A, "x")];
    Plan {
        id: id.into(),
        operators: vec![
            operator(
                "total",
                vec![Input::new(A, "x"), Input::new(B, "x")],
                TOTAL,
                Window::Pointwise,
                cumulative(None),
            ),
            operator(
                "buckets",
                a(),
                BUCKETS,
                fixed(5 * MINUTE),
                Function::Sum { port: "out".into() },
            ),
            operator(
                "daily",
                vec![Input::new(BUCKETS, "x")],
                DAILY,
                Window::Pointwise,
                cumulative(reset(20 * MINUTE)),
            ),
            operator(
                "volume",
                a(),
                VOLUME,
                Window::Pointwise,
                integral(reset(20 * MINUTE), Some(7 * MINUTE)),
            ),
        ],
    }
}

/// Independent oracle: running totals and a trapezoidal integral over the
/// readings in time order, computed directly from their definitions.
fn oracle(source: &BTreeMap<Key, f64>) -> BTreeMap<Key, f64> {
    let stream = |name: &str| -> BTreeMap<i64, f64> {
        source
            .iter()
            .filter(|(k, _)| k.stream == name)
            .map(|(k, v)| (k.time, *v))
            .collect()
    };
    let period = |t: i64| t.div_euclid(20 * MINUTE) * 20 * MINUTE;
    let mut expected = BTreeMap::new();

    let mut sums = BTreeMap::<i64, f64>::new();
    for (key, value) in source {
        *sums.entry(key.time).or_default() += value;
    }
    let mut total = 0.0;
    for (time, sum) in sums {
        total += sum;
        expected.insert(Key::new(TOTAL, time), total);
    }

    let mut buckets = BTreeMap::<i64, f64>::new();
    for (time, value) in stream(A) {
        *buckets
            .entry(time.div_euclid(5 * MINUTE) * 5 * MINUTE)
            .or_default() += value;
    }
    let mut daily = (None, 0.0);
    for (&time, &sum) in &buckets {
        expected.insert(Key::new(BUCKETS, time), sum);
        let carried = if daily.0 == Some(period(time)) {
            daily.1
        } else {
            0.0
        };
        daily = (Some(period(time)), carried + sum);
        expected.insert(Key::new(DAILY, time), daily.1);
    }

    let mut previous: Option<(i64, f64, f64)> = None;
    for (time, value) in stream(A) {
        let volume = match previous {
            None => 0.0,
            Some((before, start, volume)) => {
                let base = if period(before) == period(time) {
                    volume
                } else {
                    0.0
                };
                if time - before > 7 * MINUTE {
                    base
                } else {
                    base + (start + value) / 2.0 * (time - before) as f64 / MINUTE as f64
                }
            }
        };
        expected.insert(Key::new(VOLUME, time), volume);
        previous = Some((time, value, volume));
    }
    expected
}

fn outputs(engine: &Engine) -> BTreeMap<Key, f64> {
    engine
        .snapshot()
        .unwrap()
        .all_readings()
        .map(Result::unwrap)
        .filter(|r| [TOTAL, BUCKETS, DAILY, VOLUME].contains(&r.key.stream.as_str()))
        .map(|r| (r.key.clone(), r.data.value.number().unwrap()))
        .collect()
}

fn assert_outputs(engine: &Engine, expected: &BTreeMap<Key, f64>) {
    let actual = outputs(engine);
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (key, value) in expected {
        assert!(
            (actual[key] - value).abs() < 1e-9,
            "{key:?}: {} != {value}",
            actual[key]
        );
    }
}

fn groups(report: &EpochReport, operator: &str) -> usize {
    report
        .executions
        .iter()
        .find(|e| e.operator == operator)
        .map_or(0, |e| e.groups)
}

fn activate(engine: &Engine, plan: Plan) {
    engine
        .submit("admin", &plan.id.clone(), Request::Activate { plan })
        .unwrap();
}

fn put(stream: &str, time: i64, value: f64) -> Mutation {
    Mutation::Put {
        key: Key::new(stream, time),
        data: Value::new(value),
    }
}

#[test]
fn randomized_totals_match_a_full_recompute() {
    let directory = tempfile::tempdir().unwrap();
    let paths = [
        directory.path().join("serial.duckdb"),
        directory.path().join("parallel.duckdb"),
        directory.path().join("runs.duckdb"),
    ];
    let runs = || open_with(&paths[2], 2, Arc::new(Prefix::default()));
    let mut engines = [open(&paths[0], 1), open(&paths[1], 4), runs()];
    for engine in &engines {
        activate(engine, plan("P"));
    }
    let mut source = BTreeMap::new();
    let mut random = 11_u64;
    let mut next = || {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        random >> 20
    };
    for index in 0..200 {
        // Arbitrary order, so most readings are late relative to earlier
        // ones and each repair starts somewhere inside the history.
        let mut mutations = Vec::new();
        for _ in 0..1 + next() % 3 {
            let stream = [A, B][(next() % 2) as usize];
            let time = BASE + (next() % 90) as i64 * MINUTE + (next() % 2) as i64 * 30 * SECOND;
            let key = Key::new(stream, time);
            if mutations.iter().any(|m: &Mutation| m.key() == Some(&key)) {
                continue;
            }
            if next() % 4 == 0 {
                source.remove(&key);
                mutations.push(Mutation::Delete { key });
            } else {
                let value = (next() % 50) as f64;
                source.insert(key.clone(), value);
                mutations.push(Mutation::Put {
                    key,
                    data: Value::new(value),
                });
            }
        }
        for engine in &engines {
            ingest(engine, &format!("reading-{index}"), mutations.clone());
        }
        let expected = oracle(&source);
        for engine in &engines {
            engine.step().unwrap();
            assert_outputs(engine, &expected);
        }
        if index % 41 == 0 {
            drop(engines);
            engines = [open(&paths[0], 1), open(&paths[1], 4), runs()];
            for engine in &engines {
                assert_outputs(engine, &expected);
            }
        }
    }
    assert!(outputs(&engines[0]).len() > 100);
}

#[test]
fn a_correction_replays_to_the_end_of_its_reset_period() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 2);
    activate(&engine, plan("P"));
    // A reading every minute for an hour: three twenty-minute periods.
    ingest(
        &engine,
        "readings",
        (0..60).map(|m| put(A, BASE + m * MINUTE, 1.0)).collect(),
    );
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "total"), 60);
    assert_eq!(groups(&report, "volume"), 60);

    // A correction at minute 25 changes every running total after it. The
    // integral restarts at minute 40, so its repair ends there: minutes 25
    // through 39 change, and minute 40 is evaluated and found unchanged.
    ingest(&engine, "correction", vec![put(A, BASE + 25 * MINUTE, 3.0)]);
    let before = outputs(&engine);
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "total"), 35);
    assert_eq!(groups(&report, "volume"), 16);
    let changed = |stream: &str| -> Vec<i64> {
        outputs(&engine)
            .iter()
            .filter(|(k, v)| k.stream == stream && before.get(*k) != Some(*v))
            .map(|(k, _)| (k.time - BASE) / MINUTE)
            .collect()
    };
    assert_eq!(changed(TOTAL), (25..60).collect::<Vec<_>>());
    // The steps into and out of minute 25 change, so the volume from 25 on.
    assert_eq!(changed(VOLUME), (25..40).collect::<Vec<_>>());
}

#[test]
fn a_repair_stops_once_the_total_is_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 2);
    activate(&engine, plan("P"));
    ingest(
        &engine,
        "readings",
        (0..60).map(|m| put(A, BASE + m * MINUTE, 1.0)).collect(),
    );
    engine.step().unwrap();
    // Moving five units from minute 10 to minute 20 changes the totals of
    // minutes 10 through 19 only; minute 20's total is evaluated and equal.
    ingest(
        &engine,
        "move",
        vec![
            put(A, BASE + 10 * MINUTE, 6.0),
            put(A, BASE + 20 * MINUTE, -4.0),
        ],
    );
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "total"), 12);
    let totals = outputs(&engine);
    assert_eq!(totals[&Key::new(TOTAL, BASE + 19 * MINUTE)], 25.0);
    assert_eq!(totals[&Key::new(TOTAL, BASE + 20 * MINUTE)], 21.0);
    assert_eq!(totals[&Key::new(TOTAL, BASE + 59 * MINUTE)], 60.0);
}

#[test]
fn integral_skips_long_gaps_and_counts_steps_in_the_period_they_end_in() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 1);
    activate(&engine, plan("P"));
    // 2 → 4 over minutes 0–2 adds 6; a nine-minute gap adds nothing; the
    // step from 18 to 22 crosses the reset at 20 and counts in the period it
    // ends in: (1 + 5) / 2 × 4 = 12.
    ingest(
        &engine,
        "readings",
        vec![
            put(A, BASE, 2.0),
            put(A, BASE + 2 * MINUTE, 4.0),
            put(A, BASE + 11 * MINUTE, 1.0),
            put(A, BASE + 18 * MINUTE, 1.0),
            put(A, BASE + 22 * MINUTE, 5.0),
        ],
    );
    engine.step().unwrap();
    let volume: Vec<_> = outputs(&engine)
        .into_iter()
        .filter(|(k, _)| k.stream == VOLUME)
        .map(|(k, v)| ((k.time - BASE) / MINUTE, v))
        .collect();
    assert_eq!(
        volume,
        vec![(0, 0.0), (2, 6.0), (11, 6.0), (18, 13.0), (22, 12.0)]
    );
}

#[test]
fn period_integrals_add_up_to_the_whole() {
    const WHOLE: &str = "urn:derived:whole";
    let plan = Plan {
        id: "P".into(),
        operators: vec![
            operator(
                "periods",
                vec![Input::new(A, "x")],
                VOLUME,
                Window::Pointwise,
                integral(reset(20 * MINUTE), None),
            ),
            operator(
                "whole",
                vec![Input::new(A, "x")],
                WHOLE,
                Window::Pointwise,
                integral(None, None),
            ),
        ],
    };
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 2);
    activate(&engine, plan);
    // Readings every seven minutes never land on a twenty-minute boundary.
    ingest(
        &engine,
        "readings",
        (0..20)
            .map(|k| put(A, BASE + 7 * k * MINUTE, (k * k % 11) as f64))
            .collect(),
    );
    engine.step().unwrap();
    let snapshot = engine.snapshot().unwrap();
    let mut last = BTreeMap::new();
    for reading in snapshot.readings(VOLUME).unwrap() {
        last.insert(
            reading.key.time.div_euclid(20 * MINUTE),
            reading.data.value.number().unwrap(),
        );
    }
    let whole = snapshot
        .readings(WHOLE)
        .unwrap()
        .last()
        .unwrap()
        .data
        .value
        .number()
        .unwrap();
    assert!(last.len() > 5);
    assert!((last.values().sum::<f64>() - whole).abs() < 1e-9);
}

#[test]
fn text_readings_take_no_part_in_a_total() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 1);
    activate(&engine, plan("P"));
    ingest(
        &engine,
        "readings",
        vec![
            put(A, BASE, 2.0),
            Mutation::Put {
                key: Key::new(A, BASE + MINUTE),
                data: Value::new("Bad"),
            },
            put(A, BASE + 2 * MINUTE, 4.0),
        ],
    );
    engine.step().unwrap();
    let all = outputs(&engine);
    let times = |stream: &str| -> Vec<(i64, f64)> {
        all.iter()
            .filter(|(k, _)| k.stream == stream)
            .map(|(k, v)| ((k.time - BASE) / MINUTE, *v))
            .collect()
    };
    assert_eq!(times(TOTAL), vec![(0, 2.0), (2, 6.0)]);
    // The integral steps over the fault code from 2 at minute 0 to 4 at 2.
    assert_eq!(times(VOLUME), vec![(0, 0.0), (2, 6.0)]);
}

#[test]
fn moving_an_input_rebuilds_the_total_from_where_it_moved() {
    // A meter replaced at minute 30: the old one is an input until then, the
    // new one from then on.
    let meters = |cutover: i64| {
        let mut old = Input::new(A, "flow");
        old.valid_to = Some(BASE + cutover * MINUTE);
        let mut new = Input::new(B, "flow");
        new.valid_from = BASE + cutover * MINUTE;
        Plan {
            id: format!("P-{cutover}"),
            operators: vec![operator(
                "volume",
                vec![old, new],
                VOLUME,
                Window::Pointwise,
                integral(None, None),
            )],
        }
    };
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 1);
    activate(&engine, meters(30));
    let mut readings: Vec<_> = (0..60).map(|m| put(A, BASE + m * MINUTE, 1.0)).collect();
    readings.extend((0..60).map(|m| put(B, BASE + m * MINUTE + 30 * SECOND, 2.0)));
    ingest(&engine, "readings", readings);
    engine.step().unwrap();

    // Rebinding re-runs every group reading a moved stream under either
    // validity: A's minutes 0–39 and B's 30:30–59:30, ten of which lose
    // their row and are retracted.
    let preview = engine.preview(meters(40)).unwrap();
    assert_eq!(preview.operators[0].change, OperatorChange::Rebound);
    assert_eq!(preview.operators[0].groups, 70);
    activate(&engine, meters(40));
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "volume"), 70);
    let last = outputs(&engine)[&Key::new(VOLUME, BASE + 59 * MINUTE + 30 * SECOND)];
    // A at 1 through minute 39, the step 39:00 → 40:30 from 1 to 2, then B at 2.
    assert!(
        (last - (39.0 + 1.5 * 1.5 + 19.0 * 2.0)).abs() < 1e-9,
        "{last}"
    );
}

#[test]
fn preview_counts_every_group_a_repair_may_replay() {
    let totals = |until: i64| {
        let mut b = Input::new(B, "x");
        b.valid_to = Some(BASE + until * MINUTE);
        Plan {
            id: format!("P-{until}"),
            operators: vec![operator(
                "total",
                vec![Input::new(A, "x"), b],
                TOTAL,
                Window::Pointwise,
                cumulative(None),
            )],
        }
    };
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 1);
    activate(&engine, totals(10));
    let mut readings: Vec<_> = (0..60).map(|m| put(A, BASE + m * MINUTE, 1.0)).collect();
    readings.extend((0..60).map(|m| put(B, BASE + m * MINUTE + 30 * SECOND, 1.0)));
    ingest(&engine, "readings", readings);
    engine.step().unwrap();

    // B's move affects minutes 0–19 directly; the total changes from 10:30
    // on, so the repair runs to the end: all of A and B's first twenty.
    assert_eq!(engine.preview(totals(20)).unwrap().operators[0].groups, 80);
    activate(&engine, totals(20));
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "total"), 80);
    assert_eq!(outputs(&engine)[&Key::new(TOTAL, BASE + 59 * MINUTE)], 80.0);
}

#[test]
fn explain_shows_the_state_a_total_carried() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 1);
    activate(&engine, plan("P"));
    ingest(
        &engine,
        "readings",
        vec![put(A, BASE, 2.0), put(A, BASE + MINUTE, 3.0)],
    );
    engine.step().unwrap();
    ingest(&engine, "late", vec![put(B, BASE + 30 * SECOND, 4.0)]);
    engine.step().unwrap();

    let derivation = engine
        .explain(&Key::new(TOTAL, BASE + MINUTE), None)
        .unwrap()
        .unwrap()
        .derivation
        .unwrap();
    let previous = derivation.previous.unwrap();
    assert_eq!(previous.group, BASE + 30 * SECOND);
    assert_eq!(previous.outputs["out"][0].data.value, 6.0);
    // As epoch 1 published it, before the late reading.
    let derivation = engine
        .explain(&Key::new(TOTAL, BASE + MINUTE), Some(1))
        .unwrap()
        .unwrap()
        .derivation
        .unwrap();
    let previous = derivation.previous.unwrap();
    assert_eq!(previous.group, BASE);
    assert_eq!(previous.rows[0].reading.data.value, 2.0);
    assert_eq!(previous.outputs["out"][0].data.value, 2.0);
}

#[test]
fn plans_reject_sequential_functions_they_cannot_order() {
    let invalid = |window: Window, function: Function| {
        let plan = Plan {
            id: "P".into(),
            operators: vec![operator(
                "x",
                vec![Input::new(A, "x")],
                TOTAL,
                window,
                function,
            )],
        };
        match validate_plan(&plan) {
            Err(Error::Invalid(message)) => message,
            other => panic!("{other:?}"),
        }
    };
    let rolling = Window::Rolling {
        step_ns: MINUTE,
        origin_ns: 0,
        lookback_ns: MINUTE,
        lookahead_ns: 0,
    };
    assert!(invalid(rolling, cumulative(None)).contains("pointwise or fixed"));
    assert!(invalid(fixed(MINUTE), integral(None, None)).contains("pointwise"));
    assert!(invalid(Window::Pointwise, cumulative(reset(0))).contains("reset width"));
    assert!(invalid(Window::Pointwise, integral(None, Some(0))).contains("positive"));
    let mut zero = integral(None, None);
    if let Function::Integral { per_ns, .. } = &mut zero {
        *per_ns = 0;
    }
    assert!(invalid(Window::Pointwise, zero).contains("positive"));
}
