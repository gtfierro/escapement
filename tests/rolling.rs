#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{collections::BTreeMap, sync::Arc};
use support::{A, B, BASE, MINUTE, ingest};

const SECOND: i64 = 1_000_000_000;
const TRAIL: &str = "urn:derived:trail:mean";
const CENTER: &str = "urn:derived:center:sum";
const SMOOTH: &str = "urn:derived:smooth:sum";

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

fn rolling(step_ns: i64, origin_ns: i64, lookback_ns: i64, lookahead_ns: i64) -> Window {
    Window::Rolling {
        step_ns,
        origin_ns,
        lookback_ns,
        lookahead_ns,
    }
}

fn operator(
    id: &str,
    inputs: Vec<Input>,
    output: &str,
    window: Window,
    function: Function,
) -> Operator {
    let port = match &function {
        Function::Mean { port, .. } | Function::Sum { port } => port.clone(),
        _ => unreachable!(),
    };
    Operator {
        id: id.into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs,
        outputs: BTreeMap::from([(port, output.into())]),
        window,
        function,
    }
}

fn mean() -> Function {
    Function::Mean {
        port: "out".into(),
        per_stream: false,
    }
}

fn sum() -> Function {
    Function::Sum { port: "out".into() }
}

/// trail:  a ten-minute trailing mean of A and B on a one-minute grid.
/// center: a sum of A over [t − 3 min, t + 2 min] on a two-minute grid at odd minutes.
/// smooth: a three-minute trailing sum of trail, so corrections spread across both.
fn plan(id: &str, b: Input) -> Plan {
    Plan {
        id: id.into(),
        operators: vec![
            operator(
                "trail",
                vec![Input::new(A, "x"), b],
                TRAIL,
                rolling(MINUTE, 0, 10 * MINUTE, 0),
                mean(),
            ),
            operator(
                "center",
                vec![Input::new(A, "x")],
                CENTER,
                rolling(2 * MINUTE, MINUTE, 3 * MINUTE, 2 * MINUTE),
                sum(),
            ),
            operator(
                "smooth",
                vec![Input::new(TRAIL, "x")],
                SMOOTH,
                rolling(MINUTE, 0, 3 * MINUTE, 0),
                sum(),
            ),
        ],
    }
}

/// Independent oracle: for every grid point in a range wider than any reading
/// can reach, collect the rows in its inclusive span by brute force. Uses no
/// engine group arithmetic.
fn oracle(source: &BTreeMap<Key, f64>, plan: &Plan) -> BTreeMap<Key, f64> {
    let mut streams: BTreeMap<String, BTreeMap<i64, f64>> = BTreeMap::new();
    for (key, value) in source {
        streams
            .entry(key.stream.clone())
            .or_default()
            .insert(key.time, *value);
    }
    let mut expected = BTreeMap::new();
    // Operators are listed in dependency order.
    for op in &plan.operators {
        let Window::Rolling {
            step_ns,
            origin_ns,
            lookback_ns,
            lookahead_ns,
        } = op.window
        else {
            unreachable!()
        };
        let output = op.outputs.values().next().unwrap().clone();
        let mut rows = BTreeMap::new();
        let mut g = origin_ns + (BASE - 60 * MINUTE - origin_ns).div_euclid(step_ns) * step_ns;
        while g <= BASE + 180 * MINUTE {
            let values: Vec<f64> = op
                .inputs
                .iter()
                .flat_map(|m| {
                    streams
                        .get(&m.stream)
                        .into_iter()
                        .flatten()
                        .filter(|&(&t, _)| {
                            g - lookback_ns <= t && t <= g + lookahead_ns && m.contains(t)
                        })
                        .map(|(_, v)| *v)
                })
                .collect();
            if !values.is_empty() {
                let total: f64 = values.iter().sum();
                let value = match op.function {
                    Function::Mean { .. } => total / values.len() as f64,
                    _ => total,
                };
                rows.insert(g, value);
                expected.insert(Key::new(output.as_str(), g), value);
            }
            g += step_ns;
        }
        streams.insert(output, rows);
    }
    expected
}

fn outputs(engine: &Engine) -> BTreeMap<Key, f64> {
    engine
        .snapshot()
        .unwrap()
        .all_readings()
        .map(Result::unwrap)
        .filter(|r| [TRAIL, CENTER, SMOOTH].contains(&r.key.stream.as_str()))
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

#[test]
fn randomized_rolling_chain_matches_full_recompute() {
    let directory = tempfile::tempdir().unwrap();
    let paths = [
        directory.path().join("serial.duckdb"),
        directory.path().join("parallel.duckdb"),
    ];
    let mut engines = [open(&paths[0], 1), open(&paths[1], 4)];
    let mut current = plan("P-initial", Input::new(B, "x"));
    for engine in &engines {
        engine
            .submit(
                "admin",
                "initial-plan",
                Request::Activate {
                    plan: current.clone(),
                },
            )
            .unwrap();
    }
    let mut source = BTreeMap::new();
    let mut random = 7_u64;
    let mut next = || {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        random >> 20
    };
    for index in 0..150 {
        // Whole and half minutes, so readings land exactly on span edges too;
        // arbitrary order, so most arrive late relative to earlier ones.
        let stream = [A, B][(next() % 2) as usize];
        let time = BASE + (next() % 60) as i64 * MINUTE + (next() % 2) as i64 * 30 * SECOND;
        let key = Key::new(stream, time);
        let mutation = if next() % 4 == 0 {
            source.remove(&key);
            Mutation::Delete { key }
        } else {
            let value = (next() % 50) as f64;
            source.insert(key.clone(), value);
            Mutation::Put {
                key,
                data: Value::new(value),
            }
        };
        for engine in &engines {
            ingest(engine, &format!("reading-{index}"), vec![mutation.clone()]);
        }
        if index % 17 == 0 {
            // Rebind B to a new validity under the same operator versions.
            let mut b = Input::new(B, "x");
            b.valid_from = BASE + (index % 7) * 5 * MINUTE;
            b.valid_to = (index % 3 == 0).then_some(BASE + 45 * MINUTE);
            current = plan(&format!("P-{index}"), b);
            for engine in &engines {
                engine
                    .submit(
                        "admin",
                        &format!("plan-{index}"),
                        Request::Activate {
                            plan: current.clone(),
                        },
                    )
                    .unwrap();
            }
        }
        let expected = oracle(&source, &current);
        for engine in &engines {
            engine.step().unwrap();
            assert_outputs(engine, &expected);
        }
        if index % 37 == 0 {
            drop(engines);
            engines = [open(&paths[0], 1), open(&paths[1], 4)];
            for engine in &engines {
                assert_outputs(engine, &expected);
            }
        }
    }
    assert!(!outputs(&engines[0]).is_empty());
}

#[test]
fn a_correction_repairs_only_the_windows_that_read_it() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 2);
    engine
        .submit(
            "admin",
            "plan",
            Request::Activate {
                plan: plan("P", Input::new(B, "x")),
            },
        )
        .unwrap();
    // A reading every minute from 11:30 to 12:30, with BASE as noon.
    let noon = BASE;
    let readings = (-30..=30)
        .map(|m| Mutation::Put {
            key: Key::new(A, noon + m * MINUTE),
            data: Value::new(m as f64),
        })
        .collect();
    ingest(&engine, "readings", readings);
    engine.step().unwrap();
    let before = outputs(&engine);

    // The design-doc example: a ten-minute lookback on a one-minute grid
    // repairs 12:00 through 12:10, both ends included.
    ingest(
        &engine,
        "correction",
        vec![Mutation::Put {
            key: Key::new(A, noon),
            data: Value::new(100.0),
        }],
    );
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "trail"), 11);
    // Odd-minute grid with span [t − 3, t + 2]: 11:59, 12:01 and 12:03.
    assert_eq!(groups(&report, "center"), 3);
    // Downstream, trail's eleven changed rows reach 12:00 through 12:13.
    assert_eq!(groups(&report, "smooth"), 14);

    let after = outputs(&engine);
    let changed: Vec<_> = after
        .iter()
        .filter(|(k, v)| before.get(*k) != Some(*v))
        .map(|(k, _)| (k.stream.as_str(), (k.time - noon) / MINUTE))
        .collect();
    let mut expected = Vec::new();
    expected.extend((0..=10).map(|m| (TRAIL, m)));
    expected.extend([-1, 1, 3].map(|m| (CENTER, m)));
    expected.extend((0..=13).map(|m| (SMOOTH, m)));
    expected.sort();
    let mut changed = changed;
    changed.sort();
    assert_eq!(changed, expected);
}

#[test]
fn deleting_the_last_reading_retracts_every_window_that_read_it() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 2);
    engine
        .submit(
            "admin",
            "plan",
            Request::Activate {
                plan: plan("P", Input::new(B, "x")),
            },
        )
        .unwrap();
    let key = Key::new(B, BASE + 30 * SECOND);
    ingest(
        &engine,
        "one",
        vec![Mutation::Put {
            key: key.clone(),
            data: Value::new(5.0),
        }],
    );
    engine.step().unwrap();
    let trail = outputs(&engine)
        .keys()
        .filter(|k| k.stream == TRAIL)
        .map(|k| (k.time - BASE) / MINUTE)
        .collect::<Vec<_>>();
    // 12:00:30 is read by the groups from 12:01 through 12:10.
    assert_eq!(trail, (1..=10).collect::<Vec<_>>());
    ingest(&engine, "gone", vec![Mutation::Delete { key }]);
    engine.step().unwrap();
    assert!(outputs(&engine).is_empty());
}

#[test]
fn explain_returns_the_whole_span_a_rolling_output_read() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("data.duckdb"), 2);
    engine
        .submit(
            "admin",
            "plan",
            Request::Activate {
                plan: plan("P", Input::new(B, "x")),
            },
        )
        .unwrap();
    let readings = (-15..=5)
        .map(|m| Mutation::Put {
            key: Key::new(A, BASE + m * MINUTE),
            data: Value::new(1.0),
        })
        .collect();
    ingest(&engine, "readings", readings);
    engine.step().unwrap();
    let explanation = engine
        .explain(&Key::new(TRAIL, BASE), None)
        .unwrap()
        .unwrap();
    let derivation = explanation.derivation.unwrap();
    assert_eq!(derivation.group, BASE);
    let times: Vec<_> = derivation
        .rows
        .iter()
        .map(|r| (r.reading.key.time - BASE) / MINUTE)
        .collect();
    assert_eq!(times, (-10..=0).collect::<Vec<_>>());
}
