#[path = "../examples/support/mod.rs"]
mod support;
use escapement_core::*;
use std::{collections::BTreeMap, sync::Arc};
use support::{BASE, MINUTE, ingest};

const SECOND: i64 = 1_000_000_000;
const X: &str = "urn:example:x";
const K1: &str = "urn:example:k1";
const K2: &str = "urn:example:k2";
const SCALED: &str = "urn:derived:scaled";
const BUCKETED: &str = "urn:derived:bucketed";
const RUNNING: &str = "urn:derived:running";
const MAX_AGE: i64 = 15 * MINUTE;
const BUCKET: i64 = 5 * MINUTE;

/// Stands in for Python functions: the group's sum of `x` times its sum of
/// as-of `k`, and for `running` that product added to the previous total.
/// Nothing without both.
struct Apply;

impl Executor for Apply {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        let sum = |role: &str| {
            let values: Vec<f64> = input
                .rows
                .iter()
                .filter(|r| r.role == role)
                .filter_map(|r| r.reading.data.value.number())
                .collect();
            (!values.is_empty()).then(|| values.iter().sum::<f64>())
        };
        let port = op.outputs.keys().next().unwrap().clone();
        let mut rows = Vec::new();
        if let (Some(x), Some(k)) = (sum("x"), sum("k")) {
            let mut value = x * k;
            if op.function.is_sequential() {
                let previous = input
                    .previous
                    .as_ref()
                    .and_then(|p| p.outputs[&port].last());
                value += previous.and_then(|r| r.data.value.number()).unwrap_or(0.0);
            }
            rows.push(OutputRow {
                time: input.group,
                sample: 0,
                data: Value::new(value),
            });
        }
        Ok(BTreeMap::from([(port, rows)]))
    }
}

fn open(path: &std::path::Path, workers: usize) -> Engine {
    Engine::open(
        path,
        Limits {
            workers,
            ..Limits::default()
        },
        Arc::new(Apply),
    )
    .unwrap()
}

fn python(sequential: bool) -> Function {
    Function::Python {
        path: "fixture.py".into(),
        sha256: "0".repeat(64),
        entrypoint: "apply".into(),
        batch: false,
        sequential,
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
        as_of: BTreeMap::from([(
            "k".into(),
            AsOf {
                max_age_ns: MAX_AGE,
            },
        )]),
        inputs,
        outputs: BTreeMap::from([("out".into(), output.into())]),
        window,
        function,
    }
}

/// K2 is an input over [k2_from, k2_to).
fn inputs(k2_from: i64, k2_to: Option<i64>) -> Vec<Input> {
    vec![
        Input::new(X, "x"),
        Input::new(K1, "k"),
        Input {
            valid_from: k2_from,
            valid_to: k2_to,
            ..Input::new(K2, "k")
        },
    ]
}

/// scaled:   x times k at each reading of x.
/// bucketed: x's five-minute sum times k as of the bucket start.
/// running:  a running total of scaled.
fn plan(id: &str, k2_from: i64, k2_to: Option<i64>) -> Plan {
    let inputs = inputs(k2_from, k2_to);
    Plan {
        id: id.into(),
        operators: vec![
            operator(
                "scaled",
                inputs.clone(),
                SCALED,
                Window::Pointwise,
                python(false),
            ),
            operator(
                "bucketed",
                inputs.clone(),
                BUCKETED,
                Window::Fixed {
                    width_ns: BUCKET,
                    origin_ns: 0,
                },
                python(false),
            ),
            operator("running", inputs, RUNNING, Window::Pointwise, python(true)),
        ],
    }
}

/// Independent oracle: each group's x rows, and each k input's latest
/// reading at or before the group's timestamp within its validity and the
/// maximum age, found by scanning the whole source.
fn oracle(source: &BTreeMap<Key, f64>, k2_from: i64, k2_to: Option<i64>) -> BTreeMap<Key, f64> {
    let rows = |name: &str| -> BTreeMap<i64, f64> {
        source
            .iter()
            .filter(|(k, _)| k.stream == name)
            .map(|(k, v)| (k.time, *v))
            .collect()
    };
    let (x, k1, k2) = (rows(X), rows(K1), rows(K2));
    let latest = |rows: &BTreeMap<i64, f64>, from: i64, at: i64| {
        rows.iter()
            .rfind(|(t, _)| from <= **t && **t <= at)
            .map(|(_, v)| *v)
    };
    let k = |group: i64| {
        let mut found = vec![latest(&k1, group - MAX_AGE, group)];
        if group >= k2_from && k2_to.is_none_or(|to| group < to) {
            found.push(latest(&k2, k2_from.max(group - MAX_AGE), group));
        }
        let found: Vec<f64> = found.into_iter().flatten().collect();
        (!found.is_empty()).then(|| found.iter().sum::<f64>())
    };
    let mut expected = BTreeMap::new();
    let mut total = 0.0;
    for (&time, &value) in &x {
        if let Some(k) = k(time) {
            expected.insert(Key::new(SCALED, time), value * k);
            total += value * k;
            expected.insert(Key::new(RUNNING, time), total);
        }
    }
    let mut buckets = BTreeMap::<i64, f64>::new();
    for (&time, &value) in &x {
        *buckets.entry(time.div_euclid(BUCKET) * BUCKET).or_default() += value;
    }
    for (bucket, sum) in buckets {
        if let Some(k) = k(bucket) {
            expected.insert(Key::new(BUCKETED, bucket), sum * k);
        }
    }
    expected
}

fn outputs(engine: &Engine) -> BTreeMap<Key, f64> {
    engine
        .snapshot()
        .unwrap()
        .all_readings()
        .map(Result::unwrap)
        .filter(|r| [SCALED, BUCKETED, RUNNING].contains(&r.key.stream.as_str()))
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
            (actual[key] - value).abs() < 1e-6,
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

fn number(snapshot: &Snapshot, stream: &str, time: i64) -> Option<f64> {
    snapshot
        .get(&Key::new(stream, time))
        .unwrap()
        .and_then(|r| r.data.value.number())
}

fn minutes(stream: &str, range: std::ops::Range<i64>, value: f64) -> Vec<Mutation> {
    range
        .map(|m| put(stream, BASE + m * MINUTE, value))
        .collect()
}

#[test]
fn randomized_as_of_reads_match_a_full_recompute() {
    let directory = tempfile::tempdir().unwrap();
    let paths = [
        directory.path().join("serial.duckdb"),
        directory.path().join("parallel.duckdb"),
    ];
    let mut engines = [open(&paths[0], 1), open(&paths[1], 4)];
    let mut validity = (BASE + 20 * MINUTE, Some(BASE + 70 * MINUTE));
    for engine in &engines {
        activate(engine, plan("P", validity.0, validity.1));
    }
    let mut source = BTreeMap::new();
    let mut random = 7_u64;
    let mut next = || {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        random >> 20
    };
    for index in 0..200 {
        let mut mutations = Vec::new();
        for _ in 0..1 + next() % 3 {
            let stream = [X, X, K1, K2][(next() % 4) as usize];
            let time = BASE + (next() % 90) as i64 * MINUTE + (next() % 2) as i64 * 30 * SECOND;
            let key = Key::new(stream, time);
            if mutations.iter().any(|m: &Mutation| m.key() == Some(&key)) {
                continue;
            }
            if next() % 4 == 0 {
                source.remove(&key);
                mutations.push(Mutation::Delete { key });
            } else {
                let value = (1 + next() % 9) as f64;
                source.insert(key.clone(), value);
                mutations.push(Mutation::Put {
                    key,
                    data: Value::new(value),
                });
            }
        }
        for engine in &engines {
            ingest(engine, &format!("r{index}"), mutations.clone());
            engine.step().unwrap();
        }
        // Rebinding K2 to a new validity repairs the groups that read it.
        if index == 120 {
            validity = (BASE + 40 * MINUTE, None);
            for engine in &engines {
                activate(engine, plan("P2", validity.0, validity.1));
                engine.step().unwrap();
            }
        }
        let expected = oracle(&source, validity.0, validity.1);
        for engine in &engines {
            assert_outputs(engine, &expected);
        }
        if index % 50 == 49 {
            drop(engines);
            engines = [open(&paths[0], 1), open(&paths[1], 4)];
        }
    }
}

#[test]
fn an_as_of_change_repairs_the_groups_that_read_it() {
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("reach.duckdb"), 1);
    activate(&engine, plan("P", i64::MAX - 1, None));
    let mut initial = minutes(X, 0..60, 1.0);
    initial.extend([put(K1, BASE, 2.0), put(K1, BASE + 10 * MINUTE, 3.0)]);
    ingest(&engine, "initial", initial);
    engine.step().unwrap();
    let snapshot = engine.snapshot().unwrap();
    let scaled =
        |snapshot: &Snapshot, minute: i64| number(snapshot, SCALED, BASE + minute * MINUTE);
    // 10:00 to 10:09 read 2; 10:10 to 10:25 read 3; later readings are too old.
    assert_eq!(scaled(&snapshot, 9), Some(2.0));
    assert_eq!(scaled(&snapshot, 25), Some(3.0));
    assert_eq!(scaled(&snapshot, 26), None);

    // A correction at 10:00 is read until the next k, at 10:10.
    ingest(&engine, "correct", vec![put(K1, BASE, 4.0)]);
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "scaled"), 10);
    assert_eq!(groups(&report, "bucketed"), 2);
    assert_eq!(scaled(&engine.snapshot().unwrap(), 9), Some(4.0));

    // A new k at 10:30 is read for fifteen minutes.
    ingest(&engine, "later", vec![put(K1, BASE + 30 * MINUTE, 5.0)]);
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "scaled"), 16);
    let snapshot = engine.snapshot().unwrap();
    assert_eq!(scaled(&snapshot, 45), Some(5.0));
    assert_eq!(scaled(&snapshot, 46), None);
    // The running total built on every one of them.
    assert_eq!(
        number(&snapshot, RUNNING, BASE + 45 * MINUTE),
        Some(10.0 * 4.0 + 16.0 * 3.0 + 16.0 * 5.0)
    );

    // Deleting the k at 10:10 lets 10:10 to 10:15 read the one at 10:00, and
    // leaves 10:16 to 10:25 with none.
    ingest(
        &engine,
        "delete",
        vec![Mutation::Delete {
            key: Key::new(K1, BASE + 10 * MINUTE),
        }],
    );
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "scaled"), 16);
    let snapshot = engine.snapshot().unwrap();
    assert_eq!(scaled(&snapshot, 15), Some(4.0));
    assert_eq!(scaled(&snapshot, 16), None);

    // An as-of reading creates no group of its own.
    ingest(&engine, "alone", vec![put(K1, BASE + 90 * MINUTE, 1.0)]);
    let report = engine.step().unwrap().unwrap();
    assert_eq!(groups(&report, "scaled"), 0);
    assert_eq!(
        engine.snapshot().unwrap().readings(SCALED).unwrap().len(),
        32
    );

    // explain shows the as-of reading a result read, at its own time.
    let explained = engine
        .explain(&Key::new(SCALED, BASE + 12 * MINUTE), None)
        .unwrap()
        .unwrap();
    let rows = &explained.derivation.unwrap().rows;
    let k: Vec<_> = rows
        .iter()
        .filter(|r| r.role == "k")
        .map(|r| r.reading.key.time)
        .collect();
    assert_eq!(k, vec![BASE]);
}

#[test]
fn as_of_roles_are_validated_and_part_of_the_definition() {
    let mut p = plan("P", 0, None);
    let op = &p.operators[0];
    let json = serde_json::to_value(op).unwrap();
    assert_eq!(json["as_of"]["k"]["max_age_ns"], MAX_AGE);
    assert_eq!(serde_json::from_value::<Operator>(json).unwrap(), *op);
    let mut plain = op.clone();
    plain.as_of.clear();
    assert!(serde_json::to_value(&plain).unwrap().get("as_of").is_none());
    assert!(validate_plan(&p).is_ok());

    p.operators[0]
        .as_of
        .insert("k".into(), AsOf { max_age_ns: 0 });
    assert!(validate_plan(&p).is_err());
    let mut native = plan("P", 0, None);
    native.operators[0].function = Function::Sum { port: "out".into() };
    assert!(validate_plan(&native).is_err());

    // Changing the maximum age is a new definition, which rebuilds history.
    let directory = tempfile::tempdir().unwrap();
    let engine = open(&directory.path().join("definition.duckdb"), 1);
    activate(&engine, plan("P", 0, None));
    ingest(
        &engine,
        "r",
        vec![put(X, BASE + 20 * MINUTE, 1.0), put(K1, BASE, 2.0)],
    );
    engine.step().unwrap();
    assert_eq!(
        engine.snapshot().unwrap().readings(SCALED).unwrap().len(),
        0
    );
    let mut longer = plan("P2", 0, None);
    for op in &mut longer.operators {
        op.version = "2".into();
        op.as_of.insert(
            "k".into(),
            AsOf {
                max_age_ns: 30 * MINUTE,
            },
        );
    }
    activate(&engine, longer);
    engine.step().unwrap();
    assert_eq!(
        number(&engine.snapshot().unwrap(), SCALED, BASE + 20 * MINUTE),
        Some(2.0)
    );
}
