//! Latest roles and their effect on a graph of instant, bucket and carried windows.

use crate::common::fixture::{
    Builder, activate, delete, evaluated, numbers_of, put, random, write,
};
use crate::common::{Backend, settings};
use escapement::exec::reference::{PerWindow, Ports, Reference};
use escapement::exec::testing::MODULE;
use escapement::geometry::{Interval, Window};
use escapement::plan::{Class, InstanceId, Object, Plan, RoleSpec};
use escapement::{Engine, Executors};
use std::collections::BTreeMap;
use std::sync::Arc;

const OUTPUTS: [&str; 3] = ["scaled", "bucketed", "running"];
type Series = BTreeMap<i64, f64>;

fn plan(valid: Interval, age: i64) -> Plan {
    let mut builder = Builder::new();
    for (key, shape) in [
        ("scaled", Window::instant()),
        ("bucketed", Window::buckets(0, 5).unwrap()),
        ("running", Window::instant()),
    ] {
        let mut roles = vec![
            ("x", RoleSpec::span(0, 0)),
            ("k", RoleSpec::latest(Some(age))),
        ];
        if key == "running" {
            roles.push(("prev", RoleSpec::latest(None).own_ports(["p"])));
        }
        builder = builder
            .template(key, "product", shape, &roles, &["p"])
            .instance_over(
                key,
                "a",
                &[("p", key)],
                &[
                    ("x", "x", Interval::ALL),
                    ("k", "k1", Interval::ALL),
                    ("k", "k2", valid),
                ],
                Object::new(),
            );
    }
    builder.build()
}

fn open(backend: &Backend, threads: usize) -> Engine {
    let func: PerWindow = Arc::new(|c| {
        let x: f64 = c
            .rows
            .iter()
            .filter(|r| r.role == "x")
            .filter_map(|r| r.value.as_number())
            .sum();
        let mut k = c
            .rows
            .iter()
            .filter(|r| r.role == "k")
            .filter_map(|r| r.value.as_number())
            .peekable();
        let prior = c
            .rows
            .iter()
            .find(|r| r.role == "prev")
            .and_then(|r| r.value.as_number())
            .unwrap_or(0.0);
        let rows = if k.peek().is_some() {
            vec![(
                c.anchor,
                escapement::exec::Value::Number(x * k.sum::<f64>() + prior),
            )]
        } else {
            vec![]
        };
        Ok(Ports::from([("p".into(), rows)]))
    });
    let executors = Executors::shared(Arc::new(
        Reference::new().per_window(MODULE, "product", func),
    ));
    let mut s = settings(true);
    s.repair.threads = threads;
    Engine::open(backend.store(), executors, s).unwrap()
}

fn oracle(source: &[Series; 3], valid: Interval, age: i64) -> [Series; 3] {
    let [x, k1, k2] = source;
    let factors = |t: i64| {
        let first = k1.range(t - age..=t).next_back();
        let start = (t - age).max(valid.start);
        let end = (t + 1).min(valid.end);
        let second = (start < end)
            .then(|| k2.range(start..end).next_back())
            .flatten();
        match (first, second) {
            (None, None) => None,
            (a, b) => Some(a.map_or(0.0, |(_, x)| *x) + b.map_or(0.0, |(_, x)| *x)),
        }
    };
    let scaled: Series = x
        .iter()
        .filter_map(|(&t, &x)| factors(t).map(|k| (t, x * k)))
        .collect();
    let running = scaled
        .iter()
        .scan(0.0, |sum, (&t, &x)| {
            *sum += x;
            Some((t, *sum))
        })
        .collect();
    let buckets = x.iter().fold(Series::new(), |mut buckets, (&t, &x)| {
        *buckets.entry(t.div_euclid(5) * 5).or_default() += x;
        buckets
    });
    let bucketed = buckets
        .into_iter()
        .filter_map(|(t, x)| factors(t).map(|k| (t, x * k)))
        .collect();
    [scaled, bucketed, running]
}

#[test]
fn randomized_as_of_reads_match_a_full_recompute() {
    let mut duck = Backend::duckdb();
    let memory = Backend::memory();
    let mut serial = open(&duck, 1);
    let parallel = open(&memory, 4);
    let mut valid = Interval::new(20, 70);
    for engine in [&serial, &parallel] {
        activate(engine, "plan", plan(valid, 15));
        engine.step().unwrap();
    }
    let mut source = [Series::new(), Series::new(), Series::new()];
    let mut next = random(7);
    for epoch in 0..40 {
        let mut rows = Vec::new();
        for _ in 0..3 {
            let i = [0, 0, 1, 2][(next() % 4) as usize];
            let t = (next() % 90) as i64;
            let name = ["x", "k1", "k2"][i];
            if next().is_multiple_of(4) {
                source[i].remove(&t);
                rows.push(delete(name, t));
            } else {
                let x = (1 + next() % 9) as f64;
                source[i].insert(t, x);
                rows.push(put(name, t, x));
            }
        }
        if epoch == 20 {
            valid = Interval::new(40, i64::MAX);
        }
        for engine in [&serial, &parallel] {
            write(engine, &format!("r-{epoch}"), rows.clone());
            if epoch == 20 {
                activate(engine, "rebind", plan(valid, 15));
            }
            engine.step().unwrap();
            let snapshot = engine.snapshot();
            let found = OUTPUTS.map(|s| numbers_of(&snapshot, s).into_iter().collect::<Series>());
            assert_eq!(found, oracle(&source, valid, 15), "epoch {epoch}");
        }
        if epoch == 16 {
            serial.close(false).unwrap();
            duck.reopen();
            serial = open(&duck, 1);
        }
    }
}

#[test]
fn an_as_of_change_repairs_the_groups_that_read_it() {
    let engine = open(&Backend::memory(), 1);
    let mut initial: Vec<_> = (0..60).map(|t| put("x", t, 1.0)).collect();
    initial.extend([put("k1", 0, 2.0), put("k1", 10, 3.0)]);
    write(&engine, "seed", initial);
    activate(&engine, "plan", plan(Interval::new(90, 91), 15));
    engine.step().unwrap();
    let scaled = |t| {
        numbers_of(&engine.snapshot(), "scaled")
            .into_iter()
            .collect::<Series>()
            .get(&t)
            .copied()
    };
    assert_eq!(
        [scaled(9), scaled(25), scaled(26)],
        [Some(2.0), Some(3.0), None]
    );
    write(&engine, "correct", vec![put("k1", 0, 4.0)]);
    engine.step().unwrap();
    assert_eq!(evaluated(&engine, "scaled", "a"), 16);
    assert_eq!(evaluated(&engine, "bucketed", "a"), 4);
    assert_eq!(scaled(9), Some(4.0));
    write(&engine, "later", vec![put("k1", 30, 5.0)]);
    engine.step().unwrap();
    assert_eq!(evaluated(&engine, "scaled", "a"), 16);
    assert_eq!([scaled(45), scaled(46)], [Some(5.0), None]);
    assert_eq!(
        numbers_of(&engine.snapshot(), "running").last().copied(),
        Some((45, 168.0))
    );
    write(&engine, "remove", vec![delete("k1", 10)]);
    engine.step().unwrap();
    assert_eq!(evaluated(&engine, "scaled", "a"), 16);
    assert_eq!([scaled(15), scaled(16)], [Some(4.0), None]);
    write(&engine, "no-anchor", vec![put("k1", 90, 1.0)]);
    engine.step().unwrap();
    assert_eq!(evaluated(&engine, "scaled", "a"), 0);
    assert_eq!(numbers_of(&engine.snapshot(), "scaled").len(), 32);
}

#[test]
fn as_of_roles_are_validated_and_part_of_the_definition() {
    let engine = open(&Backend::memory(), 1);
    assert!(
        engine
            .activate(
                escapement::RequestId::new("admin", "invalid"),
                plan(Interval::ALL, 0),
                vec![]
            )
            .is_err()
    );
    write(&engine, "data", vec![put("x", 20, 1.0), put("k1", 0, 2.0)]);
    activate(&engine, "plan", plan(Interval::ALL, 15));
    engine.step().unwrap();
    assert!(numbers_of(&engine.snapshot(), "scaled").is_empty());
    let longer = plan(Interval::ALL, 30);
    let preview = engine.preview(&longer).unwrap();
    assert_eq!(
        preview.instances[&InstanceId::new("scaled", "a")].change,
        Class::Redefined
    );
    activate(&engine, "longer", longer.clone());
    engine.step().unwrap();
    assert_eq!(engine.snapshot().plan().unwrap(), longer);
    assert_eq!(numbers_of(&engine.snapshot(), "scaled"), [(20, 2.0)]);
}
