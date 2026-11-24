//! Rolling grids, their repairs, and independent recomputation.

mod common;

use common::fixture::{
    Builder, Raising, activate, delete, evaluated, executors, numbers_of, put, random, write,
};
use common::{Backend, settings};
use escapement_engine::Engine;
use escapement_geometry::{Interval, Window};
use escapement_plan::{Object, Plan, RoleSpec};
use std::collections::BTreeMap;

const OUTPUTS: [&str; 3] = ["trail", "center", "smooth"];
type Series = BTreeMap<i64, f64>;

fn plan(cut: i64) -> Plan {
    Builder::new()
        .template(
            "trail",
            "sum",
            Window::grid_points(0, 1).unwrap(),
            &[("x", RoleSpec::span(10, 0))],
            &["p"],
        )
        .instance_over(
            "trail",
            "a",
            &[("p", "trail")],
            &[
                ("x", "a", Interval::ALL),
                ("x", "b", Interval::new(cut, i64::MAX)),
            ],
            Object::new(),
        )
        .template(
            "center",
            "sum",
            Window::grid_points(1, 2).unwrap(),
            &[("x", RoleSpec::span(3, 2))],
            &["p"],
        )
        .instance("center", "a", &[("p", "center")], &[("x", "a"), ("x", "b")])
        .template(
            "smooth",
            "sum",
            Window::grid_points(0, 1).unwrap(),
            &[("x", RoleSpec::span(3, 0))],
            &["p"],
        )
        .instance("smooth", "a", &[("p", "smooth")], &[("x", "trail")])
        .build()
}

fn oracle(a: &Series, b: &Series, cut: i64) -> [Series; 3] {
    let read = |series: &Series, start, end| {
        series
            .range(start..=end)
            .map(|(_, x)| *x)
            .collect::<Vec<_>>()
    };
    let sum = |rows: Vec<f64>| (!rows.is_empty()).then(|| rows.into_iter().sum());
    let trail = (-45..=50)
        .filter_map(|t| {
            let mut rows = read(a, t - 10, t);
            if t >= cut {
                rows.extend(read(b, cut.max(t - 10), t));
            }
            sum(rows).map(|x| (t, x))
        })
        .collect();
    let center = (-45..=50)
        .filter(|t: &i64| t.rem_euclid(2) == 1)
        .filter_map(|t| {
            let mut rows = read(a, t - 3, t + 2);
            rows.extend(read(b, t - 3, t + 2));
            sum(rows).map(|x| (t, x))
        })
        .collect();
    let smooth = (-45..=55)
        .filter_map(|t| sum(read(&trail, t - 3, t)).map(|x| (t, x)))
        .collect();
    [trail, center, smooth]
}

fn open(backend: &Backend, threads: usize) -> Engine {
    let mut s = settings(true);
    s.repair.threads = threads;
    Engine::open(backend.store(), executors(&Raising::default()), s).unwrap()
}

fn outputs(engine: &Engine) -> [Series; 3] {
    let snapshot = engine.snapshot();
    OUTPUTS.map(|name| numbers_of(&snapshot, name).into_iter().collect())
}

#[test]
fn randomized_rolling_chain_matches_full_recompute() {
    let mut duck = Backend::duckdb();
    let memory = Backend::memory();
    let mut serial = open(&duck, 1);
    let parallel = open(&memory, 4);
    let mut cut = i64::MIN;
    for e in [&serial, &parallel] {
        activate(e, "plan", plan(cut));
        e.step().unwrap();
    }
    let mut source = [Series::new(), Series::new()];
    let mut next = random(17);
    for epoch in 0..70 {
        let mut rows = vec![];
        for _ in 0..3 {
            let stream = (next() % 2) as usize;
            let t = (next() % 61) as i64 - 30;
            let name = ["a", "b"][stream];
            if next().is_multiple_of(4) {
                source[stream].remove(&t);
                rows.push(delete(name, t));
            } else {
                let x = (next() % 31) as f64 - 15.0;
                source[stream].insert(t, x);
                rows.push(put(name, t, x));
            }
        }
        if epoch == 35 {
            cut = -5;
        }
        for e in [&serial, &parallel] {
            write(e, &format!("write-{epoch}"), rows.clone());
            if epoch == 35 {
                activate(e, "rebound", plan(cut));
            }
            e.step().unwrap();
            assert_eq!(
                outputs(e),
                oracle(&source[0], &source[1], cut),
                "epoch {epoch}"
            );
        }
        if epoch == 29 {
            serial.close(false).unwrap();
            duck.reopen();
            serial = open(&duck, 1);
        }
    }
}

#[test]
fn a_correction_repairs_only_the_windows_that_read_it() {
    let engine = open(&Backend::memory(), 2);
    write(
        &engine,
        "seed",
        (-30..=30).map(|t| put("a", t, t as f64)).collect(),
    );
    activate(&engine, "plan", plan(i64::MIN));
    engine.step().unwrap();
    let before = outputs(&engine);
    write(&engine, "correct", vec![put("a", 0, 100.0)]);
    engine.step().unwrap();
    assert_eq!(OUTPUTS.map(|t| evaluated(&engine, t, "a")), [11, 3, 14]);
    for ((after, before), times) in outputs(&engine).iter().zip(before.iter()).zip([
        (0..=10).collect::<Vec<_>>(),
        vec![-1, 1, 3],
        (0..=13).collect(),
    ]) {
        assert_eq!(
            after
                .iter()
                .filter(|(t, x)| before.get(t) != Some(x))
                .map(|(t, _)| *t)
                .collect::<Vec<_>>(),
            times
        );
    }
}

#[test]
fn deleting_the_last_reading_retracts_every_window_that_read_it() {
    let engine = open(&Backend::duckdb(), 2);
    write(&engine, "seed", vec![put("b", 1, 5.0)]);
    activate(&engine, "plan", plan(i64::MIN));
    engine.step().unwrap();
    assert_eq!(
        outputs(&engine)[0].keys().copied().collect::<Vec<_>>(),
        (1..=11).collect::<Vec<_>>()
    );
    write(&engine, "delete", vec![delete("b", 1)]);
    engine.step().unwrap();
    assert!(outputs(&engine).iter().all(BTreeMap::is_empty));
}
