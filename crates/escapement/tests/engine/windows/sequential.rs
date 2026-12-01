//! Sequential computation using the instance's earlier output.

use crate::common::fixture::{
    Builder, activate, delete, evaluated, numbers_of, put, random, text, write,
};
use crate::common::{Backend, settings};
use escapement::exec::reference::{PerWindow, Ports, Reference};
use escapement::exec::testing::MODULE;
use escapement::exec::{Value, WindowCall};
use escapement::geometry::{Interval, Window};
use escapement::plan::{Class, InstanceId, Json, Mode, Object, Plan, RoleSpec};
use escapement::{Engine, Executors, RequestId};
use std::collections::BTreeMap;
use std::sync::Arc;

fn carry(call: &WindowCall<'_>) -> f64 {
    let reset = call.parameters.get("period").and_then(Json::as_i64);
    call.rows
        .iter()
        .filter(|r| r.role == "prev")
        .filter(|r| reset.is_none_or(|p| r.time.div_euclid(p) == call.anchor.div_euclid(p)))
        .filter_map(|r| r.value.number())
        .next_back()
        .unwrap_or(0.0)
}

fn answer(t: i64, x: Option<f64>) -> Ports {
    [(
        "p".to_string(),
        x.map(|x| (t, Value::Number(x))).into_iter().collect(),
    )]
    .into()
}

fn open(backend: &Backend, threads: usize) -> Engine {
    let total: PerWindow = Arc::new(|c| {
        let values: Vec<_> = c
            .rows
            .iter()
            .filter(|r| r.role == "x")
            .filter_map(|r| r.value.number())
            .collect();
        Ok(answer(
            c.anchor,
            (!values.is_empty()).then(|| carry(c) + values.iter().sum::<f64>()),
        ))
    });
    let integral: PerWindow = Arc::new(|c| {
        let current = c
            .rows
            .iter()
            .find(|r| r.role == "x")
            .and_then(|r| r.value.number());
        let previous = c
            .rows
            .iter()
            .filter(|r| r.role == "history" && r.time < c.anchor)
            .filter_map(|r| Some((r.time, r.value.number()?)))
            .max_by_key(|r| r.0);
        let area = current.map(|x| {
            carry(c) + previous.map_or(0.0, |(t, y)| (x + y) * (c.anchor - t) as f64 / 2.0)
        });
        Ok(answer(c.anchor, area))
    });
    let reference = Reference::new()
        .per_window(MODULE, "total", total)
        .per_window(MODULE, "integral", integral);
    let mut s = settings(true);
    s.repair.threads = threads;
    Engine::open(backend.store(), Executors::shared(Arc::new(reference)), s).unwrap()
}

fn total(
    builder: Builder,
    key: &str,
    bindings: &[(&str, &str, Interval)],
    period: Option<i64>,
) -> Builder {
    let parameters = period
        .map(|p| ("period".into(), Json::from(p)))
        .into_iter()
        .collect();
    builder
        .template(
            key,
            "total",
            Window::instant(),
            &[
                ("x", RoleSpec::span(0, 0)),
                ("prev", RoleSpec::latest(None).own_ports(["p"])),
            ],
            &["p"],
        )
        .instance_over(key, "a", &[("p", key)], bindings, parameters)
}

fn integral(
    builder: Builder,
    key: &str,
    bindings: &[(&str, Interval)],
    max_gap: i64,
    period: Option<i64>,
) -> Builder {
    let parameters: Object = period
        .map(|p| ("period".into(), Json::from(p)))
        .into_iter()
        .collect();
    let bindings: Vec<_> = bindings
        .iter()
        .flat_map(|(s, i)| [("x", *s, *i), ("history", *s, *i)])
        .collect();
    builder
        .template(
            key,
            "integral",
            Window::instant(),
            &[
                ("x", RoleSpec::span(0, 0)),
                ("history", RoleSpec::span(max_gap, 0).driving(false)),
                ("prev", RoleSpec::latest(None).own_ports(["p"])),
            ],
            &["p"],
        )
        .instance_over(key, "a", &[("p", key)], &bindings, parameters)
}

fn plan() -> Plan {
    let builder = total(Builder::new(), "total", &[("x", "a", Interval::ALL)], None);
    integral(builder, "volume", &[("a", Interval::ALL)], 7, Some(20)).build()
}

fn seed(engine: &Engine) {
    write(engine, "seed", (0..60).map(|t| put("a", t, 1.0)).collect());
    activate(engine, "plan", plan());
    engine.step().unwrap();
}

fn recompute(source: &BTreeMap<i64, f64>) -> [Vec<(i64, f64)>; 2] {
    let totals = source
        .iter()
        .scan(0., |sum, (&t, &x)| {
            *sum += x;
            Some((t, *sum))
        })
        .collect();
    let mut prev: Option<(i64, f64)> = None;
    let mut period_value = 0.;
    let volume = source
        .iter()
        .map(|(&t, &x)| {
            if let Some((s, y)) = prev {
                if s.div_euclid(20) != t.div_euclid(20) {
                    period_value = 0.;
                }
                if t - s <= 7 {
                    period_value += (t - s) as f64 * (x + y) / 2.;
                }
            }
            prev = Some((t, x));
            (t, period_value)
        })
        .collect();
    [totals, volume]
}

#[test]
fn randomized_totals_match_a_full_recompute() {
    let mut duck = Backend::duckdb();
    let memory = Backend::memory();
    let mut serial = open(&duck, 1);
    let parallel = open(&memory, 4);
    for e in [&serial, &parallel] {
        activate(e, "plan", plan());
        e.step().unwrap();
    }
    let mut next = random(123);
    let mut source = BTreeMap::new();
    for i in 0..40 {
        let mut rows = vec![];
        for _ in 0..3 {
            let t = (next() % 80) as i64 - 10;
            if next().is_multiple_of(4) {
                source.remove(&t);
                rows.push(delete("a", t));
            } else {
                let x = (next() % 17) as f64 - 4.;
                source.insert(t, x);
                rows.push(put("a", t, x));
            }
        }
        let expected = recompute(&source);
        for e in [&serial, &parallel] {
            write(e, &format!("r{i}"), rows.clone());
            e.step().unwrap();
            let snapshot = e.snapshot();
            assert_eq!(
                ["total", "volume"].map(|s| numbers_of(&snapshot, s)),
                expected,
                "round {i}"
            );
        }
        if i == 20 {
            serial.close(false).unwrap();
            duck.reopen();
            serial = open(&duck, 1);
        }
    }
}

#[test]
fn a_correction_replays_to_the_end_of_its_reset_period() {
    let engine = open(&Backend::memory(), 2);
    seed(&engine);
    assert_eq!(evaluated(&engine, "total", "a"), 60);
    assert_eq!(evaluated(&engine, "volume", "a"), 60);
    let before = engine.snapshot();
    write(&engine, "correct", vec![put("a", 25, 3.)]);
    engine.step().unwrap();
    let after = engine.snapshot();
    let changed = |stream| {
        numbers_of(&before, stream)
            .into_iter()
            .zip(numbers_of(&after, stream))
            .filter(|(a, b)| a != b)
            .map(|(_, b)| b.0)
            .collect::<Vec<_>>()
    };
    assert_eq!(changed("total"), (25..60).collect::<Vec<_>>());
    assert_eq!(changed("volume"), (25..40).collect::<Vec<_>>());
    assert_eq!(evaluated(&engine, "total", "a"), 35);
    assert_eq!(evaluated(&engine, "volume", "a"), 16);
}

#[test]
fn a_repair_stops_once_the_total_is_unchanged() {
    let engine = open(&Backend::memory(), 2);
    seed(&engine);
    write(&engine, "move", vec![put("a", 10, 6.0), put("a", 20, -4.0)]);
    engine.step().unwrap();
    let n = evaluated(&engine, "total", "a");
    assert!((11..=12).contains(&n), "{n} anchors");
    let rows = numbers_of(&engine.snapshot(), "total");
    assert_eq!(
        [rows[19], rows[20], rows[59]],
        [(19, 25.0), (20, 21.0), (59, 60.0)]
    );
}

#[test]
fn integral_skips_long_gaps_and_counts_steps_in_the_period_they_end_in() {
    let engine = open(&Backend::memory(), 1);
    write(
        &engine,
        "data",
        [(0, 2.), (2, 4.), (11, 1.), (18, 1.), (22, 5.)]
            .map(|(t, x)| put("a", t, x))
            .into(),
    );
    activate(&engine, "plan", plan());
    engine.step().unwrap();
    assert_eq!(
        numbers_of(&engine.snapshot(), "volume"),
        [(0, 0.), (2, 6.), (11, 6.), (18, 13.), (22, 12.)]
    );
}

#[test]
fn period_integrals_add_up_to_the_whole() {
    let bindings = &[("a", Interval::ALL)];
    let builder = integral(Builder::new(), "periods", bindings, 20, Some(20));
    let plan = integral(builder, "whole", bindings, 20, None).build();
    let engine = open(&Backend::memory(), 2);
    write(
        &engine,
        "data",
        (0..20)
            .map(|i| put("a", 7 * i, (i * i % 11) as f64))
            .collect(),
    );
    activate(&engine, "plan", plan);
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    let ends: BTreeMap<_, _> = numbers_of(&snapshot, "periods")
        .into_iter()
        .map(|(t, x)| (t.div_euclid(20), x))
        .collect();
    assert!(ends.len() > 5);
    assert_eq!(
        ends.values().sum::<f64>(),
        numbers_of(&snapshot, "whole").last().unwrap().1
    );
}

#[test]
fn text_readings_take_no_part_in_a_total() {
    let engine = open(&Backend::memory(), 1);
    write(
        &engine,
        "data",
        vec![put("a", 0, 2.), text("a", 1, "Bad"), put("a", 2, 4.)],
    );
    activate(&engine, "plan", plan());
    engine.step().unwrap();
    let snapshot = engine.snapshot();
    assert_eq!(numbers_of(&snapshot, "total"), [(0, 2.), (2, 6.)]);
    assert_eq!(numbers_of(&snapshot, "volume"), [(0, 0.), (2, 6.)]);
}

#[test]
fn moving_an_input_rebuilds_the_total_from_where_it_moved() {
    let meters = |cut| {
        integral(
            Builder::new(),
            "volume",
            &[
                ("a", Interval::new(i64::MIN, cut)),
                ("b", Interval::new(cut, i64::MAX)),
            ],
            8,
            None,
        )
        .build()
    };
    let engine = open(&Backend::memory(), 1);
    write(
        &engine,
        "data",
        (0..60)
            .flat_map(|m| [put("a", 2 * m, 1.), put("b", 2 * m + 1, 2.)])
            .collect(),
    );
    activate(&engine, "plan", meters(60));
    engine.step().unwrap();
    let new = meters(80);
    assert_eq!(
        engine.preview(&new).unwrap().instances[&InstanceId::new("volume", "a")].change,
        Class::Rebound
    );
    activate(&engine, "move", new);
    engine.step().unwrap();
    let readings = numbers_of(&engine.snapshot(), "volume");
    assert_eq!(readings.len(), 60);
    assert_eq!(readings.last().copied(), Some((119, 78. + 4.5 + 76.)));
}

#[test]
fn preview_counts_every_group_a_repair_may_replay() {
    let totals = |end| {
        total(
            Builder::new(),
            "total",
            &[
                ("x", "a", Interval::ALL),
                ("x", "b", Interval::new(i64::MIN, end)),
            ],
            None,
        )
        .build()
    };
    let engine = open(&Backend::memory(), 1);
    write(
        &engine,
        "data",
        (0..60)
            .flat_map(|t| [put("a", 2 * t, 1.), put("b", 2 * t + 1, 1.)])
            .collect(),
    );
    activate(&engine, "plan", totals(20));
    engine.step().unwrap();
    let proposed = totals(40);
    let preview = engine.preview(&proposed).unwrap();
    activate(&engine, "move", proposed);
    engine.step().unwrap();
    let ran = evaluated(&engine, "total", "a");
    assert!(ran > 40);
    assert!(preview.instances[&InstanceId::new("total", "a")].windows >= ran);
    assert_eq!(
        numbers_of(&engine.snapshot(), "total").last().copied(),
        Some((118, 80.))
    );
}

#[test]
fn plans_reject_sequential_functions_they_cannot_order() {
    let engine = open(&Backend::memory(), 1);
    let invalid = |mode, role| {
        let mut invalid = plan();
        let t = invalid.templates.get_mut("total").unwrap();
        t.function.mode = mode;
        t.roles.insert("prev".into(), role);
        invalid
    };
    for invalid in [
        invalid(Mode::Vectorized, RoleSpec::latest(None).own_ports(["p"])),
        invalid(
            Mode::PerWindow,
            RoleSpec::latest(None).own_ports(["p"]).driving(true),
        ),
        invalid(Mode::PerWindow, RoleSpec::latest(Some(0)).own_ports(["p"])),
    ] {
        assert!(
            engine
                .activate(RequestId::new("admin", "invalid"), invalid, vec![])
                .is_err()
        );
    }
}
