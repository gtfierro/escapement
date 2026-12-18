//! Stress measurements of recomputation's build passes (the plan's D4,
//! "Budget review"): how much one pass reads, holds and takes when a small
//! forced recomputation reaches many readers, wide rolling look-backs,
//! sequential readers and several levels of readers, under small pass
//! budgets, while unrelated ingestion goes on.
//!
//! Ignored by default: run with
//! `cargo test --release ... --test escapement -- --ignored --nocapture recompute_stress`.
//! Each scenario prints one line of measurements.

use crate::common::fixture::{Builder, activate, numbers_of, put, write};
use crate::common::settings;
use crate::support::exec::MODULE;
use escapement::exec::WindowCall;
use escapement::exec::reference::{PerWindow, Ports, Reference};
use escapement::geometry::{Interval, Time, Window};
use escapement::plan::{InstanceId, Plan, RoleSpec};
use escapement::store::{DuckStore, Options};
use escapement::{Engine, Executors, RequestId, Settings};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const HOUR: Time = 3_600_000_000_000;
const DAY: Time = 24 * HOUR;
/// Two years of hourly readings.
const HOURS: Time = 2 * 365 * 24;

/// `sum`, `max` and a running `total`, each adding a shared offset.
fn executors(offset: &Arc<Mutex<f64>>) -> Executors {
    let wrap = |offset: &Arc<Mutex<f64>>, body: fn(&WindowCall, f64) -> Ports| -> PerWindow {
        let offset = offset.clone();
        Arc::new(move |call: &WindowCall| Ok(body(call, *offset.lock().unwrap())))
    };
    let reference = Reference::new()
        .per_window(
            MODULE,
            "sum",
            wrap(offset, |c, offset| {
                let found: Vec<f64> = c.rows.iter().filter_map(|r| r.value.as_number()).collect();
                if found.is_empty() {
                    return [("p".into(), Vec::new())].into();
                }
                let x = found.iter().sum::<f64>() + offset;
                [(
                    "p".into(),
                    vec![(c.body.start, escapement::exec::Value::Number(x))],
                )]
                .into()
            }),
        )
        .per_window(
            MODULE,
            "plain",
            wrap(offset, |c, _| {
                let found: Vec<f64> = c.rows.iter().filter_map(|r| r.value.as_number()).collect();
                if found.is_empty() {
                    return [("p".into(), Vec::new())].into();
                }
                let x = found.iter().sum::<f64>();
                [(
                    "p".into(),
                    vec![(c.body.start, escapement::exec::Value::Number(x))],
                )]
                .into()
            }),
        )
        .per_window(
            MODULE,
            "max",
            wrap(offset, |c, _| {
                match c
                    .rows
                    .iter()
                    .filter_map(|r| r.value.as_number())
                    .reduce(f64::max)
                {
                    Some(x) => [(
                        "p".into(),
                        vec![(c.body.start, escapement::exec::Value::Number(x))],
                    )]
                    .into(),
                    None => [("p".into(), Vec::new())].into(),
                }
            }),
        )
        .per_window(
            MODULE,
            "total",
            wrap(offset, |c, _| {
                let prev = (c.rows.iter())
                    .filter(|r| r.role == "prev")
                    .filter_map(|r| r.value.as_number())
                    .next_back()
                    .unwrap_or(0.0);
                let own: f64 = (c.rows.iter())
                    .filter(|r| r.role != "prev")
                    .filter_map(|r| r.value.as_number())
                    .sum();
                [(
                    "p".into(),
                    vec![(c.body.start, escapement::exec::Value::Number(prev + own))],
                )]
                .into()
            }),
        );
    Executors::shared(Arc::new(reference))
}

fn hourly() -> Window {
    Window::buckets(0, HOUR).unwrap()
}

/// `t/a` sums `src` hourly into `out`; `z/k` sums the unrelated `src2`.
fn base() -> Builder {
    Builder::new()
        .template("t", "sum", hourly(), &[("x", RoleSpec::span(0, 0))], &["p"])
        .instance("t", "a", &[("p", "out")], &[("x", "src")])
        .instance("t", "k", &[("p", "out2")], &[("x", "src2")])
        .template("m", "max", hourly(), &[("x", RoleSpec::span(0, 0))], &["p"])
}

/// The scenarios: what reads `out`.
fn plan(scenario: &str) -> Plan {
    let b = base();
    match scenario {
        "fan-out" => (0..50)
            .fold(b, |b, i| {
                b.instance(
                    "m",
                    &format!("r{i}"),
                    &[("p", &format!("top{i}"))],
                    &[("x", "out")],
                )
            })
            .build(),
        "rolling" => b
            .template(
                "w",
                "plain",
                hourly(),
                &[("x", RoleSpec::span(30 * DAY, 0))],
                &["p"],
            )
            .instance("w", "r", &[("p", "roll")], &[("x", "out")])
            .build(),
        "sequential" => b
            .template(
                "s",
                "total",
                hourly(),
                &[
                    ("x", RoleSpec::span(0, 0)),
                    ("prev", RoleSpec::latest(None).own_ports(["p"])),
                ],
                &["p"],
            )
            .instance("s", "r", &[("p", "running")], &[("x", "out")])
            .build(),
        "levels" => {
            let mut b = b;
            for i in 0..8 {
                b = b.instance(
                    "m",
                    &format!("r{i}"),
                    &[("p", &format!("l1-{i}"))],
                    &[("x", "out")],
                );
                for j in 0..8 {
                    b = b.instance(
                        "m",
                        &format!("q{i}-{j}"),
                        &[("p", &format!("l2-{i}-{j}"))],
                        &[("x", &format!("l1-{i}"))],
                    );
                }
            }
            b.build()
        }
        other => panic!("no scenario {other}"),
    }
}

fn kib(field: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

fn open(dir: &Path, offset: &Arc<Mutex<f64>>, settings: Settings) -> Engine {
    let store = Arc::new(DuckStore::open(dir, &Options::default()).unwrap());
    Engine::open(store, executors(offset), settings).unwrap()
}

/// Builds `scenario` with large budgets, then reopens with `pass_rows` and
/// recomputes one week of `t/a` in the middle of the history while a thread
/// ingests into `src2` every 25 ms. Prints the measurements.
fn measure(scenario: &str, pass_rows: usize) {
    let dir = tempfile::tempdir().unwrap();
    let offset = Arc::new(Mutex::new(0.0));
    let mut big = settings(false);
    big.repair.row_budget = 100_000;
    let engine = open(dir.path(), &offset, big);
    for start in (0..HOURS).step_by(5000) {
        let rows = (start..(start + 5000).min(HOURS))
            .flat_map(|h| [put("src", h * HOUR, 1.), put("src2", h * HOUR, 1.)])
            .collect();
        write(&engine, &format!("w{start}"), rows);
    }
    let built = activate(&engine, "p", plan(scenario));
    engine
        .snapshot_built(built, Duration::from_secs(1800))
        .unwrap();
    engine.close(true).unwrap();

    let mut small = settings(false);
    small.repair.row_budget = 100_000;
    small.repair.pass_rows = pass_rows;
    let engine = Arc::new(open(dir.path(), &offset, small));
    *offset.lock().unwrap() = 1.0;
    let before = engine.snapshot().epoch();
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let rss = kib("VmRSS:");

    // Unrelated ingestion: how long until a live pass has evaluated it.
    let stop = Arc::new(AtomicBool::new(false));
    let latencies = Arc::new(Mutex::new(Vec::new()));
    let ingest = {
        let (engine, stop, latencies) = (engine.clone(), stop.clone(), latencies.clone());
        std::thread::spawn(move || {
            let mut n = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let sent = Instant::now();
                let r = write(
                    &engine,
                    &format!("i{n}"),
                    vec![put("src2", (HOURS + n) * HOUR, 1.)],
                );
                let epoch = engine
                    .snapshot_applied(r, Duration::from_secs(600))
                    .unwrap()
                    .epoch();
                while engine.snapshot().evaluated().unwrap() < epoch {
                    std::thread::sleep(Duration::from_millis(1));
                }
                latencies.lock().unwrap().push(sent.elapsed());
                n += 1;
                std::thread::sleep(Duration::from_millis(25));
            }
        })
    };

    let start = Instant::now();
    let week = Interval::new(HOURS / 2 * HOUR, (HOURS / 2 * HOUR) + 7 * DAY);
    let id = RequestId::new("stress", "week");
    let a = InstanceId::new("t", "a");
    engine
        .recompute(id.clone(), [a].into(), Some(vec![week]))
        .unwrap();
    let status = engine
        .wait_recomputation(&id, Duration::from_secs(1800))
        .unwrap();
    let requested = start.elapsed();
    // Downstream repairs too: a marker write, built.
    let marker = write(&engine, "marker", vec![put("src2", -HOUR, 1.)]);
    engine
        .snapshot_built(marker, Duration::from_secs(1800))
        .unwrap();
    let all = start.elapsed();
    stop.store(true, Ordering::Relaxed);
    ingest.join().unwrap();
    let peak = kib("VmHWM:");

    let mut passes = 0;
    let (mut most_charged, mut most_sent, mut most_turn) = (0u64, 0u64, 0u64);
    let mut last = None::<Time>;
    let mut longest = 0i64;
    for r in engine.epochs(before, usize::MAX).unwrap() {
        let Some(note) = &r.note else { continue };
        if let Some(prev) = last {
            longest = longest.max(note.committed - prev);
        }
        last = Some(note.committed);
        let report = &note.report;
        if std::env::var("STRESS_DUMP").is_ok() {
            let instances = report["instances"].as_object().cloned().unwrap_or_default();
            let busy: Vec<String> = instances
                .iter()
                .filter(|(_, i)| {
                    i["input_rows"].as_u64().unwrap_or(0) > 0
                        || i["evaluated"].as_u64().unwrap_or(0) > 0
                })
                .map(|(k, i)| {
                    format!(
                        "{k}:{}/{}/{}",
                        i["status"],
                        i["input_rows"],
                        i["evaluated"].as_u64().unwrap_or(0)
                    )
                })
                .collect();
            println!(
                "DUMP epoch={} pass={} rows={} at={} {}",
                r.epoch,
                report.get("pass").and_then(|p| p.as_str()).unwrap_or("-"),
                report["rows"],
                note.committed,
                busy.join(" ")
            );
        }
        if report.get("pass").and_then(|p| p.as_str()) != Some("build") {
            continue;
        }
        passes += 1;
        most_charged = most_charged.max(report["rows"].as_u64().unwrap_or(0));
        let instances = report["instances"].as_object().unwrap();
        let rows: Vec<u64> = instances
            .values()
            .map(|i| i["input_rows"].as_u64().unwrap_or(0))
            .collect();
        most_sent = most_sent.max(rows.iter().sum());
        most_turn = most_turn.max(rows.iter().copied().max().unwrap_or(0));
    }
    let wrong = check(&engine, scenario, week);
    let mut lat = latencies.lock().unwrap().clone();
    lat.sort();
    let median = lat.get(lat.len() / 2).copied().unwrap_or_default();
    let worst = lat.last().copied().unwrap_or_default();
    println!(
        "STRESS {scenario:<10} pass_rows={pass_rows:<7} state={:?} build_passes={passes} \
         max_charged={most_charged} max_sent={most_sent} max_turn={most_turn} \
         longest_gap_ms={} requested_ms={} all_ms={} rss_growth_mib={:.1} \
         ingest_median_ms={} ingest_max_ms={} ingests={} wrong={}",
        status.state,
        longest / 1_000_000,
        requested.as_millis(),
        all.as_millis(),
        peak.saturating_sub(rss) as f64 / 1024.0,
        median.as_millis(),
        worst.as_millis(),
        lat.len(),
        wrong,
    );
    assert_eq!(
        wrong, 0,
        "{scenario} at {pass_rows}: derived values differ from a fresh computation"
    );
    Arc::try_unwrap(engine).ok().unwrap().close(true).unwrap();
}

/// How many derived values differ from what the scenario's functions give
/// over the current readings: `out` is 2 in the recomputed week and 1
/// elsewhere, and its readers follow it exactly.
fn check(engine: &Engine, scenario: &str, week: Interval) -> usize {
    let snapshot = engine.snapshot();
    let out: Vec<(Time, f64)> = (0..HOURS)
        .map(|h| h * HOUR)
        .map(|t| (t, if week.contains(t) { 2.0 } else { 1.0 }))
        .collect();
    let differ = |stream: &str, expected: &[(Time, f64)]| {
        let found = numbers_of(&snapshot, stream);
        let found: Vec<(Time, f64)> = found
            .into_iter()
            .filter(|(t, _)| *t >= 0 && *t < HOURS * HOUR)
            .collect();
        if found.len() != expected.len() {
            return expected.len().max(found.len());
        }
        found.iter().zip(expected).filter(|(a, b)| a != b).count()
    };
    let mut wrong = differ("out", &out);
    match scenario {
        "fan-out" => (0..50).for_each(|i| wrong += differ(&format!("top{i}"), &out)),
        "rolling" => {
            let mut roll = Vec::new();
            let mut total = 0.0;
            for (i, (t, x)) in out.iter().enumerate() {
                total += x;
                if i >= 721 {
                    total -= out[i - 721].1;
                }
                roll.push((*t, total));
            }
            wrong += differ("roll", &roll);
        }
        "sequential" => {
            let mut total = 0.0;
            let running: Vec<(Time, f64)> = out
                .iter()
                .map(|(t, x)| {
                    total += x;
                    (*t, total)
                })
                .collect();
            wrong += differ("running", &running);
        }
        "levels" => {
            for i in 0..8 {
                wrong += differ(&format!("l1-{i}"), &out);
                for j in 0..8 {
                    wrong += differ(&format!("l2-{i}-{j}"), &out);
                }
            }
        }
        _ => {}
    }
    wrong
}

#[test]
#[ignore]
fn recompute_stress() {
    let only = std::env::var("STRESS_SCENARIO").ok();
    for scenario in ["fan-out", "rolling", "sequential", "levels"] {
        if only.as_deref().is_some_and(|o| o != scenario) {
            continue;
        }
        let budgets: Vec<usize> = match std::env::var("STRESS_BUDGETS") {
            Ok(b) => b.split(',').map(|x| x.parse().unwrap()).collect(),
            Err(_) => vec![2_000, 20_000, 500_000],
        };
        for pass_rows in budgets {
            measure(scenario, pass_rows);
        }
    }
}
