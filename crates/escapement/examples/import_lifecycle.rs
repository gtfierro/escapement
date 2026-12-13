//! Exercise first-seal policy through the automatic engine. A loader
//! pauses after five streams of each old span and flushes. Interleaved
//! single-key writes land in a separate, recent span. Reopen every trial
//! and verify every key through the public store API.

use escapement::exec::reference::Reference;
use escapement::series::{Store, StreamKind::Source};
use escapement::store::{DuckStore, Options, PARTITION_ORIGIN, StoragePolicy, Upkeep};
use escapement::{Engine, Executors, Interval, RequestId, Row, Settings, Value};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const ROWS: usize = 100_000;
const STREAMS: usize = 20;
const WAIT: Duration = Duration::from_secs(120);

/// Use different values in each span and stream to catch misrouting.
fn value(span: usize, stream: usize, offset: usize) -> Value {
    Value::Number(((span * STREAMS + stream) * ROWS + offset) as f64)
}

/// A single sorted scan per stream checks both span boundaries after restart.
fn verify(store: &DuckStore, width: i64, live: i64) {
    let epoch = store.published().unwrap();
    assert_eq!(store.backlog().0, 0);
    assert_eq!(store.physical().unwrap().settled, epoch);
    assert_eq!(store.pending_import(Source).unwrap(), None);
    let names = store.streams().unwrap();
    for stream in 0..STREAMS {
        let id = names.id(&format!("s{stream}")).unwrap();
        let rows = store.range(epoch, &[(id, Interval::ALL)], None).unwrap();
        assert_eq!(rows.len(), 2 * ROWS);
        for (i, row) in rows.iter().enumerate() {
            let span = i / ROWS;
            let offset = i % ROWS;
            assert_eq!(
                row.time,
                PARTITION_ORIGIN + span as i64 * width + offset as i64
            );
            assert_eq!(row.value, value(span, stream, offset));
        }
    }
    let id = names.id("live").unwrap();
    let rows = store.range(epoch, &[(id, Interval::ALL)], None).unwrap();
    assert_eq!(rows.len(), 2 * STREAMS);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.time, live + i as i64);
        assert_eq!(row.value, Value::Number(i as f64));
    }
}

/// Only first-seal policy and the settlement budget vary across trials.
/// The worker runs autonomously even between the deliberate flushes.
fn trial(label: &str, budget: u64) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("store");
    let mut policy = StoragePolicy {
        settlement_rows: budget,
        ..Default::default()
    };
    if label == "native" {
        policy.seal_after = None;
    }
    let width = policy.partition_interval;
    let options = Options {
        storage: policy,
        memory_limit: Some(2_000_000_000),
        ..Default::default()
    };
    let store = DuckStore::open(&path, &options).unwrap();
    let engine = Engine::open(
        Arc::new(store),
        Executors::shared(Arc::new(Reference::new())),
        Settings {
            max_request_rows: ROWS,
            max_request_bytes: 64 << 20,
            ..Default::default()
        },
    )
    .unwrap();
    let live = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let start = Instant::now();
    if label == "progressive" {
        engine
            .begin_import(
                Source,
                Interval::new(PARTITION_ORIGIN, PARTITION_ORIGIN + 2 * width),
            )
            .unwrap();
    }
    for span in 0..2 {
        let lo = PARTITION_ORIGIN + span as i64 * width;
        for stream in 0..STREAMS {
            let key = span * STREAMS + stream;
            let name = format!("s{stream}");
            let rows = (0..ROWS)
                .map(|offset| Row {
                    stream: name.clone(),
                    time: lo + offset as i64,
                    value: Some(value(span, stream, offset)),
                })
                .collect();
            let id = key.to_string();
            let bulk = engine
                .write(RequestId::new("bulk", &id), vec![], rows)
                .unwrap();
            let probe = engine
                .write(
                    RequestId::new("live", &id),
                    vec![],
                    vec![Row {
                        stream: "live".into(),
                        time: live + key as i64,
                        value: Some(Value::Number(key as f64)),
                    }],
                )
                .unwrap();
            if stream == 4 || stream == STREAMS - 1 {
                engine.snapshot_after(bulk, WAIT).unwrap();
                engine.snapshot_after(probe, WAIT).unwrap();
                if stream == STREAMS - 1 && label == "progressive" {
                    engine.advance_import(Source, lo + width).unwrap();
                }
                engine.flush().unwrap();
                if label == "progressive" {
                    let complete = span + usize::from(stream == STREAMS - 1);
                    assert_eq!(
                        engine.status().upkeep.parquet_rows,
                        (complete * STREAMS * ROWS) as u64
                    );
                }
            }
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    let status = engine.status();
    assert_eq!(status.change_log, 0);
    assert_eq!(status.retired_files, 0);
    assert!(status.upkeep_fault.is_none());
    let work = status.upkeep;
    assert_eq!(work.settled_rows, (2 * STREAMS * (ROWS + 1)) as u64);
    engine.close(true).unwrap();
    verify(&DuckStore::open(&path, &options).unwrap(), width, live);
    println!(
        "{}",
        json!({
            "verified": label, "budget": budget, "seconds": elapsed, "cuts": work.cuts,
            "changes": work.settled_rows, "parquet_rows": work.parquet_rows,
            "parquet_bytes": work.parquet_bytes, "largest": work.max_group_rows,
            "cut_ns": work.cut_ns, "settle_ns": work.settle_ns, "swap_wait_ns": work.swap_wait_ns,
            "swap_hold_ns": work.swap_hold_ns, "max_swap_hold_ns": work.max_swap_hold_ns,
        })
    );
}

fn main() {
    for budget in [1_000_000, 4_000_000] {
        trial("automatic", budget);
        trial("progressive", budget);
    }
    trial("native", 1_000_000);
}
