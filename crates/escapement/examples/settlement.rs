//! Compare settlement cuts and first-seal timing on the same append-only
//! historical import. Run as a release example on isolated scratch space.
//! Each epoch adds one stream. An early seal sees only the initial stream
//! IDs, so later IDs share its last route. No evaluator or queue is timed.

use escapement::geometry::Interval;
use escapement::series::{
    Changes, Op, Publication, Store, StreamId, StreamInfo, StreamKind, Value,
};
use escapement::store::{DuckStore, Options, StoragePolicy, Upkeep};
use serde_json::json;
use std::time::Instant;

const ROWS: u64 = 100_000;
const EPOCHS: u64 = 90;

/// The store validates every publication. With no plan, its cursor can
/// advance in the same transaction. The first epoch registers all names.
fn publish(store: &DuckStore, q: u64, names: &[StreamInfo]) {
    let ops: Vec<_> = (0..ROWS)
        .map(|i| Op::Put {
            stream: names[(q - 1) as usize].id,
            time: i as i64,
            value: Value::Number(((q * ROWS + i) % 997) as f64),
        })
        .collect();
    let mut changes = Changes::new(q - 1);
    changes.apply_rows(&ops, &[]).unwrap();
    let mut publication = Publication::new(if q == 1 { names } else { &[] }, &changes);
    publication.evaluated = Some(q);
    store.publish(q, &publication).unwrap();
}

/// Check file contents independently of the manifest's count after
/// closing the original owner. Read in bounded batches through Store.
fn verify(store: &DuckStore, names: &[StreamInfo]) {
    assert_eq!(store.backlog().0, 0);
    assert_eq!(store.physical().unwrap().settled, EPOCHS);
    for group in names.chunks(5) {
        let keys: Vec<_> = group.iter().map(|s| (s.id, Interval::ALL)).collect();
        let actual = store.range(EPOCHS, &keys, None).unwrap();
        assert_eq!(actual.len(), group.len() * ROWS as usize);
        for (i, row) in actual.iter().enumerate() {
            let stream = group[i / ROWS as usize].id;
            let offset = i as u64 % ROWS;
            assert_eq!(row.stream, stream);
            assert_eq!(row.time, offset as i64);
            assert_eq!(
                row.value,
                Value::Number((((stream.0 as u64 + 1) * ROWS + offset) % 997) as f64)
            );
        }
    }
}

/// Start every trial with the same 1M-row cut. Subsequent cuts contain
/// 1M or 4M rows. Count each newly installed file once, before cleanup.
fn trial(label: &str, cut: u64, first_seal: Option<u64>) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("trial");
    let options = Options {
        memory_limit: Some(2_000_000_000),
        storage: StoragePolicy {
            seal_after: first_seal.map(|_| 0),
            change_log_rows: cut * ROWS,
            ..Default::default()
        },
        ..Default::default()
    };
    let span = options.storage.span(0).unwrap();
    let names: Vec<_> = (0..EPOCHS as u32)
        .map(|i| StreamInfo {
            id: StreamId(i),
            name: format!("sensor/{i}"),
            kind: StreamKind::Source,
        })
        .collect();
    let store = DuckStore::open(&path, &options).unwrap();
    let db = store.connection().unwrap();
    let mut publish_s = 0.;
    let mut physical_s = 0.;
    let mut written = 0i64;
    let mut bytes = 0i64;
    let mut generation = 0u64;
    for q in 1..=EPOCHS {
        let start = Instant::now();
        publish(&store, q, &names);
        publish_s += start.elapsed().as_secs_f64();
        if q < 10 || !(q - 10).is_multiple_of(cut) {
            continue;
        }
        let start = Instant::now();
        store.settle(q).unwrap();
        let settle_s = start.elapsed().as_secs_f64();
        if Some(q) == first_seal {
            assert!(store.seal(StreamKind::Source, span, false).unwrap());
        }
        let seal_s = start.elapsed().as_secs_f64() - settle_s;
        let retired = store.collect_retired().unwrap();
        let elapsed = start.elapsed().as_secs_f64();
        physical_s += elapsed;
        let (n, size): (i64, i64) = db
            .query_row(
                "SELECT coalesce(sum(n),0),coalesce(sum(bytes),0) FROM segments WHERE generation>?",
                [generation],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        written += n;
        bytes += size;
        generation = store.physical().unwrap().generation;
        println!(
            "{}",
            json!({"event":"cut","trial":label,"epoch":q,"retired":retired,
            "settle_s":settle_s,"seal_s":seal_s,"physical_s":elapsed,"file_rows":n,"file_bytes":size})
        );
    }
    let (current, largest): (i64, i64) = db
        .query_row(
            "SELECT coalesce(sum(n),0),coalesce(max(n),0) FROM segments",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        current as u64,
        if first_seal.is_some() {
            EPOCHS * ROWS
        } else {
            0
        }
    );
    drop(db);
    drop(store);
    verify(&DuckStore::open(&path, &options).unwrap(), &names);
    println!(
        "{}",
        json!({"event":"verified","trial":label,"rows":EPOCHS*ROWS,
        "publish_s":publish_s,"physical_s":physical_s,"file_rows":written,"file_bytes":bytes,
        "largest_file_rows":largest})
    );
}

fn main() {
    let mut trials = [
        ("early-1m", 10, Some(10)),
        ("early-4m", 40, Some(10)),
        ("deferred-1m", 10, Some(EPOCHS)),
        ("native-1m", 10, None),
    ];
    for _ in 0..2 {
        for (label, cut, seal) in trials {
            trial(label, cut, seal);
        }
        trials.reverse();
    }
}
