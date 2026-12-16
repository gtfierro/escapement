//! Compare each physical tier to the independent snapshots, including
//! while retention is ahead of settlement. No resolver, stream index or
//! deduplication is involved in reading the active rows on disk.

use super::{Oracle, check_retained, hand_trace, publish, value};
use crate::common::fixture::layout10::profile;
use crate::store::layout10_oracle::seeded_trace;
use escapement::Interval;
use escapement::series::{Store, StreamKind, Value};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy, Upkeep};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

type Entry = (i64, u64, Option<u64>, Option<Value>);

/// Keep duplicates and both payload types. A null pair is a tombstone
/// and can only match the independently reconstructed change log.
fn entries(db: &duckdb::Connection, sql: &str) -> Vec<Entry> {
    db.prepare(sql)
        .unwrap()
        .query_map([], |row| {
            let number: Option<f64> = row.get(3)?;
            let text: Option<String> = row.get(4)?;
            assert_eq!(row.get::<_, i32>(0)?, 0);
            assert!(number.is_none() || text.is_none());
            Ok((
                row.get(1)?,
                row.get(2)?,
                row.get(5)?,
                number.map(Value::Number).or_else(|| text.map(Value::text)),
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Inspect a quiescent store. The settled head stays physically present
/// even when a later deletion already hides it in every retained snapshot.
fn inspect(store: &DuckStore, model: &Oracle, floor: u64, cut: u64, head: u64) {
    let physical = store.physical().unwrap();
    assert_eq!(physical.settled, cut);
    assert_eq!(store.published().unwrap(), head);
    assert_eq!(store.retention().unwrap(), floor);
    let db = store.connection().unwrap();
    let mut rows = Vec::new();
    let mut spans = db
        .prepare("SELECT native_table FROM spans WHERE native_table IS NOT NULL")
        .unwrap();
    for table in spans.query_map([], |r| r.get::<_, String>(0)).unwrap() {
        let table = table.unwrap();
        assert!(
            table.starts_with("native_")
                && table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        );
        rows.extend(entries(
            &db,
            &format!("SELECT stream,event_time,since,value,text,NULL::BIGINT FROM {table}"),
        ));
    }
    let mut files = db.prepare("SELECT path FROM segments").unwrap();
    let mut count = 0;
    for path in files.query_map([], |r| r.get::<_, String>(0)).unwrap() {
        let path = store.path().join(path.unwrap());
        let path = path.to_str().unwrap().replace('\'', "''");
        rows.extend(entries(
            &db,
            &format!(
                "SELECT stream,event_time,since,value,text,NULL::BIGINT FROM read_parquet('{path}')"
            ),
        ));
        count += 1;
    }
    assert_eq!(count, physical.sealed_files);
    rows.sort_by_key(|r| (r.0, r.1));
    let (mut current, mut history) = (vec![], vec![]);
    for (time, datum, since, until) in model.versions(cut) {
        let item = (time, since, until, Some(value(datum)));
        match until {
            None => current.push(item),
            Some(end) if end > floor => history.push(item),
            _ => {}
        }
    }
    assert_eq!(rows, current, "settled rows at {cut}");
    assert_eq!(
        entries(
            &db,
            "SELECT stream,event_time,since,value,text,until FROM history ORDER BY event_time,since"
        ),
        history
    );
    let mut suffix = Vec::new();
    for epoch in cut + 1..=head {
        let visible = model.rows(epoch);
        for key in model.changed(epoch - 1, epoch).1 {
            let payload = visible.iter().find(|r| r.0 == key).map(|r| value(r.1));
            suffix.push((key, epoch, None, payload));
        }
    }
    assert_eq!(
        entries(
            &db,
            "SELECT stream,event_time,since,value,text,NULL::BIGINT FROM change_log ORDER BY since,event_time"
        ),
        suffix
    );
    assert_eq!(store.backlog().0, suffix.len() as u64);
    if floor > 0 {
        assert!(
            store
                .versions(floor - 1, None, Interval::ALL, None)
                .is_err()
        );
    }
    for q in floor..=head {
        check_retained(store, model, floor, q);
    }
}

/// Vary the settlement cut, floor, seal order and reopen points separately
/// from the writes. Force one rollback with a suffix and retry after reopen.
fn replay(seed: u64, age: Option<i64>) {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("store");
    let fail = Arc::new(AtomicBool::new(false));
    let armed = fail.clone();
    let options = Options {
        storage: StoragePolicy {
            partition_interval: 8,
            seal_after: age,
            ..Default::default()
        },
        hooks: Hooks::new(
            Arc::new(|| 8),
            Arc::new(move |phase| {
                if phase == "swap.log_deleted" && armed.swap(false, Ordering::SeqCst) {
                    return Err(std::io::Error::other("injected rollback"));
                }
                Ok(())
            }),
        ),
        ..Default::default()
    };
    let open = || DuckStore::open(&path, &options).unwrap();
    let mut store = open();
    let mut model = Oracle::default();
    let mut state = seed;
    let mut draw = |n: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 16) % n
    };
    let mut floor = 0;
    let mut cut = 0;
    let mut trace = hand_trace(0).to_vec();
    trace.extend(seeded_trace(seed, 5));
    let last = trace.len() as u64;
    for (i, ops) in trace.iter().enumerate() {
        let head = i as u64 + 1;
        publish(&store, &mut model, head, ops);
        if head == 3 || (head > 3 && draw(3) == 0) {
            floor += 1 + draw(head - floor);
            store.prune(floor).unwrap();
            inspect(&store, &model, floor, cut, head);
        }
        if head == 2 {
            continue;
        }
        let target = match head {
            1 => 1,
            3 => 2,
            q if q == last => q,
            _ => cut + draw(head - cut + 1),
        };
        if head == 3 {
            let generation = store.physical().unwrap().generation;
            fail.store(true, Ordering::SeqCst);
            assert!(store.settle(target).is_err());
            assert!(!fail.load(Ordering::SeqCst));
            assert_eq!(store.physical().unwrap().generation, generation);
            inspect(&store, &model, floor, cut, head);
            drop(store);
            store = open();
            inspect(&store, &model, floor, cut, head);
        }
        store.settle(target).unwrap();
        cut = target;
        inspect(&store, &model, floor, cut, head);
        let mut starts = [-8, 0, 8];
        starts.rotate_left(draw(3) as usize);
        for start in starts {
            if store
                .seal(StreamKind::Source, Interval::new(start, start + 8), true)
                .unwrap()
            {
                inspect(&store, &model, floor, cut, head);
            }
        }
        if head == 1 {
            assert_eq!(
                store.physical().unwrap().sealed_files,
                match age {
                    None => 0,
                    Some(0) => 2,
                    _ => 1,
                }
            );
        }
        if head == last || draw(4) == 0 {
            store.collect_retired().unwrap();
            drop(store);
            store = open();
            inspect(&store, &model, floor, cut, head);
        }
    }
}

#[test]
fn physical_rows_match_every_retained_snapshot() {
    // Bound trace length because we compare every retained epoch
    // after every transition. Scale coverage by varying the seed.
    for seed in profile().0 {
        for age in [None, Some(0), Some(8)] {
            eprintln!("physical start seed={seed} seal_after={age:?}");
            replay(seed, age);
            eprintln!("physical passed seed={seed} seal_after={age:?}");
        }
    }
}
