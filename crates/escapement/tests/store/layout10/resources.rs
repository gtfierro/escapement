//! Exercise the whole-epoch path when one correction rewrites a large
//! sealed group. Only fixture construction bypasses ordinary publication.
//! Run alone in a release test process so RSS has a meaningful scope.

use super::{
    Changes, DuckStore, Hooks, Interval, Options, Publication, StoragePolicy, Store, StreamId,
    StreamKind, Upkeep, Value, streams,
};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

const ROWS: i64 = 4_000_000;
const CORRECTED: i64 = 2_500_000;
const MIB: u64 = 1 << 20;

/// Both attempts have the same buffer manager and worker count. Only
/// the spill ceiling changes when reopening to retry the correction.
fn open(path: &Path, spill: u64, hooks: Hooks) -> DuckStore {
    let options = Options {
        memory_limit: Some(256 * MIB),
        spill_limit: Some(spill),
        staging_reserve: Some(64 * MIB),
        retention: None,
        storage: StoragePolicy {
            seal_after: Some(0),
            settlement_rows: 1_000_000,
            ..Default::default()
        },
        hooks,
        ..Default::default()
    };
    let store = DuckStore::open(path, &options).unwrap();
    store
        .connection()
        .unwrap()
        .execute_batch("SET threads=2")
        .unwrap();
    store
}

/// Use the public epoch catalog and generate the corresponding log with
/// SQL. Close immediately so the next owner reconstructs the backlog.
fn seed(store: DuckStore, epoch: u64, count: i64) {
    let names = streams(u32::from(epoch == 1));
    store
        .publish(
            epoch,
            &Publication::new(&names, &Changes::new(epoch - 1)).evaluating(epoch),
        )
        .unwrap();
    store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "INSERT INTO change_log
         SELECT 0, i, (3 - 2 * {epoch}) * (1 + (i * 48271) % 2147483647), NULL, {epoch}
         FROM range({count}) t(i)"
        ))
        .unwrap();
}

/// Cover every key in bounded reads. The old value ends exactly at Q2
/// for changed keys and remains live elsewhere, both before and after
/// settlement. Check the active revision independently of the log.
fn verify(store: &DuckStore, generation: u64, settled: u64) {
    let physical = store.physical().unwrap();
    assert_eq!(physical.generation, generation);
    assert_eq!(physical.settled, settled);
    assert_eq!(physical.sealed_files, 1);
    assert_eq!(
        store.backlog().0,
        if settled == 1 { CORRECTED as u64 } else { 0 }
    );
    for lo in (0..ROWS).step_by(100_000) {
        let hi = (lo + 100_000).min(ROWS);
        // Include both tails so an unexpected key outside the generated
        // domain fails the ordered comparison as well.
        let interval = Interval::new(
            if lo == 0 { Interval::ALL.start } else { lo },
            if hi == ROWS { Interval::ALL.end } else { hi },
        );
        let versions = store.versions(2, None, interval, None).unwrap();
        let mut rows = versions.iter();
        for t in lo..hi {
            let v = (1 + (t * 48271) % 2147483647) as f64;
            let mut expect = |value, since, until| {
                let row = rows.next().unwrap();
                assert_eq!(
                    (row.stream, row.time, row.since, row.until),
                    (StreamId(0), t, since, until)
                );
                assert_eq!(row.value, Value::Number(value));
            };
            expect(v, 1, (t < CORRECTED).then_some(2));
            if t < CORRECTED {
                expect(-v, 2, None);
            }
        }
        assert!(rows.next().is_none());
    }
}

/// DuckDB creates and unlinks spill files while the sampler is running.
fn bytes(dir: &Path) -> u64 {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(e) => panic!("cannot sample {}: {e}", dir.display()),
    };
    entries
        .map(|entry| match entry.unwrap().metadata() {
            Ok(m) => m.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => panic!("cannot sample {}: {e}", dir.display()),
        })
        .sum()
}

/// Report Linux process memory separately from DuckDB's buffer budget.
fn rss() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    Some(line.split_whitespace().nth(1)?.parse::<u64>().ok()? * 1024)
}

/// Poll the actual DuckDB spill directory. File hooks capture both
/// sides of the rename even if the private filename exists briefly.
fn attempt(path: &Path, spill: u64) -> (DuckStore, escapement::series::Result<bool>) {
    let staging = path.join("staging");
    let segments = path.join("segments/sources");
    let old = bytes(&segments);
    let synced = Arc::new(AtomicU64::default());
    let renamed = Arc::new(AtomicU64::default());
    let hooks = Hooks::new(Arc::new(|| 1), {
        let synced = synced.clone();
        let renamed = renamed.clone();
        Arc::new(move |phase| {
            match phase {
                "stage.synced" => synced.store(bytes(&staging), Ordering::Relaxed),
                "stage.renamed" => renamed.store(bytes(&segments) - old, Ordering::Relaxed),
                _ => {}
            }
            Ok(())
        })
    });
    let store = open(path, spill, hooks);
    let tmp: String = store
        .connection()
        .unwrap()
        .query_row("SELECT current_setting('temp_directory')", [], |row| {
            row.get(0)
        })
        .unwrap();
    let start = Instant::now();
    let (result, (peak_spill, peak_rss)) = std::thread::scope(|scope| {
        // Dropping the sender also stops the sampler on panic, before
        // the thread scope waits for its workers to join.
        let (done, stop) = mpsc::channel::<()>();
        let sampler = scope.spawn(move || {
            let mut peaks = (0, None);
            loop {
                peaks.0 = peaks.0.max(bytes(Path::new(&tmp)));
                peaks.1 = peaks.1.max(rss());
                if !matches!(
                    stop.recv_timeout(Duration::from_millis(5)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
            }
            peaks
        });
        let result = store.maintain_once(2, true);
        drop(done);
        (result, sampler.join().unwrap())
    });
    let staged = synced.load(Ordering::Relaxed);
    let installed = renamed.load(Ordering::Relaxed);
    eprintln!(
        "spill_limit={spill} peak_spill={peak_spill} peak_rss={peak_rss:?} old={old} staged={staged} renamed={installed} elapsed={:?} result={result:?}",
        start.elapsed()
    );
    if matches!(result, Ok(true)) {
        assert!(peak_spill > 0);
        assert!(staged > 0);
        assert_eq!(staged, installed);
        assert_eq!(store.physical().unwrap().upkeep.parquet_bytes, installed);
    }
    (store, result)
}

#[test]
#[ignore = "4M rows, 2.5M corrections, requires isolated scratch space"]
fn oversized_sealed_correction_retries_after_spill_limit() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path();
    let roomy = 2048 * MIB;
    let normal = || open(path, roomy, Hooks::default());
    seed(normal(), 1, ROWS);
    let store = normal();
    store.settle(1).unwrap();
    let span = StoragePolicy::default().span(0).unwrap();
    assert!(store.seal(StreamKind::Source, span, true).unwrap());
    let sealed = store.physical().unwrap();
    assert_eq!(sealed.upkeep.max_group_rows, ROWS as u64);
    let generation = sealed.generation;
    seed(store, 2, CORRECTED);
    verify(&normal(), generation, 1);

    let (store, failed) = attempt(path, MIB);
    let error = failed.unwrap_err().to_string();
    assert!(error.contains("max_temp_directory_size"), "{error}");
    verify(&store, generation, 1);
    drop(store);
    verify(&normal(), generation, 1);

    let (store, retry) = attempt(path, roomy);
    assert!(retry.unwrap());
    let stats = store.physical().unwrap().upkeep;
    assert_eq!(stats.cuts, 1);
    assert_eq!(stats.swaps, 1);
    assert_eq!(stats.max_swap_bytes, stats.parquet_bytes);
    assert_eq!(stats.max_cut_rows, CORRECTED as u64);
    assert_eq!(stats.settled_rows, CORRECTED as u64);
    assert_eq!(stats.parquet_rows, ROWS as u64);
    verify(&store, generation + 1, 2);
    drop(store);
    verify(&normal(), generation + 1, 2);
    assert_eq!(fs::read_dir(path.join("staging")).unwrap().count(), 0);
    assert_eq!(
        fs::read_dir(path.join("segments/sources")).unwrap().count(),
        1
    );
}
