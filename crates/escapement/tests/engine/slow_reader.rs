//! A stalled leased reader releases its physical transaction. The next
//! query must reconstruct the same logical epoch from another generation.

use crate::common::fixture::{Raising, activate, executors, put, sums, write};
use crate::common::{decode, settings};
use escapement::series::{Value, Values};
use escapement::store::{DuckStore, Hooks, Options};
use escapement::{Engine, Range, Read};
use std::sync::{Arc, mpsc};
use std::time::Duration;

const N: i64 = 16_000;

/// Put one number per window. The two result streams then agree exactly
/// even after the active epoch changes and the original files disappear.
fn fixture() -> (tempfile::TempDir, Engine, mpsc::Receiver<()>) {
    let directory = tempfile::tempdir().unwrap();
    let (pause, paused) = mpsc::channel();
    let mut options = Options {
        retention: None,
        hooks: Hooks::new(
            Arc::new(|| 1_000_000_000_000_000_000),
            Arc::new(move |phase| {
                if phase == "stream.paused" {
                    pause.send(()).unwrap();
                }
                Ok(())
            }),
        ),
        ..Options::default()
    };
    options.storage.seal_after = Some(1);
    let store = Arc::new(DuckStore::open(directory.path(), &options).unwrap());
    let mut config = settings(true);
    config.max_request_rows = N as usize;
    config.batch_rows = 1024;
    config.repair.row_budget = 100_000;
    let engine = Engine::open(store, executors(&Raising::default()), config).unwrap();
    write(
        &engine,
        "source",
        (0..N).map(|i| put("src", i * 10, i as f64)).collect(),
    );
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    engine.flush().unwrap();
    assert!(engine.status().sealed_files >= 2);
    (directory, engine, paused)
}

#[test]
fn resumes_at_the_next_key_after_replacement() {
    for (names, descending) in [
        (&["src"][..], false),
        (&["out"][..], true),
        (&["src", "out", "src"][..], false),
        (&["src", "out"][..], true),
    ] {
        let (_directory, engine, paused) = fixture();
        let original = engine.snapshot();
        let epoch = original.epoch();
        let mut batches = original
            .read(&Read {
                streams: names,
                range: Range::new(10, (N - 1) * 10),
                limit: None,
                newest_first: descending,
                values: Some(Values::Number),
            })
            .unwrap();
        drop(original);
        let mut rows = decode(&batches.next().unwrap().unwrap());
        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        write(
            &engine,
            "correct",
            vec![put("src", 10, -1.), put("src", (N - 2) * 10, -1.)],
        );
        engine.step().unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.status().retired_files, 0);
        assert_eq!(engine.prune(engine.status().evaluated).unwrap(), epoch);
        // Pause again after crossing the stream boundary. A resume that
        // scans all the original ids would now replay the completed one.
        if names.len() > 1 {
            while rows.len() < N as usize {
                rows.extend(decode(&batches.next().unwrap().unwrap()));
            }
            paused.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        for batch in batches {
            rows.extend(decode(&batch.unwrap()));
        }
        let mut expected = Vec::new();
        for name in ["out", "src"] {
            if names.contains(&name) {
                for i in 1..N - 1 {
                    let index = if descending { N - 1 - i } else { i };
                    expected.push((name.to_owned(), index * 10, Value::Number(index as f64)));
                }
            }
        }
        assert_eq!(rows.len(), expected.len());
        for (actual, wanted) in rows.iter().zip(expected) {
            assert_eq!(actual, &wanted);
        }
        assert!(engine.prune(engine.status().evaluated).unwrap() > epoch);
        engine.close(false).unwrap();
    }
}

#[test]
fn cancelling_a_paused_stream_joins_the_worker() {
    let (directory, engine, paused) = fixture();
    let mut batches = engine
        .snapshot()
        .read(&Read {
            streams: &["out"],
            range: Range::ALL,
            limit: None,
            newest_first: false,
            values: None,
        })
        .unwrap();
    batches.next().unwrap().unwrap();
    paused.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(batches);
    engine.close(false).unwrap();
    DuckStore::open(directory.path(), &Options::default()).unwrap();
}

/// Compare the same sorted scan with and without the leased reader policy
/// on a warm sealed stream. Run alone under the benchmark lock in release.
#[test]
#[ignore = "timing fixture"]
fn reader_throughput() {
    use escapement::geometry::Interval;
    use escapement::series::Store;
    use std::time::Instant;

    let directory = tempfile::tempdir().unwrap();
    let (pause, paused) = mpsc::channel();
    let mut options = Options {
        retention: None,
        hooks: Hooks::new(
            Arc::new(|| 1_000_000_000_000_000_000),
            Arc::new(move |phase| {
                if phase == "stream.paused" {
                    pause.send(()).unwrap();
                }
                Ok(())
            }),
        ),
        ..Options::default()
    };
    options.storage.seal_after = Some(1);
    let store = Arc::new(DuckStore::open(directory.path(), &options).unwrap());
    let mut config = settings(true);
    config.max_request_rows = 100_000;
    let engine = Engine::open(store.clone(), executors(&Raising::default()), config).unwrap();
    for i in 0..5 {
        write(
            &engine,
            &format!("batch{i}"),
            (100_000 * i..100_000 * (i + 1))
                .map(|t| put("src", t, t as f64))
                .collect(),
        );
        engine.step().unwrap();
    }
    engine.flush().unwrap();
    assert_eq!(engine.status().sealed_files, 1);
    let snapshot = engine.snapshot();
    let id = store.streams().unwrap().id("src").unwrap();
    for round in 0..=6 {
        for (i, (leased, stall)) in [(false, false), (true, false), (false, true), (true, true)]
            .into_iter()
            .cycle()
            .skip(round % 4)
            .take(4)
            .enumerate()
        {
            let started = Instant::now();
            let scan = if leased {
                DuckStore::leased_stream_range
            } else {
                DuckStore::stream_range
            };
            let mut pages = scan(
                &store,
                snapshot.epoch(),
                &[id],
                Interval::ALL,
                false,
                None,
                65_536,
            )
            .unwrap()
            .unwrap();
            let mut rows = 0;
            let mut wait = Duration::ZERO;
            for batch in &mut pages {
                let batch = batch.unwrap();
                for row in &batch {
                    assert_eq!(row.time, rows);
                    assert_eq!(row.value, Value::Number(rows as f64));
                    rows += 1;
                }
                if stall && wait.is_zero() {
                    let start = Instant::now();
                    std::thread::sleep(Duration::from_millis(400));
                    wait = start.elapsed();
                }
            }
            let elapsed = started.elapsed() - wait;
            assert_eq!(rows, 500_000);
            assert_eq!(paused.try_recv().is_ok(), leased && stall);
            eprintln!("scan,{round},{i},{leased},{stall},{}", elapsed.as_micros());
        }
    }
    drop(snapshot);
    engine.close(false).unwrap();
}
