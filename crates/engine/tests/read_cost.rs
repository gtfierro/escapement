//! Newest-reading measurements against the design's Cost table.

mod common;

use common::{Backend, settings};
use escapement_engine::{Range, Read};
use escapement_series::{Edge, End, Interval, StreamId};
use escapement_store::DAY;
use escapement_store::fixture::{Shape, load, show};
use std::hint::black_box;
use std::time::{Duration, Instant};

fn median(mut call: impl FnMut()) -> Duration {
    for _ in 0..3 {
        call();
    }
    let mut elapsed = Vec::with_capacity(20);
    for _ in 0..20 {
        let start = Instant::now();
        call();
        elapsed.push(start.elapsed());
    }
    elapsed.sort_unstable();
    elapsed[elapsed.len() / 2]
}

#[test]
#[ignore = "loads the 14.5-million-reading Benicia fixture"]
fn newest_readings_at_benicia_scale() {
    let backend = Backend::duckdb();
    let store = backend.store();
    let shape = Shape::default();
    println!("fixture loaded in {}", show(load(&*store, &shape).unwrap()));
    let engine = backend.engine(settings(true));
    let snapshot = engine.snapshot();
    let names: Vec<_> = (0..shape.streams).map(|s| shape.name(s)).collect();
    let names: Vec<_> = names.iter().map(String::as_str).collect();

    for (label, range, limit) in [
        (
            "newest reading per stream, one day",
            Range::new(shape.end() - DAY, shape.end()),
            1,
        ),
        ("newest three per stream, unbounded", Range::ALL, 3),
    ] {
        let read = Read {
            streams: &names,
            range,
            limit: Some(limit),
            newest_first: true,
            values: None,
        };
        let interval = range.interval();
        let edges: Vec<_> = (0..shape.streams)
            .map(|s| Edge {
                stream: StreamId(s),
                interval,
                limit: limit as u64,
                end: End::Newest,
            })
            .collect();
        let engine_time = median(|| {
            let rows: usize = snapshot
                .read(black_box(&read))
                .unwrap()
                .map(|batch| black_box(batch.unwrap()).num_rows())
                .sum();
            assert_eq!(rows, names.len() * limit);
        });
        let edges_time = median(|| {
            let rows = black_box(store.edges(snapshot.epoch(), &edges).unwrap()).num_rows();
            assert_eq!(rows, names.len() * limit);
        });
        println!(
            "{label}: engine {}, Store::edges {}",
            show(engine_time),
            show(edges_time)
        );
        if interval != Interval::ALL {
            let requests: Vec<_> = edges.iter().map(|e| (e.stream, e.interval)).collect();
            let range_time = median(|| {
                let rows = black_box(store.range(snapshot.epoch(), &requests).unwrap()).num_rows();
                assert_eq!(rows, names.len() * 1440);
            });
            println!("Store::range for the same day: {}", show(range_time));
        }
    }
}
