//! TimescaleDB with compressed chunks: corrections of one key, of a
//! scattered handful, of a day and of ninety days of one stream; a range
//! delete; a duplicate key refused. Skipped unless ESCAPEMENT_TEST_TIMESCALE
//! names a database.
//!
//! Two streams, one reading a minute for 100 days, in weekly chunks. Before
//! each case every chunk but the newest is compressed. After each case the
//! store must agree with the reference both as the publication left it and
//! once its chunks are compressed again.

#![cfg(feature = "postgres")]

mod common;

use common::{Pg, timescale};
use escapement_series::batch::{readings_rows, versions_rows};
use escapement_series::contract::Fixture;
use escapement_series::view::apply_and_publish;
use escapement_series::{
    Changes, Error, Interval, MemoryStore, Op, Store, StreamId, StreamInfo, StreamKind, Value,
};
use escapement_store::Options;

const MINUTE: i64 = 60_000_000_000;
const DAY: i64 = 1440 * MINUTE;
/// 2023-11-14, midnight, in nanoseconds.
const T0: i64 = 1_699_920_000 * 1_000_000_000;
const DAYS: i64 = 100;

fn at(day: i64, minute: i64) -> i64 {
    T0 + day * DAY + minute * MINUTE
}

fn streams() -> Vec<StreamInfo> {
    (0..2)
        .map(|i| StreamInfo {
            id: StreamId(i),
            name: format!("s{i}"),
            kind: StreamKind::Source,
        })
        .collect()
}

fn puts(stream: u32, days: std::ops::Range<i64>, value: impl Fn(i64) -> f64) -> Vec<Op> {
    days.flat_map(|d| (0..1440).map(move |m| (d, m)))
        .map(|(d, m)| {
            let time = at(d, m);
            Op::Put {
                stream: StreamId(stream),
                time,
                value: Value::Number(value(time)),
            }
        })
        .collect()
}

struct Case {
    store: Pg,
    reference: MemoryStore,
}

impl Case {
    fn publish(&self, ops: &[Op]) {
        apply_and_publish(self.store.store(), &[], ops).unwrap();
        apply_and_publish(&self.reference, &[], ops).unwrap();
    }

    fn compressed_chunks(&self) -> i64 {
        self.store
            .client()
            .query_one(
                "SELECT count(*) FROM timescaledb_information.chunks
                 WHERE hypertable_schema = $1 AND is_compressed",
                &[&self.store.schema()],
            )
            .unwrap()
            .get(0)
    }

    /// The whole store as of the last epoch and the one before, and the
    /// last epoch's feed, against the reference.
    fn check(&self, what: &str) {
        let store = self.store.store();
        let p = store.published().unwrap();
        assert_eq!(p, self.reference.published().unwrap());
        let all = [(StreamId(0), Interval::ALL), (StreamId(1), Interval::ALL)];
        for epoch in [p - 1, p] {
            assert!(
                readings_rows(&store.range(epoch, &all).unwrap()).unwrap()
                    == readings_rows(&self.reference.range(epoch, &all).unwrap()).unwrap(),
                "{what}: the readings as of epoch {epoch} differ"
            );
        }
        let feed = |s: &dyn Store| {
            versions_rows(&s.versions(p, None, Interval::ALL, Some(p - 1)).unwrap()).unwrap()
        };
        assert!(
            feed(store) == feed(&self.reference),
            "{what}: the feed of epoch {p} differs"
        );
    }

    /// Runs `ops` as one epoch on compressed chunks and checks it.
    fn correct(&self, what: &str, ops: &[Op]) {
        self.store.compress_closed_chunks();
        assert!(self.compressed_chunks() > 0);
        let started = std::time::Instant::now();
        self.publish(ops);
        eprintln!("{what}: {} keys in {:?}", ops.len(), started.elapsed());
        self.check(what);
        self.store.compress_closed_chunks();
        self.check(&format!("{what}, recompressed"));
    }
}

#[test]
fn corrections_on_compressed_chunks() {
    let Some(server) = timescale() else {
        eprintln!(
            "corrections_on_compressed_chunks: skipped, ESCAPEMENT_TEST_TIMESCALE is not set"
        );
        return;
    };
    let case = Case {
        store: Pg::new(
            server,
            Options {
                chunk_interval: 7 * DAY,
                compress_after: None,
                ..Options::default()
            },
        ),
        reference: MemoryStore::new(),
    };
    apply_and_publish(case.store.store(), &streams(), &[]).unwrap();
    apply_and_publish(&case.reference, &streams(), &[]).unwrap();
    // Loaded ten days an epoch.
    for start in (0..DAYS).step_by(10) {
        let mut ops = puts(0, start..start + 10, |t| (t / MINUTE % 1000) as f64);
        ops.extend(puts(1, start..start + 10, |t| (t / MINUTE % 7) as f64));
        case.publish(&ops);
    }

    case.correct(
        "one key",
        &[Op::Put {
            stream: StreamId(0),
            time: at(50, 600),
            value: Value::Number(-1.0),
        }],
    );

    let scattered: Vec<Op> = [3, 17, 40, 41, 66, 80, 95]
        .iter()
        .enumerate()
        .map(|(i, &d)| Op::Put {
            stream: StreamId(1),
            time: at(d, 37 * i as i64),
            value: Value::text("corrected"),
        })
        .collect();
    case.correct("a scattered handful", &scattered);

    case.correct(
        "a day of one stream",
        &puts(0, 20..21, |t| (t / MINUTE % 1000) as f64 + 0.5),
    );

    case.correct(
        "ninety days of one stream",
        &puts(1, 5..95, |t| (t / MINUTE % 11) as f64 + 0.25),
    );

    case.correct(
        "a range delete",
        &[Op::Delete {
            stream: StreamId(0),
            interval: Interval::new(at(60, 0), at(62, 0)),
        }],
    );

    // A duplicate key: an epoch that claims an existing reading is absent
    // is refused, and so is a plain insert of an existing key.
    case.store.compress_closed_chunks();
    let p = case.store.store().published().unwrap();
    let existing = at(30, 15);
    let mut lying = Changes::new(p);
    lying
        .apply_rows(
            &[Op::Put {
                stream: StreamId(0),
                time: existing,
                value: Value::Number(2.0),
            }],
            &[],
        )
        .unwrap();
    assert!(matches!(
        case.store.store().publish(p + 1, &[], &lying),
        Err(Error::Conflict(_))
    ));
    let inserted = case.store.client().execute(
        "INSERT INTO readings VALUES (0, $1, 2.0, NULL, 1)",
        &[&existing],
    );
    let error = inserted.expect_err("a duplicate key in a compressed chunk is refused");
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::UNIQUE_VIOLATION),
        "{error}"
    );
    assert_eq!(case.store.store().published().unwrap(), p);
    case.check("after the refused duplicates");
}

/// With `compress_after`, publication compresses the chunks that have
/// become due, and recompresses partly compressed ones at most once an
/// hour; TimescaleDB runs no policy.
#[test]
fn publication_compresses_due_chunks() {
    let Some(server) = timescale() else {
        eprintln!(
            "publication_compresses_due_chunks: skipped, ESCAPEMENT_TEST_TIMESCALE is not set"
        );
        return;
    };
    // Chunks that end by day 14 are due.
    let clock = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let horizon = at(14, 0);
    let case = Case {
        store: Pg::new(
            server,
            Options {
                chunk_interval: 7 * DAY,
                compress_after: Some(clock - horizon),
                ..Options::default()
            },
        ),
        reference: MemoryStore::new(),
    };
    let jobs: i64 = case
        .store
        .client()
        .query_one(
            "SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_schema = $1",
            &[&case.store.schema()],
        )
        .unwrap()
        .get(0);
    assert_eq!(jobs, 0, "no TimescaleDB job");
    // (start, end, compressed, partial) of every chunk of both tables.
    let chunks = || -> Vec<(i64, i64, bool, bool)> {
        case.store
            .client()
            .query(
                "SELECT range_start_integer, range_end_integer,
                        _timescaledb_functions.chunk_status(
                            format('%I.%I', chunk_schema, chunk_name)::regclass)
                 FROM timescaledb_information.chunks WHERE hypertable_schema = $1",
                &[&case.store.schema()],
            )
            .unwrap()
            .iter()
            .map(|r| {
                let status: i32 = r.get(2);
                (r.get(0), r.get(1), status & 1 != 0, status & 8 != 0)
            })
            .collect()
    };
    let put = |day: i64, value: f64| Op::Put {
        stream: StreamId(0),
        time: at(day, 100),
        value: Value::Number(value),
    };

    apply_and_publish(case.store.store(), &streams(), &[]).unwrap();
    apply_and_publish(&case.reference, &streams(), &[]).unwrap();
    case.publish(&puts(0, 0..28, |t| (t / MINUTE % 1000) as f64));
    assert!(chunks().iter().all(|c| !c.2), "nothing compressed yet");
    // The next publication compresses the due chunks, and only those.
    case.publish(&[put(28, 1.0)]);
    let after = chunks();
    assert!(after.iter().any(|c| c.2));
    for &(start, end, compressed, partial) in &after {
        assert_eq!(compressed, end <= horizon, "chunk [{start}, {end})");
        assert!(!partial);
    }
    case.check("due chunks compressed");

    // A correction leaves its chunk partly compressed; the next publication
    // recompresses it.
    let partial = |day: i64| {
        let time = at(day, 100);
        chunks()
            .iter()
            .filter(|c| c.0 <= time && time < c.1)
            .any(|c| c.3)
    };
    case.publish(&[put(3, -1.0)]);
    assert!(partial(3));
    case.check("a correction in a compressed chunk");
    case.publish(&[put(28, 2.0)]);
    assert!(!partial(3), "recompressed");
    case.check("recompressed");

    // Within the hour, a partly compressed chunk waits.
    case.publish(&[put(4, -1.0)]);
    case.publish(&[put(28, 3.0)]);
    assert!(partial(4), "recompressed at most once an hour");
    case.check("partly compressed");
    // Explicit compression does not wait.
    assert!(case.store.pg().compress(horizon).unwrap() > 0);
    assert!(!partial(4));
    case.check("compressed explicitly");
}

/// Reads while publications correct readings in compressed chunks. Each
/// epoch replaces one reading, so every read must count the same.
#[test]
fn reads_during_corrections_of_compressed_chunks() {
    let Some(server) = timescale() else {
        eprintln!(
            "reads_during_corrections_of_compressed_chunks: skipped, ESCAPEMENT_TEST_TIMESCALE is not set"
        );
        return;
    };
    let fixture = Pg::new(
        server,
        Options {
            chunk_interval: 7 * DAY,
            compress_after: None,
            ..Options::default()
        },
    );
    let store = fixture.store();
    apply_and_publish(
        store,
        &streams(),
        &puts(0, 0..28, |t| (t / MINUTE % 1000) as f64),
    )
    .unwrap();
    apply_and_publish(store, &[], &puts(0, 28..29, |_| 0.0)).unwrap();
    fixture.compress_closed_chunks();
    let expected = 29 * 1440;
    let done = std::sync::atomic::AtomicBool::new(false);
    let wrong = std::sync::Mutex::new(Vec::new());
    let reads = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    let p = store.published().unwrap();
                    let n = store
                        .range(p, &[(StreamId(0), Interval::ALL)])
                        .unwrap()
                        .num_rows();
                    reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if n != expected {
                        wrong.lock().unwrap().push((p, n));
                    }
                }
            });
        }
        for i in 0..200i64 {
            // A different batch each time: batches hold 1000 readings.
            let time = at(i % 21, (i * 997) % 1440);
            apply_and_publish(
                store,
                &[],
                &[Op::Put {
                    stream: StreamId(0),
                    time,
                    value: Value::Number(-(i as f64) - 1.0),
                }],
            )
            .unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Release);
    });
    let wrong = wrong.into_inner().unwrap();
    eprintln!(
        "{} reads, {} wrong, for example {:?}",
        reads.into_inner(),
        wrong.len(),
        &wrong[..wrong.len().min(5)]
    );
    assert!(
        wrong.is_empty(),
        "reads missed rows while publications corrected compressed chunks"
    );
}
