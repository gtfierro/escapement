//! Measures the stores on a fixture shaped like the Benicia plant: 112
//! streams, one reading a minute, 90 days, loaded one epoch a day, then 60
//! live epochs of 224 rows each, half of them revisions. Then plan
//! activation, with a plan shaped like Benicia's: 300 instances of 10
//! templates, each reading 3 streams.
//!
//! ```text
//! escapement-store-bench [--duckdb] [--postgres URL] [--timescale URL]
//!                        [--streams N] [--days N] [--no-compression-run]
//! ```
//!
//! Each backend gets a new DuckDB file in the temporary directory, or a new
//! schema, removed at the end. Times are medians of repeated runs after one
//! warm-up run.

#![forbid(unsafe_code)]

use escapement_series::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
    Window, compare,
};
use escapement_series::view::{self, View};
use escapement_series::{
    Changes, Epoch, Interval, LatestRequest, NewStream, Op, Publication, Result, Store, StreamId,
    StreamInfo, StreamKind, Value,
};
use escapement_store::{DAY, DuckStore, Options};
use std::time::{Duration, Instant};

const MINUTE: i64 = 60_000_000_000;
/// 2024-01-01, midnight, in nanoseconds.
const T0: i64 = 1_704_067_200 * 1_000_000_000;
const LIVE: u64 = 60;

#[derive(Clone)]
struct Shape {
    streams: u32,
    days: i64,
}

impl Shape {
    fn end(&self) -> i64 {
        T0 + self.days * DAY
    }

    /// The time the live epochs reach.
    fn now(&self) -> i64 {
        self.end() + LIVE as i64 * MINUTE
    }

    /// Stream `n`, or another when the fixture has fewer streams.
    fn stream(&self, n: u32) -> StreamId {
        StreamId(n % self.streams)
    }

    /// The day the reads and corrections of one day use: day 45 of 90.
    fn mid(&self) -> i64 {
        self.days / 2
    }
}

fn value(stream: u32, time: i64) -> f64 {
    ((stream as i64 * 31 + time / MINUTE) % 1000) as f64 / 10.0
}

fn day_of(stream: u32, day: i64, offset: f64) -> Vec<Op> {
    (0..1440)
        .map(|m| {
            let time = T0 + day * DAY + m * MINUTE;
            Op::Put {
                stream: StreamId(stream),
                time,
                value: Value::Number(value(stream, time) + offset),
            }
        })
        .collect()
}

/// Rows of one measurement table: the operation and a figure for each
/// backend.
#[derive(Default)]
struct Report {
    rows: Vec<(String, Vec<(String, String)>)>,
    notes: Vec<String>,
}

impl Report {
    fn put(&mut self, operation: &str, backend: &str, figure: String) {
        println!("  {operation:<58} {figure}");
        let i = match self.rows.iter().position(|(o, _)| o == operation) {
            Some(i) => i,
            None => {
                self.rows.push((operation.to_owned(), Vec::new()));
                self.rows.len() - 1
            }
        };
        self.rows[i].1.push((backend.to_owned(), figure));
    }

    fn note(&mut self, backend: &str, note: String) {
        println!("  note: {note}");
        self.notes.push(format!("{backend}: {note}"));
    }

    fn print(&self, backends: &[&str]) {
        println!();
        print!("| Operation |");
        for b in backends {
            print!(" {b} |");
        }
        println!();
        print!("| --- |");
        for _ in backends {
            print!(" ---: |");
        }
        println!();
        for (operation, figures) in &self.rows {
            print!("| {operation} |");
            for b in backends {
                let f = figures
                    .iter()
                    .find(|(x, _)| x == b)
                    .map_or("", |(_, f)| f.as_str());
                print!(" {f} |");
            }
            println!();
        }
        println!();
        for note in &self.notes {
            println!("- {note}");
        }
    }
}

fn show(d: Duration) -> String {
    let ms = d.as_secs_f64() * 1000.0;
    if ms >= 1000.0 {
        format!("{:.2} s", ms / 1000.0)
    } else if ms >= 10.0 {
        format!("{ms:.0} ms")
    } else {
        format!("{ms:.2} ms")
    }
}

/// The median of `runs` timed runs of `f`, after one warm-up run.
fn median<T>(runs: usize, mut f: impl FnMut() -> Result<T>) -> Result<Duration> {
    f()?;
    let mut times = Vec::with_capacity(runs);
    for _ in 0..runs {
        let started = Instant::now();
        std::hint::black_box(f()?);
        times.push(started.elapsed());
    }
    times.sort();
    Ok(times[times.len() / 2])
}

/// Applies `ops` to the published epoch and publishes them, returning the
/// time spent building the changes and the time spent publishing.
fn publish(store: &dyn Store, streams: &[NewStream], ops: &[Op]) -> Result<(Duration, Duration)> {
    let p = store.published()?;
    let mut changes = Changes::new(p);
    let started = Instant::now();
    view::apply(store, &mut changes, ops)?;
    let applied = started.elapsed();
    let started = Instant::now();
    store.publish(p + 1, &Publication::new(streams, &changes))?;
    Ok((applied, started.elapsed()))
}

/// The streams, then one epoch a day of fresh readings. Fresh readings need
/// no read of the store, so the changes are built directly.
fn load(store: &dyn Store, shape: &Shape) -> Result<Duration> {
    let started = Instant::now();
    let streams: Vec<StreamInfo> = (0..shape.streams)
        .map(|i| StreamInfo {
            id: StreamId(i),
            name: format!("s{i}"),
            kind: StreamKind::Source,
        })
        .collect();
    let p = store.published()?;
    store.publish(p + 1, &Publication::new(&streams, &Changes::new(p)))?;
    for day in 0..shape.days {
        let ops: Vec<Op> = (0..shape.streams)
            .flat_map(|s| day_of(s, day, 0.0))
            .collect();
        let p = store.published()?;
        let mut changes = Changes::new(p);
        changes.apply_rows(&ops, &[])?;
        store.publish(p + 1, &Publication::new(&[], &changes))?;
        if (day + 1) % 10 == 0 {
            println!("  loaded {} days in {}", day + 1, show(started.elapsed()));
        }
    }
    Ok(started.elapsed())
}

/// Sixty live epochs: each minute's new readings, and a revision of the
/// minute before. Returns the median and the slowest publication.
fn live(store: &dyn Store, shape: &Shape, start: i64, epochs: u64) -> Result<Vec<Duration>> {
    let mut times = Vec::new();
    for k in 0..epochs as i64 {
        let time = start + k * MINUTE;
        let mut ops = Vec::new();
        for s in 0..shape.streams {
            ops.push(Op::Put {
                stream: StreamId(s),
                time,
                value: Value::Number(value(s, time)),
            });
            ops.push(Op::Put {
                stream: StreamId(s),
                time: time - MINUTE,
                value: Value::Number(value(s, time - MINUTE) + 0.5),
            });
        }
        times.push(publish(store, &[], &ops)?.1);
    }
    Ok(times)
}

fn summary(mut times: Vec<Duration>) -> String {
    if times.is_empty() {
        return "-".to_owned();
    }
    times.sort();
    format!(
        "{} (slowest {})",
        show(times[times.len() / 2]),
        show(*times.last().unwrap())
    )
}

/// A plan shaped like Benicia's: 10 templates of 30 instances, each
/// instance reading 3 source streams and owning one series.
fn benicia_plan(shape: &Shape) -> Plan {
    let mut plan = Plan::default();
    for t in 0..10 {
        let template = format!("app{t}");
        plan.templates.insert(
            template.clone(),
            Template {
                function: Function {
                    module: format!("apps/app{t}.py"),
                    name: "compute".into(),
                    digest: format!("{t:064x}"),
                    mode: Mode::PerWindow,
                },
                window: Window::buckets(T0, 15 * MINUTE).expect("a window"),
                roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
                ports: ["out".to_string()].into(),
                freshness: Freshness::Synchronous,
                annotations: object(&[
                    ("app", Json::from(template.clone())),
                    ("version", Json::from(3)),
                ]),
            },
        );
        for k in 0..30 {
            let id = InstanceId::new(&template, format!("group{k}"));
            plan.instances.insert(
                id.clone(),
                Instance {
                    parameters: match object(&[
                        ("threshold", Json::from(0.5)),
                        ("unit", Json::from("degC")),
                    ]) {
                        Json::Object(o) => o,
                        _ => unreachable!(),
                    },
                    outputs: [("out".to_string(), format!("derived:{template}/group{k}"))].into(),
                    annotations: object(&[("group", Json::from(k))]),
                },
            );
            for j in 0..3 {
                let n = (t * 30 + k) * 3 + j;
                let stream = format!("s{}", shape.stream(n).0);
                plan.bindings.insert(Binding::new(id.clone(), "x", stream));
            }
        }
    }
    plan
}

/// A JSON object of `fields`.
fn object(fields: &[(&str, Json)]) -> Json {
    Json::Object(
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

/// `plan` with instance `app0/group0`'s first binding ending at `at`, and
/// its stream bound to another group of `app0` from then: a sensor moving
/// between groups.
fn moved(plan: &Plan, at: i64) -> Plan {
    let mut plan = plan.clone();
    let from = InstanceId::new("app0", "group0");
    let first = plan.bindings_of(&from).next().expect("bound").clone();
    plan.bindings.remove(&first);
    let stream = first.stream.clone();
    // Another group that does not read the stream already, as on a small
    // fixture one may. Without the first condition, `from` is found: its
    // binding of the stream was just removed.
    let to = plan
        .instances
        .keys()
        .find(|id| {
            id.template == "app0"
                && **id != from
                && plan.bindings_of(id).all(|b| b.stream != stream)
        })
        .expect("a group without the stream")
        .clone();
    plan.bindings
        .insert(first.during(Interval::new(i64::MIN, at)));
    plan.bindings
        .insert(Binding::new(to, "x", stream).during(Interval::new(at, i64::MAX)));
    plan
}

/// The plan rows activating `new` over `active` writes.
fn rows_written(active: &Plan, new: &Plan) -> usize {
    let c = compare(active, new);
    c.ended.len() + c.added.len()
}

/// Plan activation: validating and comparing in memory, activating into
/// a store with no plan, activating the same plan again, moving one sensor
/// between groups, and reading the plan back.
fn plans(store: &dyn Store, shape: &Shape, report: &mut Report, backend: &str) -> Result<()> {
    let plan = benicia_plan(shape);
    let invalid =
        |e: escapement_series::plan::Invalid| escapement_series::Error::Invalid(e.to_string());
    let active = store.plan(store.published()?)?;
    if backend == "DuckDB" {
        // Pure computation: the same on every backend.
        report.put(
            "Validate and compare a 300-instance plan, in memory",
            backend,
            show(median(20, || {
                plan.validate().map_err(invalid)?;
                Ok(compare(&active, &plan))
            })?),
        );
    }
    let started = Instant::now();
    let first = view::activate(store, &plan)?;
    report.put(
        "Activate it into a store with no plan",
        backend,
        format!(
            "{} ({} rows)",
            show(started.elapsed()),
            rows_written(&active, &plan)
        ),
    );
    assert_eq!(store.plan(first)?, plan);
    report.put(
        "Activate the same plan again",
        backend,
        format!(
            "{} ({} rows)",
            show(median(10, || view::activate(store, &plan))?),
            rows_written(&plan, &plan)
        ),
    );
    // Moving one sensor, back and forth: each activation ends a row and
    // adds two, or the reverse.
    let at = shape.end();
    let other = moved(&plan, at);
    let mut toggle = false;
    let took = median(10, || {
        toggle = !toggle;
        view::activate(store, if toggle { &other } else { &plan })
    })?;
    report.put(
        "Move one sensor between groups",
        backend,
        format!("{} ({} rows)", show(took), rows_written(&plan, &other)),
    );
    let latest = store.published()?;
    report.put(
        "`plan` at the latest epoch",
        backend,
        show(median(20, || store.plan(latest))?),
    );
    report.put(
        "`plan` at the first epoch with this plan",
        backend,
        show(median(20, || store.plan(first))?),
    );
    Ok(())
}

/// The reads of the measurement table.
fn reads(store: &dyn Store, shape: &Shape, report: &mut Report, backend: &str) -> Result<()> {
    let p = store.published()?;
    let day = |d: i64| Interval::new(T0 + d * DAY, T0 + (d + 1) * DAY);
    let one = [(shape.stream(7), day(shape.mid()))];
    let ten: Vec<_> = (0..10)
        .map(|s| (shape.stream(s * 11), day(shape.mid())))
        .collect();
    let all = [(shape.stream(7), Interval::new(T0, shape.end()))];
    let rows = |b: &escapement_series::RecordBatch| b.num_rows();
    report.put(
        "`range`: one stream, one day",
        backend,
        show(median(20, || store.range(p, &one).map(|b| rows(&b)))?),
    );
    report.put(
        "`range`: ten streams, one day",
        backend,
        show(median(20, || store.range(p, &ten).map(|b| rows(&b)))?),
    );
    report.put(
        "`range`: one stream, 90 days",
        backend,
        show(median(5, || store.range(p, &all).map(|b| rows(&b)))?),
    );
    // Thirty of the live minutes of this day were revised after epoch p - 30.
    let recent = [(
        shape.stream(7),
        Interval::new(shape.now() - DAY, shape.now()),
    )];
    report.put(
        "`range` at an earlier epoch: one stream, one day",
        backend,
        show(median(20, || {
            store.range(p - 30, &recent).map(|b| rows(&b))
        })?),
    );
    let at = shape.now();
    let latest_one = [LatestRequest::new(shape.stream(7), at)];
    report.put(
        "`latest`: one stream",
        backend,
        show(median(20, || {
            view::latest(store, &View::published(p), &latest_one).map(|b| rows(&b))
        })?),
    );
    let latest_all: Vec<LatestRequest> = (0..shape.streams)
        .map(|s| LatestRequest {
            max_age: Some(DAY),
            ..LatestRequest::new(StreamId(s), at)
        })
        .collect();
    report.put(
        "`latest`: every stream, looking back a day",
        backend,
        show(median(20, || {
            view::latest(store, &View::published(p), &latest_all).map(|b| rows(&b))
        })?),
    );
    report.put(
        "`extent`: every stream, one day",
        backend,
        show(median(20, || {
            store.extent(p, None, day(shape.mid())).map(|b| rows(&b))
        })?),
    );
    report.put(
        "`changed`: one stream, the last 60 epochs",
        backend,
        show(median(20, || {
            store.changed(&[shape.stream(7)], p - LIVE, p)
        })?),
    );
    report.put(
        "`changed`: one stream, every epoch",
        backend,
        show(median(5, || store.changed(&[shape.stream(7)], 0, p))?),
    );
    report.put(
        "`versions` after an epoch: the last 60 epochs",
        backend,
        show(median(10, || {
            store
                .versions(p, None, Interval::ALL, Some(p - LIVE))
                .map(|b| rows(&b))
        })?),
    );
    Ok(())
}

/// Replaces a day and then ninety days of one stream each, and reads the
/// replaced stream as of the epoch before.
fn corrections(
    store: &dyn Store,
    shape: &Shape,
    report: &mut Report,
    backend: &str,
) -> Result<Epoch> {
    let (applied, published) = publish(store, &[], &day_of(shape.stream(3).0, shape.mid(), 0.25))?;
    report.put("Replace one day of one stream", backend, show(published));
    report.note(
        backend,
        format!(
            "replacing one day: building the changes (reading the old values) took a further {}",
            show(applied)
        ),
    );
    let ops: Vec<Op> = (0..shape.days.min(90))
        .flat_map(|d| day_of(shape.stream(4).0, d, 0.25))
        .collect();
    let before = store.published()?;
    let (applied, published) = publish(store, &[], &ops)?;
    report.put("Replace 90 days of one stream", backend, show(published));
    report.note(
        backend,
        format!(
            "replacing 90 days: building the changes took a further {}",
            show(applied)
        ),
    );
    Ok(before)
}

/// A read of a replaced day as of the epoch before the replacement, which
/// finds every row in `history`.
fn replaced_read(store: &dyn Store, shape: &Shape, before: Epoch) -> Result<Duration> {
    let day = T0 + shape.mid() * DAY;
    let request = [(shape.stream(4), Interval::new(day, day + DAY))];
    let n = store.range(before, &request)?.num_rows();
    assert_eq!(n, 1440);
    median(20, || store.range(before, &request).map(|b| b.num_rows()))
}

fn duckdb(shape: &Shape, report: &mut Report) -> Result<()> {
    const B: &str = "DuckDB";
    println!("\n== {B}");
    let path = std::env::temp_dir().join(format!("escapement-bench-{}.duckdb", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let store = DuckStore::open(&path, &Options::default())?;
    let loaded = load(&store, shape)?;
    report.note(B, format!("loading took {}", show(loaded)));
    let conn = store.connection()?;
    conn.execute_batch("CHECKPOINT")
        .map_err(escapement_series::Error::backend)?;
    let size = std::fs::metadata(&path)
        .map_err(escapement_series::Error::backend)?
        .len();
    report.put(
        "Bytes per reading",
        B,
        format!(
            "{:.1}",
            size as f64 / (shape.streams as f64 * shape.days as f64 * 1440.0)
        ),
    );
    let times = live(&store, shape, shape.end(), LIVE)?;
    report.put(
        "Publish 224 rows, half of them revisions",
        B,
        summary(times),
    );
    reads(&store, shape, report, B)?;
    let before = corrections(&store, shape, report, B)?;
    report.put(
        "`range` of a replaced day as of the epoch before",
        B,
        show(replaced_read(&store, shape, before)?),
    );
    plans(&store, shape, report, B)?;
    drop(conn);
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("duckdb.wal"));
    Ok(())
}

#[cfg(feature = "postgres")]
mod pg {
    use super::*;
    use escapement_series::Error;
    use escapement_store::PostgresStore;
    use postgres::{Client, NoTls};

    pub struct Bench {
        pub url: String,
        pub schema: String,
        store: Option<PostgresStore>,
    }

    impl Bench {
        pub fn open(url: &str, options: Options) -> Result<Self> {
            let schema = format!("bench_{}", std::process::id());
            let mut client = Client::connect(url, NoTls).map_err(Error::backend)?;
            client
                .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                .map_err(Error::backend)?;
            let mut bench = Self {
                url: url.to_owned(),
                schema,
                store: None,
            };
            bench.reopen(options)?;
            Ok(bench)
        }

        pub fn store(&self) -> &PostgresStore {
            self.store.as_ref().expect("open")
        }

        /// Closes the store and opens it again with `options`.
        pub fn reopen(&mut self, options: Options) -> Result<()> {
            self.store = None;
            self.store = Some(PostgresStore::open(
                &self.url,
                &Options {
                    schema: Some(self.schema.clone()),
                    ..options
                },
            )?);
            Ok(())
        }

        pub fn client(&self) -> Result<Client> {
            let mut client = Client::connect(&self.url, NoTls).map_err(Error::backend)?;
            client
                .batch_execute(&format!("SET search_path TO {}, public", self.schema))
                .map_err(Error::backend)?;
            Ok(client)
        }

        /// VACUUM cannot run in the implicit transaction of a multi-statement
        /// batch.
        pub fn vacuum(&self) -> Result<()> {
            let mut client = self.client()?;
            for table in ["readings", "history"] {
                client
                    .batch_execute(&format!("VACUUM ANALYZE {table}"))
                    .map_err(Error::backend)?;
            }
            Ok(())
        }

        pub fn exec(&self, statements: &str) -> Result<()> {
            self.client()?
                .batch_execute(statements)
                .map_err(Error::backend)
        }

        fn bytes(&self) -> Result<i64> {
            let query = if self.store().timescale() {
                "SELECT (hypertable_size('readings') + hypertable_size('history'))::bigint"
            } else {
                "SELECT (pg_total_relation_size('readings') + pg_total_relation_size('history'))::bigint"
            };
            Ok(self
                .client()?
                .query_one(query, &[])
                .map_err(Error::backend)?
                .get(0))
        }

        /// Compresses every chunk but the newest of each table.
        fn compress(&self) -> Result<Duration> {
            let newest: Option<i64> = self
                .client()?
                .query_one(
                    "SELECT max(range_start_integer) FROM timescaledb_information.chunks
                     WHERE hypertable_schema = $1",
                    &[&self.schema],
                )
                .map_err(Error::backend)?
                .get(0);
            let started = Instant::now();
            if let Some(newest) = newest {
                self.store().compress(newest)?;
            }
            Ok(started.elapsed())
        }
    }

    impl Drop for Bench {
        fn drop(&mut self) {
            if let Ok(mut c) = Client::connect(&self.url, NoTls) {
                let _ = c.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.schema));
            }
        }
    }

    pub fn run(url: &str, timescale: bool, shape: &Shape, report: &mut Report) -> Result<()> {
        let b = if timescale {
            "TimescaleDB, compressed"
        } else {
            "PostgreSQL"
        };
        println!("\n== {b}");
        let bench = Bench::open(
            url,
            Options {
                compress_after: None,
                ..Options::default()
            },
        )?;
        if bench.store().timescale() != timescale {
            return Err(Error::Invalid(format!(
                "{url} {} TimescaleDB",
                if timescale { "lacks" } else { "has" }
            )));
        }
        let store: &dyn Store = bench.store();
        let loaded = load(store, shape)?;
        report.note(b, format!("loading took {}", show(loaded)));
        if timescale {
            report.note(
                b,
                format!(
                    "compressing the closed chunks took {}",
                    show(bench.compress()?)
                ),
            );
        }
        bench.vacuum()?;
        report.put(
            "Bytes per reading",
            b,
            format!(
                "{:.1}",
                bench.bytes()? as f64 / (shape.streams as f64 * shape.days as f64 * 1440.0)
            ),
        );
        let times = live(store, shape, shape.end(), LIVE)?;
        report.put(
            "Publish 224 rows, half of them revisions",
            b,
            summary(times),
        );
        bench.exec("ANALYZE readings; ANALYZE history")?;
        reads(store, shape, report, b)?;

        let p = store.published()?;
        let feed = || {
            store
                .versions(p, None, Interval::ALL, Some(p - LIVE))
                .map(|x| x.num_rows())
        };
        if !timescale {
            // Open point: a BRIN index on readings (since) for the feed.
            bench.exec(
                "CREATE INDEX readings_since ON readings USING brin (since); ANALYZE readings",
            )?;
            report.put(
                "`versions` after an epoch, with a BRIN index on `since`",
                b,
                show(median(10, feed)?),
            );
            bench.exec("DROP INDEX readings_since")?;
        }

        let before = corrections(store, shape, report, b)?;
        if timescale {
            report.note(
                b,
                format!(
                    "recompressing after the corrections took {}",
                    show(bench.compress()?)
                ),
            );
        }
        bench.vacuum()?;
        report.put(
            "`range` of a replaced day as of the epoch before",
            b,
            show(replaced_read(store, shape, before)?),
        );
        if timescale {
            // Open point: does an index on history help on TimescaleDB?
            bench.exec(
                "CREATE INDEX history_key ON history (stream, event_time); ANALYZE history",
            )?;
            report.put(
                "`range` of a replaced day as of the epoch before, with an index on `history`",
                b,
                show(replaced_read(store, shape, before)?),
            );
            bench.exec("DROP INDEX history_key")?;
        } else {
            bench.exec("DROP INDEX history_key; ANALYZE history")?;
            report.put(
                "`range` of a replaced day as of the epoch before, without the index on `history`",
                b,
                show(replaced_read(store, shape, before)?),
            );
            bench.exec(
                "CREATE INDEX history_key ON history (stream, event_time); ANALYZE history",
            )?;
            // The feed again, now that corrections have reused space in old
            // pages.
            let p = store.published()?;
            let after = p - 2;
            let feed = || {
                store
                    .versions(p, None, Interval::ALL, Some(after))
                    .map(|x| x.num_rows())
            };
            let without = median(5, feed)?;
            bench.exec(
                "CREATE INDEX readings_since ON readings USING brin (since); ANALYZE readings",
            )?;
            let with = median(5, feed)?;
            let size: i64 = bench
                .client()?
                .query_one("SELECT pg_relation_size('readings_since')", &[])
                .map_err(Error::backend)?
                .get(0);
            report.note(
                b,
                format!(
                    "the feed of the two correction epochs after them: {} without a BRIN index on `since`, {} with one ({} KiB)",
                    show(without),
                    show(with),
                    size / 1024
                ),
            );
        }
        plans(store, shape, report, b)?;
        Ok(())
    }

    /// The store's own compression, while epochs publish and the store is
    /// read: first of chunks never compressed, then of chunks that
    /// corrections left partly compressed.
    pub fn compression(url: &str, shape: &Shape, report: &mut Report) -> Result<()> {
        const B: &str = "TimescaleDB, compressed";
        println!("\n== {B}: the store's compression");
        let mut bench = Bench::open(
            url,
            Options {
                compress_after: None,
                ..Options::default()
            },
        )?;
        load(bench.store(), shape)?;
        let quiet = live(bench.store(), shape, shape.end(), 20)?;
        let mut start = shape.end() + 20 * MINUTE;
        // As if the live epochs were now: chunks that ended a week before
        // are due.
        let clock = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| Error::Invalid(e.to_string()))?
            .as_nanos() as i64;
        bench.reopen(Options {
            compress_after: Some(clock - start + 7 * DAY),
            ..Options::default()
        })?;
        let store: &dyn Store = bench.store();

        for round in [
            "chunks never compressed",
            "chunks partly compressed by corrections",
        ] {
            if round.starts_with("chunks partly") {
                // A correction in every closed chunk.
                let ops: Vec<Op> = (0..shape.days)
                    .step_by(7)
                    .map(|d| Op::Put {
                        stream: shape.stream(9),
                        time: T0 + d * DAY + 77 * MINUTE,
                        value: Value::Number(-1.0),
                    })
                    .collect();
                let (_, took) = publish(store, &[], &ops)?;
                report.note(
                    B,
                    format!(
                        "a correction in every closed chunk, compressed, published in {}",
                        show(took)
                    ),
                );
            }
            let expected = 1440 * shape.days as usize;
            let request = [(shape.stream(9), Interval::new(T0, shape.end()))];
            let done = std::sync::atomic::AtomicBool::new(false);
            let mut during = Vec::new();
            let (reads, wrong) = std::thread::scope(|scope| -> Result<_> {
                let reader = scope.spawn(|| -> Result<_> {
                    let (mut reads, mut wrong) = (Vec::new(), 0);
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        let started = Instant::now();
                        let p = store.published()?;
                        let n = store.range(p, &request)?.num_rows();
                        reads.push(started.elapsed());
                        wrong += usize::from(n != expected);
                    }
                    Ok((reads, wrong))
                });
                // The first publication compresses.
                let published = live(store, shape, start, 10);
                done.store(true, std::sync::atomic::Ordering::Release);
                let read = reader.join().unwrap();
                during = published?;
                read
            })?;
            start += 10 * MINUTE;
            let first = during.remove(0);
            report.note(
                B,
                format!(
                    "{round}: the publication that compressed them took {}; the next {} {}, against {} before; {} reads of one stream meanwhile, median {}, {} missing rows",
                    show(first),
                    during.len(),
                    summary(during.clone()),
                    summary(quiet.clone()),
                    reads.len(),
                    summary(reads),
                    wrong,
                ),
            );
        }
        Ok(())
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mut shape = Shape {
        streams: 112,
        days: 90,
    };
    let (mut duck, mut postgres, mut timescale, mut compression) = (false, None, None, true);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--duckdb" => duck = true,
            "--postgres" => postgres = args.next(),
            "--timescale" => timescale = args.next(),
            "--streams" => {
                shape.streams = args
                    .next()
                    .and_then(|s| s.parse().ok())
                    .expect("--streams N")
            }
            "--days" => shape.days = args.next().and_then(|s| s.parse().ok()).expect("--days N"),
            "--no-compression-run" => compression = false,
            other => {
                eprintln!("unknown argument {other}");
                std::process::exit(2);
            }
        }
    }
    let mut report = Report::default();
    let mut backends = Vec::new();
    let mut failures = Vec::new();
    if duck {
        backends.push("DuckDB");
        if let Err(e) = duckdb(&shape, &mut report) {
            failures.push(format!("DuckDB: {e}"));
        }
    }
    #[cfg(feature = "postgres")]
    {
        if let Some(url) = &timescale {
            backends.push("TimescaleDB, compressed");
            if let Err(e) = pg::run(url, true, &shape, &mut report) {
                failures.push(format!("TimescaleDB: {e}"));
            }
            if compression && let Err(e) = pg::compression(url, &shape, &mut report) {
                failures.push(format!("TimescaleDB compression: {e}"));
            }
        }
        if let Some(url) = &postgres {
            backends.push("PostgreSQL");
            if let Err(e) = pg::run(url, false, &shape, &mut report) {
                failures.push(format!("PostgreSQL: {e}"));
            }
        }
    }
    #[cfg(not(feature = "postgres"))]
    if postgres.is_some() || timescale.is_some() || !compression {
        failures.push("this build has no PostgreSQL support".to_owned());
    }
    report.print(&backends);
    for failure in &failures {
        eprintln!("failed: {failure}");
    }
    if !failures.is_empty() {
        std::process::exit(1);
    }
}
