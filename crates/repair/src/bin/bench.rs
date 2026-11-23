//! Measures `repair` on DuckDB, with a fixture shaped like the Benicia
//! plant: 112 source streams, a reading a minute for 90 days, and a plan of
//! 300 instances of 10 templates, each reading 3 streams in buckets of 15
//! minutes. One template is asynchronous. Functions run on the reference
//! executor, so the figures are `repair`'s own costs, and the live epoch
//! once more through the Python pool, with 4 workers.
//!
//! ```text
//! escapement-repair-bench [--streams N] [--days N] [--runs N]
//!                         [--budgets N,N,...] [--no-python]
//! ```
//!
//! Times are medians after a warm-up run, with the slowest; an epoch's
//! time is building it and publishing it. The Python pool needs the
//! environment `uv sync` builds, or an interpreter named by
//! `ESCAPEMENT_PYTHON`.

#![forbid(unsafe_code)]

use escapement_exec::reference::{PerWindow, Raise, Reference};
use escapement_exec::{Context, Executor, InputRow, Pool, Run, WindowRef};
use escapement_geometry::{Interval, Window};
use escapement_plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
};
use escapement_repair::{Built, Epoch, Refresh, Settings, Timings, build_timed, publish, refresh};
use escapement_series::batch::readings_rows;
use escapement_series::view;
use escapement_series::{Changes, Op, Publication, Store, StreamId, StreamInfo, StreamKind, Value};
use escapement_store::{DAY, DuckStore, Options};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const MINUTE: i64 = 60_000_000_000;
/// 2024-01-01, midnight, in nanoseconds.
const T0: i64 = 1_704_067_200 * 1_000_000_000;
/// The module every template's function is in.
const MODULE: &str = "bench_apps";
/// A reading that a fragile instance raises on.
const MAGIC: f64 = -1234.5;
/// The asynchronous template.
const ASYNCHRONOUS: &str = "app9";

/// The function's Python twin: the same operations in the same order.
const PYTHON: &str = r#"
import polars as pl

MAGIC = -1234.5


def mean(rows, context):
    fragile = context["parameters"].get("fragile")
    total, count = 0.0, 0
    for v in rows["value"].to_list():
        if v is None:
            continue
        if fragile and v == MAGIC:
            raise ValueError(f"a fragile reading at {context['anchor_ns']}")
        total += v
        count += 1
    value = total / float(max(count, 1))
    start = context["body_ns"][0]
    time = pl.Series([start], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
    return {"out": pl.DataFrame({"time": time, "value": [value]})}
"#;

#[derive(Clone)]
struct Shape {
    streams: u32,
    days: i64,
}

impl Shape {
    fn end(&self) -> i64 {
        T0 + self.days * DAY
    }

    fn stream(&self, n: u32) -> StreamId {
        StreamId(n % self.streams)
    }

    fn name(&self, n: u32) -> String {
        format!("s{}", self.stream(n).0)
    }
}

fn value(stream: u32, time: i64) -> f64 {
    ((stream as i64 * 31 + time / MINUTE) % 1000) as f64 / 10.0
}

fn put(stream: u32, time: i64, value: f64) -> Op {
    Op::Put {
        stream: StreamId(stream),
        time,
        value: Value::Number(value),
    }
}

fn day_of(stream: u32, day: i64, offset: f64) -> Vec<Op> {
    (0..1440)
        .map(|m| {
            let time = T0 + day * DAY + m * MINUTE;
            put(stream, time, value(stream, time) + offset)
        })
        .collect()
}

/// The mean of the numbers a window reads, at the start of its body. An
/// instance with the `fragile` parameter raises on [`MAGIC`].
fn mean() -> PerWindow {
    Arc::new(|call| {
        let fragile = call.parameters.contains_key("fragile");
        let (mut total, mut count) = (0.0, 0usize);
        for r in &call.rows {
            let Some(v) = r.value.number() else { continue };
            if fragile && v == MAGIC {
                return Err(Raise::Raised(format!(
                    "a fragile reading at {}",
                    call.anchor
                )));
            }
            total += v;
            count += 1;
        }
        let value = total / count.max(1) as f64;
        Ok([(
            "out".to_string(),
            vec![(call.body.start, escapement_exec::Value::Number(value))],
        )]
        .into())
    })
}

fn template(t: usize, digest: &str) -> Template {
    Template {
        function: Function {
            module: MODULE.into(),
            name: "mean".into(),
            digest: digest.into(),
            mode: Mode::PerWindow,
        },
        window: Window::buckets(T0, 15 * MINUTE).expect("a window"),
        roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
        ports: ["out".to_string()].into(),
        freshness: if format!("app{t}") == ASYNCHRONOUS {
            Freshness::Asynchronous
        } else {
            Freshness::Synchronous
        },
        annotations: Json::Null,
    }
}

/// Template `t`'s 30 instances, each reading 3 streams; `app0/group0` is
/// fragile.
fn add_template(plan: &mut Plan, shape: &Shape, t: usize, digest: &str) {
    let name = format!("app{t}");
    plan.templates.insert(name.clone(), template(t, digest));
    for k in 0..30 {
        let id = InstanceId::new(&name, format!("group{k}"));
        let mut instance = Instance {
            outputs: [("out".to_string(), format!("derived:{name}/group{k}"))].into(),
            ..Instance::default()
        };
        if t == 0 && k == 0 {
            instance
                .parameters
                .insert("fragile".into(), Json::from(true));
        }
        plan.instances.insert(id.clone(), instance);
        for j in 0..3 {
            let n = ((t * 30 + k) * 3 + j) as u32;
            plan.bindings
                .insert(Binding::new(id.clone(), "x", shape.name(n)));
        }
    }
}

/// The plan: 10 templates of 30 instances.
fn benicia_plan(shape: &Shape, digest: &str) -> Plan {
    let mut plan = Plan::default();
    for t in 0..10 {
        add_template(&mut plan, shape, t, digest);
    }
    plan
}

/// `plan` with `app1/group0`'s first stream bound, from `at`, to another
/// group of `app1` instead: a probe moving between groups.
fn moved(plan: &Plan, at: i64) -> Plan {
    let mut plan = plan.clone();
    let from = InstanceId::new("app1", "group0");
    let first = plan.bindings_of(&from).next().expect("bound").clone();
    plan.bindings.remove(&first);
    let stream = first.stream.clone();
    let to = plan
        .instances
        .keys()
        .find(|id| {
            id.template == "app1"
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

/// The median and the slowest of `times`.
fn summary(mut times: Vec<Duration>) -> String {
    times.sort();
    match times.last() {
        None => "-".into(),
        Some(slowest) if times.len() == 1 => show(*slowest),
        Some(slowest) => format!(
            "{} (slowest {})",
            show(times[times.len() / 2]),
            show(*slowest)
        ),
    }
}

fn median(mut times: Vec<Duration>) -> Duration {
    times.sort();
    times[times.len() / 2]
}

/// One epoch's figures.
struct Figures {
    time: Duration,
    timings: Timings,
    windows: usize,
    input_rows: u64,
    runs: u64,
}

impl Figures {
    fn of(built: &Built, timings: Timings, time: Duration) -> Self {
        let r = built.report.instances.values();
        Self {
            time,
            timings,
            windows: r.clone().map(|r| r.evaluated.len()).sum(),
            input_rows: r.clone().map(|r| r.input_rows).sum(),
            runs: r.map(|r| r.runs).sum(),
        }
    }
}

struct Bench {
    store: DuckStore,
    shape: Shape,
    reference: Reference,
    settings: Settings,
    plan: Plan,
    /// The next live minute.
    now: i64,
    runs: usize,
    rows: Vec<(String, String)>,
    notes: Vec<String>,
}

impl Bench {
    fn put(&mut self, operation: &str, figure: String) {
        println!("  {operation:<64} {figure}");
        self.rows.push((operation.to_owned(), figure));
    }

    fn note(&mut self, note: String) {
        println!("  note: {note}");
        self.notes.push(note);
    }

    /// Builds and publishes an epoch of `ops`, activating `plan`.
    fn epoch(
        &mut self,
        executor: &dyn Executor,
        ops: &[Op],
        plan: Option<&Plan>,
        settings: &Settings,
    ) -> Result<Figures> {
        let started = Instant::now();
        let mut changes = Changes::new(self.store.published()?);
        view::apply(&self.store, &mut changes, ops)?;
        let mut e = Epoch::new(changes);
        if let Some(plan) = plan {
            e = e.activating(plan);
        }
        let (built, timings) = build_timed(&self.store, executor, settings, e)?;
        publish(&self.store, &built, plan)?;
        if let Some(plan) = plan {
            self.plan = plan.clone();
        }
        Ok(Figures::of(&built, timings, started.elapsed()))
    }

    /// The next live epoch's writes: two new minutes of every stream, or
    /// with `revisions` one new minute and a revision of the one before.
    fn live_ops(&mut self, revisions: bool) -> Vec<Op> {
        let t = self.now;
        let mut ops = Vec::new();
        for s in 0..self.shape.streams {
            ops.push(put(s, t, value(s, t)));
            if revisions {
                ops.push(put(s, t - MINUTE, value(s, t - MINUTE) + 0.5));
            } else {
                ops.push(put(s, t + MINUTE, value(s, t + MINUTE)));
            }
        }
        self.now += if revisions { MINUTE } else { 2 * MINUTE };
        ops
    }

    /// `n` live epochs after a warm-up, through `executor`.
    fn live(
        &mut self,
        executor: &dyn Executor,
        revisions: bool,
        n: usize,
        settings: &Settings,
    ) -> Result<Vec<Figures>> {
        let ops = self.live_ops(revisions);
        self.epoch(executor, &ops, None, settings)?;
        let mut figures = Vec::new();
        for _ in 0..n {
            let ops = self.live_ops(revisions);
            figures.push(self.epoch(executor, &ops, None, settings)?);
        }
        Ok(figures)
    }

    fn reference_epoch(&mut self, ops: &[Op], plan: Option<&Plan>) -> Result<Figures> {
        let (reference, settings) = (self.reference.clone(), self.settings);
        self.epoch(&reference, ops, plan, &settings)
    }

    /// Refreshes `id` at the published epoch, and applies it.
    fn refresh(&mut self, id: &InstanceId) -> Result<(Duration, Duration)> {
        let n = self.store.published()?;
        let started = Instant::now();
        let refreshed = refresh(&self.store, &self.reference, &self.settings, id, n)?;
        let computed = started.elapsed();
        let Some(request) = refreshed.request else {
            return Ok((computed, Duration::ZERO));
        };
        let started = Instant::now();
        let e = Epoch::refreshing(n, request.clone());
        let (built, _) = build_timed(&self.store, &self.reference, &self.settings, e)?;
        publish(&self.store, &built, None)?;
        if !matches!(request, Refresh::Apply(_)) {
            self.note(format!("the refresh of {id} failed"));
        }
        Ok((computed, started.elapsed()))
    }

    /// Refreshes every instance of the asynchronous template: the time to
    /// compute the refreshes, and to apply them.
    fn refresh_all(&mut self) -> Result<(Duration, Duration)> {
        let ids: Vec<InstanceId> = self
            .plan
            .instances
            .keys()
            .filter(|id| id.template == ASYNCHRONOUS)
            .cloned()
            .collect();
        let (mut computed, mut applied) = (Duration::ZERO, Duration::ZERO);
        for id in &ids {
            let (c, a) = self.refresh(id)?;
            computed += c;
            applied += a;
        }
        Ok((computed, applied))
    }
}

/// A store that counts and times the calls to `inner`.
struct Counting<'a> {
    inner: &'a dyn Store,
    calls: std::sync::Mutex<std::collections::BTreeMap<&'static str, (u64, Duration)>>,
}

impl<'a> Counting<'a> {
    fn new(inner: &'a dyn Store) -> Self {
        Self {
            inner,
            calls: Default::default(),
        }
    }

    fn count<T>(&self, name: &'static str, f: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let out = f();
        let mut calls = self.calls.lock().expect("the counts' lock");
        let entry = calls.entry(name).or_default();
        entry.0 += 1;
        entry.1 += started.elapsed();
        out
    }

    fn summary(&self) -> String {
        let calls = self.calls.lock().expect("the counts' lock");
        calls
            .iter()
            .map(|(name, (n, d))| format!("{n} {name} ({})", show(*d)))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

type R<T> = escapement_series::Result<T>;

impl Store for Counting<'_> {
    fn published(&self) -> R<u64> {
        self.count("published", || self.inner.published())
    }
    fn retention(&self) -> R<u64> {
        self.count("retention", || self.inner.retention())
    }
    fn streams(&self) -> R<Vec<StreamInfo>> {
        self.count("streams", || self.inner.streams())
    }
    fn stream_ids(&self, names: &[&str]) -> R<Vec<Option<StreamId>>> {
        self.count("stream_ids", || self.inner.stream_ids(names))
    }
    fn range(
        &self,
        epoch: u64,
        requests: &[(StreamId, Interval)],
    ) -> R<escapement_series::RecordBatch> {
        self.count("range", || self.inner.range(epoch, requests))
    }
    fn edges(
        &self,
        epoch: u64,
        requests: &[escapement_series::Edge],
    ) -> R<escapement_series::RecordBatch> {
        self.count("edges", || self.inner.edges(epoch, requests))
    }
    fn extent(
        &self,
        epoch: u64,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> R<escapement_series::RecordBatch> {
        self.count("extent", || self.inner.extent(epoch, streams, interval))
    }
    fn changed(
        &self,
        streams: &[StreamId],
        after: u64,
        through: u64,
    ) -> R<Vec<escapement_series::IntervalSet>> {
        self.count("changed", || self.inner.changed(streams, after, through))
    }
    fn versions(
        &self,
        through: u64,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<u64>,
    ) -> R<escapement_series::RecordBatch> {
        self.count("versions", || {
            self.inner.versions(through, streams, interval, after)
        })
    }
    fn publish(&self, epoch: u64, publication: &Publication) -> R<()> {
        self.count("publish", || self.inner.publish(epoch, publication))
    }
    fn plan(&self, epoch: u64) -> R<Plan> {
        self.count("plan", || self.inner.plan(epoch))
    }
    fn prune(&self, before: u64) -> R<()> {
        self.count("prune", || self.inner.prune(before))
    }
    fn maintenance(&self, epoch: u64) -> R<escapement_series::Records> {
        self.count("maintenance", || self.inner.maintenance(epoch))
    }
    fn staging(&self) -> R<std::collections::BTreeMap<InstanceId, escapement_series::Staging>> {
        self.count("staging", || self.inner.staging())
    }
    fn staged(&self, instance: &InstanceId) -> R<escapement_series::RecordBatch> {
        self.count("staged", || self.inner.staged(instance))
    }
    fn stage(
        &self,
        instance: &InstanceId,
        staging: &escapement_series::Staging,
        rows: &[escapement_series::Reading],
    ) -> R<()> {
        self.count("stage", || self.inner.stage(instance, staging, rows))
    }
    fn discard(&self, instance: &InstanceId) -> R<()> {
        self.count("discard", || self.inner.discard(instance))
    }
}

/// The streams, then one epoch a day of fresh readings, which need no
/// read of the store.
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
    }
    Ok(started.elapsed())
}

fn python() -> Option<PathBuf> {
    let venv = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.venv/bin/python");
    let path = std::env::var_os("ESCAPEMENT_PYTHON").map_or(venv, PathBuf::from);
    path.is_file().then_some(path)
}

/// A pool of 4 workers with the Python twin on its path, and its digest.
fn pool(directory: &Path, python: &Path) -> Result<(Pool, String)> {
    std::fs::write(directory.join(format!("{MODULE}.py")), PYTHON)?;
    let mut settings = escapement_exec::Settings::new(python);
    settings.path = vec![directory.to_owned()];
    settings.workers = 4;
    let pool = Pool::new(settings)?;
    let digest = pool.resolve(MODULE, "mean")?.digest;
    Ok((pool, digest))
}

fn parts(figures: &[Figures]) -> String {
    let part =
        |f: fn(&Timings) -> Duration| show(median(figures.iter().map(|x| f(&x.timings)).collect()));
    format!(
        "dirty rule {}, reads {}, executor {}, comparison {}",
        part(|t| t.dirty),
        part(|t| t.reads),
        part(|t| t.executor),
        part(|t| t.comparison)
    )
}

fn times(figures: &[Figures]) -> Vec<Duration> {
    figures.iter().map(|f| f.time).collect()
}

/// The windows of `app0`'s instances at the newest bucket, and their rows,
/// as one run would hold them.
fn app0_run(bench: &Bench) -> Result<(Context, Vec<WindowRef>, Vec<InputRow>)> {
    let context = Context::new(&bench.plan, "app0")?;
    let anchor = T0 + (bench.now - T0 - MINUTE) / (15 * MINUTE) * (15 * MINUTE);
    let n = bench.store.published()?;
    let (mut windows, mut rows) = (Vec::new(), Vec::new());
    for (id, _) in bench
        .plan
        .instances
        .iter()
        .filter(|(id, _)| id.template == "app0")
    {
        windows.push(WindowRef::new(&id.key, anchor));
        let streams: Vec<String> = bench
            .plan
            .bindings_of(id)
            .map(|b| b.stream.clone())
            .collect();
        let refs: Vec<&str> = streams.iter().map(String::as_str).collect();
        let ids = bench.store.stream_ids(&refs)?;
        let requests: Vec<(StreamId, Interval)> = ids
            .iter()
            .flatten()
            .map(|s| (*s, Interval::new(anchor, anchor + 15 * MINUTE)))
            .collect();
        for r in readings_rows(&bench.store.range(n, &requests)?)? {
            let k = ids
                .iter()
                .position(|s| *s == Some(r.stream))
                .expect("a bound stream");
            rows.push(InputRow {
                instance: id.key.clone(),
                role: "x".into(),
                stream: streams[k].clone(),
                time: r.time,
                value: match r.value {
                    Value::Number(x) => escapement_exec::Value::Number(x),
                    Value::Text(t) => escapement_exec::Value::Text(t),
                },
            });
        }
    }
    Ok((context, windows, rows))
}

/// One run of `app0`'s 30 windows against 30 runs of one each.
fn sharing(bench: &mut Bench, executor: &dyn Executor, name: &str) -> Result<()> {
    let (context, windows, rows) = app0_run(bench)?;
    let mut shared = Vec::new();
    let mut alone = Vec::new();
    for k in 0..=bench.runs {
        let started = Instant::now();
        escapement_exec::run(executor, &Run::new(&context, windows.clone(), &rows, &[]))?;
        let one = started.elapsed();
        let started = Instant::now();
        for w in &windows {
            let mine: Vec<InputRow> = rows
                .iter()
                .filter(|r| r.instance == w.instance)
                .cloned()
                .collect();
            escapement_exec::run(executor, &Run::new(&context, vec![w.clone()], &mine, &[]))?;
        }
        if k > 0 {
            shared.push(one);
            alone.push(started.elapsed());
        }
    }
    bench.put(
        &format!("30 windows of one template, {name}: one run, or 30"),
        format!("{} / {}", show(median(shared)), show(median(alone))),
    );
    Ok(())
}

/// One `range` call with every interval of a read against one call a
/// stream, for 3 streams over `span`.
fn range_plans(bench: &mut Bench, label: &str, span: Interval) -> Result<()> {
    let n = bench.store.published()?;
    let requests: Vec<(StreamId, Interval)> = (0..3).map(|j| (StreamId(j), span)).collect();
    let (mut one, mut each) = (Vec::new(), Vec::new());
    for k in 0..=20 {
        let started = Instant::now();
        std::hint::black_box(bench.store.range(n, &requests)?);
        let a = started.elapsed();
        let started = Instant::now();
        for r in &requests {
            std::hint::black_box(bench.store.range(n, std::slice::from_ref(r))?);
        }
        if k > 0 {
            one.push(a);
            each.push(started.elapsed());
        }
    }
    bench.put(
        &format!("`range` of 3 streams over {label}: one call, or one a stream"),
        format!("{} / {}", show(median(one)), show(median(each))),
    );
    Ok(())
}

fn run(shape: Shape, runs: usize, budgets: &[usize], python: bool) -> Result<Bench> {
    let directory = tempfile::tempdir()?;
    let python = if python { python_or_note() } else { None };
    let pool = match &python {
        Some(p) => Some(pool(directory.path(), p)?),
        None => None,
    };
    let digest = pool.as_ref().map_or("0".to_owned(), |(_, d)| d.clone());
    let store = DuckStore::open(&directory.path().join("bench.duckdb"), &Options::default())?;
    let loaded = load(&store, &shape)?;
    let settings = Settings::default();
    let mut bench = Bench {
        store,
        now: shape.end(),
        shape: shape.clone(),
        reference: Reference::new().per_window(MODULE, "mean", mean()),
        settings,
        plan: Plan::default(),
        runs,
        rows: Vec::new(),
        notes: Vec::new(),
    };
    bench.note(format!(
        "{} streams, {} days, loaded in {}; {} threads, row budget {}",
        shape.streams,
        shape.days,
        show(loaded),
        settings.threads,
        settings.row_budget
    ));

    let plan = benicia_plan(&shape, &digest);
    let f = bench.reference_epoch(&[], Some(&plan))?;
    bench.note(format!(
        "activating the plan, 270 synchronous instances over {} days: {}, {} windows, {} input rows",
        shape.days,
        show(f.time),
        f.windows,
        f.input_rows
    ));
    let (computed, applied) = bench.refresh_all()?;
    bench.note(format!(
        "the first refresh of {ASYNCHRONOUS}'s 30 instances over {} days: {} to compute, {} to apply",
        shape.days,
        show(computed),
        show(applied)
    ));

    // Live epochs.
    let reference = bench.reference.clone();
    let live = bench.live(&reference, false, runs.max(10), &settings)?;
    bench.put("A live epoch: 224 new readings", summary(times(&live)));
    bench.put("  its parts, summed over threads (medians)", parts(&live));
    bench.put(
        "  windows and runs",
        format!("{} windows, {} runs", live[0].windows, live[0].runs),
    );
    {
        let ops = bench.live_ops(false);
        let counting = Counting::new(&bench.store);
        let mut changes = Changes::new(counting.published()?);
        view::apply(&counting, &mut changes, &ops)?;
        let built =
            escapement_repair::build(&counting, &reference, &settings, Epoch::new(changes))?;
        let calls = counting.summary();
        publish(&bench.store, &built, None)?;
        bench.put("  its store calls", calls);
    }
    let revised = bench.live(&reference, true, runs.max(10), &settings)?;
    bench.put(
        "A live epoch with half of them revisions",
        summary(times(&revised)),
    );

    // A correction of one stream's day.
    let mid = shape.days / 2;
    let mut corrections = Vec::new();
    for k in 0..=runs {
        let offset = if k % 2 == 0 { 1.0 } else { 0.0 };
        let f = bench.reference_epoch(&day_of(5 % shape.streams, mid, offset), None)?;
        if k > 0 {
            corrections.push(f);
        }
    }
    bench.put(
        "A correction of one stream's day",
        format!(
            "{}, {} windows",
            summary(times(&corrections)),
            corrections[0].windows
        ),
    );

    // A probe moving to another group, 30 days back.
    let at = shape.end() - 30 * DAY;
    let (original, probe) = (bench.plan.clone(), moved(&bench.plan, at));
    let mut moves = Vec::new();
    for k in 0..=runs {
        let next = if k % 2 == 0 { &probe } else { &original };
        let f = bench.reference_epoch(&[], Some(next))?;
        if k > 0 {
            moves.push(f);
        }
    }
    if bench.plan != original {
        bench.reference_epoch(&[], Some(&original))?;
    }
    bench.put(
        "A probe moving to another group on a date 30 days back",
        format!("{}, {} windows", summary(times(&moves)), moves[0].windows),
    );

    // A new template over the whole history, with each row budget.
    let mut extended = original.clone();
    add_template(&mut extended, &shape, 10, &digest);
    for (i, &budget) in budgets.iter().enumerate() {
        let settings = Settings {
            row_budget: budget,
            ..settings
        };
        let mut firsts = Vec::new();
        for k in 0..=runs.min(2) {
            let f = bench.epoch(&reference, &[], Some(&extended), &settings)?;
            bench.epoch(&reference, &[], Some(&original), &settings)?;
            if k > 0 {
                firsts.push(f);
            }
        }
        let label = if budgets.len() == 1 || budget == Settings::default().row_budget {
            "The first evaluation of a new template over 90 days".to_owned()
        } else {
            format!("  the same, with a row budget of {budget}")
        };
        let label = if i == 0 && budgets.len() > 1 && budget != Settings::default().row_budget {
            format!("The first evaluation of a new template over 90 days, row budget {budget}")
        } else {
            label
        };
        bench.put(
            &label,
            format!(
                "{}, {} windows, {} input rows, {} runs",
                summary(times(&firsts)),
                firsts[0].windows,
                firsts[0].input_rows,
                firsts[0].runs
            ),
        );
        if budget != Settings::default().row_budget {
            let live = bench.live(&reference, false, runs.max(10), &settings)?;
            bench.put(
                &format!("  a live epoch, row budget {budget}"),
                summary(times(&live)),
            );
        }
    }

    // Redefining one template.
    let mut redefined = original.clone();
    redefined
        .templates
        .get_mut("app1")
        .expect("app1")
        .function
        .digest += "'";
    let mut redefinitions = Vec::new();
    for k in 0..=runs.min(2) {
        let next = if k % 2 == 0 { &redefined } else { &original };
        let f = bench.reference_epoch(&[], Some(next))?;
        if k > 0 {
            redefinitions.push(f);
        }
    }
    if bench.plan != original {
        bench.reference_epoch(&[], Some(&original))?;
    }
    bench.put(
        "Redefining one template",
        format!(
            "{}, {} windows",
            summary(times(&redefinitions)),
            redefinitions[0].windows
        ),
    );

    // An epoch with one instance failing, and its retry.
    let fragile = InstanceId::new("app0", "group0");
    let first = bench
        .plan
        .bindings_of(&fragile)
        .next()
        .expect("bound")
        .stream
        .clone();
    let stream: u32 = first[1..].parse()?;
    let (mut failing, mut retries) = (Vec::new(), Vec::new());
    for k in 0..=runs {
        let mut ops = bench.live_ops(false);
        let t = bench.now - 2 * MINUTE;
        ops.push(put(stream, t, MAGIC));
        let f = bench.reference_epoch(&ops, None)?;
        let failed = bench
            .store
            .maintenance(bench.store.published()?)?
            .contains_key(&fragile);
        let r = bench.reference_epoch(&[put(stream, t, value(stream, t))], None)?;
        let cleared = !bench
            .store
            .maintenance(bench.store.published()?)?
            .contains_key(&fragile);
        if !(failed && cleared) {
            bench.note(format!(
                "the fragile instance failed: {failed}, recovered: {cleared}"
            ));
        }
        if k > 0 {
            failing.push(f);
            retries.push(r);
        }
    }
    bench.put(
        "An epoch with one instance failing, and its retry",
        format!(
            "{} / {}",
            summary(times(&failing)),
            summary(times(&retries))
        ),
    );

    // A refresh of the asynchronous template over a day.
    let streams: std::collections::BTreeSet<u32> = bench
        .plan
        .instances
        .keys()
        .filter(|id| id.template == ASYNCHRONOUS)
        .flat_map(|id| {
            bench
                .plan
                .bindings_of(id)
                .map(|b| b.stream[1..].parse::<u32>().expect("s<n>"))
        })
        .collect();
    let (mut computed, mut applied) = (Vec::new(), Vec::new());
    for k in 0..=runs.min(2) {
        let offset = if k % 2 == 0 { 0.25 } else { 0.0 };
        let ops: Vec<Op> = streams
            .iter()
            .flat_map(|s| day_of(*s, mid, offset))
            .collect();
        bench.reference_epoch(&ops, None)?;
        let (c, a) = bench.refresh_all()?;
        if k > 0 {
            computed.push(c);
            applied.push(a);
        }
    }
    bench.put(
        "A refresh of an asynchronous template over a day, and its application",
        format!("{} / {}", summary(computed), summary(applied)),
    );

    // The read plans and run sharing.
    let end = shape.end();
    range_plans(
        &mut bench,
        "15 minutes",
        Interval::new(end - 15 * MINUTE, end),
    )?;
    range_plans(&mut bench, "90 days", Interval::new(T0, end))?;
    sharing(&mut bench, &reference, "reference")?;

    // The live epoch through Python.
    if let Some((pool, _)) = &pool {
        let live = bench.live(pool, false, runs.max(10), &settings)?;
        bench.put(
            "The same live epoch through the Python pool, 4 workers",
            summary(times(&live)),
        );
        bench.put("  its parts, summed over threads (medians)", parts(&live));
        sharing(&mut bench, pool, "Python pool")?;
    }
    Ok(bench)
}

fn python_or_note() -> Option<PathBuf> {
    let found = python();
    if found.is_none() {
        eprintln!("no Python: run `uv sync`, or set ESCAPEMENT_PYTHON; skipping the pool");
    }
    found
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mut shape = Shape {
        streams: 112,
        days: 90,
    };
    let (mut runs, mut python) = (5usize, true);
    let mut budgets = vec![10_000, Settings::default().row_budget, 1_000_000];
    while let Some(arg) = args.next() {
        let mut number = |name: &str| -> i64 {
            args.next()
                .and_then(|s| s.parse().ok())
                .unwrap_or_else(|| panic!("{name} N"))
        };
        match arg.as_str() {
            "--streams" => shape.streams = number("--streams") as u32,
            "--days" => shape.days = number("--days"),
            "--runs" => runs = number("--runs") as usize,
            "--budgets" => {
                budgets = args
                    .next()
                    .expect("--budgets N,N,...")
                    .split(',')
                    .map(|b| b.parse().expect("a row budget"))
                    .collect()
            }
            "--no-python" => python = false,
            other => {
                eprintln!("unknown argument {other}");
                std::process::exit(2);
            }
        }
    }
    match run(shape, runs.max(1), &budgets, python) {
        Ok(bench) => {
            println!("\n| Operation | DuckDB |\n| --- | ---: |");
            for (operation, figure) in &bench.rows {
                println!("| {operation} | {figure} |");
            }
            println!();
            for note in &bench.notes {
                println!("- {note}");
            }
        }
        Err(e) => {
            eprintln!("failed: {e}");
            std::process::exit(1);
        }
    }
}
