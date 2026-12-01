//! The fixture the benchmarks load, shaped like the Benicia plant: a
//! reading a minute on each source stream, loaded one epoch a day.

use escapement::geometry::Interval;
use escapement::plan::{Binding, InstanceId, Plan};
use escapement::series::{
    Changes, Op, Publication, Result, Store, StreamId, StreamInfo, StreamKind, Value,
};
use escapement::store::DAY;
use std::time::{Duration, Instant};

/// A minute, in nanoseconds.
pub const MINUTE: i64 = 60_000_000_000;
/// 2024-01-01, midnight, in nanoseconds: the first reading.
pub const T0: i64 = 1_704_067_200 * 1_000_000_000;

/// How many source streams, and days of readings.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    /// Source streams, `s0` and up.
    pub streams: u32,
    /// Days of readings from [`T0`].
    pub days: i64,
}

impl Default for Shape {
    /// Benicia's: 112 streams, 90 days.
    fn default() -> Self {
        Self {
            streams: 112,
            days: 90,
        }
    }
}

impl Shape {
    /// The end of the readings loaded.
    pub fn end(&self) -> i64 {
        T0 + self.days * DAY
    }

    /// Stream `n`, or another when the fixture has fewer streams.
    pub fn stream(&self, n: u32) -> StreamId {
        StreamId(n % self.streams)
    }

    /// [`Self::stream`]'s name.
    pub fn name(&self, n: u32) -> String {
        format!("s{}", self.stream(n).0)
    }

    /// The day the reads and corrections of one day use: day 45 of 90.
    pub fn mid(&self) -> i64 {
        self.days / 2
    }
}

/// Stream `stream`'s reading at `time`.
pub fn value(stream: u32, time: i64) -> f64 {
    ((stream as i64 * 31 + time / MINUTE) % 1000) as f64 / 10.0
}

/// A put of `value` on stream `stream` at `time`.
pub fn put(stream: u32, time: i64, value: f64) -> Op {
    Op::Put {
        stream: StreamId(stream),
        time,
        value: Value::Number(value),
    }
}

/// Stream `stream`'s readings on day `day`, each `offset` from the
/// fixture's.
pub fn day_of(stream: u32, day: i64, offset: f64) -> Vec<Op> {
    (0..1440)
        .map(|m| {
            let time = T0 + day * DAY + m * MINUTE;
            put(stream, time, value(stream, time) + offset)
        })
        .collect()
}

/// The streams, then one epoch a day of fresh readings. Fresh readings need
/// no read of the store, so the changes are built directly. The time it
/// took.
pub fn load(store: &dyn Store, shape: &Shape) -> Result<Duration> {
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

/// `d`, to two or three significant figures.
pub fn show(d: Duration) -> String {
    let ms = d.as_secs_f64() * 1000.0;
    if ms >= 1000.0 {
        format!("{:.2} s", ms / 1000.0)
    } else if ms >= 10.0 {
        format!("{ms:.0} ms")
    } else {
        format!("{ms:.2} ms")
    }
}

/// `plan` with instance `template/group0`'s first binding, of role `x`,
/// ending at `at`, and its stream bound to another instance of `template`
/// from then: a sensor moving between groups.
pub fn moved(plan: &Plan, template: &str, at: i64) -> Plan {
    let mut plan = plan.clone();
    let from = InstanceId::new(template, "group0");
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
            id.template == template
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
