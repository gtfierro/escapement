//! The window shape: anchors, body, and each role's reach.

use crate::interval::{Interval, Time, UNBOUNDED_END, UNBOUNDED_START};
use std::fmt;

/// Where a template's windows are anchored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Anchors {
    /// At each timestamp where a driving role has a reading. Which those are
    /// depends on data, so this crate does not list them.
    Instant,
    /// At `origin + k * step` for every integer `k`.
    Grid {
        /// One anchor of the grid.
        origin: Time,
        /// The distance between anchors. Positive.
        step: i64,
    },
}

/// What a window owns: the interval its output rows lie in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Body {
    /// The instant `t`, which is `[t, t + 1)`.
    Point,
    /// `[t, t + step)`. Needs a grid.
    Bucket,
}

/// What a window reads from one role.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reach {
    /// The body, with `before` added in front and `after` behind.
    Span {
        /// How far before the body the window reads. Not negative.
        before: i64,
        /// How far after the body the window reads. Not negative.
        after: i64,
    },
    /// The role's latest reading at or before `t`, no older than `max_age`.
    Latest {
        /// The oldest a reading may be, `t - s`. Positive, or `None` for no
        /// limit.
        max_age: Option<i64>,
    },
}

/// Whether a role reads bound streams or the template's own ports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Source {
    /// Streams bound to the role by the plan.
    Bound,
    /// The instance's own earlier output. Such a role reads only output from
    /// before `t` and is never driving.
    OwnPorts,
}

/// One role of a template, as far as geometry is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Role {
    /// What a window reads from the role.
    pub reach: Reach,
    /// Whether the role's readings decide which windows exist.
    pub driving: bool,
    /// Where the role's readings come from.
    pub source: Source,
}

impl Role {
    /// A `Span` role on bound streams. Driving, as `Span` roles are by
    /// default.
    pub const fn span(before: i64, after: i64) -> Self {
        Self {
            reach: Reach::Span { before, after },
            driving: true,
            source: Source::Bound,
        }
    }

    /// A `Latest` role on bound streams. Not driving, as `Latest` roles are
    /// by default.
    pub const fn latest(max_age: Option<i64>) -> Self {
        Self {
            reach: Reach::Latest { max_age },
            driving: false,
            source: Source::Bound,
        }
    }

    /// The same role, declared driving or not.
    pub const fn driving(self, driving: bool) -> Self {
        Self { driving, ..self }
    }

    /// The same role, reading the template's own ports. It is then not
    /// driving.
    pub const fn own_ports(self) -> Self {
        Self {
            source: Source::OwnPorts,
            driving: false,
            ..self
        }
    }
}

/// Why a window shape or a set of roles is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShapeError {
    /// A grid's step is zero or negative.
    NonPositiveStep,
    /// A bucket body was given instant anchors.
    BucketWithoutGrid,
    /// The role's `before` or `after` is negative.
    NegativeReach {
        /// The role's index.
        role: usize,
    },
    /// The role's `max_age` is zero or negative.
    NonPositiveMaxAge {
        /// The role's index.
        role: usize,
    },
    /// No role is driving, so no window would ever exist.
    NoDrivingRole,
    /// A role on the template's own ports is declared driving.
    DrivingOwnPorts {
        /// The role's index.
        role: usize,
    },
    /// A `Span` on the template's own ports has an `after`, or no `before`.
    OwnPortsSpan {
        /// The role's index.
        role: usize,
    },
    /// A driving `Latest` role on a grid has no `max_age`, so its windows
    /// would continue without end.
    UnboundedDrivingLatest {
        /// The role's index.
        role: usize,
    },
}

impl fmt::Display for ShapeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonPositiveStep => f.write_str("a grid's step must be positive"),
            Self::BucketWithoutGrid => f.write_str("a bucket window needs grid anchors"),
            Self::NegativeReach { role } => {
                write!(f, "role {role}: before and after must not be negative")
            }
            Self::NonPositiveMaxAge { role } => write!(f, "role {role}: max_age must be positive"),
            Self::NoDrivingRole => f.write_str("at least one role must be driving"),
            Self::DrivingOwnPorts { role } => {
                write!(
                    f,
                    "role {role}: a role on the template's own ports cannot drive"
                )
            }
            Self::OwnPortsSpan { role } => write!(
                f,
                "role {role}: a span on the template's own ports needs a before and no after"
            ),
            Self::UnboundedDrivingLatest { role } => write!(
                f,
                "role {role}: a driving latest role on a grid needs a max_age"
            ),
        }
    }
}

impl std::error::Error for ShapeError {}

/// The anchors of a grid that lie in an interval: `count` times from
/// `first`, `step` apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AnchorRange {
    first: Time,
    step: i64,
    count: u64,
}

impl AnchorRange {
    /// The number of anchors.
    pub const fn len(&self) -> u64 {
        self.count
    }

    /// Whether there are no anchors.
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// The first anchor, if any.
    pub fn first(&self) -> Option<Time> {
        (self.count > 0).then_some(self.first)
    }

    /// The last anchor, if any.
    pub fn last(&self) -> Option<Time> {
        (self.count > 0)
            .then(|| (self.first as i128 + (self.count as i128 - 1) * self.step as i128) as Time)
    }

    /// Whether `t` is one of the anchors.
    pub fn contains(&self, t: Time) -> bool {
        match (self.first(), self.last()) {
            (Some(first), Some(last)) => {
                first <= t && t <= last && (t as i128 - first as i128) % self.step as i128 == 0
            }
            _ => false,
        }
    }

    /// The anchors, in order.
    pub fn iter(&self) -> impl Iterator<Item = Time> + '_ {
        (0..self.count).map(|k| (self.first as i128 + k as i128 * self.step as i128) as Time)
    }
}

/// A window shape: where windows are anchored and what each owns.
///
/// A window at an `Instant` anchor is always a point. Built with
/// [`Window::new`] or one of its shorthands, which refuse a bucket without a
/// grid and a step that is not positive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Window {
    anchors: Anchors,
    body: Body,
}

/// Saturates an exact result into `Time`, so that values beyond the range
/// become the unbounded ends.
fn clamp(x: i128) -> Time {
    x.clamp(UNBOUNDED_START as i128, UNBOUNDED_END as i128) as Time
}

/// `a / b` rounded toward negative infinity, for `b > 0`.
fn floor_div(a: i128, b: i128) -> i128 {
    a.div_euclid(b)
}

impl Window {
    /// A window shape, checked.
    pub fn new(anchors: Anchors, body: Body) -> Result<Self, ShapeError> {
        match (anchors, body) {
            (Anchors::Grid { step, .. }, _) if step <= 0 => Err(ShapeError::NonPositiveStep),
            (Anchors::Instant, Body::Bucket) => Err(ShapeError::BucketWithoutGrid),
            _ => Ok(Self { anchors, body }),
        }
    }

    /// Point windows at each driving timestamp.
    pub const fn instant() -> Self {
        Self {
            anchors: Anchors::Instant,
            body: Body::Point,
        }
    }

    /// Point windows on a grid.
    pub fn grid_points(origin: Time, step: i64) -> Result<Self, ShapeError> {
        Self::new(Anchors::Grid { origin, step }, Body::Point)
    }

    /// Bucket windows on a grid, each `step` long.
    pub fn buckets(origin: Time, step: i64) -> Result<Self, ShapeError> {
        Self::new(Anchors::Grid { origin, step }, Body::Bucket)
    }

    /// Where the windows are anchored.
    pub const fn anchors(&self) -> Anchors {
        self.anchors
    }

    /// What each window owns.
    pub const fn body_kind(&self) -> Body {
        self.body
    }

    /// The length of a body: one nanosecond for a point, `step` for a bucket.
    pub const fn body_len(&self) -> i64 {
        match (self.body, self.anchors) {
            (Body::Bucket, Anchors::Grid { step, .. }) => step,
            _ => 1,
        }
    }

    /// Refuses roles the design does not allow with this window.
    pub fn validate(&self, roles: &[Role]) -> Result<(), ShapeError> {
        for (i, role) in roles.iter().enumerate() {
            match role.reach {
                Reach::Span { before, after } => {
                    if before < 0 || after < 0 {
                        return Err(ShapeError::NegativeReach { role: i });
                    }
                    if role.source == Source::OwnPorts && (after != 0 || before == 0) {
                        return Err(ShapeError::OwnPortsSpan { role: i });
                    }
                }
                Reach::Latest { max_age } => {
                    if max_age.is_some_and(|m| m <= 0) {
                        return Err(ShapeError::NonPositiveMaxAge { role: i });
                    }
                    if role.driving
                        && max_age.is_none()
                        && matches!(self.anchors, Anchors::Grid { .. })
                    {
                        return Err(ShapeError::UnboundedDrivingLatest { role: i });
                    }
                }
            }
            if role.driving && role.source == Source::OwnPorts {
                return Err(ShapeError::DrivingOwnPorts { role: i });
            }
        }
        if !roles.iter().any(|r| r.driving) {
            return Err(ShapeError::NoDrivingRole);
        }
        Ok(())
    }

    /// The interval window `t` owns: `[t, t + 1)` for a point, `[t, t +
    /// step)` for a bucket.
    pub fn body(&self, t: Time) -> Interval {
        Interval::new(t, clamp(t as i128 + self.body_len() as i128))
    }

    /// The interval window `t` reads for `role`.
    ///
    /// | Reach | Source | Reads |
    /// | --- | --- | --- |
    /// | `Span` | bound | `[body.start - before, body.end + after)` |
    /// | `Span` | own ports | `[t - before, t)` |
    /// | `Latest` | bound | `[t - max_age, t + 1)`, from the far past with no `max_age` |
    /// | `Latest` | own ports | `[t - max_age, t)` |
    ///
    /// For a `Latest` role the window uses at most the last reading of each
    /// stream in that interval.
    pub fn reads(&self, role: &Role, t: Time) -> Interval {
        let t = t as i128;
        let (start, end) = match (role.reach, role.source) {
            (Reach::Span { before, after }, Source::Bound) => (
                t - before as i128,
                t + self.body_len() as i128 + after as i128,
            ),
            (Reach::Span { before, .. }, Source::OwnPorts) => (t - before as i128, t),
            (Reach::Latest { max_age }, source) => (
                max_age.map_or(UNBOUNDED_START as i128, |m| t - m as i128),
                if source == Source::Bound { t + 1 } else { t },
            ),
        };
        Interval::new(clamp(start), clamp(end))
    }

    /// The interval of anchor times `t` whose [`reads`](Self::reads) for
    /// `role` meets `changed`. The exact inverse of `reads`: `t` is in
    /// `readers(role, [s, s + 1))` exactly when `s` is in `reads(role, t)`.
    ///
    /// On a grid, [`anchors_in`](Self::anchors_in) lists the anchors in the
    /// result.
    pub fn readers(&self, role: &Role, changed: Interval) -> Interval {
        if changed.is_empty() {
            return Interval::EMPTY;
        }
        let (a, b) = (changed.start as i128, changed.end as i128);
        // reads(t) = [t - p, t + q) meets [a, b) exactly when
        // a - q < t < b + p, so the anchors are [a - q + 1, b + p). With no
        // max_age, p is unbounded.
        let unbounded = UNBOUNDED_END as i128;
        let (start, end) = match (role.reach, role.source) {
            (Reach::Span { before, after }, Source::Bound) => (
                a - (self.body_len() as i128 + after as i128) + 1,
                b + before as i128,
            ),
            (Reach::Span { before, .. }, Source::OwnPorts) => (a + 1, b + before as i128),
            (Reach::Latest { max_age }, Source::Bound) => {
                (a, max_age.map_or(unbounded, |m| b + m as i128))
            }
            (Reach::Latest { max_age }, Source::OwnPorts) => {
                (a + 1, max_age.map_or(unbounded, |m| b + m as i128))
            }
        };
        Interval::new(clamp(start), clamp(end))
    }

    /// On a grid, the anchors that lie in `interval`, by arithmetic. `None`
    /// for `Instant` anchors, which are found from data.
    ///
    /// Only valid times are listed: never `i64::MIN` or `i64::MAX`.
    pub fn anchors_in(&self, interval: Interval) -> Option<AnchorRange> {
        let Anchors::Grid { origin, step } = self.anchors else {
            return None;
        };
        let (origin, step_i) = (origin as i128, step as i128);
        let start = (interval.start as i128).max(UNBOUNDED_START as i128 + 1);
        let end = (interval.end as i128).min(UNBOUNDED_END as i128);
        let empty = AnchorRange {
            first: 0,
            step,
            count: 0,
        };
        if start >= end {
            return Some(empty);
        }
        // The first k with origin + k * step >= start, and the last with
        // origin + k * step < end.
        let first_k = -floor_div(origin - start, step_i);
        let last_k = floor_div(end - 1 - origin, step_i);
        if last_k < first_k {
            return Some(empty);
        }
        Some(AnchorRange {
            first: (origin + first_k * step_i) as Time,
            step,
            count: (last_k - first_k + 1) as u64,
        })
    }

    /// The anchor whose body holds time `s`, if the window shape has one.
    ///
    /// At `Instant` anchors that is `s` itself, if a window exists there. On
    /// a grid of points it is `s` when `s` is a grid time. On a grid of
    /// buckets every time has one owner, found by floor division; `None`
    /// only when that anchor lies beyond the range of `Time`.
    pub fn owner(&self, s: Time) -> Option<Time> {
        match (self.anchors, self.body) {
            (Anchors::Instant, _) => Some(s),
            (Anchors::Grid { origin, step }, Body::Point) => {
                ((s as i128 - origin as i128).rem_euclid(step as i128) == 0).then_some(s)
            }
            (Anchors::Grid { origin, step }, Body::Bucket) => {
                let k = floor_div(s as i128 - origin as i128, step as i128);
                Time::try_from(origin as i128 + k * step as i128).ok()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000_000;
    const HOUR: i64 = 60 * MINUTE;

    fn iv(start: i64, end: i64) -> Interval {
        Interval::new(start, end)
    }

    // The design's table of familiar windows (Windows: The shape). Each row
    // checks Reads and Owns at an anchor t.
    const T: i64 = 9 * HOUR;

    #[test]
    fn pointwise() {
        let w = Window::instant();
        let r = Role::span(0, 0);
        w.validate(&[r]).unwrap();
        assert_eq!(w.reads(&r, T), Interval::point(T));
        assert_eq!(w.body(T), Interval::point(T));
        assert_eq!(w.owner(T), Some(T));
    }

    #[test]
    fn at_each_reading_with_lookback() {
        let l = 15 * MINUTE;
        let w = Window::instant();
        let r = Role::span(l, 0);
        w.validate(&[r]).unwrap();
        // [t - L, t], both ends included.
        assert_eq!(w.reads(&r, T), iv(T - l, T + 1));
        assert_eq!(w.body(T), Interval::point(T));
    }

    #[test]
    fn rolling() {
        let (l, a) = (15 * MINUTE, 5 * MINUTE);
        let w = Window::grid_points(0, MINUTE).unwrap();
        let r = Role::span(l, a);
        w.validate(&[r]).unwrap();
        // [t - L, t + A], both ends included.
        assert_eq!(w.reads(&r, T), iv(T - l, T + a + 1));
        assert_eq!(w.body(T), Interval::point(T));
        assert_eq!(w.owner(T), Some(T));
        assert_eq!(w.owner(T + 1), None);
    }

    #[test]
    fn bucket() {
        let w = Window::buckets(0, HOUR).unwrap();
        let r = Role::span(0, 0);
        w.validate(&[r]).unwrap();
        assert_eq!(w.reads(&r, T), iv(T, T + HOUR));
        assert_eq!(w.body(T), iv(T, T + HOUR));
        assert_eq!(w.owner(T + 59 * MINUTE), Some(T));
        assert_eq!(w.owner(T + HOUR), Some(T + HOUR));
    }

    #[test]
    fn bucket_with_margins() {
        let (l, a) = (10 * MINUTE, 20 * MINUTE);
        let w = Window::buckets(0, HOUR).unwrap();
        let r = Role::span(l, a);
        w.validate(&[r]).unwrap();
        assert_eq!(w.reads(&r, T), iv(T - l, T + HOUR + a));
        assert_eq!(w.body(T), iv(T, T + HOUR));
    }

    #[test]
    fn latest_role_in_each_shape() {
        let m = 30 * MINUTE;
        let latest = Role::latest(Some(m));
        assert!(!latest.driving);
        for w in [
            Window::instant(),
            Window::grid_points(0, MINUTE).unwrap(),
            Window::buckets(0, HOUR).unwrap(),
        ] {
            w.validate(&[Role::span(0, 0), latest]).unwrap();
            // The latest reading in [t - max_age, t].
            assert_eq!(w.reads(&latest, T), iv(T - m, T + 1));
        }
        // With no max_age the search reaches the far past.
        let w = Window::instant();
        assert_eq!(w.reads(&Role::latest(None), T), iv(i64::MIN, T + 1));
    }

    #[test]
    fn laboratory_sample() {
        // At each laboratory sample, the hour of sensor readings before it.
        let w = Window::instant();
        let lab = Role::span(0, 0);
        let sensor = Role::span(HOUR, 0).driving(false);
        w.validate(&[lab, sensor]).unwrap();
        assert_eq!(w.reads(&sensor, T), iv(T - HOUR, T + 1));
        assert_eq!(w.reads(&lab, T), Interval::point(T));
        // A sensor reading at s is read by the samples in [s, s + 1h].
        assert_eq!(w.readers(&sensor, Interval::point(T)), iv(T, T + HOUR + 1));
        // The sensor alone drives nothing.
        assert_eq!(w.validate(&[sensor]), Err(ShapeError::NoDrivingRole));
    }

    #[test]
    fn running_total_reads_its_own_output() {
        let w = Window::buckets(0, HOUR).unwrap();
        let flow = Role::span(0, 0);
        let previous = Role::latest(None).own_ports();
        w.validate(&[flow, previous]).unwrap();
        assert_eq!(w.reads(&previous, T), iv(i64::MIN, T));
        // A changed total at 10:00 is read by every later hour, not by 10:00.
        let changed = Interval::point(10 * HOUR);
        assert_eq!(w.readers(&previous, changed), iv(10 * HOUR + 1, i64::MAX));
    }

    #[test]
    fn driving_latest_needs_max_age_on_a_grid() {
        let both = Role::latest(None).driving(true);
        Window::instant().validate(&[both, both]).unwrap();
        let grid = Window::buckets(0, HOUR).unwrap();
        assert_eq!(
            grid.validate(&[both]),
            Err(ShapeError::UnboundedDrivingLatest { role: 0 })
        );
        grid.validate(&[Role::latest(Some(HOUR)).driving(true)])
            .unwrap();
    }

    #[test]
    fn refusals() {
        assert_eq!(Window::buckets(0, 0), Err(ShapeError::NonPositiveStep));
        assert_eq!(Window::grid_points(0, -5), Err(ShapeError::NonPositiveStep));
        assert_eq!(
            Window::new(Anchors::Instant, Body::Bucket),
            Err(ShapeError::BucketWithoutGrid)
        );
        let w = Window::instant();
        let span = Role::span(0, 0);
        assert_eq!(
            w.validate(&[span, Role::span(-1, 0)]),
            Err(ShapeError::NegativeReach { role: 1 })
        );
        assert_eq!(
            w.validate(&[span, Role::latest(Some(0))]),
            Err(ShapeError::NonPositiveMaxAge { role: 1 })
        );
        assert_eq!(w.validate(&[]), Err(ShapeError::NoDrivingRole));
        let own = Role::span(HOUR, 0).own_ports();
        w.validate(&[span, own]).unwrap();
        assert_eq!(
            w.validate(&[span, own.driving(true)]),
            Err(ShapeError::DrivingOwnPorts { role: 1 })
        );
        assert_eq!(
            w.validate(&[span, Role::span(HOUR, 1).own_ports()]),
            Err(ShapeError::OwnPortsSpan { role: 1 })
        );
        assert_eq!(
            w.validate(&[span, Role::span(0, 0).own_ports()]),
            Err(ShapeError::OwnPortsSpan { role: 1 })
        );
    }

    #[test]
    fn anchors_in_a_range() {
        let w = Window::buckets(5, 10).unwrap();
        let a = w.anchors_in(iv(-20, 26)).unwrap();
        assert_eq!(a.iter().collect::<Vec<_>>(), vec![-15, -5, 5, 15, 25]);
        assert_eq!(a.len(), 5);
        assert!(w.anchors_in(iv(6, 15)).unwrap().is_empty());
        assert_eq!(Window::instant().anchors_in(iv(0, 10)), None);
        let all = Window::grid_points(0, 1)
            .unwrap()
            .anchors_in(Interval::ALL)
            .unwrap();
        assert_eq!(all.first(), Some(i64::MIN + 1));
        assert_eq!(all.last(), Some(i64::MAX - 1));
        assert_eq!(all.len(), u64::MAX - 1);
    }
}
