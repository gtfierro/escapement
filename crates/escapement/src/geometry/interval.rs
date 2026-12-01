//! Half-open intervals of event time and sets of them.

use std::fmt;

/// UTC nanoseconds. [`UNBOUNDED_START`] and [`UNBOUNDED_END`] mean
/// "unbounded" and are not valid reading times.
pub type Time = i64;

/// The start of an interval with no lower bound.
pub const UNBOUNDED_START: Time = i64::MIN;

/// The end of an interval with no upper bound.
pub const UNBOUNDED_END: Time = i64::MAX;

/// The times `t` with `start <= t < end`. Empty when `start >= end`.
/// Ordered by start, then end, so that intervals can key ordered sets.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Interval {
    /// The first time in the interval.
    pub start: Time,
    /// The first time after the interval.
    pub end: Time,
}

impl Interval {
    /// Every time.
    pub const ALL: Interval = Interval {
        start: UNBOUNDED_START,
        end: UNBOUNDED_END,
    };

    /// An interval with no times.
    pub const EMPTY: Interval = Interval { start: 0, end: 0 };

    /// `[start, end)`.
    pub const fn new(start: Time, end: Time) -> Self {
        Self { start, end }
    }

    /// The instant `t`, which is `[t, t + 1)`.
    pub const fn point(t: Time) -> Self {
        Self {
            start: t,
            end: t.saturating_add(1),
        }
    }

    /// Whether the interval holds no time.
    pub const fn is_empty(&self) -> bool {
        self.start >= self.end
    }

    /// Whether `t` lies in the interval.
    pub const fn contains(&self, t: Time) -> bool {
        self.start <= t && t < self.end
    }

    /// The times in both intervals. May be empty.
    pub fn intersect(&self, other: &Interval) -> Interval {
        Interval {
            start: self.start.max(other.start),
            end: self.end.min(other.end),
        }
    }

    /// Whether the two intervals share a time.
    pub fn meets(&self, other: &Interval) -> bool {
        !self.intersect(other).is_empty()
    }

    /// The smallest interval holding both, which must not be empty.
    pub fn hull(&self, other: &Interval) -> Interval {
        Interval {
            start: self.start.min(other.start),
            end: self.end.max(other.end),
        }
    }
}

impl fmt::Debug for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bound = |t: Time, f: &mut fmt::Formatter<'_>| match t {
            UNBOUNDED_START => f.write_str("-inf"),
            UNBOUNDED_END => f.write_str("+inf"),
            t => write!(f, "{t}"),
        };
        f.write_str("[")?;
        bound(self.start, f)?;
        f.write_str(", ")?;
        bound(self.end, f)?;
        f.write_str(")")
    }
}

/// A read interval cut to the span over which a binding is valid. An
/// intersection.
pub fn clip(reads: Interval, valid: Interval) -> Interval {
    reads.intersect(&valid)
}

/// A set of times, held as intervals that are sorted, disjoint, and do not
/// touch. `[1, 3)` and `[3, 5)` are held as `[1, 5)`.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct IntervalSet {
    intervals: Vec<Interval>,
}

impl IntervalSet {
    /// The empty set.
    pub const fn new() -> Self {
        Self {
            intervals: Vec::new(),
        }
    }

    /// Whether the set holds no time.
    pub fn is_empty(&self) -> bool {
        self.intervals.is_empty()
    }

    /// The number of intervals the set is held as.
    pub fn len(&self) -> usize {
        self.intervals.len()
    }

    /// The intervals, in order.
    pub fn intervals(&self) -> &[Interval] {
        &self.intervals
    }

    /// The intervals, in order.
    pub fn iter(&self) -> std::slice::Iter<'_, Interval> {
        self.intervals.iter()
    }

    /// The smallest interval that holds the whole set, or `None` when empty.
    pub fn hull(&self) -> Option<Interval> {
        Some(Interval::new(
            self.intervals.first()?.start,
            self.intervals.last()?.end,
        ))
    }

    /// Adds every time of `interval`.
    pub fn insert(&mut self, interval: Interval) {
        if interval.is_empty() {
            return;
        }
        // Intervals that overlap or touch the new one are merged with it.
        let lo = self.intervals.partition_point(|i| i.end < interval.start);
        let hi = self.intervals.partition_point(|i| i.start <= interval.end);
        let mut merged = interval;
        if lo < hi {
            merged.start = merged.start.min(self.intervals[lo].start);
            merged.end = merged.end.max(self.intervals[hi - 1].end);
        }
        self.intervals.splice(lo..hi, [merged]);
    }

    /// Whether `t` lies in the set.
    pub fn contains(&self, t: Time) -> bool {
        let i = self.intervals.partition_point(|i| i.end <= t);
        self.intervals.get(i).is_some_and(|i| i.contains(t))
    }

    /// Whether some time of `interval` lies in the set.
    pub fn meets(&self, interval: &Interval) -> bool {
        if interval.is_empty() {
            return false;
        }
        let i = self.intervals.partition_point(|i| i.end <= interval.start);
        self.intervals.get(i).is_some_and(|i| i.meets(interval))
    }

    /// The times in either set.
    pub fn union(&self, other: &IntervalSet) -> IntervalSet {
        let (a, b) = (&self.intervals, &other.intervals);
        let (mut i, mut j) = (0, 0);
        let mut out: Vec<Interval> = Vec::with_capacity(a.len() + b.len());
        let mut push = |interval: Interval| match out.last_mut() {
            Some(last) if interval.start <= last.end => {
                last.end = last.end.max(interval.end);
            }
            _ => out.push(interval),
        };
        while i < a.len() && j < b.len() {
            if a[i].start <= b[j].start {
                push(a[i]);
                i += 1;
            } else {
                push(b[j]);
                j += 1;
            }
        }
        for &interval in &a[i..] {
            push(interval);
        }
        for &interval in &b[j..] {
            push(interval);
        }
        IntervalSet { intervals: out }
    }

    /// The times in both sets.
    pub fn intersect(&self, other: &IntervalSet) -> IntervalSet {
        let (a, b) = (&self.intervals, &other.intervals);
        let (mut i, mut j) = (0, 0);
        let mut out = Vec::new();
        while i < a.len() && j < b.len() {
            let both = a[i].intersect(&b[j]);
            if !both.is_empty() {
                out.push(both);
            }
            if a[i].end < b[j].end {
                i += 1;
            } else {
                j += 1;
            }
        }
        // Pieces of disjoint, non-touching intervals cannot touch each other.
        IntervalSet { intervals: out }
    }

    /// The times in this set and not in `other`.
    pub fn subtract(&self, other: &IntervalSet) -> IntervalSet {
        let mut out = Vec::new();
        let b = &other.intervals;
        let mut j = 0;
        for &interval in &self.intervals {
            let mut rest = interval;
            while j < b.len() && b[j].end <= rest.start {
                j += 1;
            }
            let mut k = j;
            while k < b.len() && b[k].start < rest.end {
                if b[k].start > rest.start {
                    out.push(Interval::new(rest.start, b[k].start));
                }
                rest.start = rest.start.max(b[k].end);
                if rest.is_empty() {
                    break;
                }
                k += 1;
            }
            if !rest.is_empty() {
                out.push(rest);
            }
        }
        IntervalSet { intervals: out }
    }

    /// Reduces the set to at most `max` intervals, never fewer than one when
    /// the set is not empty, by filling the smallest gaps between intervals.
    /// The result holds every time of the set. Equal gaps are filled from the
    /// earliest.
    pub fn coalesce(&self, max: usize) -> IntervalSet {
        let max = max.max(1);
        let n = self.intervals.len();
        if n <= max {
            return self.clone();
        }
        // Gap i lies between interval i and interval i + 1. Gaps are positive
        // and may exceed i64::MAX, so they are measured in i128.
        let mut gaps: Vec<(i128, usize)> = self
            .intervals
            .windows(2)
            .enumerate()
            .map(|(i, w)| (w[1].start as i128 - w[0].end as i128, i))
            .collect();
        let fill_count = n - max;
        // Partition around the `fill_count`-th smallest gap; `(gap, index)` is a
        // total order so equal gaps still break ties from the earliest.
        gaps.select_nth_unstable(fill_count - 1);
        let mut fill = vec![false; n - 1];
        for &(_, i) in &gaps[..fill_count] {
            fill[i] = true;
        }
        let mut out = Vec::with_capacity(max);
        let mut current = self.intervals[0];
        for (i, next) in self.intervals[1..].iter().enumerate() {
            if fill[i] {
                current.end = next.end;
            } else {
                out.push(current);
                current = *next;
            }
        }
        out.push(current);
        IntervalSet { intervals: out }
    }

    /// Builds a set from intervals sorted by start, merging those that
    /// overlap or touch and dropping empty ones.
    fn from_sorted(sorted: Vec<Interval>) -> IntervalSet {
        let mut out: Vec<Interval> = Vec::with_capacity(sorted.len());
        for interval in sorted.into_iter().filter(|i| !i.is_empty()) {
            match out.last_mut() {
                Some(last) if interval.start <= last.end => {
                    last.end = last.end.max(interval.end);
                }
                _ => out.push(interval),
            }
        }
        IntervalSet { intervals: out }
    }
}

impl fmt::Debug for IntervalSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.intervals.iter()).finish()
    }
}

impl FromIterator<Interval> for IntervalSet {
    fn from_iter<I: IntoIterator<Item = Interval>>(iter: I) -> Self {
        let mut all: Vec<Interval> = iter.into_iter().collect();
        all.sort_by_key(|i| i.start);
        Self::from_sorted(all)
    }
}

impl From<Interval> for IntervalSet {
    fn from(interval: Interval) -> Self {
        Self::from_sorted(vec![interval])
    }
}

impl<'a> IntoIterator for &'a IntervalSet {
    type Item = &'a Interval;
    type IntoIter = std::slice::Iter<'a, Interval>;

    fn into_iter(self) -> Self::IntoIter {
        self.intervals.iter()
    }
}

impl IntoIterator for IntervalSet {
    type Item = Interval;
    type IntoIter = std::vec::IntoIter<Interval>;

    fn into_iter(self) -> Self::IntoIter {
        self.intervals.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(pairs: &[(i64, i64)]) -> IntervalSet {
        pairs.iter().map(|&(a, b)| Interval::new(a, b)).collect()
    }

    #[test]
    fn insert_merges_overlapping_and_touching() {
        let mut s = IntervalSet::new();
        s.insert(Interval::new(5, 7));
        s.insert(Interval::new(1, 3));
        s.insert(Interval::new(3, 4));
        assert_eq!(s, set(&[(1, 4), (5, 7)]));
        s.insert(Interval::new(4, 5));
        assert_eq!(s, set(&[(1, 7)]));
        s.insert(Interval::new(2, 2));
        assert_eq!(s, set(&[(1, 7)]));
    }

    #[test]
    fn subtract_and_intersect() {
        let a = set(&[(0, 10), (20, 30)]);
        let b = set(&[(2, 4), (8, 22), (29, 40)]);
        assert_eq!(a.subtract(&b), set(&[(0, 2), (4, 8), (22, 29)]));
        assert_eq!(a.intersect(&b), set(&[(2, 4), (8, 10), (20, 22), (29, 30)]));
    }

    #[test]
    fn coalesce_fills_smallest_gaps() {
        let s = set(&[(0, 1), (2, 3), (10, 11), (13, 14)]);
        assert_eq!(s.coalesce(3), set(&[(0, 3), (10, 11), (13, 14)]));
        assert_eq!(s.coalesce(2), set(&[(0, 3), (10, 14)]));
        assert_eq!(s.coalesce(1), set(&[(0, 14)]));
        assert_eq!(s.coalesce(0), set(&[(0, 14)]));
        assert_eq!(s.coalesce(9), s);
    }

    #[test]
    fn coalesce_survives_gaps_wider_than_i64() {
        let s = set(&[(i64::MIN, i64::MIN + 1), (0, 1), (i64::MAX - 1, i64::MAX)]);
        // The gap before 0 is 2^63 - 1 wide; the gap after 1 is 2^63 - 3.
        assert_eq!(
            s.coalesce(2),
            set(&[(i64::MIN, i64::MIN + 1), (0, i64::MAX)])
        );
    }

    #[test]
    fn point_at_the_end_is_empty() {
        assert!(Interval::point(i64::MAX).is_empty());
        assert!(Interval::point(i64::MAX - 1).contains(i64::MAX - 1));
    }
}
