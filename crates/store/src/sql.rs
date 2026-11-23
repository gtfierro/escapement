//! SQL text shared by both backends.
//!
//! Every value written into SQL is an integer, formatted by Rust, so nothing
//! a caller passes can change a statement's meaning. Constants rather than
//! parameters let DuckDB prune row groups and TimescaleDB exclude chunks
//! while planning. The unbounded times are never written: `i64::MIN` has no
//! literal in either dialect, and neither end is a valid reading time.

use escapement_series::{
    Edge, End, Epoch, Interval, IntervalSet, Key, StreamId, UNBOUNDED_END, UNBOUNDED_START,
};
use std::collections::BTreeMap;

/// Beyond this many intervals a selection is no longer written as one
/// predicate: the query filters on each stream's hull and joins the
/// intervals.
pub const LITERAL_TERMS: usize = 64;

/// Beyond this many streams, a selection that is not exact lists the
/// streams rather than writing each one's bounds.
pub const HULL_TERMS: usize = 8;

/// The earliest valid time, written in place of an unbounded start.
pub const FIRST_TIME: i64 = i64::MIN + 1;

/// The first window an edge search tries, from the requested end: one hour.
pub const FIRST_WINDOW: i64 = 3_600_000_000_000;

/// How much each later window is wider than the one before.
pub const WINDOW_GROWTH: i64 = 32;

/// `edge` limited to the `width` of its interval nearest its requested end.
pub fn window(edge: &Edge, width: i128) -> Edge {
    let (start, end) = (edge.interval.start as i128, edge.interval.end as i128);
    let interval = match edge.end {
        End::Newest if end - start > width => {
            Interval::new((end - width) as i64, edge.interval.end)
        }
        End::Oldest if end - start > width => {
            Interval::new(edge.interval.start, (start + width) as i64)
        }
        _ => edge.interval,
    };
    Edge { interval, ..*edge }
}

/// Requests merged per stream, so that overlapping requests read each
/// reading once.
pub fn merge(requests: &[(StreamId, Interval)]) -> BTreeMap<StreamId, IntervalSet> {
    let mut merged: BTreeMap<StreamId, IntervalSet> = BTreeMap::new();
    for &(stream, interval) in requests {
        if !interval.is_empty() {
            merged.entry(stream).or_default().insert(interval);
        }
    }
    merged
}

/// `event_time` within `interval`, or `None` when it has no bound.
pub fn time_bounds(interval: Interval) -> Option<String> {
    match (
        interval.start != UNBOUNDED_START,
        interval.end != UNBOUNDED_END,
    ) {
        (true, true) => Some(format!(
            "event_time >= {} AND event_time < {}",
            interval.start, interval.end
        )),
        (true, false) => Some(format!("event_time >= {}", interval.start)),
        (false, true) => Some(format!("event_time < {}", interval.end)),
        (false, false) => None,
    }
}

/// `stream IN (...)`, or `FALSE` for no streams.
pub fn streams_in(streams: impl IntoIterator<Item = StreamId>) -> String {
    let list: Vec<String> = streams.into_iter().map(|s| s.0.to_string()).collect();
    if list.is_empty() {
        "FALSE".to_owned()
    } else {
        format!("stream IN ({})", list.join(", "))
    }
}

/// A predicate over `stream` and `event_time`.
pub struct Selection {
    /// Selects the requested readings, or a superset of them when not
    /// `exact`.
    pub predicate: String,
    /// Whether the predicate selects exactly the requested readings. When
    /// not, `intervals` must be joined.
    pub exact: bool,
    /// Every requested interval, as (stream, start, end) with the start
    /// written as a valid time.
    pub intervals: Vec<(u32, i64, i64)>,
}

/// The predicate selecting `merged`.
pub fn select(merged: &BTreeMap<StreamId, IntervalSet>) -> Selection {
    let intervals: Vec<(u32, i64, i64)> = merged
        .iter()
        .flat_map(|(s, set)| {
            set.iter()
                .map(move |i| (s.0, i.start.max(FIRST_TIME), i.end))
        })
        .collect();
    let exact = intervals.len() <= LITERAL_TERMS;
    let mut terms = Vec::new();
    // Streams whose readings are selected at any time.
    let mut whole = Vec::new();
    for (stream, set) in merged {
        let parts: Vec<Option<String>> = if exact {
            set.iter().map(|i| time_bounds(*i)).collect()
        } else if merged.len() <= HULL_TERMS {
            vec![set.hull().and_then(time_bounds)]
        } else {
            // Many streams: listed, with the bounds of every interval
            // below. A term per stream costs more to evaluate than the
            // readings it saves.
            vec![None]
        };
        if parts.iter().any(Option::is_none) {
            whole.push(stream.to_string());
        } else {
            let parts: Vec<String> = parts.into_iter().flatten().collect();
            terms.push(format!("(stream = {stream} AND ({}))", parts.join(" OR ")));
        }
    }
    // The bounds of every interval together, a conjunct implied by the terms
    // that DuckDB can prune row groups with however many terms there are.
    let hull = merged
        .values()
        .filter_map(IntervalSet::hull)
        .reduce(|a, b| Interval::new(a.start.min(b.start), a.end.max(b.end)));
    if !whole.is_empty() {
        terms.push(format!("stream IN ({})", whole.join(", ")));
    }
    let predicate = match (terms.is_empty(), hull.and_then(time_bounds)) {
        (true, _) => "FALSE".to_owned(),
        (false, Some(bounds)) if merged.len() > 1 => {
            format!("{bounds} AND ({})", terms.join(" OR "))
        }
        (false, _) => terms.join(" OR "),
    };
    Selection {
        predicate,
        exact,
        intervals,
    }
}

/// The readings selected by `predicate`, as of `epoch`: the current rows
/// written by then, and the ended rows current then. A key appears once.
/// Both halves are always read: a later epoch may publish while the query
/// runs, and the rows it replaces are then only in `history`.
pub fn as_of(epoch: Epoch, columns: &str, predicate: &str) -> String {
    format!(
        "SELECT {columns} FROM readings WHERE ({predicate}) AND since <= {epoch} \
         UNION ALL \
         SELECT {columns} FROM history WHERE ({predicate}) AND since <= {epoch} AND until > {epoch}"
    )
}

/// The keys of `streams` that had a version begin or end in
/// `(after, through]`.
pub fn touched(streams: &str, after: Epoch, through: Epoch) -> String {
    format!(
        "SELECT stream, event_time FROM readings \
           WHERE {streams} AND since > {after} AND since <= {through} \
         UNION ALL \
         SELECT stream, event_time FROM history \
           WHERE {streams} AND ((since > {after} AND since <= {through}) \
                             OR (until > {after} AND until <= {through}))"
    )
}

/// Every version the snapshot at `through` can see, selected by
/// `predicate`; with `after`, those that began or ended in
/// `(after, through]`. Columns: stream, event_time, value, text, since,
/// until.
pub fn versions(through: Epoch, predicate: &str, after: Option<Epoch>) -> String {
    let (current, ended) = match after {
        Some(a) => (
            format!("AND since > {a}"),
            format!("AND (since > {a} OR (until > {a} AND until <= {through}))"),
        ),
        None => (String::new(), String::new()),
    };
    format!(
        "SELECT stream, event_time, value, text, since, NULL AS until FROM readings \
           WHERE ({predicate}) AND since <= {through} {current} \
         UNION ALL \
         SELECT stream, event_time, value, text, since, \
                CASE WHEN until <= {through} THEN until END AS until FROM history \
           WHERE ({predicate}) AND since <= {through} {ended}"
    )
}

/// The predicate selecting `streams` within `interval`.
pub fn streams_within(streams: Option<&[StreamId]>, interval: Interval) -> String {
    let mut parts = Vec::new();
    if let Some(streams) = streams {
        parts.push(streams_in(streams.iter().copied()));
    }
    if interval.is_empty() {
        parts.push("FALSE".to_owned());
    } else if let Some(bounds) = time_bounds(interval) {
        parts.push(bounds);
    }
    if parts.is_empty() {
        "TRUE".to_owned()
    } else {
        parts.join(" AND ")
    }
}

/// Keys grouped into runs: keys of one stream closer than `gap` share a run.
/// Each run is the interval from its first key to just after its last.
pub fn runs<'a>(keys: impl IntoIterator<Item = &'a Key>, gap: i64) -> Vec<(StreamId, Interval)> {
    let mut out: Vec<(StreamId, Interval)> = Vec::new();
    for key in keys {
        match out.last_mut() {
            Some((stream, run))
                if *stream == key.stream
                    && (key.time as i128) - (run.end as i128 - 1) <= gap as i128 =>
            {
                run.end = key.time + 1;
            }
            _ => out.push((key.stream, Interval::point(key.time))),
        }
    }
    out
}

/// A predicate selecting the keys of `runs`, at most `LITERAL_TERMS` terms:
/// each run when there are few, each stream's hull when there are more, and
/// the hull of every run when there are too many streams for either. The
/// time bounds are always constants, so that chunks outside them are
/// excluded while planning. Columns are named with `prefix`, such as
/// `readings.`.
pub fn runs_predicate(runs: &[(StreamId, Interval)], prefix: &str) -> String {
    let term = |stream: StreamId, i: Interval| {
        format!(
            "({prefix}stream = {stream} AND {prefix}event_time >= {} AND {prefix}event_time < {})",
            i.start, i.end
        )
    };
    let join = |terms: Vec<String>| terms.join(" OR ");
    if runs.is_empty() {
        return "FALSE".to_owned();
    }
    if runs.len() <= LITERAL_TERMS {
        return join(runs.iter().map(|&(s, i)| term(s, i)).collect());
    }
    let mut hulls: BTreeMap<StreamId, Interval> = BTreeMap::new();
    for &(s, i) in runs {
        hulls
            .entry(s)
            .and_modify(|h| *h = Interval::new(h.start.min(i.start), h.end.max(i.end)))
            .or_insert(i);
    }
    if hulls.len() <= LITERAL_TERMS {
        return join(hulls.into_iter().map(|(s, i)| term(s, i)).collect());
    }
    let (start, end) = hulls.values().fold((i64::MAX, i64::MIN), |(a, b), h| {
        (a.min(h.start), b.max(h.end))
    });
    format!("({prefix}event_time >= {start} AND {prefix}event_time < {end})")
}

/// `(a, b, c), (d, e, f)`: rows for a `VALUES` list.
#[cfg(feature = "postgres")]
pub fn values_rows<const N: usize>(rows: impl IntoIterator<Item = [String; N]>) -> String {
    let mut out = String::new();
    for (i, row) in rows.into_iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push('(');
        out.push_str(&row.join(", "));
        out.push(')');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_join_close_keys() {
        let keys = [
            Key::new(StreamId(1), 0),
            Key::new(StreamId(1), 5),
            Key::new(StreamId(1), 100),
            Key::new(StreamId(2), 101),
        ];
        assert_eq!(
            runs(&keys, 10),
            vec![
                (StreamId(1), Interval::new(0, 6)),
                (StreamId(1), Interval::new(100, 101)),
                (StreamId(2), Interval::new(101, 102)),
            ]
        );
    }

    #[test]
    fn many_streams_are_bounded_by_time() {
        let keys: Vec<Key> = (0..100)
            .map(|s| Key::new(StreamId(s), 1000 + s as i64))
            .collect();
        let runs = runs(&keys, 10);
        assert_eq!(
            runs_predicate(&runs, "r."),
            "(r.event_time >= 1000 AND r.event_time < 1100)"
        );
    }

    #[test]
    fn unbounded_ends_are_not_written() {
        assert_eq!(time_bounds(Interval::ALL), None);
        assert_eq!(
            time_bounds(Interval::new(i64::MIN, 5)).as_deref(),
            Some("event_time < 5")
        );
        let merged = merge(&[(StreamId(3), Interval::new(i64::MIN, i64::MAX))]);
        assert_eq!(select(&merged).predicate, "stream IN (3)");
    }
}
