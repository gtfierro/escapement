//! SQL text shared by both backends.
//!
//! Every value written into SQL is an integer, formatted by Rust, so nothing
//! a caller passes can change a statement's meaning. Constants rather than
//! parameters let DuckDB prune row groups and TimescaleDB exclude chunks
//! while planning. The unbounded times are never written: `i64::MIN` has no
//! literal in either dialect, and neither end is a valid reading time.

use crate::geometry::{Interval, IntervalSet, UNBOUNDED_END, UNBOUNDED_START};
use crate::series::{Edge, Epoch, FeedKey, Key, StreamId, Values, by_stream};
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

/// Requests merged per stream, so that overlapping requests read each
/// reading once.
pub fn merge(requests: &[(StreamId, Interval)]) -> BTreeMap<StreamId, IntervalSet> {
    by_stream(requests.iter().copied())
}

/// An edge request's interval and limit as SQL values: (lo, hi, limit), the
/// start written as a valid time.
pub fn edge_bounds(edge: &Edge) -> (i64, i64, i64) {
    (
        edge.interval.start.max(FIRST_TIME),
        edge.interval.end,
        edge.limit.min(i64::MAX as u64) as i64,
    )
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

/// `column IN (...)`, or `FALSE` for no streams.
pub fn streams_in(column: &str, streams: impl IntoIterator<Item = StreamId>) -> String {
    let list: Vec<String> = streams.into_iter().map(|s| s.0.to_string()).collect();
    if list.is_empty() {
        "FALSE".to_owned()
    } else {
        format!("{column} IN ({})", list.join(", "))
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
    let all_unbounded = !merged.is_empty()
        && merged
            .values()
            .all(|set| set.iter().count() == 1 && set.hull() == Some(Interval::ALL));
    let exact = intervals.len() <= LITERAL_TERMS || all_unbounded;
    let mut terms = Vec::new();
    // Streams whose readings are selected at any time.
    let mut whole = Vec::new();
    for (stream, set) in merged {
        // The stream's time bounds, or `None` to select it at any time.
        let parts: Option<Vec<String>> = if exact {
            set.iter().map(|i| time_bounds(*i)).collect()
        } else if merged.len() <= HULL_TERMS {
            set.hull().and_then(time_bounds).map(|b| vec![b])
        } else {
            // Many streams: listed, with the bounds of every interval
            // below. A term per stream costs more to evaluate than the
            // readings it saves.
            None
        };
        match parts {
            Some(parts) => terms.push(format!("(stream = {stream} AND ({}))", parts.join(" OR "))),
            None => whole.push(stream.to_string()),
        }
    }
    // The bounds of every interval together, a conjunct implied by the terms
    // that DuckDB can prune row groups with however many terms there are.
    let hull = merged
        .values()
        .filter_map(IntervalSet::hull)
        .reduce(|a, b| a.hull(&b));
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

/// The SQL conjunct restricting readings to `values`, or empty for all kinds.
/// Pushed into both `readings` and `history` so DuckDB can prune row groups
/// whose other-kind column is all NULL and PostgreSQL skips non-matching rows
/// before `LIMIT`.
pub fn value_clause(values: Option<Values>) -> &'static str {
    match values {
        None => "",
        Some(Values::Number) => " AND value IS NOT NULL",
        Some(Values::Text) => " AND text IS NOT NULL",
    }
}

/// The readings selected by `predicate` and `values`, as of `epoch`: the
/// current rows written by then, and the ended rows current then. A key
/// appears once. Both halves are always read: a later epoch may publish while
/// the query runs, and the rows it replaces are then only in `history`.
pub fn as_of(epoch: Epoch, columns: &str, predicate: &str, values: Option<Values>) -> String {
    let filter = value_clause(values);
    format!(
        "SELECT {columns} FROM readings WHERE ({predicate}){filter} AND since <= {epoch} \
         UNION ALL \
         SELECT {columns} FROM history WHERE ({predicate}){filter} AND since <= {epoch} AND until > {epoch}"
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

/// The change feed of the epochs `(after, through]`, after `from`, with
/// `skip` rows passed over and at most `limit` returned, in feed order.
/// Columns: epoch, stream, event_time, value, text, since, began.
pub fn feed(after: Epoch, through: Epoch, from: Option<FeedKey>, skip: u64, limit: u64) -> String {
    let within = |column: &str| format!("{column} > {after} AND {column} <= {through}");
    let (began, ended) = (within("since"), within("until"));
    // Written out rather than as a row comparison, which the two dialects
    // do not share.
    let after_key = match from {
        None => "TRUE".to_owned(),
        Some(k) => format!(
            "epoch > {e} OR (epoch = {e} AND (stream > {s} OR (stream = {s} AND \
             (event_time > {t} OR (event_time = {t} AND began > {b})))))",
            e = k.epoch,
            s = k.stream,
            t = k.time,
            b = if k.began { "TRUE" } else { "FALSE" },
        ),
    };
    let int = |n: u64| n.min(i64::MAX as u64);
    format!(
        "SELECT * FROM (\
           SELECT since AS epoch, stream, event_time, value, text, since, TRUE AS began \
             FROM readings WHERE {began} \
           UNION ALL \
           SELECT since AS epoch, stream, event_time, value, text, since, TRUE AS began \
             FROM history WHERE {began} \
           UNION ALL \
           SELECT until AS epoch, stream, event_time, value, text, since, FALSE AS began \
             FROM history WHERE {ended}\
         ) x WHERE {after_key} \
         ORDER BY epoch, stream, event_time, began LIMIT {} OFFSET {}",
        int(limit),
        int(skip),
    )
}

/// The last request epoch `epoch` or an earlier one applied, or no row.
pub fn applied_at(epoch: Epoch) -> String {
    format!(
        "SELECT last_request FROM epochs WHERE epoch <= {epoch} AND last_request IS NOT NULL \
         ORDER BY epoch DESC LIMIT 1"
    )
}

/// The predicate selecting `streams` within `interval`.
pub fn streams_within(streams: Option<&[StreamId]>, interval: Interval) -> String {
    let mut parts = Vec::new();
    if let Some(streams) = streams {
        parts.push(streams_in("stream", streams.iter().copied()));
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
        hulls.entry(s).and_modify(|h| *h = h.hull(&i)).or_insert(i);
    }
    if hulls.len() <= LITERAL_TERMS {
        return join(hulls.into_iter().map(|(s, i)| term(s, i)).collect());
    }
    let all = hulls
        .values()
        .copied()
        .reduce(|a, b| a.hull(&b))
        .expect("runs");
    format!(
        "({prefix}event_time >= {} AND {prefix}event_time < {})",
        all.start, all.end
    )
}

/// Inserts the epoch's new versions, from the temporary table `began`.
pub fn insert_began(epoch: Epoch) -> String {
    format!("INSERT INTO readings SELECT stream, event_time, value, text, {epoch} FROM began")
}

/// Deletes the versions that ended at or before `before`, and records it
/// as the retention point.
pub fn prune(before: Epoch) -> String {
    format!(
        "DELETE FROM history WHERE until <= {before}; \
         UPDATE store_state SET retention = {before};"
    )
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
