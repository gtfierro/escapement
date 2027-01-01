//! Group the requests of one lookup by the storage span they fall in.
//!
//! A lookup reads whatever its streams hold between its first and last
//! time. One batch can hold an import of old readings beside a current one,
//! or a single late reading beside hundreds of current ones, and a lookup
//! over both would read every reading of the years between. A lookup per
//! span reads only spans that a request touches, and only between the
//! requests there. Requests that run on from one span to the next, as a
//! file of daily readings over years does, stay one lookup. Grouping decides
//! what is read, never what is found.

use crate::geometry::{Interval, Time, UNBOUNDED_START};
use crate::series::{Result, StreamId};
use crate::store::StoragePolicy;
use std::collections::{BTreeMap, BTreeSet};

/// The requests of one lookup that fall in one storage span, either single
/// readings or longer intervals.
#[derive(Debug, PartialEq)]
pub(super) struct Group {
    /// The smallest interval that holds the requests.
    pub hull: Interval,
    /// The requests' streams, each once, in order.
    pub streams: Vec<StreamId>,
    /// The requests, in the order given.
    pub requests: Vec<(StreamId, Interval)>,
}

impl Group {
    /// Whether every request is for a single reading.
    pub fn points(&self) -> bool {
        self.requests
            .iter()
            .all(|(_, i)| *i == Interval::point(i.start))
    }
}

/// The requests of one lookup, grouped.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Groups {
    /// The groups of single readings, in order of time, then those of longer
    /// intervals. One covers a span, neighboring spans its requests run on
    /// through, or with very many groups, the small gaps between some. The
    /// hulls of one kind do not overlap.
    pub spans: Vec<Group>,
    /// Requests that hold a whole span or more, such as the deletion of a
    /// stream. Splitting them would only repeat the lookup.
    pub long: Vec<(StreamId, Interval)>,
}

/// Groups `requests`, which are nonempty and in order of stream and then
/// time. A request that crosses into the next span is split where it does.
pub(super) fn by_span(
    policy: &StoragePolicy,
    requests: impl IntoIterator<Item = (StreamId, Interval)>,
) -> Result<Groups> {
    // Single readings, then longer intervals. A span can hold a group of each,
    // so that one interval among many readings does not turn their lookup
    // into the slower one.
    let mut groups: [BTreeMap<Time, Group>; 2] = Default::default();
    // Consecutive requests are mostly one stream's in one span. Hold that
    // group outside the maps rather than finding it for each request.
    let mut open: Option<(Interval, usize, Group)> = None;
    let mut long = Vec::new();
    for (stream, mut rest) in requests {
        if rest.start == UNBOUNDED_START {
            long.push((stream, rest));
            continue;
        }
        while !rest.is_empty() {
            let span = match &open {
                Some((span, ..)) if span.contains(rest.start) => *span,
                _ => policy.span(rest.start)?,
            };
            // Past the end of the next span, the request holds that span.
            let width = i128::from(policy.partition_interval);
            if i128::from(rest.end) > i128::from(span.end) + width {
                long.push((stream, rest));
                break;
            }
            let part = Interval::new(rest.start, rest.end.min(span.end));
            rest.start = part.end;
            let kind = usize::from(part != Interval::point(part.start));
            if open
                .as_ref()
                .is_none_or(|(held, of, _)| (*held, *of) != (span, kind))
            {
                if let Some((held, of, group)) = open.take() {
                    groups[of].insert(held.start, group);
                }
                let group = groups[kind].remove(&span.start).unwrap_or(Group {
                    hull: part,
                    streams: Vec::new(),
                    requests: Vec::new(),
                });
                open = Some((span, kind, group));
            }
            let (.., group) = open.as_mut().expect("the request's group");
            group.hull = group.hull.hull(&part);
            if group.streams.last() != Some(&stream) {
                group.streams.push(stream);
            }
            group.requests.push((stream, part));
        }
    }
    if let Some((held, of, group)) = open {
        groups[of].insert(held.start, group);
    }
    let spans = groups
        .into_iter()
        .flat_map(|kind| join(policy, kind.into_values().collect(), MOST_GROUPS))
        .collect();
    Ok(Groups { spans, long })
}

/// The most lookups for one kind of request. A lookup takes a few
/// milliseconds before it reads anything, so hundreds of them, for monthly
/// samples over decades, cost more than reading across some of the gaps.
const MOST_GROUPS: usize = 64;

/// Joins groups, in order of time, that run on, and then across the
/// smallest gaps until at most `most` are left.
fn join(policy: &StoragePolicy, groups: Vec<Group>, most: usize) -> Vec<Group> {
    let mut joined = merge(groups, |_, a, b| runs_on(policy, a, b));
    if joined.len() > most {
        let mut gaps: Vec<(i128, usize)> = joined
            .windows(2)
            .enumerate()
            .map(|(i, pair)| (gap(&pair[0], &pair[1]), i + 1))
            .collect();
        gaps.sort_unstable();
        let across: BTreeSet<usize> = (gaps.iter())
            .take(joined.len() - most)
            .map(|(_, i)| *i)
            .collect();
        joined = merge(joined, |i, _, _| across.contains(&i));
    }
    joined
}

/// Merges each group into the one before it where `with` says so, given the
/// group's index.
fn merge(groups: Vec<Group>, with: impl Fn(usize, &Group, &Group) -> bool) -> Vec<Group> {
    let mut merged: Vec<Group> = Vec::with_capacity(groups.len());
    for (i, group) in groups.into_iter().enumerate() {
        match merged.last_mut() {
            Some(last) if with(i, last, &group) => {
                last.hull = last.hull.hull(&group.hull);
                last.requests.extend(group.requests);
                if last.streams != group.streams {
                    last.streams.extend(group.streams);
                    last.streams.sort_unstable();
                    last.streams.dedup();
                }
            }
            _ => merged.push(group),
        }
    }
    merged
}

/// The time between two groups.
fn gap(a: &Group, b: &Group) -> i128 {
    i128::from(b.hull.start) - i128::from(a.hull.end)
}

/// Whether one lookup over both groups reads little more than one of each:
/// the same streams, with a small part of a span between them.
fn runs_on(policy: &StoragePolicy, a: &Group, b: &Group) -> bool {
    gap(a, b) <= i128::from(policy.partition_interval / 8) && a.streams == b.streams
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::UNBOUNDED_END;

    fn policy() -> StoragePolicy {
        StoragePolicy {
            partition_interval: 100,
            ..StoragePolicy::default()
        }
    }

    /// An interval in time since the start of a span.
    fn over(start: Time, end: Time) -> Interval {
        let origin = crate::store::PARTITION_ORIGIN;
        Interval::new(origin + start, origin + end)
    }

    fn at(time: Time) -> Interval {
        over(time, time + 1)
    }

    /// An import of two streams beside current readings of one of them and
    /// of a third: the spans between are in no group.
    #[test]
    fn distant_requests_do_not_share_a_group() {
        let requests = [
            (1, at(5)),
            (1, over(20, 90)),
            (1, at(5030)),
            (2, at(7)),
            (3, at(5001)),
        ]
        .map(|(s, i)| (StreamId(s), i));
        let groups = by_span(&policy(), requests).unwrap();
        assert_eq!(
            groups,
            Groups {
                spans: vec![
                    Group {
                        hull: over(5, 8),
                        streams: vec![StreamId(1), StreamId(2)],
                        requests: vec![requests[0], requests[3]],
                    },
                    Group {
                        hull: over(5001, 5031),
                        streams: vec![StreamId(1), StreamId(3)],
                        requests: vec![requests[2], requests[4]],
                    },
                    Group {
                        hull: over(20, 90),
                        streams: vec![StreamId(1)],
                        requests: vec![requests[1]],
                    },
                ],
                long: vec![],
            }
        );
        let points: Vec<bool> = groups.spans.iter().map(Group::points).collect();
        assert_eq!(points, [true, true, false]);
    }

    /// Requests spread over very many spans still make a bounded number of
    /// lookups, joined where they are closest.
    #[test]
    fn many_distant_requests_join_across_the_smallest_gaps() {
        // Pairs of spans 200 apart, each pair 1000 from the next.
        let requests: Vec<(StreamId, Interval)> = (0..3)
            .flat_map(|s| {
                (0..100).flat_map(move |i| {
                    [i * 1000 + s, i * 1000 + 200 + s].map(|t| (StreamId(s as u32), at(t)))
                })
            })
            .collect();
        let groups = by_span(&policy(), requests.clone()).unwrap();
        assert_eq!((groups.spans.len(), groups.long.len()), (MOST_GROUPS, 0));
        let mut kept: Vec<_> = groups
            .spans
            .iter()
            .flat_map(|g| g.requests.clone())
            .collect();
        kept.sort_unstable_by_key(|(s, i)| (*s, i.start));
        assert_eq!(kept, requests);
        for pair in groups.spans.windows(2) {
            assert!(pair[0].hull.end <= pair[1].hull.start);
        }
        for group in &groups.spans {
            assert_eq!(group.streams, [StreamId(0), StreamId(1), StreamId(2)]);
            assert!(
                group
                    .requests
                    .iter()
                    .all(|(_, i)| group.hull.start <= i.start && i.end <= group.hull.end)
            );
        }
        // With room for each pair, no pair is split and no two are joined.
        let policy = policy();
        let near = join(&policy, groups_of(&policy, &requests), 100);
        assert_eq!(near.len(), 100);
        assert!(near.iter().all(|g| g.hull.end - g.hull.start == 203));
    }

    /// One group for each request, unjoined, in order of time.
    fn groups_of(policy: &StoragePolicy, requests: &[(StreamId, Interval)]) -> Vec<Group> {
        let mut spans: BTreeMap<Time, Vec<(StreamId, Interval)>> = BTreeMap::new();
        for (stream, interval) in requests {
            let span = policy.span(interval.start).unwrap().start;
            spans.entry(span).or_default().push((*stream, *interval));
        }
        spans
            .into_values()
            .map(|requests| Group {
                hull: requests[1..]
                    .iter()
                    .fold(requests[0].1, |h, (_, i)| h.hull(i)),
                streams: requests.iter().map(|(s, _)| *s).collect(),
                requests,
            })
            .collect()
    }

    /// Daily readings of the same streams over many spans are one lookup.
    /// A wide gap, or streams that only one side holds, still divides it.
    #[test]
    fn requests_that_run_on_through_spans_stay_one_group() {
        let every = |step: usize, streams: &[u32]| -> Vec<(StreamId, Interval)> {
            streams
                .iter()
                .flat_map(|&s| (0..500).step_by(step).map(move |t| (StreamId(s), at(t))))
                .collect()
        };
        let count = |requests: Vec<_>| by_span(&policy(), requests).unwrap().spans.len();
        assert_eq!(count(every(10, &[1, 2])), 1);
        assert_eq!(count(every(50, &[1, 2])), 5);
        let mut uneven = every(10, &[1]);
        uneven.push((StreamId(2), at(150)));
        assert_eq!(count(uneven), 3);
    }

    /// The pieces of a request cover exactly its times, on both sides of the
    /// origin. One that holds a whole span stays whole.
    #[test]
    fn requests_split_where_they_leave_a_span() {
        let s = StreamId(0);
        let split = |interval| {
            let groups = by_span(&policy(), [(s, interval)]).unwrap();
            let parts: Vec<Interval> = groups
                .spans
                .iter()
                .flat_map(|g| g.requests.iter().map(|r| r.1))
                .collect();
            (parts, groups.long)
        };
        assert_eq!(split(over(0, 100)), (vec![over(0, 100)], vec![]));
        assert_eq!(split(over(-1, 1)), (vec![over(-1, 0), over(0, 1)], vec![]));
        assert_eq!(
            split(over(-150, 0)),
            (vec![over(-150, -100), over(-100, 0)], vec![])
        );
        for long in [
            over(99, 201),
            Interval::ALL,
            Interval::new(5, UNBOUNDED_END),
            Interval::new(UNBOUNDED_START, 5),
        ] {
            assert_eq!(split(long), (vec![], vec![(s, long)]));
        }
        assert_eq!(by_span(&policy(), []).unwrap(), Groups::default());
    }
}
