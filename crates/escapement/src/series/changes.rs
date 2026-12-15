//! The epoch being built: its difference from the published snapshot.

use crate::geometry::{Interval, IntervalSet, Time};
use crate::series::batch::Reading;
use crate::series::error::{Error, Result};
use crate::series::store::by_stream;
use crate::series::types::{Epoch, Key, StreamId, Value};
use std::collections::{BTreeMap, BTreeSet};

/// One mutation of a request.
#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    /// Writes `value` at the key. Writing the value a key already holds
    /// changes nothing.
    Put {
        /// The stream.
        stream: StreamId,
        /// The event time. Neither unbounded end.
        time: Time,
        /// The value.
        value: Value,
    },
    /// Deletes every reading of `stream` in `interval`. A single key is the
    /// interval `[t, t + 1)`.
    Delete {
        /// The stream.
        stream: StreamId,
        /// The times deleted.
        interval: Interval,
    },
}

/// What an epoch does to one key: the value published before it, and the
/// value it will have. The two always differ.
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    /// The value as of the base epoch, if the key had one.
    pub before: Option<Value>,
    /// The value after this epoch, or `None` if the epoch deletes it.
    pub after: Option<Value>,
}

/// The difference an epoch being built makes to the published snapshot it
/// starts from, its base.
///
/// Only net effects are held: a key that ends the epoch with the value it had
/// at the base is not in `Changes`, however often the epoch wrote it. Every
/// new value is finite: [`apply`](Self::apply) refuses any other.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Changes {
    base: Epoch,
    keys: BTreeMap<Key, Change>,
}

fn key_range(stream: StreamId, interval: Interval) -> std::ops::Range<Key> {
    Key::new(stream, interval.start)..Key::new(stream, interval.end.max(interval.start))
}

impl Changes {
    /// No changes, on top of epoch `base`.
    pub fn new(base: Epoch) -> Self {
        Self {
            base,
            keys: BTreeMap::new(),
        }
    }

    /// The published epoch these changes start from. They publish as
    /// `base + 1`.
    pub fn base(&self) -> Epoch {
        self.base
    }

    /// The number of keys the epoch alters.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// Whether the epoch alters no key.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// What the epoch does to `key`, if anything.
    pub fn get(&self, key: &Key) -> Option<&Change> {
        self.keys.get(key)
    }

    /// Every key the epoch alters, in order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Key, &Change)> {
        self.keys.iter()
    }

    /// The keys of `stream` in `interval` that the epoch alters, in order.
    pub fn range(
        &self,
        stream: StreamId,
        interval: Interval,
    ) -> impl DoubleEndedIterator<Item = (&Key, &Change)> {
        self.keys.range(key_range(stream, interval))
    }

    /// The keys whose published version this epoch ends: replaced or
    /// deleted.
    pub fn ended(&self) -> impl Iterator<Item = &Key> {
        self.keys
            .iter()
            .filter(|(_, c)| c.before.is_some())
            .map(|(k, _)| k)
    }

    /// The new versions this epoch begins.
    pub fn began(&self) -> impl Iterator<Item = (&Key, &Value)> {
        self.keys
            .iter()
            .filter_map(|(k, c)| c.after.as_ref().map(|v| (k, v)))
    }

    /// The streams the epoch alters.
    pub fn streams(&self) -> BTreeSet<StreamId> {
        self.keys.keys().map(|k| k.stream).collect()
    }

    /// The times of `stream` the epoch alters, as points.
    pub fn changed(&self, stream: StreamId) -> IntervalSet {
        let mut set = IntervalSet::new();
        for (key, _) in self.range(stream, Interval::ALL) {
            set.insert(Interval::point(key.time));
        }
        set
    }

    /// The changes to `streams` alone, on the same base.
    pub fn restrict(&self, streams: &BTreeSet<StreamId>) -> Changes {
        let mut keys = BTreeMap::new();
        for &stream in streams {
            keys.extend(
                self.range(stream, Interval::ALL)
                    .map(|(k, c)| (*k, c.clone())),
            );
        }
        Changes {
            base: self.base,
            keys,
        }
    }

    /// The changes to `streams` within `interval` alone, on the same base.
    pub fn restrict_within(&self, streams: &BTreeSet<StreamId>, interval: Interval) -> Changes {
        let mut keys = BTreeMap::new();
        for &stream in streams {
            keys.extend(self.range(stream, interval).map(|(k, c)| (*k, c.clone())));
        }
        Changes {
            base: self.base,
            keys,
        }
    }

    /// Replaces the changes to `streams` with those `other` makes to them.
    /// Refuses `other` on another base, or with changes to other streams.
    pub fn replace(&mut self, streams: &BTreeSet<StreamId>, other: &Changes) -> Result<()> {
        if other.base != self.base {
            return Err(Error::Invalid(format!(
                "changes on top of epoch {} cannot replace changes on top of epoch {}",
                other.base, self.base
            )));
        }
        if let Some((key, _)) = other
            .keys
            .iter()
            .find(|(k, _)| !streams.contains(&k.stream))
        {
            return Err(Error::Invalid(format!(
                "a change to stream {} is not among the streams replaced",
                key.stream.0
            )));
        }
        for &stream in streams {
            let keys: Vec<Key> = self.range(stream, Interval::ALL).map(|(k, _)| *k).collect();
            for key in keys {
                self.keys.remove(&key);
            }
        }
        self.keys
            .extend(other.keys.iter().map(|(k, c)| (*k, c.clone())));
        Ok(())
    }

    /// Moves the changes onto the later published epoch `base`, to publish
    /// as `base + 1`. Refuses a base before the present one.
    ///
    /// Nothing is read or checked: the caller states that no epoch in
    /// between touched a key these changes alter, so every `before` value
    /// still holds. The evaluator relies on it for derived streams, which
    /// only it writes: it reads at one epoch and commits after the driver
    /// has published others. A publication refuses rebased changes when an
    /// epoch in between gave a key they alter a value or took its value
    /// away, because the keys it would move no longer match the keys it
    /// ends. The reference store also refuses a value replaced in between;
    /// the SQL stores, which compare only which keys hold a value, do not.
    pub fn rebase(&mut self, base: Epoch) -> Result<()> {
        if base < self.base {
            return Err(Error::Invalid(format!(
                "changes on top of epoch {} cannot be moved back to epoch {base}",
                self.base
            )));
        }
        self.base = base;
        Ok(())
    }

    /// The keys and intervals `ops` touch: a point for each put, the
    /// interval of each delete. To apply `ops`, read the published readings
    /// there.
    pub fn touched(ops: &[Op]) -> Vec<(StreamId, Interval)> {
        ops.iter()
            .map(|op| match op {
                Op::Put { stream, time, .. } => (*stream, Interval::point(*time)),
                Op::Delete { stream, interval } => (*stream, *interval),
            })
            .filter(|(_, i)| !i.is_empty())
            .collect()
    }

    /// Applies `ops` in order, a later one winning. `published` must hold
    /// every published reading, as of the base epoch, in the intervals
    /// [`touched`](Self::touched) returns for `ops`; readings outside them
    /// are ignored.
    ///
    /// Refuses the whole batch, changing nothing, if a put is not finite or
    /// is at an unbounded time.
    pub fn apply(&mut self, ops: &[Op], published: &[Reading]) -> Result<()> {
        self.apply_rows(ops, published)
    }

    /// [`apply`](Self::apply), with the published readings as rows.
    pub fn apply_rows(&mut self, ops: &[Op], published: &[Reading]) -> Result<()> {
        let mut inserts = published.is_empty() && self.keys.is_empty();
        for op in ops {
            if let Op::Put { time, value, .. } = op {
                value.check()?;
                if !Key::valid_time(*time) {
                    return Err(Error::Invalid(format!(
                        "{time} is not a valid reading time"
                    )));
                }
            } else {
                inserts = false;
            }
        }
        // A fresh import often touches only absent keys. After the whole
        // batch passes validation there is no before image to merge. Build
        // the final map once, in request order so the last put always wins.
        if inserts {
            for op in ops {
                if let Op::Put {
                    stream,
                    time,
                    value,
                } = op
                {
                    self.keys.insert(
                        Key::new(*stream, *time),
                        Change {
                            before: None,
                            after: Some(value.clone()),
                        },
                    );
                }
            }
            return Ok(());
        }
        let touched = by_stream(Self::touched(ops));
        let inside = |key: &Key| {
            touched
                .get(&key.stream)
                .is_some_and(|s| s.contains(key.time))
        };

        // For each key the batch may alter: its value at the base, and its
        // value now.
        let mut local: BTreeMap<Key, (Option<Value>, Option<Value>)> = BTreeMap::new();
        for reading in published {
            let key = reading.key();
            if inside(&key) && !self.keys.contains_key(&key) {
                local.insert(
                    key,
                    (Some(reading.value.clone()), Some(reading.value.clone())),
                );
            }
        }
        for (stream, set) in &touched {
            for interval in set {
                for (key, change) in self.keys.range(key_range(*stream, *interval)) {
                    local.insert(*key, (change.before.clone(), change.after.clone()));
                }
            }
        }
        for op in ops {
            match op {
                Op::Put {
                    stream,
                    time,
                    value,
                } => {
                    local
                        .entry(Key::new(*stream, *time))
                        .or_insert((None, None))
                        .1 = Some(value.clone());
                }
                Op::Delete { stream, interval } => {
                    for (_, (_, now)) in local.range_mut(key_range(*stream, *interval)) {
                        *now = None;
                    }
                }
            }
        }
        for (key, (before, after)) in local {
            if before == after {
                self.keys.remove(&key);
            } else {
                self.keys.insert(key, Change { before, after });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const S: StreamId = StreamId(0);

    fn put(time: i64, x: f64) -> Op {
        Op::Put {
            stream: S,
            time,
            value: Value::Number(x),
        }
    }

    fn delete(start: i64, end: i64) -> Op {
        Op::Delete {
            stream: S,
            interval: Interval::new(start, end),
        }
    }

    fn published(pairs: &[(i64, f64)]) -> Vec<Reading> {
        pairs
            .iter()
            .map(|&(time, x)| Reading {
                stream: S,
                time,
                value: Value::Number(x),
            })
            .collect()
    }

    #[test]
    fn restricting_and_replacing_streams() {
        let t = StreamId(9);
        let mut c = Changes::new(2);
        let other = |s: StreamId, time: i64, x: f64| Op::Put {
            stream: s,
            time,
            value: Value::Number(x),
        };
        c.apply_rows(&[put(1, 1.0), put(2, 2.0), other(t, 1, 3.0)], &[])
            .unwrap();
        let only_s = c.restrict(&[S].into());
        assert_eq!(only_s.len(), 2);
        assert_eq!(only_s.base(), 2);
        let mut replacement = Changes::new(2);
        replacement.apply_rows(&[put(5, 5.0)], &[]).unwrap();
        c.replace(&[S].into(), &replacement).unwrap();
        let keys: Vec<Key> = c.iter().map(|(k, _)| *k).collect();
        assert_eq!(keys, [Key::new(S, 5), Key::new(t, 1)]);
        // Changes to a stream not replaced, or on another base, are refused.
        assert!(c.replace(&[t].into(), &replacement).is_err());
        assert!(c.replace(&[S].into(), &Changes::new(3)).is_err());
    }

    #[test]
    fn rebasing_moves_the_base_forward_only() {
        let mut c = Changes::new(2);
        c.apply_rows(&[put(1, 1.0)], &[]).unwrap();
        c.rebase(5).unwrap();
        assert_eq!(c.base(), 5);
        assert_eq!(c.len(), 1);
        assert!(c.rebase(4).is_err());
        assert_eq!(c.base(), 5);
    }

    #[test]
    fn fresh_inserts_match_the_merge_path_and_validate_before_writing() {
        let ops = [
            put(4, 1.0),
            put(1, 3.0),
            Op::Put {
                stream: StreamId(7),
                time: 4,
                value: Value::text("raw"),
            },
            put(4, 2.0),
        ];
        let mut fresh = Changes::new(8);
        assert!(
            fresh
                .apply_rows(&[put(1, 0.0), put(2, f64::NAN)], &[])
                .is_err()
        );
        assert!(fresh.is_empty());
        fresh.apply_rows(&ops, &[]).unwrap();
        // An unrelated published row forces the same operations through
        // the general merge, as happens when a lookup fills a time gap.
        let mut merged = Changes::new(8);
        merged.apply_rows(&ops, &published(&[(2, 5.0)])).unwrap();
        assert_eq!(fresh, merged);
        assert_eq!(fresh.len(), 3);
        assert_eq!(
            fresh.get(&Key::new(S, 4)).unwrap().after,
            Some(Value::Number(2.0))
        );
    }

    #[test]
    fn a_key_written_twice_yields_one_version() {
        let mut c = Changes::new(3);
        c.apply_rows(&[put(1, 1.0), put(1, 2.0)], &[]).unwrap();
        assert_eq!(c.len(), 1);
        assert_eq!(
            c.get(&Key::new(S, 1)),
            Some(&Change {
                before: None,
                after: Some(Value::Number(2.0))
            })
        );
        assert_eq!(c.began().count(), 1);
        assert_eq!(c.ended().count(), 0);
    }

    #[test]
    fn returning_to_the_published_value_leaves_changes() {
        let p = published(&[(1, 5.0)]);
        let mut c = Changes::new(0);
        c.apply_rows(&[put(1, 6.0)], &p).unwrap();
        assert_eq!(c.len(), 1);
        c.apply_rows(&[put(1, 5.0)], &p).unwrap();
        assert!(c.is_empty());
        // Deleting and rewriting the same value is no change either.
        c.apply_rows(&[delete(0, 10), put(1, 5.0)], &p).unwrap();
        assert!(c.is_empty());
        // Writing a key that does not exist, then deleting it, is nothing.
        c.apply_rows(&[put(7, 1.0), delete(7, 8)], &p).unwrap();
        assert!(c.is_empty());
    }

    #[test]
    fn equal_values_are_no_change() {
        let p = published(&[(1, 0.0)]);
        let mut c = Changes::new(0);
        c.apply_rows(&[put(1, -0.0)], &p).unwrap();
        assert!(c.is_empty());
        c.apply_rows(
            &[Op::Put {
                stream: S,
                time: 1,
                value: Value::text("0"),
            }],
            &p,
        )
        .unwrap();
        assert_eq!(c.len(), 1);
    }

    #[test]
    fn a_range_delete_ends_every_published_key_in_it() {
        let p = published(&[(1, 1.0), (2, 2.0), (5, 5.0)]);
        let mut c = Changes::new(0);
        c.apply_rows(&[put(3, 3.0), delete(0, 4)], &p).unwrap();
        let ended: Vec<_> = c.ended().map(|k| k.time).collect();
        assert_eq!(ended, vec![1, 2]);
        assert_eq!(c.began().count(), 0);
        assert_eq!(c.changed(S), [Interval::new(1, 3)].into_iter().collect());
    }

    #[test]
    fn invalid_batches_change_nothing() {
        let mut c = Changes::new(0);
        c.apply_rows(&[put(1, 1.0)], &[]).unwrap();
        let before = c.clone();
        assert!(matches!(
            c.apply_rows(&[put(2, 2.0), put(3, f64::NAN)], &[]),
            Err(Error::NotFinite)
        ));
        assert!(c.apply_rows(&[put(i64::MAX, 1.0)], &[]).is_err());
        assert_eq!(c, before);
    }

    fn op() -> impl Strategy<Value = Op> {
        let value = prop_oneof![
            (0..3i32).prop_map(|x| Value::Number(x as f64)),
            Just(Value::text("a")),
        ];
        prop_oneof![
            (0i64..12, value).prop_map(|(time, value)| Op::Put {
                stream: S,
                time,
                value
            }),
            (0i64..12, 0i64..5).prop_map(|(a, l)| delete(a, a + l)),
        ]
    }

    fn state(published: &[Reading], changes: &Changes) -> BTreeMap<i64, f64> {
        let mut m: BTreeMap<i64, f64> = published
            .iter()
            .map(|r| (r.time, r.value.as_number().unwrap_or(-1.0)))
            .collect();
        for (k, c) in changes.iter() {
            match &c.after {
                Some(v) => m.insert(k.time, v.as_number().unwrap_or(-1.0)),
                None => m.remove(&k.time),
            };
        }
        m
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// Applying operations in one batch or one at a time gives the same
        /// changes, which hold the net effect and never an unchanged key.
        #[test]
        fn batches_and_single_ops_agree(
            base in prop::collection::btree_map(0i64..12, 0..3i32, 0..8),
            ops in prop::collection::vec(op(), 0..12),
        ) {
            let p = published(&base.iter().map(|(&t, &x)| (t, x as f64)).collect::<Vec<_>>());
            let mut whole = Changes::new(0);
            whole.apply_rows(&ops, &p).unwrap();
            let mut one = Changes::new(0);
            for op in &ops {
                one.apply_rows(std::slice::from_ref(op), &p).unwrap();
            }
            prop_assert_eq!(&whole, &one);
            for (_, c) in whole.iter() {
                prop_assert!(c.before != c.after);
            }
            // The net effect equals applying the ops to a plain map.
            let mut model: BTreeMap<i64, f64> = state(&p, &Changes::new(0));
            for op in &ops {
                match op {
                    Op::Put { time, value, .. } => {
                        model.insert(*time, value.as_number().unwrap_or(-1.0));
                    }
                    Op::Delete { interval, .. } => model.retain(|t, _| !interval.contains(*t)),
                }
            }
            prop_assert_eq!(state(&p, &whole), model);
        }
    }
}
