//! The epoch being built: its difference from the published snapshot.

use crate::batch::{Reading, readings_rows};
use crate::error::{Error, Result};
use crate::types::{Epoch, Key, StreamId, Value};
use arrow_array::RecordBatch;
use escapement_geometry::{Interval, IntervalSet, Time};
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
/// at the base is not in `Changes`, however often the epoch wrote it.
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
    /// are ignored. A readings batch, as `Store::range` returns.
    ///
    /// Refuses the whole batch, changing nothing, if a put is not finite or
    /// is at an unbounded time.
    pub fn apply(&mut self, ops: &[Op], published: &RecordBatch) -> Result<()> {
        self.apply_rows(ops, &readings_rows(published)?)
    }

    /// [`apply`](Self::apply), with the published readings as rows.
    pub fn apply_rows(&mut self, ops: &[Op], published: &[Reading]) -> Result<()> {
        for op in ops {
            if let Op::Put { time, value, .. } = op {
                value.check()?;
                if !Key::valid_time(*time) {
                    return Err(Error::Invalid(format!(
                        "{time} is not a valid reading time"
                    )));
                }
            }
        }
        let mut touched: BTreeMap<StreamId, IntervalSet> = BTreeMap::new();
        for (stream, interval) in Self::touched(ops) {
            touched.entry(stream).or_default().insert(interval);
        }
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
