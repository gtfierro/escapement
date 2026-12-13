//! Reference histories for layout 10, independent of the engine and SQL.
//!
//! The fixtures use one source, s, and tiny domains so keeping every snapshot
//! is cheap. Compare consecutive maps to recover version boundaries. Physical
//! maintenance never appears here. It must preserve all logical answers.
//! Pass the actual source epoch from the receipt to [`Oracle::apply`]. Gaps in
//! the sequence represent evaluator epochs that cannot change this source.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included};

/// Both legal value kinds. Number equality deliberately equates ±0.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Datum {
    Number(f64),
    Text(&'static str),
}

/// A source operation, executed in order within one checkpoint.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Write {
    Put(i64, Datum),
    /// Delete the half-open interval [start, end).
    Delete(i64, i64),
}

/// The two spans meet at `boundary`. Each vector is one source epoch.
pub(crate) fn hand_trace(boundary: i64) -> [Vec<Write>; 5] {
    use Datum::{Number, Text};
    use Write::{Delete, Put};
    assert!((i64::MIN + 6..=i64::MAX - 4).contains(&boundary));
    let b = boundary;
    [
        vec![Put(b - 1, Number(90.0)), Put(b, Number(100.0))],
        vec![Put(b - 1, Number(91.0)), Put(b, Text("hot"))],
        vec![Delete(b - 1, b), Put(b - 5, Number(50.0))],
        vec![
            Delete(b - 5, b),
            Put(b - 5, Number(50.0)),
            Put(b - 1, Number(92.0)),
        ],
        vec![Put(b - 1, Number(92.0)), Delete(b + 1, b + 4)],
    ]
}

/// Make a repeatable trace on both sides of zero, with frequent collisions,
/// range deletes, duplicate writes and type changes. The generator is fixed
/// so a failing seed also reproduces after a dependency update.
pub(crate) fn seeded_trace(seed: u64, steps: usize) -> Vec<Vec<Write>> {
    let mut state = seed;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 20
    };
    (0..steps)
        .map(|_| {
            (0..1 + next() % 5)
                .map(|_| {
                    let t = (next() % 17) as i64 - 8;
                    match next() % 8 {
                        0..=2 => Write::Delete(t, t + 1 + (next() % 6) as i64),
                        3 => Write::Put(t, Datum::Text(["hot", "", "ß'\n"][next() as usize % 3])),
                        4 => Write::Put(t, Datum::Number(-0.0)),
                        _ => Write::Put(t, Datum::Number((next() % 4) as f64)),
                    }
                })
                .collect()
        })
        .collect()
}

type Rows = BTreeMap<i64, Datum>;
type Version = (i64, Datum, u64, Option<u64>);

/// The independent source snapshots, including the empty epoch zero.
pub(crate) struct Oracle {
    snapshots: BTreeMap<u64, Rows>,
}

impl Default for Oracle {
    fn default() -> Self {
        Self {
            snapshots: BTreeMap::from([(0, Rows::new())]),
        }
    }
}

impl Oracle {
    /// Apply the writes as ordinary map edits. Count only differences between
    /// the two final states, so deleting and restoring a value is a no-op.
    pub(crate) fn apply(&mut self, epoch: u64, ops: &[Write]) -> usize {
        let (&last, previous) = self.snapshots.last_key_value().unwrap();
        assert!(epoch > last);
        let mut rows = previous.clone();
        for &op in ops {
            match op {
                Write::Put(time, value) => {
                    rows.insert(time, value);
                }
                Write::Delete(start, end) => rows.retain(|&t, _| !(start..end).contains(&t)),
            }
        }
        let count = previous
            .iter()
            .filter(|(t, v)| rows.get(t) != Some(v))
            .count()
            + rows.keys().filter(|t| !previous.contains_key(t)).count();
        self.snapshots.insert(epoch, rows);
        count
    }

    /// The visible rows at the checkpoint, sorted by time.
    pub(crate) fn rows(&self, through: u64) -> Vec<(i64, Datum)> {
        self.at(through).iter().map(|(&t, &v)| (t, v)).collect()
    }

    /// The latest source snapshot at or before an epoch, including a pass.
    fn at(&self, epoch: u64) -> &Rows {
        self.snapshots.range(..=epoch).next_back().unwrap().1
    }

    /// Count one transition per changed key per epoch. A reverted key may
    /// contribute several transitions while appearing only once in the set.
    pub(crate) fn changed(&self, after: u64, through: u64) -> (u64, BTreeSet<i64>) {
        assert!(after <= through);
        let mut count = 0;
        let mut times = BTreeSet::new();
        let mut previous = self.at(after);
        for (_, rows) in self.snapshots.range((Excluded(after), Included(through))) {
            let keys: BTreeSet<_> = previous.keys().chain(rows.keys()).copied().collect();
            for t in keys {
                if previous.get(&t) != rows.get(&t) {
                    count += 1;
                    times.insert(t);
                }
            }
            previous = rows;
        }
        (count, times)
    }

    /// Derive maximal uninterrupted runs of each value up to `through`.
    /// Looking only at that prefix prevents future end times leaking back.
    pub(crate) fn versions(&self, through: u64) -> Vec<Version> {
        let keys: BTreeSet<_> = self
            .snapshots
            .range(..=through)
            .flat_map(|(_, rows)| rows.keys().copied())
            .collect();
        let mut out = Vec::new();
        for time in keys {
            let mut open: Option<(Datum, u64)> = None;
            for (&epoch, rows) in self.snapshots.range(..=through) {
                let current = rows.get(&time).copied();
                if open.map(|(value, _)| value) == current {
                    continue;
                }
                if let Some((value, since)) = open {
                    out.push((time, value, since, Some(epoch)));
                }
                open = current.map(|value| (value, epoch));
            }
            if let Some((value, since)) = open {
                out.push((time, value, since, None));
            }
        }
        out
    }
}

#[test]
fn hand_history_with_intervening_pass_epochs() {
    use Datum::{Number as N, Text as T};
    let mut model = Oracle::default();
    let epochs = [1, 3, 5, 7, 9];
    let rows = [
        vec![(-1, N(90.0)), (0, N(100.0))],
        vec![(-1, N(91.0)), (0, T("hot"))],
        vec![(-5, N(50.0)), (0, T("hot"))],
        vec![(-5, N(50.0)), (-1, N(92.0)), (0, T("hot"))],
        vec![(-5, N(50.0)), (-1, N(92.0)), (0, T("hot"))],
    ];
    for (i, ops) in hand_trace(0).iter().enumerate() {
        assert_eq!(model.apply(epochs[i], ops), [2, 2, 2, 1, 0][i]);
    }
    for (i, expected) in rows.into_iter().enumerate() {
        assert_eq!(model.rows(epochs[i]), expected);
        assert_eq!(model.rows(epochs[i] + 1), expected);
    }
    assert_eq!(model.changed(1, 7), (5, BTreeSet::from([-5, -1, 0])));
    assert_eq!(model.changed(7, 9), (0, BTreeSet::new()));
    assert_eq!(
        model.versions(3),
        [
            (-1, N(90.0), 1, Some(3)),
            (-1, N(91.0), 3, None),
            (0, N(100.0), 1, Some(3)),
            (0, T("hot"), 3, None)
        ]
    );
    assert_eq!(
        model.versions(9),
        [
            (-5, N(50.0), 5, None),
            (-1, N(90.0), 1, Some(3)),
            (-1, N(91.0), 3, Some(5)),
            (-1, N(92.0), 7, None),
            (0, N(100.0), 1, Some(3)),
            (0, T("hot"), 3, None)
        ]
    );
}

#[test]
fn seeded_snapshots_reconstruct_from_version_intervals() {
    for seed in 0..32 {
        let mut model = Oracle::default();
        let mut net = 0;
        for (i, batch) in seeded_trace(seed, 100).iter().enumerate() {
            net += model.apply(i as u64 + 1, batch) as u64;
        }
        assert_eq!(model.changed(0, 100).0, net, "seed {seed}");
        let versions = model.versions(100);
        for epoch in 0..=100 {
            let rebuilt: Vec<_> = versions
                .iter()
                .filter(|&&(_, _, since, until)| since <= epoch && until.is_none_or(|e| epoch < e))
                .map(|&(t, v, _, _)| (t, v))
                .collect();
            assert_eq!(rebuilt, model.rows(epoch), "seed {seed} epoch {epoch}");
        }
    }
}
