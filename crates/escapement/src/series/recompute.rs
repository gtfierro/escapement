//! Recomputations: the windows a request forces an instance to evaluate
//! again, and how far that work has got (`docs/freshness.md`,
//! "Recomputation").
//!
//! A recompute request ([`Request::Recompute`]) names instances and anchor
//! ranges. The source epoch that applies it writes one [`Forced`] row for
//! each instance it names, keyed by the request's sequence and the
//! instance. From then on only the evaluator changes a row, in the same
//! transaction as the pass whose work changes it:
//!
//! ```text
//!   applied     requested = remaining = the ranges, merged, within the
//!               instance's active interval
//!   each pass   remaining -= the anchors it evaluated, at a read point at
//!               or after `applied`; evaluated += the windows among them
//!               that it ran
//!   plan change remaining -> superseded, with the reason
//!   finished    remaining is empty
//! ```
//!
//! A row is never transferred: it names the instance it was applied to,
//! and a plan that removes or redefines that instance supersedes it. A
//! request's rows are kept and pruned together: all of them stay while any
//! has work remaining, however old, and go once the request is finished
//! and retention passes the epoch that applied it.
//!
//! [`Request::Recompute`]: crate::series::Request::Recompute

use crate::geometry::{IntervalSet, Time};
use crate::plan::{Canonical, InstanceId};
use crate::series::error::{Error, Result};
use crate::series::log::{RequestId, Sequence};
use crate::series::maintenance::{intervals_from_pairs, intervals_pairs};
use crate::series::types::Epoch;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One request's forced work on one instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Forced {
    /// The identity the request was admitted under, so that it can be
    /// found by that identity once the log has forgotten it.
    pub request: RequestId,
    /// The source epoch that applied the request. Only an evaluation at a
    /// read point at or after it counts toward the request.
    pub applied: Epoch,
    /// The anchors the request selected: its ranges, merged, within the
    /// instance's active interval when it was applied.
    pub requested: IntervalSet,
    /// The anchors of `requested` not evaluated yet, and not superseded.
    pub remaining: IntervalSet,
    /// The anchors of `requested` a plan change took away before they were
    /// evaluated.
    pub superseded: IntervalSet,
    /// How many windows were evaluated toward the request: those a pass ran
    /// at anchors it took out of `remaining`. Counted as the work happens,
    /// so it never changes once nothing remains, whatever readings or plans
    /// change afterwards. Anchors with no window (no driving readings) are
    /// taken out of `remaining` without counting.
    pub evaluated: u64,
    /// Why the instance was skipped, why `requested` is empty, or why work
    /// was superseded.
    pub reason: Option<String>,
    /// The instance had failed when the request was applied, so nothing
    /// was forced; the failure stays until it is retried.
    pub skipped: bool,
}

impl Forced {
    /// Whether work remains.
    pub fn pending(&self) -> bool {
        !self.remaining.is_empty()
    }

    /// Takes `done`, the anchors a turn brought to read point `read`, out of
    /// what remains, and counts the windows of `ran`, the anchors it
    /// evaluated, that were remaining: only when `read` is at or after the
    /// epoch that applied the request. Whether anything changed.
    pub fn evaluated(&mut self, done: &IntervalSet, ran: &[Time], read: Epoch) -> bool {
        if read < self.applied || done.intersect(&self.remaining).is_empty() {
            return false;
        }
        let counted = ran
            .iter()
            .filter(|t| done.contains(**t) && self.remaining.contains(**t))
            .count();
        self.evaluated += counted as u64;
        self.remaining = self.remaining.subtract(done);
        true
    }

    /// Moves `lost` out of what remains into what is superseded, with
    /// `reason`. Whether anything changed.
    pub fn supersede(&mut self, lost: &IntervalSet, reason: &str) -> bool {
        let taken = self.remaining.intersect(lost);
        if taken.is_empty() {
            return false;
        }
        self.remaining = self.remaining.subtract(&taken);
        self.superseded = self.superseded.union(&taken);
        self.reason = Some(reason.to_owned());
        true
    }
}

/// Recomputation rows by the request's sequence and the instance.
pub type Recomputations = BTreeMap<(Sequence, InstanceId), Forced>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailWire {
    requested: Vec<[i64; 2]>,
    remaining: Vec<[i64; 2]>,
    superseded: Vec<[i64; 2]>,
    #[serde(default)]
    evaluated: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    skipped: bool,
}

impl Forced {
    /// The row's interval sets, reason and skip as the canonical JSON text
    /// the `recomputations` table holds in `detail`.
    pub fn detail_text(&self) -> String {
        let wire = DetailWire {
            requested: intervals_pairs(&self.requested),
            remaining: intervals_pairs(&self.remaining),
            superseded: intervals_pairs(&self.superseded),
            evaluated: self.evaluated,
            reason: self.reason.clone(),
            skipped: self.skipped,
        };
        let json = serde_json::to_value(wire).expect("a recomputation serializes to JSON");
        Canonical::new(&json).as_str().to_owned()
    }

    /// A row from its stored columns: the request identity, the applying
    /// epoch and [`Forced::detail_text`].
    pub fn from_detail(request: RequestId, applied: Epoch, detail: &str) -> Result<Self> {
        let wire: DetailWire = serde_json::from_str(detail)
            .map_err(|_| Error::Invalid("stored recomputation is malformed".into()))?;
        Ok(Self {
            request,
            applied,
            requested: intervals_from_pairs(wire.requested)?,
            remaining: intervals_from_pairs(wire.remaining)?,
            superseded: intervals_from_pairs(wire.superseded)?,
            evaluated: wire.evaluated,
            reason: wire.reason,
            skipped: wire.skipped,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{Interval, UNBOUNDED_END, UNBOUNDED_START};

    fn set(pairs: &[(i64, i64)]) -> IntervalSet {
        pairs.iter().map(|&(a, b)| Interval::new(a, b)).collect()
    }

    #[test]
    fn detail_round_trips_and_matches_golden_json() {
        let row = Forced {
            request: RequestId::new("cli", "r1"),
            applied: 7,
            requested: set(&[(0, 10), (20, 30)]),
            remaining: set(&[(20, 30)]),
            superseded: IntervalSet::new(),
            evaluated: 1,
            reason: None,
            skipped: false,
        };
        assert_eq!(
            row.detail_text(),
            r#"{"evaluated":1,"remaining":[[20,30]],"requested":[[0,10],[20,30]],"superseded":[]}"#
        );
        let back = Forced::from_detail(row.request.clone(), 7, &row.detail_text()).unwrap();
        assert_eq!(back, row);
        let open = Forced {
            requested: set(&[(UNBOUNDED_START, UNBOUNDED_END)]),
            reason: Some("failed".into()),
            skipped: true,
            ..row
        };
        let back = Forced::from_detail(open.request.clone(), 7, &open.detail_text()).unwrap();
        assert_eq!(back, open);
    }

    #[test]
    fn only_evaluations_at_or_after_the_request_count() {
        let mut row = Forced {
            request: RequestId::new("s", "r"),
            applied: 5,
            requested: set(&[(0, 10)]),
            remaining: set(&[(0, 10)]),
            superseded: IntervalSet::new(),
            evaluated: 0,
            reason: None,
            skipped: false,
        };
        assert!(!row.evaluated(&set(&[(0, 4)]), &[0, 2], 4));
        assert_eq!(row.remaining, set(&[(0, 10)]));
        assert!(row.evaluated(&set(&[(0, 4)]), &[0, 2], 5));
        assert_eq!(row.remaining, set(&[(4, 10)]));
        assert_eq!(row.evaluated, 2);
        // Anchors already taken are not counted again.
        assert!(row.evaluated(&set(&[(0, 6)]), &[0, 2, 5], 6));
        assert_eq!(row.evaluated, 3);
        assert!(row.supersede(&set(&[(8, 20)]), "bounds"));
        assert_eq!(row.remaining, set(&[(6, 8)]));
        assert_eq!(row.superseded, set(&[(8, 10)]));
        assert!(!row.supersede(&set(&[(30, 40)]), "x"));
        assert!(row.pending());
    }
}
