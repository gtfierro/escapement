//! Maintenance records: what storage keeps about how far each instance's
//! output is behind.
//!
//! The design is "Freshness and failure" in
//! `docs/plans/data-processing-model.md`, and section 1 of
//! `docs/evaluator-design.md` for the frontier. A record states that an
//! instance's stored output is its function applied to the inputs as of
//! `reflects`, under `definition`; with a frontier, that holds from the
//! frontier on, and the output before it is current. No record means the
//! output is current. Records are versioned by epoch like the plan: an
//! epoch that changes one ends the old row and adds a new one, and the
//! records as of any published epoch can be read.
//!
//! Layout 9 stores the frontier in its own column, `NULL` for none, and
//! the error JSON holds only a failure or a rejection. Today's engine sets
//! a frontier only on an instance it is backfilling, and never with an
//! error: a record has a frontier, an error, or neither.

use crate::geometry::{Interval, IntervalSet, Time};
use crate::plan::{Canonical, InstanceId, Json, Plan};
use crate::series::error::{Error, Result};
use crate::series::types::Epoch;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How far an instance's stored output is behind.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    /// The definition digest (`Plan::digest`) the output was computed
    /// under.
    pub definition: String,
    /// The epoch whose inputs the output reflects. Always before the epoch
    /// that sets the record.
    pub reflects: Epoch,
    /// The first anchor not yet built, for an instance being backfilled
    /// across bounded epochs: every window anchored before it has been
    /// evaluated and written. `Some(UNBOUNDED_START)` before the first
    /// slice. `None` for a record with no built part, whose whole output is
    /// behind.
    pub frontier: Option<Time>,
    /// Why it is behind, if its own work failed. `None` for an instance
    /// being backfilled, held by an upstream instance, or refreshed as of
    /// an earlier epoch.
    pub error: Option<RecordError>,
}

impl Record {
    /// Whether the instance is only behind: its own work neither failed
    /// nor is under way, so it is held by an upstream instance or was
    /// refreshed as of an earlier epoch. False for a failed, rejected or
    /// backfilling instance, which layout 8 told apart from this by an
    /// error.
    pub fn only_behind(&self) -> bool {
        self.error.is_none() && self.frontier.is_none()
    }
}

/// Why an instance's own work failed.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordError {
    /// The function failed on these windows.
    Failed {
        /// What went wrong, by name: `raised`, `invalid`, `load`,
        /// `crashed`, `timed_out`, `output_limit`, or `limit`.
        kind: String,
        /// The function's message, or the engine's.
        message: String,
        /// The anchors of the windows that failed, as intervals of anchor
        /// times.
        windows: IntervalSet,
    },
    /// A refresh was computed, and a synchronous reader failed on it, so
    /// none of it was published.
    Rejected {
        /// The reader that failed.
        reader: InstanceId,
        /// Its message.
        message: String,
    },
}

/// Every instance's record as of an epoch. An instance not in it is
/// current.
pub type Records = BTreeMap<InstanceId, Record>;

/// What an epoch does to the records: `Some` sets an instance's record,
/// `None` clears it. Setting the record an instance has, or clearing one it
/// does not have, changes nothing.
pub type RecordChanges = BTreeMap<InstanceId, Option<Record>>;

// ---------------------------------------------------------------------------
// JSON, as the tables store it

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum RecordErrorWire {
    Failed {
        kind: String,
        message: String,
        windows: Vec<[i64; 2]>,
    },
    Rejected {
        reader: [String; 2],
        message: String,
    },
}

fn stored(what: &str) -> Error {
    Error::Invalid(format!("stored {what} is malformed"))
}

pub(crate) fn intervals_pairs(set: &IntervalSet) -> Vec<[i64; 2]> {
    set.iter().map(|i| [i.start, i.end]).collect()
}

pub(crate) fn intervals_from_pairs(pairs: Vec<[i64; 2]>) -> Result<IntervalSet> {
    let mut set = IntervalSet::new();
    for [start, end] in pairs {
        if start >= end {
            return Err(stored("interval set"));
        }
        set.insert(Interval::new(start, end));
    }
    Ok(set)
}

/// An interval set as JSON: `[[start, end], ...]`, unbounded ends as the
/// extreme integers.
pub fn intervals_json(set: &IntervalSet) -> Json {
    serde_json::to_value(intervals_pairs(set)).expect("intervals serialize to JSON")
}

/// Reads [`intervals_json`] back.
pub fn intervals_from_json(json: &Json) -> Result<IntervalSet> {
    let pairs: Vec<[i64; 2]> =
        serde_json::from_value(json.clone()).map_err(|_| stored("interval set"))?;
    intervals_from_pairs(pairs)
}

/// The canonical JSON text of an interval set.
pub fn intervals_text(set: &IntervalSet) -> String {
    Canonical::new(&intervals_json(set)).as_str().to_owned()
}

/// Reads [`intervals_text`] back, from JSON text in any form.
pub fn intervals_from_text(text: &str) -> Result<IntervalSet> {
    let pairs: Vec<[i64; 2]> = serde_json::from_str(text).map_err(|_| stored("interval set"))?;
    intervals_from_pairs(pairs)
}

impl RecordError {
    pub(crate) fn to_json(&self) -> Json {
        let wire = match self {
            Self::Failed {
                kind,
                message,
                windows,
            } => RecordErrorWire::Failed {
                kind: kind.clone(),
                message: message.clone(),
                windows: intervals_pairs(windows),
            },
            Self::Rejected { reader, message } => RecordErrorWire::Rejected {
                reader: [reader.template.clone(), reader.key.clone()],
                message: message.clone(),
            },
        };
        serde_json::to_value(wire).expect("maintenance error serializes to JSON")
    }

    pub(crate) fn from_json(json: &Json) -> Result<Self> {
        let wire: RecordErrorWire =
            serde_json::from_value(json.clone()).map_err(|_| stored("maintenance error"))?;
        Ok(match wire {
            RecordErrorWire::Failed {
                kind,
                message,
                windows,
            } => Self::Failed {
                kind,
                message,
                windows: intervals_from_pairs(windows)?,
            },
            RecordErrorWire::Rejected {
                reader: [t, k],
                message,
            } => Self::Rejected {
                reader: InstanceId::new(t, k),
                message,
            },
        })
    }

    /// The error as the canonical JSON text the `maintenance` table holds:
    /// `{"failed":{"kind":..,"message":..,"windows":[..]}}` or
    /// `{"rejected":{"message":..,"reader":[template, key]}}`. Layout 8's
    /// `{"backfilling":{"cursor":..}}` is refused: a backfill is a frontier
    /// now, in a column of its own.
    pub fn to_text(&self) -> String {
        Canonical::new(&self.to_json()).as_str().to_owned()
    }

    /// Reads [`to_text`](Self::to_text) back, from JSON text in any form.
    pub fn from_text(text: &str) -> Result<Self> {
        let json: Json = serde_json::from_str(text).map_err(|_| stored("maintenance error"))?;
        Self::from_json(&json)
    }
}

// ---------------------------------------------------------------------------
// Checks every store applies

/// Refuses record changes for epoch `epoch` that the plan after it, `plan`,
/// does not allow: a record for an instance the plan does not have, and a
/// record that reflects `epoch` or later.
///
/// Only the changed instances are checked, so a store never loads every
/// record to publish a few. A plan that removes an instance with a record
/// needs no clearing from the publisher: the epoch that activates it ends
/// that record itself ([`Store::publish`](crate::series::Store::publish)).
pub fn check_records(epoch: Epoch, plan: &Plan, changes: &RecordChanges) -> Result<()> {
    for (id, change) in changes {
        if let Some(record) = change {
            if !plan.instances.contains_key(id) {
                return Err(Error::Invalid(format!(
                    "a record for {id}, which the plan does not have"
                )));
            }
            if record.reflects >= epoch {
                return Err(Error::Invalid(format!(
                    "the record for {id} reflects epoch {}, not before epoch {epoch}",
                    record.reflects
                )));
            }
        }
    }
    Ok(())
}

/// The changes that alter a record, given `before`, the records the
/// changed instances hold when the epoch is published (any others may be
/// left out). Setting the record an instance has, or clearing one it does
/// not have, is dropped.
pub fn altering(before: &Records, changes: &RecordChanges) -> RecordChanges {
    changes
        .iter()
        .filter(|(id, change)| before.get(*id) != change.as_ref())
        .map(|(id, change)| (id.clone(), change.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{UNBOUNDED_END, UNBOUNDED_START};

    #[test]
    fn only_a_record_with_neither_frontier_nor_error_is_only_behind() {
        let held = Record {
            definition: "d".into(),
            reflects: 3,
            frontier: None,
            error: None,
        };
        assert!(held.only_behind());
        for frontier in [UNBOUNDED_START, 0] {
            let building = Record {
                frontier: Some(frontier),
                ..held.clone()
            };
            assert!(!building.only_behind());
        }
        let failed = Record {
            error: Some(RecordError::Rejected {
                reader: InstanceId::new("t", "k"),
                message: String::new(),
            }),
            ..held
        };
        assert!(!failed.only_behind());
    }

    #[test]
    fn errors_round_trip_and_match_golden_json() {
        let failed = RecordError::Failed {
            kind: "raised".into(),
            message: "boom".into(),
            windows: [Interval::new(0, 60)].into_iter().collect(),
        };
        assert_eq!(
            failed.to_text(),
            r#"{"failed":{"kind":"raised","message":"boom","windows":[[0,60]]}}"#
        );
        let rejected = RecordError::Rejected {
            reader: InstanceId::new("t", "k"),
            message: "reader failed".into(),
        };
        assert_eq!(
            rejected.to_text(),
            r#"{"rejected":{"message":"reader failed","reader":["t","k"]}}"#
        );

        let windows: IntervalSet = [
            Interval::new(UNBOUNDED_START, -5),
            Interval::new(0, 60),
            Interval::new(i64::MAX - 1, UNBOUNDED_END),
        ]
        .into_iter()
        .collect();
        for error in [
            RecordError::Failed {
                kind: "raised".into(),
                message: "ü, 'quoted' \"text\"\n\u{0}\t\\".into(),
                windows,
            },
            RecordError::Failed {
                kind: "limit".into(),
                message: String::new(),
                windows: IntervalSet::new(),
            },
            RecordError::Rejected {
                reader: InstanceId::new("t\"", "k/ü"),
                message: "reader failed".into(),
            },
        ] {
            let text = error.to_text();
            assert_eq!(RecordError::from_text(&text).unwrap(), error, "{text}");
        }
    }

    #[test]
    fn malformed_errors_are_refused() {
        for text in [
            "null",
            "{}",
            r#"{"failed":{"kind":"x","message":"m"}}"#,
            r#"{"failed":{"kind":"x","message":"m","windows":[[3,3]]}}"#,
            r#"{"rejected":{"message":"m","reader":["t"]}}"#,
            r#"{"failed":{"kind":"x","message":"m","windows":[]},"rejected":{}}"#,
            // Layout 8's backfill, a frontier in layout 9.
            r#"{"backfilling":{"cursor":null}}"#,
            r#"{"backfilling":{"cursor":1704067200000000000}}"#,
        ] {
            assert!(RecordError::from_text(text).is_err(), "{text}");
        }
    }
}
