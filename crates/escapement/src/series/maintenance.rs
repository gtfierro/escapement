//! Maintenance records and staged refreshes: what storage keeps about how
//! far each instance's output is behind, and refreshes computed but not yet
//! published.
//!
//! The design is "Freshness and failure" in
//! `docs/plans/data-processing-model.md`. A record states that an
//! instance's stored output is its function applied to the inputs as of
//! `reflects`, under `definition`. No record means the output is current.
//! Records are versioned by epoch like the plan: an epoch that changes one
//! ends the old row and adds a new one, and the records as of any published
//! epoch can be read.
//!
//! A staged refresh is not versioned. Each instance has at most one. A
//! refresher adds its runs' output as they finish, with a checkpoint, and
//! the epoch that publishes the refresh removes it in the same transaction.
//! Nothing that reads readings sees it.

use crate::geometry::{Interval, IntervalSet};
use crate::plan::{Canonical, InstanceId, Json, Object, Plan};
use crate::series::batch::Reading;
use crate::series::error::{Error, Result};
use crate::series::types::{Epoch, StreamId};
use std::collections::{BTreeMap, BTreeSet};

/// How far an instance's stored output is behind.
#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    /// The definition digest (`Plan::digest`) the output was computed
    /// under.
    pub definition: String,
    /// The epoch whose inputs the output reflects. Always before the epoch
    /// that sets the record.
    pub reflects: Epoch,
    /// Why it is behind, if its own work failed. `None` for an instance
    /// held by an upstream instance, or refreshed as of an earlier epoch.
    pub error: Option<RecordError>,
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

/// A refresh computed and not yet published: its progress.
#[derive(Clone, Debug, PartialEq)]
pub struct Staging {
    /// The published epoch the refresh reads.
    pub pinned: Epoch,
    /// The definition digest it computes under.
    pub definition: String,
    /// The anchors whose output is staged: the checkpoint.
    pub finished: IntervalSet,
    /// The times of the instance's output streams that the staged rows
    /// replace. Every staged row is in it.
    pub region: IntervalSet,
}

// ---------------------------------------------------------------------------
// JSON, as the tables store it

/// An interval set as JSON: `[[start, end], ...]`, unbounded ends as the
/// extreme integers.
pub fn intervals_json(set: &IntervalSet) -> Json {
    Json::Array(
        set.iter()
            .map(|i| Json::Array(vec![Json::from(i.start), Json::from(i.end)]))
            .collect(),
    )
}

fn stored(what: &str) -> Error {
    Error::Invalid(format!("stored {what} is malformed"))
}

/// Reads [`intervals_json`] back.
pub fn intervals_from_json(json: &Json) -> Result<IntervalSet> {
    let Json::Array(items) = json else {
        return Err(stored("interval set"));
    };
    let mut set = IntervalSet::new();
    for item in items {
        match item.as_array().map(Vec::as_slice) {
            Some([start, end]) => {
                let (Some(start), Some(end)) = (start.as_i64(), end.as_i64()) else {
                    return Err(stored("interval set"));
                };
                if start >= end {
                    return Err(stored("interval set"));
                }
                set.insert(Interval::new(start, end));
            }
            _ => return Err(stored("interval set")),
        }
    }
    Ok(set)
}

/// The canonical JSON text of an interval set.
pub fn intervals_text(set: &IntervalSet) -> String {
    Canonical::new(&intervals_json(set)).as_str().to_owned()
}

/// Reads [`intervals_text`] back, from JSON text in any form.
pub fn intervals_from_text(text: &str) -> Result<IntervalSet> {
    let json: Json = serde_json::from_str(text).map_err(|_| stored("interval set"))?;
    intervals_from_json(&json)
}

fn object(entries: impl IntoIterator<Item = (&'static str, Json)>) -> Json {
    Json::Object(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect::<Object>(),
    )
}

impl RecordError {
    pub(crate) fn to_json(&self) -> Json {
        match self {
            Self::Failed {
                kind,
                message,
                windows,
            } => object([(
                "failed",
                object([
                    ("kind", Json::from(kind.as_str())),
                    ("message", Json::from(message.as_str())),
                    ("windows", intervals_json(windows)),
                ]),
            )]),
            Self::Rejected { reader, message } => object([(
                "rejected",
                object([
                    ("message", Json::from(message.as_str())),
                    (
                        "reader",
                        Json::Array(vec![
                            Json::from(reader.template.as_str()),
                            Json::from(reader.key.as_str()),
                        ]),
                    ),
                ]),
            )]),
        }
    }

    pub(crate) fn from_json(json: &Json) -> Result<Self> {
        let bad = || stored("maintenance error");
        let Json::Object(outer) = json else {
            return Err(bad());
        };
        let text_of = |o: &Object, k: &str| -> Result<String> {
            o.get(k)
                .and_then(Json::as_str)
                .map(str::to_owned)
                .ok_or_else(bad)
        };
        match outer.iter().next() {
            Some((tag, Json::Object(inner))) if outer.len() == 1 && tag == "failed" => {
                Ok(Self::Failed {
                    kind: text_of(inner, "kind")?,
                    message: text_of(inner, "message")?,
                    windows: intervals_from_json(inner.get("windows").ok_or_else(bad)?)?,
                })
            }
            Some((tag, Json::Object(inner))) if outer.len() == 1 && tag == "rejected" => {
                let reader = match inner
                    .get("reader")
                    .and_then(Json::as_array)
                    .map(Vec::as_slice)
                {
                    Some([Json::String(t), Json::String(k)]) => InstanceId::new(t, k),
                    _ => return Err(bad()),
                };
                Ok(Self::Rejected {
                    reader,
                    message: text_of(inner, "message")?,
                })
            }
            _ => Err(bad()),
        }
    }

    /// The error as the canonical JSON text the `maintenance` table holds:
    /// `{"failed":{"kind":..,"message":..,"windows":[..]}}` or
    /// `{"rejected":{"message":..,"reader":[template, key]}}`.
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
/// does not allow: a record for an instance the plan does not have, a
/// record that reflects `epoch` or later, and a plan that removes an
/// instance with a record, `before`, without clearing it. Returns the
/// changes that alter a record, the others dropped.
pub fn check_records(
    epoch: Epoch,
    plan: &Plan,
    before: &Records,
    changes: &RecordChanges,
) -> Result<RecordChanges> {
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
    if let Some(id) = before
        .keys()
        .find(|id| !plan.instances.contains_key(*id) && !matches!(changes.get(*id), Some(None)))
    {
        return Err(Error::Invalid(format!(
            "the plan removes {id} without clearing its record"
        )));
    }
    Ok(changes
        .iter()
        .filter(|(id, change)| before.get(*id) != change.as_ref())
        .map(|(id, change)| (id.clone(), change.clone()))
        .collect())
}

/// Refuses a part of a staged refresh of `instance`: an instance the active
/// plan, `plan`, does not have; a pinned epoch not yet published; a staged
/// refresh already there with another pinned epoch or definition (a
/// conflict); a checkpoint or region smaller than the one there; a row
/// outside the region, of a stream that is not one of the instance's
/// outputs, or not finite. `outputs` gives the id of each stream the plan
/// names.
pub fn check_stage(
    instance: &InstanceId,
    staging: &Staging,
    rows: &[Reading],
    plan: &Plan,
    published: Epoch,
    existing: Option<&Staging>,
    id_of: impl Fn(&str) -> Option<StreamId>,
) -> Result<()> {
    let Some(planned) = plan.instances.get(instance) else {
        return Err(Error::Invalid(format!(
            "a staged refresh of {instance}, which the plan does not have"
        )));
    };
    if staging.pinned > published {
        return Err(Error::NotPublished {
            epoch: staging.pinned,
            published,
        });
    }
    if let Some(there) = existing {
        if there.pinned != staging.pinned || there.definition != staging.definition {
            return Err(Error::Conflict(format!(
                "{instance} has a staged refresh pinned at epoch {} under another definition \
                 or epoch",
                there.pinned
            )));
        }
        if !there.finished.subtract(&staging.finished).is_empty()
            || !there.region.subtract(&staging.region).is_empty()
        {
            return Err(Error::Invalid(format!(
                "the staged refresh of {instance} would lose finished anchors or region"
            )));
        }
    }
    let outputs: BTreeSet<StreamId> = planned
        .outputs
        .values()
        .filter_map(|name| id_of(name))
        .collect();
    for row in rows {
        row.value.check()?;
        if !outputs.contains(&row.stream) {
            return Err(Error::Invalid(format!(
                "a staged row of stream {}, which {instance} does not output",
                row.stream
            )));
        }
        if !staging.region.contains(row.time) {
            return Err(Error::Invalid(format!(
                "a staged row of {instance} at {}, outside its region",
                row.time
            )));
        }
    }
    Ok(())
}

/// The instances whose staged refreshes a publication removes: those it
/// applies, each of which must have one, and, when it activates `plan`,
/// every instance the plan does not have. `staged` lists the instances with
/// a staged refresh.
pub fn unstaged(
    applied: &[InstanceId],
    plan: Option<&Plan>,
    staged: &BTreeSet<InstanceId>,
) -> Result<BTreeSet<InstanceId>> {
    let mut out = BTreeSet::new();
    for id in applied {
        if !staged.contains(id) {
            return Err(Error::Conflict(format!(
                "the publication applies the staged refresh of {id}, which has none"
            )));
        }
        out.insert(id.clone());
    }
    if let Some(plan) = plan {
        out.extend(
            staged
                .iter()
                .filter(|id| !plan.instances.contains_key(*id))
                .cloned(),
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{UNBOUNDED_END, UNBOUNDED_START};

    #[test]
    fn errors_round_trip() {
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
        ] {
            assert!(RecordError::from_text(text).is_err(), "{text}");
        }
    }
}
