//! The log: requests waiting to be applied, the identities that make a
//! resent request return its first receipt, a record of each published
//! epoch, and the bytes of the modules plans name.
//!
//! `docs/execution.md` ("The log") describes the design. A request is
//! durable once it is appended, and is applied by the epoch that publishes
//! it. That epoch deletes its payload in the same transaction, so opening a
//! store replays nothing. Its identity stays until it ages out of the
//! window the caller keeps.

use crate::geometry::{Interval, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{
    BindingRow, Canonical, InstanceId, InstanceRow, Json, Plan, Rows, TemplateRow, sha256_hex,
};
use crate::series::error::{Error, Result};
use crate::series::types::{Epoch, StreamId, Value};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// A request's place in the log. Sequences start at 1 and have no gaps.
pub type Sequence = u64;

/// A request's identity: who sent it, and their name for it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId {
    /// The sender.
    pub source: String,
    /// The sender's name for the request.
    pub id: String,
}

impl RequestId {
    /// The identity `id` from `source`.
    pub fn new(source: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            id: id.into(),
        }
    }
}

/// One row of a write: a value at a key of a named stream, or, with no
/// value, a delete of that key.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    /// The stream's name.
    pub stream: String,
    /// The event time.
    pub time: Time,
    /// The value, or `None` to delete the key.
    pub value: Option<Value>,
}

/// A request in the log.
#[derive(Clone, Debug, PartialEq)]
pub enum Request {
    /// Source readings: the range deletes first, then the rows in order, a
    /// later row for a key replacing an earlier one.
    Write {
        /// Streams by name, and the times deleted.
        deletes: Vec<(String, Interval)>,
        /// Values written and keys deleted.
        rows: Vec<Row>,
    },
    /// A plan to activate, whole.
    Activate(Plan),
    /// An application catalog revision, optionally with a new plan.
    Catalog {
        /// An opaque reference to durable application metadata.
        revision: String,
        /// The plan compiled from that metadata, if it changed.
        plan: Option<Plan>,
    },
    /// Failed instances to retry, or every one when empty.
    Retry(BTreeSet<InstanceId>),
    /// Source streams to retire, each named with the identity the caller
    /// means. The request applies only while every name still has that
    /// identity, so a retry can never end a later stream that reused the
    /// name (`docs/model.md`, "Stream identity").
    Retire(BTreeMap<String, StreamId>),
    /// Instances to evaluate again over anchor ranges, whether or not
    /// anything they read changed (`docs/freshness.md`, "Recomputation").
    Recompute {
        /// The identity the request is sent under, kept with the work it
        /// leaves so that it can be found by that identity after the log
        /// forgets it.
        request: RequestId,
        /// The instances, each by its identity in the plan in force when
        /// the request is applied.
        instances: BTreeSet<InstanceId>,
        /// Half-open anchor ranges, unbounded ends as
        /// [`UNBOUNDED_START`](crate::geometry::UNBOUNDED_START) and
        /// [`UNBOUNDED_END`](crate::geometry::UNBOUNDED_END), as given;
        /// `None` for all of history. Applying merges them.
        ranges: Option<Vec<Interval>>,
    },
    /// A template whose instances the evaluator stops evaluating until it
    /// is resumed, while writes go on being accepted
    /// (`docs/freshness.md`, "Pausing"). Pausing a paused template does
    /// nothing.
    Pause(String),
    /// A paused template to evaluate again. Resuming one that is not
    /// paused does nothing.
    Resume(String),
}

/// A request with the identity it was sent under and its encoded payload,
/// as [`Store::append`](crate::series::Store::append) takes it.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    id: RequestId,
    request: Request,
    payload: Vec<u8>,
    digest: String,
    size: usize,
    grouped: bool,
}

impl Entry {
    /// Encode a request once, retaining the bytes to store, the retry digest
    /// and the encoding's size before compression.
    pub fn new(id: RequestId, request: Request) -> Result<Self> {
        let (payload, digest, size) = match &request {
            Request::Write { deletes, rows } => {
                let encoded = crate::series::write_ipc::encode(deletes, rows)?;
                (encoded.payload, encoded.digest, encoded.size)
            }
            _ => {
                let payload = request.encode()?.into_bytes();
                let (digest, size) = (sha256_hex(&payload), payload.len());
                (payload, digest, size)
            }
        };
        Ok(Self {
            id,
            request,
            payload,
            digest,
            size,
            grouped: false,
        })
    }

    /// A write whose identity survives ordinary log compaction until acknowledged.
    pub fn grouped_write(
        id: RequestId,
        deletes: Vec<(String, Interval)>,
        rows: Vec<Row>,
    ) -> Result<Self> {
        let mut entry = Self::new(id, Request::Write { deletes, rows })?;
        entry.digest = sha256_hex(format!("group:{}", entry.digest).as_bytes());
        entry.grouped = true;
        Ok(entry)
    }

    /// The inbox kind, including the retention policy for a grouped write.
    pub fn kind(&self) -> &'static str {
        if self.grouped {
            "group"
        } else {
            self.request.kind()
        }
    }

    /// The identity of the request.
    pub fn id(&self) -> &RequestId {
        &self.id
    }

    /// The typed request for admission and the reference store.
    pub fn request(&self) -> &Request {
        &self.request
    }

    /// Return the bytes stored in the inbox. For writes, we store the
    /// compressed Arrow stream only if it takes up less space.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// The length of the encoded request before compression, which the
    /// admission limits count.
    pub fn size(&self) -> usize {
        self.size
    }

    /// The SHA-256 digest of the encoded request before compression.
    pub fn digest(&self) -> &str {
        &self.digest
    }
}

impl Request {
    /// Decode an inbox payload using the codec for its stored request kind.
    pub fn decode_inbox(kind: &str, payload: &[u8]) -> Result<Self> {
        if matches!(kind, "write" | "group" | "group_acknowledged") {
            crate::series::write_ipc::decode(payload)
        } else {
            Self::decode(std::str::from_utf8(payload).map_err(Error::backend)?)
        }
    }
}

/// The bytes of one version of a module a plan names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Module {
    /// The dotted module path.
    pub module: String,
    /// The caller's digest of `bytes`.
    pub digest: String,
    /// The file it was read from, which the module sees as `__file__`.
    pub file: String,
    /// Whether it is a package, read from its `__init__.py`.
    pub package: bool,
    /// The module's source.
    pub bytes: Vec<u8>,
}

/// Opaque application catalog bytes, content-addressed by SHA-256 digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Catalog {
    /// The SHA-256 hex digest of `bytes`.
    pub digest: String,
    /// The opaque catalog payload.
    pub bytes: Vec<u8>,
}

/// What the caller adds to an epoch's record.
#[derive(Clone, Debug, PartialEq)]
pub struct EpochNote {
    /// When the epoch committed, in UTC nanoseconds by the caller's clock.
    pub committed: Time,
    /// What the epoch did, for people: what each instance evaluated.
    pub report: Json,
}

/// What the log keeps about one published epoch.
#[derive(Clone, Debug, PartialEq)]
pub struct EpochRecord {
    /// The epoch.
    pub epoch: Epoch,
    /// The first and last request it applied; `None` when it applied none.
    pub requests: Option<(Sequence, Sequence)>,
    /// Whether it activated a plan.
    pub activated: bool,
    /// The cursor `G` as of the epoch: the source epoch whose sources the
    /// derived values reflect. A source epoch keeps the cursor it found; a
    /// live pass's epoch moves it to the source epoch it evaluated
    /// through.
    pub evaluated: Epoch,
    /// What its publisher noted, if anything.
    pub note: Option<EpochNote>,
}

impl EpochRecord {
    /// The record of `epoch`, which applied the requests after `applied`
    /// through `through` and left the cursor at `evaluated`.
    pub fn new(
        epoch: Epoch,
        applied: Sequence,
        through: Sequence,
        activated: bool,
        evaluated: Epoch,
        note: Option<&EpochNote>,
    ) -> Self {
        Self {
            epoch,
            requests: (through > applied).then_some((applied + 1, through)),
            activated,
            evaluated,
            note: note.cloned(),
        }
    }
}

/// Refuses a publication that applies requests through `through` onto a
/// log at `applied` and `accepted`: one before the requests already
/// applied, or after the last accepted.
pub fn check_through(through: Sequence, applied: Sequence, accepted: Sequence) -> Result<()> {
    if through < applied || through > accepted {
        return Err(Error::Invalid(format!(
            "a publication cannot apply the requests through {through}: \
             {applied} are applied and {accepted} accepted"
        )));
    }
    Ok(())
}

/// Refuses an append of `entries` onto a store that holds the identities
/// `held`: an identity it holds, or one repeated among the entries.
pub fn check_append(entries: &[Entry], held: impl Fn(&RequestId) -> bool) -> Result<()> {
    let mut seen = BTreeSet::new();
    for e in entries {
        if held(&e.id) || !seen.insert(&e.id) {
            return Err(Error::Invalid(format!(
                "request {:?} from {:?} is already in the log",
                e.id.id, e.id.source
            )));
        }
    }
    Ok(())
}

/// The epoch that applied `sequence`, among `records`.
pub fn epoch_of(records: &[EpochRecord], sequence: Sequence) -> Option<Epoch> {
    records
        .iter()
        .find(|r| {
            r.requests
                .is_some_and(|(f, l)| f <= sequence && sequence <= l)
        })
        .map(|r| r.epoch)
}

// ---------------------------------------------------------------------------
// The canonical encoding

fn malformed(what: &str) -> Error {
    Error::Invalid(format!("a stored request's {what} is malformed"))
}

fn value_to_json(value: &Option<Value>) -> Result<Json> {
    match value {
        None => Ok(Json::Null),
        Some(Value::Text(s)) => Ok(Json::from(s.as_str())),
        Some(Value::Number(x)) if x.is_finite() => Ok(Json::from(*x)),
        Some(Value::Number(_)) => Err(Error::NotFinite),
    }
}

fn value_from_json(value: Json, what: &str) -> Result<Option<Value>> {
    match value {
        Json::Null => Ok(None),
        Json::String(s) => Ok(Some(Value::Text(s))),
        n => Ok(Some(Value::number(
            n.as_f64().ok_or_else(|| malformed(what))?,
        )?)),
    }
}

#[derive(Serialize, Deserialize)]
struct TemplateRowWire {
    id: String,
    #[serde(default)]
    definition: Json,
    #[serde(default)]
    annotations: Json,
}

#[derive(Serialize, Deserialize)]
struct InstanceRowWire {
    template: String,
    key: String,
    #[serde(default)]
    parameters: Json,
    outputs: BTreeMap<String, String>,
    #[serde(default)]
    annotations: Json,
    // Omitted when unbounded, so that `null` and an absent field, which
    // read back as the same plan, encode and digest alike.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_from: Option<Time>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active_until: Option<Time>,
}

#[derive(Serialize, Deserialize)]
struct BindingRowWire {
    template: String,
    instance: String,
    role: String,
    stream: String,
    valid_from: Option<Time>,
    valid_to: Option<Time>,
    context: String,
}

#[derive(Serialize, Deserialize)]
struct PlanWire {
    templates: Vec<TemplateRowWire>,
    instances: Vec<InstanceRowWire>,
    bindings: Vec<BindingRowWire>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RequestWire {
    Write {
        deletes: Vec<(String, i64, i64)>,
        rows: Vec<(String, Time, Json)>,
    },
    Activate(PlanWire),
    Catalog {
        revision: String,
        plan: Option<PlanWire>,
    },
    Retry(Vec<[String; 2]>),
    Retire(Vec<(String, u32)>),
    Recompute {
        request: [String; 2],
        instances: Vec<[String; 2]>,
        ranges: Option<Vec<[Option<i64>; 2]>>,
    },
    Pause(String),
    Resume(String),
}

fn to_template_wire(t: &TemplateRow) -> TemplateRowWire {
    TemplateRowWire {
        id: t.id.clone(),
        definition: t.definition.value(),
        annotations: t.annotations.value(),
    }
}

fn to_instance_wire(i: &InstanceRow) -> InstanceRowWire {
    InstanceRowWire {
        template: i.template.clone(),
        key: i.key.clone(),
        parameters: i.parameters.value(),
        outputs: i.outputs.clone(),
        annotations: i.annotations.value(),
        active_from: i.active_from,
        active_until: i.active_until,
    }
}

fn to_binding_wire(b: &BindingRow) -> BindingRowWire {
    BindingRowWire {
        template: b.template.clone(),
        instance: b.instance.clone(),
        role: b.role.clone(),
        stream: b.stream.clone(),
        valid_from: b.valid_from,
        valid_to: b.valid_to,
        context: b.context.clone(),
    }
}

fn to_plan_wire(plan: &Plan) -> PlanWire {
    let rows = plan.rows();
    PlanWire {
        templates: rows.templates.iter().map(to_template_wire).collect(),
        instances: rows.instances.iter().map(to_instance_wire).collect(),
        bindings: rows.bindings.iter().map(to_binding_wire).collect(),
    }
}

fn from_plan_wire(wire: PlanWire) -> Result<Plan> {
    let mut rows = Rows::default();
    for t in wire.templates {
        rows.templates.insert(TemplateRow {
            id: t.id,
            definition: Canonical::new(&t.definition),
            annotations: Canonical::new(&t.annotations),
        });
    }
    for i in wire.instances {
        rows.instances.insert(InstanceRow {
            template: i.template,
            key: i.key,
            parameters: Canonical::new(&i.parameters),
            outputs: i.outputs,
            annotations: Canonical::new(&i.annotations),
            active_from: i.active_from,
            active_until: i.active_until,
        });
    }
    for b in wire.bindings {
        rows.bindings.insert(BindingRow {
            template: b.template,
            instance: b.instance,
            role: b.role,
            stream: b.stream,
            valid_from: b.valid_from,
            valid_to: b.valid_to,
            context: b.context,
        });
    }
    Plan::from_rows(&rows).map_err(|e| Error::Invalid(format!("a stored request's plan: {e}")))
}

/// The canonical JSON representation of a plan's three tables.
pub fn plan_json(plan: &Plan) -> Json {
    serde_json::to_value(to_plan_wire(plan)).expect("plan serializes to JSON")
}

pub(crate) fn template_row_json(t: &TemplateRow) -> Json {
    serde_json::to_value(to_template_wire(t)).expect("template row serializes to JSON")
}

pub(crate) fn instance_row_json(i: &InstanceRow) -> Json {
    serde_json::to_value(to_instance_wire(i)).expect("instance row serializes to JSON")
}

pub(crate) fn binding_row_json(b: &BindingRow) -> Json {
    serde_json::to_value(to_binding_wire(b)).expect("binding row serializes to JSON")
}

/// Decodes a plan's JSON rows. Plan validation remains an admission check.
pub fn plan_from_text(text: &str) -> Result<Plan> {
    let wire: PlanWire = serde_json::from_str(text)
        .map_err(|e| Error::Invalid(format!("invalid plan JSON: {e}")))?;
    from_plan_wire(wire)
}

impl Request {
    /// The kind of request, as the log's tables name it: `write`,
    /// `activate`, `catalog`, `retry`, `retire`, `recompute`, `pause` or
    /// `resume`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Write { .. } => "write",
            Self::Activate(_) => "activate",
            Self::Catalog { .. } => "catalog",
            Self::Retry(_) => "retry",
            Self::Retire(_) => "retire",
            Self::Recompute { .. } => "recompute",
            Self::Pause(_) => "pause",
            Self::Resume(_) => "resume",
        }
    }

    /// The request as canonical JSON text. The inbox uses this encoding for
    /// control requests. Refuses a number that is not finite.
    pub fn encode(&self) -> Result<String> {
        let pair = |id: &InstanceId| [id.template.clone(), id.key.clone()];
        let wire = match self {
            Self::Write { deletes, rows } => RequestWire::Write {
                deletes: deletes
                    .iter()
                    .map(|(s, i)| (s.clone(), i.start, i.end))
                    .collect(),
                rows: rows
                    .iter()
                    .map(|r| Ok((r.stream.clone(), r.time, value_to_json(&r.value)?)))
                    .collect::<Result<_>>()?,
            },
            Self::Activate(plan) => RequestWire::Activate(to_plan_wire(plan)),
            Self::Catalog { revision, plan } => RequestWire::Catalog {
                revision: revision.clone(),
                plan: plan.as_ref().map(to_plan_wire),
            },
            Self::Retry(ids) => RequestWire::Retry(ids.iter().map(pair).collect()),
            Self::Retire(streams) => RequestWire::Retire(
                streams
                    .iter()
                    .map(|(name, id)| (name.clone(), id.0))
                    .collect(),
            ),
            Self::Recompute {
                request,
                instances,
                ranges,
            } => RequestWire::Recompute {
                request: [request.source.clone(), request.id.clone()],
                instances: instances.iter().map(pair).collect(),
                ranges: ranges.as_ref().map(|ranges| {
                    ranges
                        .iter()
                        .map(|i| {
                            [
                                (i.start != UNBOUNDED_START).then_some(i.start),
                                (i.end != UNBOUNDED_END).then_some(i.end),
                            ]
                        })
                        .collect()
                }),
            },
            Self::Pause(template) => RequestWire::Pause(template.clone()),
            Self::Resume(template) => RequestWire::Resume(template.clone()),
        };
        let json = serde_json::to_value(wire).expect("request serializes to JSON");
        Ok(Canonical::new(&json).as_str().to_owned())
    }

    /// Reads [`encode`](Self::encode) back.
    pub fn decode(text: &str) -> Result<Self> {
        let wire: RequestWire = serde_json::from_str(text).map_err(|_| malformed("encoding"))?;
        Ok(match wire {
            RequestWire::Write { deletes, rows } => Self::Write {
                deletes: deletes
                    .into_iter()
                    .map(|(s, a, b)| (s, Interval::new(a, b)))
                    .collect(),
                rows: rows
                    .into_iter()
                    .map(|(stream, time, v)| {
                        Ok(Row {
                            stream,
                            time,
                            value: value_from_json(v, "write")?,
                        })
                    })
                    .collect::<Result<_>>()?,
            },
            RequestWire::Activate(plan) => Self::Activate(from_plan_wire(plan)?),
            RequestWire::Catalog { revision, plan } => Self::Catalog {
                revision,
                plan: plan.map(from_plan_wire).transpose()?,
            },
            RequestWire::Retry(ids) => Self::Retry(
                ids.into_iter()
                    .map(|[t, k]| InstanceId::new(t, k))
                    .collect(),
            ),
            RequestWire::Retire(streams) => Self::Retire(
                streams
                    .into_iter()
                    .map(|(name, id)| (name, StreamId(id)))
                    .collect(),
            ),
            RequestWire::Recompute {
                request: [source, id],
                instances,
                ranges,
            } => Self::Recompute {
                request: RequestId::new(source, id),
                instances: instances
                    .into_iter()
                    .map(|[t, k]| InstanceId::new(t, k))
                    .collect(),
                ranges: ranges.map(|ranges| {
                    ranges
                        .into_iter()
                        .map(|[a, b]| {
                            Interval::new(a.unwrap_or(UNBOUNDED_START), b.unwrap_or(UNBOUNDED_END))
                        })
                        .collect()
                }),
            },
            RequestWire::Pause(template) => Self::Pause(template),
            RequestWire::Resume(template) => Self::Resume(template),
        })
    }

    /// The names of the streams a write writes or deletes in; for any
    /// other request, none.
    pub fn streams_written(&self) -> BTreeSet<&str> {
        match self {
            Self::Write { deletes, rows } => deletes
                .iter()
                .map(|(s, _)| s.as_str())
                .chain(rows.iter().map(|r| r.stream.as_str()))
                .collect(),
            _ => BTreeSet::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_control_requests_canonical_json_is_stable() {
        let retry = Request::Retry([InstanceId::new("t", "a")].into());
        assert_eq!(retry.encode().unwrap(), r#"{"retry":[["t","a"]]}"#);
        assert_eq!(Request::decode(&retry.encode().unwrap()).unwrap(), retry);

        let catalog = Request::Catalog {
            revision: "rev1".into(),
            plan: None,
        };
        assert_eq!(
            catalog.encode().unwrap(),
            r#"{"catalog":{"plan":null,"revision":"rev1"}}"#
        );
        assert_eq!(
            Request::decode(&catalog.encode().unwrap()).unwrap(),
            catalog
        );

        // The identity is part of the payload, so the retry digest binds a
        // request ID to the stream lifetime it names.
        let retire = Request::Retire([("b".into(), StreamId(7)), ("a".into(), StreamId(3))].into());
        assert_eq!(retire.encode().unwrap(), r#"{"retire":[["a",3],["b",7]]}"#);
        assert_eq!(Request::decode(&retire.encode().unwrap()).unwrap(), retire);
        assert_eq!(retire.kind(), "retire");

        // Open ends are null; the request's own identity is in the payload.
        let recompute = Request::Recompute {
            request: RequestId::new("cli", "r1"),
            instances: [InstanceId::new("t", "a")].into(),
            ranges: Some(vec![
                Interval::new(UNBOUNDED_START, 10),
                Interval::new(20, UNBOUNDED_END),
            ]),
        };
        assert_eq!(
            recompute.encode().unwrap(),
            r#"{"recompute":{"instances":[["t","a"]],"ranges":[[null,10],[20,null]],"request":["cli","r1"]}}"#
        );
        assert_eq!(
            Request::decode(&recompute.encode().unwrap()).unwrap(),
            recompute
        );
        let all = Request::Recompute {
            request: RequestId::new("cli", "r2"),
            instances: [InstanceId::new("t", "a")].into(),
            ranges: None,
        };
        assert_eq!(
            all.encode().unwrap(),
            r#"{"recompute":{"instances":[["t","a"]],"ranges":null,"request":["cli","r2"]}}"#
        );
        assert_eq!(Request::decode(&all.encode().unwrap()).unwrap(), all);
        assert_eq!(all.kind(), "recompute");

        let pause = Request::Pause("pca".into());
        assert_eq!(pause.encode().unwrap(), r#"{"pause":"pca"}"#);
        assert_eq!(Request::decode(&pause.encode().unwrap()).unwrap(), pause);
        assert_eq!(pause.kind(), "pause");
        let resume = Request::Resume("pca".into());
        assert_eq!(resume.encode().unwrap(), r#"{"resume":"pca"}"#);
        assert_eq!(Request::decode(&resume.encode().unwrap()).unwrap(), resume);
        assert_eq!(resume.kind(), "resume");
    }
}
