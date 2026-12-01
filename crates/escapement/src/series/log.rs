//! The log: requests waiting to be applied, the identities that make a
//! resent request return its first receipt, a record of each published
//! epoch, and the bytes of the modules plans name.
//!
//! The design is "The log and epochs" in
//! `docs/plans/data-processing-model.md`. A request is durable once it is
//! appended, and is applied by the epoch that publishes it. That epoch
//! deletes its payload in the same transaction, so opening a store replays
//! nothing. Its identity stays until it ages out of the window the caller
//! keeps.

use crate::geometry::{Interval, IntervalSet, Time};
use crate::plan::{
    BindingRow, Canonical, InstanceId, InstanceRow, Json, Object, Plan, Rows, TemplateRow,
    sha256_hex,
};
use crate::series::batch::Reading;
use crate::series::error::{Error, Result};
use crate::series::maintenance::{RecordError, intervals_from_json, intervals_json};
use crate::series::types::{Epoch, StreamId, Value};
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

/// What an epoch is asked to do with an asynchronous instance's refresh.
#[derive(Clone, Debug, PartialEq)]
pub enum Refresh {
    /// Install the instance's completed refresh, with the synchronous
    /// instances that read it, or none of it.
    Apply {
        /// The instance.
        instance: InstanceId,
        /// The epoch the refresh read.
        pinned: Epoch,
        /// The instance's definition digest at `pinned`.
        definition: String,
        /// The output times the refresh replaces.
        region: IntervalSet,
        /// The output rows produced for `region`.
        rows: Vec<Reading>,
    },
    /// Record that its refresh, pinned at `pinned`, failed.
    Failed {
        /// The instance.
        instance: InstanceId,
        /// The epoch the refresh read.
        pinned: Epoch,
        /// What failed: always [`RecordError::Failed`].
        error: RecordError,
    },
}

impl Refresh {
    /// The instance refreshed.
    pub fn instance(&self) -> &InstanceId {
        match self {
            Self::Apply { instance, .. } | Self::Failed { instance, .. } => instance,
        }
    }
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
    /// What the refresher computed.
    Refresh(Refresh),
}

/// A request with the identity it was sent under and its encoded payload,
/// as [`Store::append`](crate::series::Store::append) takes it.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    id: RequestId,
    request: Request,
    payload: Vec<u8>,
    digest: String,
    grouped: bool,
}

impl Entry {
    /// Encode a request once, retaining the bytes and their retry digest.
    pub fn new(id: RequestId, request: Request) -> Result<Self> {
        let (payload, digest) = match &request {
            Request::Write { deletes, rows } => {
                crate::series::write_ipc::encode_with_digest(deletes, rows)?
            }
            Request::Refresh(Refresh::Apply {
                instance,
                pinned,
                definition,
                region,
                rows,
            }) => crate::series::write_ipc::encode_refresh_with_digest(
                instance, *pinned, definition, region, rows,
            )?,
            _ => {
                let payload = request.encode()?.into_bytes();
                let digest = sha256_hex(&payload);
                (payload, digest)
            }
        };
        Ok(Self {
            id,
            request,
            payload,
            digest,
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

    /// The bytes stored in the inbox.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// The SHA-256 digest of the stored bytes.
    pub fn digest(&self) -> &str {
        &self.digest
    }
}

impl Request {
    /// Decode an inbox payload using the codec for its stored request kind.
    pub fn decode_inbox(kind: &str, payload: &[u8]) -> Result<Self> {
        if matches!(kind, "write" | "group" | "group_acknowledged") {
            crate::series::write_ipc::decode(payload)
        } else if kind == "refresh"
            && let Some(rest) = payload.strip_prefix(crate::series::write_ipc::REFRESH_MAGIC)
        {
            crate::series::write_ipc::decode_refresh(rest)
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
    /// What its publisher noted, if anything.
    pub note: Option<EpochNote>,
}

impl EpochRecord {
    /// The record of `epoch`, which applied the requests after `applied`
    /// through `through`.
    pub fn new(
        epoch: Epoch,
        applied: Sequence,
        through: Sequence,
        activated: bool,
        note: Option<&EpochNote>,
    ) -> Self {
        Self {
            epoch,
            requests: (through > applied).then_some((applied + 1, through)),
            activated,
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

fn object(entries: impl IntoIterator<Item = (&'static str, Json)>) -> Json {
    Json::Object(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect::<Object>(),
    )
}

fn malformed(what: &str) -> Error {
    Error::Invalid(format!("a stored request's {what} is malformed"))
}

fn interval_json(i: &Interval) -> [Json; 2] {
    [Json::from(i.start), Json::from(i.end)]
}

fn instance_json(id: &InstanceId) -> Json {
    Json::Array(vec![
        Json::from(id.template.as_str()),
        Json::from(id.key.as_str()),
    ])
}

fn value_json(value: &Option<Value>) -> Result<Json> {
    match value {
        None => Ok(Json::Null),
        Some(Value::Text(s)) => Ok(Json::from(s.as_str())),
        Some(Value::Number(x)) if x.is_finite() => Ok(Json::from(*x)),
        Some(Value::Number(_)) => Err(Error::NotFinite),
    }
}

/// The canonical JSON representation of a plan's three tables.
pub fn plan_json(plan: &Plan) -> Json {
    let rows = plan.rows();
    object([
        (
            "templates",
            rows.templates.iter().map(template_row_json).collect(),
        ),
        (
            "instances",
            rows.instances.iter().map(instance_row_json).collect(),
        ),
        (
            "bindings",
            rows.bindings.iter().map(binding_row_json).collect(),
        ),
    ])
}

pub(crate) fn template_row_json(t: &TemplateRow) -> Json {
    object([
        ("id", Json::from(t.id.as_str())),
        ("definition", t.definition.value()),
        ("annotations", t.annotations.value()),
    ])
}

pub(crate) fn instance_row_json(i: &InstanceRow) -> Json {
    object([
        ("template", Json::from(i.template.as_str())),
        ("key", Json::from(i.key.as_str())),
        ("parameters", i.parameters.value()),
        (
            "outputs",
            i.outputs
                .iter()
                .map(|(p, s)| (p.clone(), Json::from(s.as_str())))
                .collect(),
        ),
        ("annotations", i.annotations.value()),
    ])
}

pub(crate) fn binding_row_json(b: &BindingRow) -> Json {
    object([
        ("template", Json::from(b.template.as_str())),
        ("instance", Json::from(b.instance.as_str())),
        ("role", Json::from(b.role.as_str())),
        ("stream", Json::from(b.stream.as_str())),
        ("valid_from", b.valid_from.map_or(Json::Null, Json::from)),
        ("valid_to", b.valid_to.map_or(Json::Null, Json::from)),
        ("context", Json::from(b.context.as_str())),
    ])
}

/// Decodes a plan's JSON rows. Plan validation remains an admission check.
pub fn plan_from_text(text: &str) -> Result<Plan> {
    let json: Json =
        serde_json::from_str(text).map_err(|e| Error::Invalid(format!("JSON text: {e}")))?;
    plan_from_json(&json)
}

/// Reads JSON written by this module.
struct Reader<'a>(&'a str);

impl Reader<'_> {
    fn object<'j>(&self, json: &'j Json) -> Result<&'j Object> {
        json.as_object().ok_or_else(|| malformed(self.0))
    }

    fn field<'j>(&self, o: &'j Object, key: &str) -> Result<&'j Json> {
        o.get(key).ok_or_else(|| malformed(self.0))
    }

    fn text(&self, o: &Object, key: &str) -> Result<String> {
        self.field(o, key)?
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| malformed(self.0))
    }

    fn array<'j>(&self, json: &'j Json) -> Result<&'j [Json]> {
        json.as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| malformed(self.0))
    }

    fn int(&self, json: &Json) -> Result<i64> {
        json.as_i64().ok_or_else(|| malformed(self.0))
    }

    fn optional_int(&self, json: &Json) -> Result<Option<i64>> {
        match json {
            Json::Null => Ok(None),
            j => self.int(j).map(Some),
        }
    }

    fn string(&self, json: &Json) -> Result<String> {
        json.as_str()
            .map(str::to_owned)
            .ok_or_else(|| malformed(self.0))
    }

    fn interval(&self, start: &Json, end: &Json) -> Result<Interval> {
        Ok(Interval::new(self.int(start)?, self.int(end)?))
    }

    fn instance(&self, json: &Json) -> Result<InstanceId> {
        match self.array(json)? {
            [t, k] => Ok(InstanceId::new(self.string(t)?, self.string(k)?)),
            _ => Err(malformed(self.0)),
        }
    }

    fn canonical(&self, o: &Object, key: &str) -> Canonical {
        o.get(key)
            .map_or_else(|| Canonical::new(&Json::Null), Canonical::new)
    }
}

fn plan_from_json(json: &Json) -> Result<Plan> {
    let r = Reader("plan");
    let o = r.object(json)?;
    let mut rows = Rows::default();
    for t in r.array(r.field(o, "templates")?)? {
        let t = r.object(t)?;
        rows.templates.insert(TemplateRow {
            id: r.text(t, "id")?,
            definition: r.canonical(t, "definition"),
            annotations: r.canonical(t, "annotations"),
        });
    }
    for i in r.array(r.field(o, "instances")?)? {
        let i = r.object(i)?;
        let outputs = r
            .object(r.field(i, "outputs")?)?
            .iter()
            .map(|(p, s)| Ok((p.clone(), r.string(s)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        rows.instances.insert(InstanceRow {
            template: r.text(i, "template")?,
            key: r.text(i, "key")?,
            parameters: r.canonical(i, "parameters"),
            outputs,
            annotations: r.canonical(i, "annotations"),
        });
    }
    for b in r.array(r.field(o, "bindings")?)? {
        let b = r.object(b)?;
        rows.bindings.insert(BindingRow {
            template: r.text(b, "template")?,
            instance: r.text(b, "instance")?,
            role: r.text(b, "role")?,
            stream: r.text(b, "stream")?,
            valid_from: r.optional_int(r.field(b, "valid_from")?)?,
            valid_to: r.optional_int(r.field(b, "valid_to")?)?,
            context: r.text(b, "context")?,
        });
    }
    Plan::from_rows(&rows).map_err(|e| Error::Invalid(format!("a stored request's plan: {e}")))
}

impl Request {
    /// The kind of request, as the log's tables name it: `write`,
    /// `activate`, `catalog`, `retry` or `refresh`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Write { .. } => "write",
            Self::Activate(_) => "activate",
            Self::Catalog { .. } => "catalog",
            Self::Retry(_) => "retry",
            Self::Refresh(_) => "refresh",
        }
    }

    /// The request as canonical JSON text. The inbox uses this encoding for
    /// control requests. Refuses a number that is not finite.
    pub fn encode(&self) -> Result<String> {
        let json = match self {
            Self::Write { deletes, rows } => object([(
                "write",
                object([
                    (
                        "deletes",
                        deletes
                            .iter()
                            .map(|(s, i)| {
                                let [a, b] = interval_json(i);
                                Json::Array(vec![Json::from(s.as_str()), a, b])
                            })
                            .collect(),
                    ),
                    (
                        "rows",
                        rows.iter()
                            .map(|r| {
                                Ok(Json::Array(vec![
                                    Json::from(r.stream.as_str()),
                                    Json::from(r.time),
                                    value_json(&r.value)?,
                                ]))
                            })
                            .collect::<Result<_>>()?,
                    ),
                ]),
            )]),
            Self::Activate(plan) => object([("activate", plan_json(plan))]),
            Self::Catalog { revision, plan } => object([(
                "catalog",
                object([
                    ("revision", Json::from(revision.as_str())),
                    ("plan", plan.as_ref().map_or(Json::Null, plan_json)),
                ]),
            )]),
            Self::Retry(ids) => object([("retry", ids.iter().map(instance_json).collect())]),
            Self::Refresh(Refresh::Apply {
                instance,
                pinned,
                definition,
                region,
                rows,
            }) => object([(
                "refresh",
                object([(
                    "apply",
                    object([
                        ("instance", instance_json(instance)),
                        ("pinned", Json::from(*pinned)),
                        ("definition", Json::from(definition.as_str())),
                        ("region", intervals_json(region)),
                        (
                            "rows",
                            rows.iter()
                                .map(|r| {
                                    Ok(Json::Array(vec![
                                        Json::from(r.stream.0),
                                        Json::from(r.time),
                                        value_json(&Some(r.value.clone()))?,
                                    ]))
                                })
                                .collect::<Result<_>>()?,
                        ),
                    ]),
                )]),
            )]),
            Self::Refresh(Refresh::Failed {
                instance,
                pinned,
                error,
            }) => object([(
                "refresh",
                object([(
                    "failed",
                    object([
                        ("instance", instance_json(instance)),
                        ("pinned", Json::from(*pinned)),
                        ("error", error.to_json()),
                    ]),
                )]),
            )]),
        };
        Ok(Canonical::new(&json).as_str().to_owned())
    }

    /// Reads [`encode`](Self::encode) back.
    pub fn decode(text: &str) -> Result<Self> {
        let json: Json = serde_json::from_str(text).map_err(|_| malformed("encoding"))?;
        let r = Reader("encoding");
        let outer = r.object(&json)?;
        let (tag, body) = match outer.iter().next() {
            Some(entry) if outer.len() == 1 => entry,
            _ => return Err(malformed("encoding")),
        };
        match tag.as_str() {
            "write" => {
                let r = Reader("write");
                let o = r.object(body)?;
                let deletes = r
                    .array(r.field(o, "deletes")?)?
                    .iter()
                    .map(|d| match r.array(d)? {
                        [s, a, b] => Ok((r.string(s)?, r.interval(a, b)?)),
                        _ => Err(malformed("write")),
                    })
                    .collect::<Result<_>>()?;
                let rows = r
                    .array(r.field(o, "rows")?)?
                    .iter()
                    .map(|row| match r.array(row)? {
                        [s, t, v] => Ok(Row {
                            stream: r.string(s)?,
                            time: r.int(t)?,
                            value: match v {
                                Json::Null => None,
                                Json::String(s) => Some(Value::Text(s.clone())),
                                n => Some(Value::number(
                                    n.as_f64().ok_or_else(|| malformed("write"))?,
                                )?),
                            },
                        }),
                        _ => Err(malformed("write")),
                    })
                    .collect::<Result<_>>()?;
                Ok(Self::Write { deletes, rows })
            }
            "activate" => Ok(Self::Activate(plan_from_json(body)?)),
            "catalog" => {
                let r = Reader("catalog");
                let body = r.object(body)?;
                let revision = r.text(body, "revision")?;
                let plan = match r.field(body, "plan")? {
                    Json::Null => None,
                    value => Some(plan_from_json(value)?),
                };
                Ok(Self::Catalog { revision, plan })
            }
            "retry" => {
                let r = Reader("retry");
                Ok(Self::Retry(
                    r.array(body)?
                        .iter()
                        .map(|i| r.instance(i))
                        .collect::<Result<_>>()?,
                ))
            }
            "refresh" => {
                let r = Reader("refresh");
                let o = r.object(body)?;
                match o.iter().next() {
                    Some((tag, apply)) if o.len() == 1 && tag == "apply" => {
                        let a = r.object(apply)?;
                        let pinned = r
                            .field(a, "pinned")?
                            .as_u64()
                            .ok_or_else(|| malformed("refresh"))?;
                        let definition = r.text(a, "definition")?;
                        let region = intervals_from_json(r.field(a, "region")?)?;
                        let rows = r
                            .array(r.field(a, "rows")?)?
                            .iter()
                            .map(|row| match r.array(row)? {
                                [s, t, v] => {
                                    let stream = StreamId(
                                        s.as_u64()
                                            .and_then(|n| u32::try_from(n).ok())
                                            .ok_or_else(|| malformed("refresh"))?,
                                    );
                                    let value = match v {
                                        Json::String(s) => Value::Text(s.clone()),
                                        n => Value::number(
                                            n.as_f64().ok_or_else(|| malformed("refresh"))?,
                                        )?,
                                    };
                                    Ok(Reading {
                                        stream,
                                        time: r.int(t)?,
                                        value,
                                    })
                                }
                                _ => Err(malformed("refresh")),
                            })
                            .collect::<Result<_>>()?;
                        Ok(Self::Refresh(Refresh::Apply {
                            instance: r.instance(r.field(a, "instance")?)?,
                            pinned,
                            definition,
                            region,
                            rows,
                        }))
                    }
                    Some((tag, failed)) if o.len() == 1 && tag == "failed" => {
                        let f = r.object(failed)?;
                        let pinned = r
                            .field(f, "pinned")?
                            .as_u64()
                            .ok_or_else(|| malformed("refresh"))?;
                        let error = RecordError::from_json(r.field(f, "error")?)?;
                        Ok(Self::Refresh(Refresh::Failed {
                            instance: r.instance(r.field(f, "instance")?)?,
                            pinned,
                            error,
                        }))
                    }
                    _ => Err(malformed("refresh")),
                }
            }
            _ => Err(malformed("encoding")),
        }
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
