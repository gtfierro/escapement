//! The messages between the pool and a worker.
//!
//! Each message is a little-endian `u32` length, a UTF-8 JSON header of
//! that length, and the payloads whose lengths the header lists under
//! `payloads`. Tables travel as Arrow IPC streams.
//!
//! A run is four tables. The pool works out here what each window reads
//! through its bound roles, and every input it has, so the worker
//! recomputes nothing about window shapes. It adds only what a template
//! reads of its own output, which changes as the run goes.
//!
//! - `windows`: instance, anchor, body_start, body_end, direct, and each
//!   window's slices of the other two tables (rows_start, rows_end,
//!   inputs_start, inputs_end), sorted by instance and anchor.
//! - `inputs`: window, role, stream, context,
//!   reads_start, reads_end, covers_start, covers_end, port, latest; each
//!   window's inputs in order, null where an end is unbounded.
//! - `rows`: window, role, stream, time, value, text; each window's
//!   readings sorted by role, stream and time. A row read by two windows
//!   appears twice.
//! - `stored`: the run's own [`Run::stored`](crate::exec::Run::stored).

use crate::exec::run::Prepared;
use crate::exec::window::{self, Input};
use crate::exec::{
    Attempt, Failure, FailureKind, Outcome, OutputRow, Result, RunResult, Value, check, invalid,
};
use crate::geometry::{Reach, Time, UNBOUNDED_END, UNBOUNDED_START};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::sync::{Arc, OnceLock};

fn output_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("instance", DataType::Utf8, false),
                Field::new("port", DataType::Utf8, false),
                Field::new("time", DataType::Int64, false),
                Field::new("value", DataType::Float64, true),
                Field::new("text", DataType::Utf8, true),
            ]))
        })
        .clone()
}

fn output_batch(rows: &[OutputRow]) -> RecordBatch {
    let instance = StringArray::from_iter_values(rows.iter().map(|r| r.instance.as_str()));
    let port = StringArray::from_iter_values(rows.iter().map(|r| r.port.as_str()));
    let time = Int64Array::from_iter_values(rows.iter().map(|r| r.time));
    let number = Float64Array::from_iter(rows.iter().map(|r| r.value.as_number()));
    let text = StringArray::from_iter(rows.iter().map(|r| r.value.as_text()));
    RecordBatch::try_new(
        output_schema(),
        vec![
            Arc::new(instance),
            Arc::new(port),
            Arc::new(time),
            Arc::new(number),
            Arc::new(text),
        ],
    )
    .expect("columns match the output schema")
}

fn output_rows(batch: &RecordBatch) -> std::result::Result<Vec<OutputRow>, String> {
    let expected = output_schema();
    let matches = batch.schema().fields().len() == expected.fields().len()
        && batch
            .schema()
            .fields()
            .iter()
            .zip(expected.fields().iter())
            .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
    if !matches {
        return Err("output batch does not match the output schema".into());
    }
    let instance = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("missing instance column")?;
    let port = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("missing port column")?;
    let time = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("missing time column")?;
    let number = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or("missing value column")?;
    let text = batch
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("missing text column")?;
    let mut rows = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        if instance.is_null(i) || port.is_null(i) || time.is_null(i) {
            return Err("output row has a null key column".into());
        }
        let value = match (number.is_valid(i), text.is_valid(i)) {
            (true, false) => {
                let x = number.value(i);
                if !x.is_finite() {
                    return Err("output row holds a non-finite number".into());
                }
                Value::Number(x)
            }
            (false, true) => Value::Text(text.value(i).to_owned()),
            _ => return Err("output row must set exactly one of value and text".into()),
        };
        rows.push(OutputRow {
            instance: instance.value(i).to_owned(),
            port: port.value(i).to_owned(),
            time: time.value(i),
            value,
        });
    }
    Ok(rows)
}

/// The protocol's version. Bump it whenever a message changes.
pub(crate) const PROTOCOL: u64 = 1;

/// A message: its JSON header and its payloads.
#[derive(Debug)]
pub(crate) struct Message {
    pub header: Json,
    pub payloads: Vec<Vec<u8>>,
}

impl Message {
    /// The header's `type`.
    pub fn kind(&self) -> &str {
        self.header["type"].as_str().unwrap_or("")
    }
}

/// Why a message could not be read.
#[derive(Debug)]
pub(crate) enum ReadError {
    /// The pipe closed or failed.
    Closed,
    /// The message is longer than the limit.
    Limit(u64),
    /// The header is not what the protocol says.
    Malformed(String),
}

/// Writes a message: `header`, with the payloads' lengths added, then
/// the payloads.
pub(crate) fn write(out: &mut impl Write, mut header: Json, payloads: &[&[u8]]) -> io::Result<()> {
    header["payloads"] = json!(payloads.iter().map(|p| p.len()).collect::<Vec<_>>());
    let text = serde_json::to_vec(&header).expect("a JSON header");
    let length = u32::try_from(text.len()).expect("a header shorter than 4 GiB");
    out.write_all(&length.to_le_bytes())?;
    out.write_all(&text)?;
    for payload in payloads {
        out.write_all(payload)?;
    }
    out.flush()
}

/// Reads a message, refusing one whose header and payloads together are
/// longer than `limit` before reading the payloads.
pub(crate) fn read(input: &mut impl Read, limit: u64) -> std::result::Result<Message, ReadError> {
    let closed = |_: io::Error| ReadError::Closed;
    let mut length = [0u8; 4];
    input.read_exact(&mut length).map_err(closed)?;
    let length = u64::from(u32::from_le_bytes(length));
    if length > limit {
        return Err(ReadError::Limit(length));
    }
    let mut text = vec![0u8; length as usize];
    input.read_exact(&mut text).map_err(closed)?;
    let header: Json = serde_json::from_slice(&text)
        .map_err(|e| ReadError::Malformed(format!("a header that is not JSON: {e}")))?;
    let lengths: Vec<u64> = header["payloads"]
        .as_array()
        .and_then(|a| a.iter().map(Json::as_u64).collect())
        .ok_or_else(|| ReadError::Malformed("a header without payload lengths".into()))?;
    let total = lengths.iter().fold(length, |a, b| a.saturating_add(*b));
    if total > limit {
        return Err(ReadError::Limit(total));
    }
    let payloads = lengths
        .iter()
        .map(|&n| {
            let mut payload = vec![0u8; n as usize];
            input.read_exact(&mut payload).map(|()| payload)
        })
        .collect::<io::Result<_>>()
        .map_err(closed)?;
    Ok(Message { header, payloads })
}

/// A batch as an Arrow IPC stream.
pub(crate) fn ipc(batch: &RecordBatch) -> Vec<u8> {
    let mut writer =
        StreamWriter::try_new(Vec::new(), &batch.schema()).expect("a writer for the schema");
    writer.write(batch).expect("a batch of the schema");
    writer.into_inner().expect("an IPC stream")
}

/// The batches of an Arrow IPC stream.
fn batches(bytes: &[u8]) -> std::result::Result<Vec<RecordBatch>, String> {
    let reader = StreamReader::try_new(bytes, None).map_err(|e| e.to_string())?;
    reader
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| e.to_string())
}

fn bounded(t: Time) -> Option<Time> {
    (t != UNBOUNDED_START && t != UNBOUNDED_END).then_some(t)
}

/// A run as the worker receives it.
pub(crate) struct Encoded {
    /// The four tables, in order.
    pub tables: [Vec<u8>; 4],
    /// Windows.
    pub windows: usize,
}

#[derive(Default)]
struct Columns {
    instance: Vec<String>,
    anchor: Vec<Time>,
    body: (Vec<Option<Time>>, Vec<Option<Time>>),
    direct: Vec<bool>,
    row_slices: (Vec<u32>, Vec<u32>),
    input_slices: (Vec<u32>, Vec<u32>),
}

/// The tables of a prepared run.
pub(crate) fn encode(prepared: &Prepared, stored: &[OutputRow]) -> Result<Encoded> {
    let context = prepared.context;
    let template = context.template();
    let mut w = Columns::default();
    let mut inputs: Vec<(u32, Input, bool)> = Vec::new();
    let mut rows: Vec<(u32, window::Reading)> = Vec::new();
    let index = |n: usize| u32::try_from(n).map_err(|_| invalid("a run of more than 2^32 rows"));
    for (instance, anchors) in &prepared.windows {
        for (&t, &direct) in anchors {
            let n = index(w.instance.len())?;
            let (readings, mut found) = window::bound(prepared, instance, t);
            found.extend(window::own_inputs(context, instance, t));
            found.sort();
            let body = template.window.body(t);
            w.instance.push(instance.clone());
            w.anchor.push(t);
            w.body.0.push(bounded(body.start));
            w.body.1.push(bounded(body.end));
            w.direct.push(direct);
            w.row_slices.0.push(index(rows.len())?);
            rows.extend(readings.into_iter().map(|r| (n, r)));
            w.row_slices.1.push(index(rows.len())?);
            w.input_slices.0.push(index(inputs.len())?);
            inputs.extend(found.into_iter().map(|input| {
                let latest = matches!(template.roles[&input.role].reach, Reach::Latest { .. });
                (n, input, latest)
            }));
            w.input_slices.1.push(index(inputs.len())?);
        }
    }
    let window_count = w.anchor.len();
    let batch = |columns: Vec<(&str, ArrayRef)>| {
        RecordBatch::try_from_iter(columns).expect("columns of one length")
    };
    let windows = batch(vec![
        (
            "instance",
            Arc::new(StringArray::from_iter_values(
                w.instance.iter().map(String::as_str),
            )),
        ),
        ("anchor", Arc::new(Int64Array::from(w.anchor))),
        ("body_start", Arc::new(Int64Array::from(w.body.0))),
        ("body_end", Arc::new(Int64Array::from(w.body.1))),
        ("direct", Arc::new(BooleanArray::from(w.direct))),
        ("rows_start", Arc::new(UInt32Array::from(w.row_slices.0))),
        ("rows_end", Arc::new(UInt32Array::from(w.row_slices.1))),
        (
            "inputs_start",
            Arc::new(UInt32Array::from(w.input_slices.0)),
        ),
        ("inputs_end", Arc::new(UInt32Array::from(w.input_slices.1))),
    ]);
    let end = |f: fn(&Input) -> Time| -> ArrayRef {
        Arc::new(Int64Array::from_iter(
            inputs.iter().map(|(_, i, _)| bounded(f(i))),
        ))
    };
    let inputs_batch = batch(vec![
        (
            "window",
            Arc::new(UInt32Array::from_iter_values(
                inputs.iter().map(|(n, _, _)| *n),
            )),
        ),
        (
            "role",
            Arc::new(StringArray::from_iter_values(
                inputs.iter().map(|(_, i, _)| i.role.as_str()),
            )),
        ),
        (
            "stream",
            Arc::new(StringArray::from_iter_values(
                inputs.iter().map(|(_, i, _)| i.stream.as_str()),
            )),
        ),
        (
            "context",
            Arc::new(StringArray::from_iter_values(
                inputs.iter().map(|(_, i, _)| i.context.as_str()),
            )),
        ),
        ("reads_start", end(|i| i.reads.start)),
        ("reads_end", end(|i| i.reads.end)),
        ("covers_start", end(|i| i.covers.start)),
        ("covers_end", end(|i| i.covers.end)),
        (
            "port",
            Arc::new(StringArray::from_iter(
                inputs.iter().map(|(_, i, _)| i.port.as_deref()),
            )),
        ),
        (
            "latest",
            Arc::new(BooleanArray::from_iter(
                inputs.iter().map(|(_, _, l)| Some(*l)),
            )),
        ),
    ]);
    let rows_batch = batch(vec![
        (
            "window",
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|(n, _)| *n))),
        ),
        (
            "role",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|(_, r)| r.role.as_str()),
            )),
        ),
        (
            "stream",
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|(_, r)| r.stream.as_str()),
            )),
        ),
        (
            "time",
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|(_, r)| r.time),
            )),
        ),
        (
            "value",
            Arc::new(Float64Array::from_iter(
                rows.iter().map(|(_, r)| r.value.as_number()),
            )),
        ),
        (
            "text",
            Arc::new(StringArray::from_iter(
                rows.iter().map(|(_, r)| r.value.as_text()),
            )),
        ),
    ]);
    Ok(Encoded {
        tables: [
            ipc(&windows),
            ipc(&inputs_batch),
            ipc(&rows_batch),
            ipc(&output_batch(stored)),
        ],
        windows: window_count,
    })
}

/// The wire name of a failure kind.
pub(crate) fn kind_name(kind: FailureKind) -> &'static str {
    match kind {
        FailureKind::Raised => "raised",
        FailureKind::Invalid => "invalid",
        FailureKind::Load => "load",
        FailureKind::Crashed => "crashed",
        FailureKind::TimedOut => "timed_out",
        FailureKind::OutputLimit => "output_limit",
    }
}

fn kind(name: &str) -> std::result::Result<FailureKind, String> {
    [
        FailureKind::Raised,
        FailureKind::Invalid,
        FailureKind::Load,
        FailureKind::Crashed,
        FailureKind::TimedOut,
        FailureKind::OutputLimit,
    ]
    .into_iter()
    .find(|k| kind_name(*k) == name)
    .ok_or_else(|| format!("an unknown failure kind {name:?}"))
}

fn failure(value: &Json) -> std::result::Result<Failure, String> {
    let kind = kind(value["kind"].as_str().ok_or("a failure without a kind")?)?;
    let message = value["message"].as_str().unwrap_or_default();
    Ok(Failure::new(kind, message))
}

fn anchors(value: &Json) -> std::result::Result<Vec<Time>, String> {
    value
        .as_array()
        .and_then(|a| a.iter().map(Json::as_i64).collect())
        .ok_or_else(|| "a list of anchors that is not a list of integers".into())
}

/// The attempt a `result` message reports, after the engine's own checks:
/// the outcomes must match the run, and each instance's output passes the
/// output checks again, or that instance fails. An `Err` is a broken
/// protocol, which the pool reports as a crash.
pub(crate) fn decode(
    prepared: &Prepared,
    message: &Message,
) -> std::result::Result<Attempt, String> {
    if message.kind() != "result" {
        return Err(format!(
            "a {:?} message where a result was due",
            message.kind()
        ));
    }
    let header = &message.header;
    if !header["failed"].is_null() {
        return Ok(Attempt::Failed(failure(&header["failed"])?));
    }
    let reported = header["instances"]
        .as_object()
        .ok_or("a result without instances")?;
    let names: BTreeSet<&str> = reported.keys().map(String::as_str).collect();
    let expected: BTreeSet<&str> = prepared.windows.keys().map(String::as_str).collect();
    if names != expected {
        return Err("a result whose instances are not the run's".into());
    }
    let own = prepared.context.own_roles().next().is_some();
    let mut outcomes = BTreeMap::new();
    for (instance, anchors_in_run) in &prepared.windows {
        let value = &reported[instance];
        let in_run = |ts: &[Time]| {
            ts.windows(2).all(|p| p[0] < p[1]) && ts.iter().all(|t| anchors_in_run.contains_key(t))
        };
        let outcome = if value.get("evaluated").is_some() {
            let evaluated = anchors(&value["evaluated"])?;
            let all = evaluated.len() == anchors_in_run.len();
            if !in_run(&evaluated) || (!own && !all) {
                return Err(format!(
                    "windows evaluated for {instance} that the run does not have"
                ));
            }
            Outcome::Done { evaluated }
        } else {
            let windows = anchors(&value["windows"])?;
            if windows.is_empty() || !in_run(&windows) {
                return Err(format!(
                    "windows failed for {instance} that the run does not have"
                ));
            }
            Outcome::Failed {
                failure: failure(value)?,
                windows,
            }
        };
        outcomes.insert(instance.clone(), outcome);
    }
    let [payload] = message.payloads.as_slice() else {
        return Err("a result without its output table".into());
    };
    let mut rows: BTreeMap<String, Vec<OutputRow>> = BTreeMap::new();
    for batch in batches(payload)? {
        for row in output_rows(&batch)? {
            rows.entry(row.instance.clone()).or_default().push(row);
        }
    }
    let mut outputs = Vec::new();
    for (instance, outcome) in &mut outcomes {
        let mine = rows.remove(instance).unwrap_or_default();
        let Outcome::Done { evaluated } = outcome else {
            if !mine.is_empty() {
                return Err(format!("output for {instance}, which failed"));
            }
            continue;
        };
        let evaluated_set: BTreeSet<Time> = evaluated.iter().copied().collect();
        let checked = check::rows(
            prepared.context,
            &evaluated_set,
            mine.iter().map(|r| (r.port.as_str(), r.time, &r.value)),
        );
        match checked {
            Ok(()) => outputs.extend(mine),
            Err(message) => {
                *outcome = Outcome::Failed {
                    failure: Failure::new(FailureKind::Invalid, message),
                    windows: evaluated.clone(),
                };
            }
        }
    }
    if let Some(instance) = rows.keys().next() {
        return Err(format!("output for {instance:?}, which is not in the run"));
    }
    outputs.sort_by(|a, b| (&a.instance, &a.port, a.time).cmp(&(&b.instance, &b.port, b.time)));
    Ok(Attempt::Finished(RunResult {
        outputs,
        instances: outcomes,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::Value;

    #[test]
    fn messages_round_trip_and_respect_the_limit() {
        let mut buffer = Vec::new();
        write(&mut buffer, json!({"type": "x", "n": 1}), &[b"abc", b""]).unwrap();
        let message = read(&mut buffer.as_slice(), 1 << 20).unwrap();
        assert_eq!(message.kind(), "x");
        assert_eq!(message.payloads, vec![b"abc".to_vec(), Vec::new()]);
        assert!(matches!(
            read(&mut buffer.as_slice(), 20),
            Err(ReadError::Limit(_))
        ));
        assert!(matches!(
            read(&mut &buffer[..10], 1 << 20),
            Err(ReadError::Closed)
        ));
        let rows = [OutputRow {
            instance: "a".into(),
            port: "p".into(),
            time: -5,
            value: Value::Number(-0.0),
        }];
        let decoded = output_rows(&batches(&ipc(&output_batch(&rows))).unwrap()[0]).unwrap();
        assert_eq!(decoded, rows);
    }

    /// A worker's result is checked again: a row outside its window fails
    /// the instance, and outcomes that do not match the run are a broken
    /// protocol.
    #[test]
    fn results_are_checked_again() {
        use crate::exec::{Context, InputRow, Run, WindowRef};
        use crate::geometry::Window;
        use crate::plan::{
            Binding, Freshness, Function, Instance, InstanceId, Json, Plan, RoleSpec, Template,
        };
        let mut plan = Plan::default();
        plan.templates.insert(
            "t".into(),
            Template {
                function: Function {
                    module: "m".into(),
                    name: "f".into(),
                    digest: "0".into(),
                },
                window: Window::buckets(0, 10).unwrap(),
                roles: [("r0".to_string(), RoleSpec::span(0, 0))].into(),
                ports: ["p0".to_string()].into(),
                freshness: Freshness::Synchronous,
                annotations: Json::Null,
            },
        );
        let id = InstanceId::new("t", "a");
        plan.instances.insert(
            id.clone(),
            Instance {
                outputs: [("p0".to_string(), "out".to_string())].into(),
                ..Instance::default()
            },
        );
        plan.bindings.insert(Binding::new(id, "r0", "s0"));
        let context = Context::new(&plan, "t").unwrap();
        let row = InputRow {
            instance: "a".into(),
            role: "r0".into(),
            stream: "s0".into(),
            time: 1,
            value: Value::Number(1.0),
        };
        let run = Run::new(&context, vec![WindowRef::new("a", 0)], &[row], &[]);
        let prepared = Prepared::new(&run).unwrap();
        let result = |instances: Json, time: Time| Message {
            header: json!({"type": "result", "failed": null, "instances": instances}),
            payloads: vec![ipc(&output_batch(&[OutputRow {
                instance: "a".into(),
                port: "p0".into(),
                time,
                value: Value::Number(1.0),
            }]))],
        };
        let done = json!({"a": {"evaluated": [0]}});
        let Ok(Attempt::Finished(r)) = decode(&prepared, &result(done.clone(), 5)) else {
            panic!("a good result refused");
        };
        assert_eq!(r.rows().len(), 1);
        let Ok(Attempt::Finished(r)) = decode(&prepared, &result(done, 15)) else {
            panic!("a result refused whole");
        };
        let Outcome::Failed { failure, windows } = &r.instances["a"] else {
            panic!("a row outside the body was let through");
        };
        assert_eq!(
            (failure.kind, windows.as_slice()),
            (FailureKind::Invalid, &[0][..])
        );
        assert!(r.rows().is_empty());
        for broken in [
            json!({"b": {"evaluated": [0]}}),
            json!({"a": {"evaluated": [10]}}),
            json!({"a": {"evaluated": []}}),
            json!({"a": {"kind": "raised", "message": "", "windows": [0]}}),
        ] {
            assert!(
                decode(&prepared, &result(broken.clone(), 5)).is_err(),
                "{broken}"
            );
        }
    }
}
