//! The Arrow IPC payloads for pending writes and completed refreshes.

use crate::geometry::{Interval, IntervalSet};
use crate::plan::{Canonical, InstanceId, Json, sha256_hex};
use crate::series::{
    Epoch, Error, Reading, Refresh, Request, Result, Row, StreamId, Value, intervals_from_json,
    intervals_json,
};
use arrow_array::builder::{Float64Builder, Int64Builder, StringBuilder, UInt32Builder};
use arrow_array::types::{Float64Type, Int64Type, UInt32Type};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

/// Magic prefix distinguishing an IPC-encoded `Refresh::Apply` payload from
/// JSON-encoded `Refresh::Failed` payloads in the `log` table.
pub(super) const REFRESH_MAGIC: &[u8; 4] = b"RIPC";

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("stream", DataType::Utf8, false),
        Field::new("time", DataType::Int64, false),
        Field::new("end", DataType::Int64, true),
        Field::new("number", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ])
}

/// Encode a write request as an Arrow IPC stream and compute its retry digest.
pub(super) fn encode_with_digest(
    deletes: &[(String, Interval)],
    rows: &[Row],
) -> Result<(Vec<u8>, String)> {
    let len = deletes.len() + rows.len();
    let mut stream = StringBuilder::new();
    let mut time = Int64Builder::with_capacity(len);
    let mut end = Int64Builder::with_capacity(len);
    let mut number = Float64Builder::with_capacity(len);
    let mut text = StringBuilder::new();
    // Range deletes run first. Only they have an end time.
    for (name, interval) in deletes {
        stream.append_value(name);
        time.append_value(interval.start);
        end.append_value(interval.end);
        number.append_null();
        text.append_null();
    }
    // Point mutations stay in request order. Two null values delete the point.
    for row in rows {
        let value = row.value.as_ref();
        let numeric = value.and_then(Value::as_number);
        if numeric.is_some_and(|x| !x.is_finite()) {
            return Err(Error::NotFinite);
        }
        stream.append_value(&row.stream);
        time.append_value(row.time);
        end.append_null();
        number.append_option(numeric);
        text.append_option(value.and_then(Value::as_text));
    }
    let schema = Arc::new(schema());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(stream.finish()),
        Arc::new(time.finish()),
        Arc::new(end.finish()),
        Arc::new(number.finish()),
        Arc::new(text.finish()),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(Error::backend)?;
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(Error::backend)?;
    writer.write(&batch).map_err(Error::backend)?;
    let payload = writer.into_inner().map_err(Error::backend)?;
    let digest = sha256_hex(&payload);
    Ok((payload, digest))
}

pub(super) fn decode(bytes: &[u8]) -> Result<Request> {
    let malformed = || Error::Invalid("a pending Arrow write is malformed".into());
    let mut reader = StreamReader::try_new(bytes, None).map_err(Error::backend)?;
    if reader.schema().as_ref() != &schema() {
        return Err(malformed());
    }
    let batch = reader
        .next()
        .ok_or_else(malformed)?
        .map_err(Error::backend)?;
    if reader.next().transpose().map_err(Error::backend)?.is_some() {
        return Err(malformed());
    }
    let stream = batch.column(0).as_string::<i32>();
    let time = batch.column(1).as_primitive::<Int64Type>();
    let end = batch.column(2).as_primitive::<Int64Type>();
    let number = batch.column(3).as_primitive::<Float64Type>();
    let text = batch.column(4).as_string::<i32>();
    if stream.null_count() != 0 || time.null_count() != 0 {
        return Err(malformed());
    }
    let mut deletes = Vec::new();
    let mut rows = Vec::new();
    for i in 0..batch.num_rows() {
        let stream = stream.value(i).to_owned();
        let time = time.value(i);
        // The Float64 column supplies the original bits, including signed zero.
        let value = match (end.is_valid(i), number.is_valid(i), text.is_valid(i)) {
            (true, false, false) if rows.is_empty() => {
                deletes.push((stream, Interval::new(time, end.value(i))));
                continue;
            }
            (false, true, false) => Some(Value::number(number.value(i))?),
            (false, false, true) => Some(Value::Text(text.value(i).to_owned())),
            (false, false, false) => None,
            _ => return Err(malformed()),
        };
        rows.push(Row {
            stream,
            time,
            value,
        });
    }
    Ok(Request::Write { deletes, rows })
}

fn refresh_schema() -> Schema {
    Schema::new(vec![
        Field::new("stream", DataType::UInt32, false),
        Field::new("time", DataType::Int64, false),
        Field::new("number", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ])
}

/// Encode a completed refresh as `REFRESH_MAGIC` + u32 LE JSON header + Arrow
/// IPC rows, and compute its retry digest.
pub(super) fn encode_refresh_with_digest(
    instance: &InstanceId,
    pinned: Epoch,
    definition: &str,
    region: &IntervalSet,
    rows: &[Reading],
) -> Result<(Vec<u8>, String)> {
    let mut header_obj = serde_json::Map::new();
    header_obj.insert(
        "instance".into(),
        Json::Array(vec![
            Json::from(instance.template.as_str()),
            Json::from(instance.key.as_str()),
        ]),
    );
    header_obj.insert("pinned".into(), Json::from(pinned));
    header_obj.insert("definition".into(), Json::from(definition));
    header_obj.insert("region".into(), intervals_json(region));
    let header_text = Canonical::new(&Json::Object(header_obj));
    let header_bytes = header_text.as_str().as_bytes();
    let header_len = u32::try_from(header_bytes.len())
        .map_err(|_| Error::Invalid("refresh header exceeds 4 GiB".into()))?;

    let mut stream = UInt32Builder::with_capacity(rows.len());
    let mut time = Int64Builder::with_capacity(rows.len());
    let mut number = Float64Builder::with_capacity(rows.len());
    let mut text = StringBuilder::new();
    for r in rows {
        let numeric = r.value.as_number();
        if numeric.is_some_and(|x| !x.is_finite()) {
            return Err(Error::NotFinite);
        }
        stream.append_value(r.stream.0);
        time.append_value(r.time);
        number.append_option(numeric);
        text.append_option(r.value.as_text());
    }
    let schema = Arc::new(refresh_schema());
    let columns: Vec<ArrayRef> = vec![
        Arc::new(stream.finish()),
        Arc::new(time.finish()),
        Arc::new(number.finish()),
        Arc::new(text.finish()),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(Error::backend)?;
    let mut payload = Vec::with_capacity(8 + header_bytes.len());
    payload.extend_from_slice(REFRESH_MAGIC);
    payload.extend_from_slice(&header_len.to_le_bytes());
    payload.extend_from_slice(header_bytes);
    let mut writer = StreamWriter::try_new(payload, &schema).map_err(Error::backend)?;
    writer.write(&batch).map_err(Error::backend)?;
    let payload = writer.into_inner().map_err(Error::backend)?;
    let digest = sha256_hex(&payload);
    Ok((payload, digest))
}

/// Decode a `Refresh::Apply` payload after `REFRESH_MAGIC` has been stripped.
pub(super) fn decode_refresh(bytes: &[u8]) -> Result<Request> {
    let malformed = || Error::Invalid("a pending Arrow refresh is malformed".into());
    if bytes.len() < 4 {
        return Err(malformed());
    }
    let header_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let body = bytes.get(4..).ok_or_else(malformed)?;
    let (header_bytes, ipc_bytes) = body.split_at_checked(header_len).ok_or_else(malformed)?;
    let header: Json = serde_json::from_slice(header_bytes).map_err(|_| malformed())?;
    let obj = header.as_object().ok_or_else(malformed)?;
    let instance = match obj
        .get("instance")
        .and_then(Json::as_array)
        .map(Vec::as_slice)
    {
        Some([t, k]) => InstanceId::new(
            t.as_str().ok_or_else(malformed)?,
            k.as_str().ok_or_else(malformed)?,
        ),
        _ => return Err(malformed()),
    };
    let pinned = obj
        .get("pinned")
        .and_then(Json::as_u64)
        .ok_or_else(malformed)?;
    let definition = obj
        .get("definition")
        .and_then(Json::as_str)
        .ok_or_else(malformed)?
        .to_owned();
    let region = intervals_from_json(obj.get("region").ok_or_else(malformed)?)?;

    let mut reader = StreamReader::try_new(ipc_bytes, None).map_err(Error::backend)?;
    if reader.schema().as_ref() != &refresh_schema() {
        return Err(malformed());
    }
    let batch = reader
        .next()
        .ok_or_else(malformed)?
        .map_err(Error::backend)?;
    if reader.next().transpose().map_err(Error::backend)?.is_some() {
        return Err(malformed());
    }
    let stream = batch.column(0).as_primitive::<UInt32Type>();
    let time = batch.column(1).as_primitive::<Int64Type>();
    let number = batch.column(2).as_primitive::<Float64Type>();
    let text = batch.column(3).as_string::<i32>();
    if stream.null_count() != 0 || time.null_count() != 0 {
        return Err(malformed());
    }
    let mut rows = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let value = match (number.is_valid(i), text.is_valid(i)) {
            (true, false) => Value::number(number.value(i))?,
            (false, true) => Value::Text(text.value(i).to_owned()),
            _ => return Err(malformed()),
        };
        rows.push(Reading {
            stream: StreamId(stream.value(i)),
            time: time.value(i),
            value,
        });
    }
    Ok(Request::Refresh(Refresh::Apply {
        instance,
        pinned,
        definition,
        region,
        rows,
    }))
}
