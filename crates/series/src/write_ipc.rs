//! The Arrow IPC payload for a pending write.

use crate::{Error, Interval, Request, Result, Row, Value};
use arrow_array::builder::{Float64Builder, Int64Builder, StringBuilder};
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use escapement_plan::sha256_hex;
use std::sync::Arc;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("stream", DataType::Utf8, false),
        Field::new("time", DataType::Int64, false),
        Field::new("end", DataType::Int64, true),
        Field::new("number", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ])
}

/// Build the five Arrow columns once so a catalog-tagged write can serialize
/// both the stored payload and the revision-free retry digest without
/// rebuilding or re-validating every row.
fn build_columns(deletes: &[(String, Interval)], rows: &[Row]) -> Result<Vec<ArrayRef>> {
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
    Ok(vec![
        Arc::new(stream.finish()),
        Arc::new(time.finish()),
        Arc::new(end.finish()),
        Arc::new(number.finish()),
        Arc::new(text.finish()),
    ])
}

fn write_stream(columns: Vec<ArrayRef>, revision: Option<&str>) -> Result<Vec<u8>> {
    let mut schema = schema();
    if let Some(revision) = revision {
        schema.metadata.insert("catalog_revision", revision);
    }
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(Error::backend)?;
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).map_err(Error::backend)?;
    writer.write(&batch).map_err(Error::backend)?;
    writer.into_inner().map_err(Error::backend)
}

/// Encode a write request as an Arrow IPC stream and compute its retry digest.
/// For catalog writes the payload carries `catalog_revision` while the retry
/// digest hashes the revision-free stream so retries remain idempotent after
/// the catalog advances.
pub(super) fn encode_with_digest(
    deletes: &[(String, Interval)],
    rows: &[Row],
    revision: Option<&str>,
) -> Result<(Vec<u8>, String)> {
    let columns = build_columns(deletes, rows)?;
    match revision {
        Some(rev) => {
            let payload = write_stream(columns.clone(), Some(rev))?;
            let retry_bytes = write_stream(columns, None)?;
            Ok((payload, sha256_hex(&retry_bytes)))
        }
        None => {
            let payload = write_stream(columns, None)?;
            let digest = sha256_hex(&payload);
            Ok((payload, digest))
        }
    }
}

pub(super) fn decode(bytes: &[u8]) -> Result<Request> {
    let malformed = || Error::Invalid("a pending Arrow write is malformed".into());
    let mut reader = StreamReader::try_new(bytes, None).map_err(Error::backend)?;
    let actual = reader.schema();
    let mut expected = schema();
    let revision = actual.metadata().get("catalog_revision").cloned();
    if let Some(revision) = &revision {
        expected
            .metadata
            .insert("catalog_revision", revision.as_str());
    }
    if actual.as_ref() != &expected {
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
    Ok(match revision {
        Some(revision) => Request::WriteCatalog {
            deletes,
            rows,
            revision,
        },
        None => Request::Write { deletes, rows },
    })
}
