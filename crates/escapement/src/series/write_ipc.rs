//! The log stores each pending write as an Arrow IPC stream until its
//! epoch publishes. A bulk import repeats the full stream name for every
//! reading, so compressing the buffers can save space in the log.
//!
//! We compute the retry digest and count the bytes for admission before
//! compression. That way, changing the compressor or upgrading it cannot
//! change which writes we recognize as retries or which fit under the
//! request limit. See `docs/execution.md`, “The log”.

use crate::geometry::Interval;
use crate::plan::sha256_hex;
use crate::series::{Error, Request, Result, Row, Value};
use arrow_array::builder::{Float64Builder, Int64Builder, StringBuilder};
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_ipc::{
    CompressionType,
    reader::StreamReader,
    writer::{IpcWriteOptions, StreamWriter},
};
use arrow_schema::{DataType, Field, Schema};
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

/// An encoded write request.
pub(super) struct Encoded {
    /// The bytes to store.
    pub payload: Vec<u8>,
    /// The SHA-256 digest of the request's stream without compression.
    pub digest: String,
    /// The length of that stream.
    pub size: usize,
}

/// One batch as an Arrow IPC stream. The stream records how its buffers
/// are compressed, so [`decode`] reads either form.
fn to_ipc(batch: &RecordBatch, compression: Option<CompressionType>) -> Result<Vec<u8>> {
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .map_err(Error::backend)?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), options)
        .map_err(Error::backend)?;
    writer.write(batch).map_err(Error::backend)?;
    writer.into_inner().map_err(Error::backend)
}

/// Encode a write request as an Arrow IPC stream and compute its retry digest.
pub(super) fn encode(deletes: &[(String, Interval)], rows: &[Row]) -> Result<Encoded> {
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
    let batch = RecordBatch::try_new(schema, columns).map_err(Error::backend)?;
    let plain = to_ipc(&batch, None)?;
    let (digest, size) = (sha256_hex(&plain), plain.len());
    // When a write contains only a few readings, the compression metadata
    // can take up more space than compression saves. We already have the
    // plain stream from computing the retry digest, so we can keep whichever
    // stream is smaller.
    let compressed = to_ipc(&batch, Some(CompressionType::ZSTD))?;
    let payload = if compressed.len() < size {
        compressed
    } else {
        plain
    };
    Ok(Encoded {
        payload,
        digest,
        size,
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn write(readings: impl Iterator<Item = (String, i64, Option<Value>)>) -> Vec<Row> {
        readings
            .map(|(stream, time, value)| Row {
                stream,
                time,
                value,
            })
            .collect()
    }

    /// 5,000 readings of three streams, as an import sends them.
    fn import() -> Vec<Row> {
        write((0..5000).map(|i| {
            let value = Value::number(i as f64 / 7.0).unwrap();
            (format!("urn:x#{}", i % 3), i, Some(value))
        }))
    }

    /// The digests 0.5.0-beta.2 stored for the same requests. A request
    /// resent after an upgrade must still match the one it repeats.
    #[test]
    fn digests_match_those_of_uncompressed_releases() {
        let mixed = write(
            [
                ("a", 1, Some(Value::Number(1.5))),
                ("a", 2, Some(Value::Text("fault".into()))),
                ("b", 3, None),
            ]
            .map(|(s, t, v)| (s.to_owned(), t, v))
            .into_iter(),
        );
        let deletes = [("c".to_owned(), Interval::ALL)];
        assert_eq!(
            encode(&deletes, &mixed).unwrap().digest,
            "e4f0630e73852bf6e3fff4d656934bb2f67542e5970ad0abc73f558ac845046b"
        );
        assert_eq!(
            encode(&[], &import()).unwrap().digest,
            "9b33a6798079f1c43cdd5f8d6ef78dfde6778a5a0dfad12c43230bbb18fe28eb"
        );
    }

    #[test]
    fn imports_shrink_and_small_writes_never_grow() {
        let rows = import();
        let large = encode(&[], &rows).unwrap();
        assert!(large.payload.len() * 3 < large.size);
        assert_eq!(
            decode(&large.payload).unwrap(),
            Request::Write {
                deletes: vec![],
                rows
            }
        );
        let one = write([("a".to_owned(), 9, Some(Value::Number(2.0)))].into_iter());
        let small = encode(&[], &one).unwrap();
        assert!(small.payload.len() <= small.size);
        assert_eq!(
            small.digest,
            "350ae0a62f2e58bc3480df4aa806a16769e79e86bfe06c04ce34c23f6e034935"
        );
    }

    /// A store closed by an earlier release can hold uncompressed requests.
    #[test]
    fn payloads_of_earlier_releases_still_decode() {
        let rows = import();
        let stored = encode(&[], &rows).unwrap().payload;
        let batch = StreamReader::try_new(stored.as_slice(), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let plain = to_ipc(&batch, None).unwrap();
        assert!(plain.len() > stored.len());
        assert_eq!(decode(&plain).unwrap(), decode(&stored).unwrap());
    }
}
