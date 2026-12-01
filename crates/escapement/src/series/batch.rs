//! The record batches reads return, their schemas, and conversions to rows.
//!
//! | Batch | Columns | Order |
//! | --- | --- | --- |
//! | Readings | `stream` UInt32, `time` Int64, `value` Float64 or null, `text` Utf8 or null | stream, time |
//! | Versions | the same, then `since` UInt64, `until` UInt64 or null | stream, time, since |
//! | Edges | `request` UInt32, then the readings columns | request, then from the requested end |
//! | Extent | `stream` UInt32, `count` UInt64, `first` Int64, `last` Int64 | stream |
//! | Feed | `epoch` UInt64, then the readings columns, then `since` UInt64, `began` Boolean | [`FeedKey`] |
//!
//! In every batch exactly one of `value` and `text` is set, and a key
//! appears once (once per request, in an edges batch; in a feed batch, once
//! per epoch for each of a version ending and one beginning).

use crate::geometry::Time;
use crate::series::error::{Error, Result};
use crate::series::store::{Edge, End, FeedKey};
use crate::series::types::{Epoch, Key, StreamId, Value};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::sync::{Arc, OnceLock};

/// One reading: a key and its value.
#[derive(Clone, Debug, PartialEq)]
pub struct Reading {
    /// The stream.
    pub stream: StreamId,
    /// The event time.
    pub time: Time,
    /// The value.
    pub value: Value,
}

impl Reading {
    /// The reading at `key`.
    pub fn new(key: Key, value: Value) -> Self {
        Self {
            stream: key.stream,
            time: key.time,
            value,
        }
    }

    /// The reading's key.
    pub const fn key(&self) -> Key {
        Key::new(self.stream, self.time)
    }
}

/// One version: a value a key has held, with the epochs it was current.
#[derive(Clone, Debug, PartialEq)]
pub struct Version {
    /// The stream.
    pub stream: StreamId,
    /// The event time.
    pub time: Time,
    /// The value.
    pub value: Value,
    /// The epoch that wrote it.
    pub since: Epoch,
    /// The epoch that ended it, if it has ended.
    pub until: Option<Epoch>,
}

impl Version {
    /// The version's key.
    pub const fn key(&self) -> Key {
        Key::new(self.stream, self.time)
    }
}

/// One row of the change feed: a version that began or ended in `epoch`.
#[derive(Clone, Debug, PartialEq)]
pub struct FeedRow {
    /// The epoch the version began or ended in.
    pub epoch: Epoch,
    /// The stream.
    pub stream: StreamId,
    /// The event time.
    pub time: Time,
    /// The version's value.
    pub value: Value,
    /// The epoch that wrote the version: `epoch` when it began then, and
    /// an earlier one when it ended then.
    pub since: Epoch,
    /// Whether the version began in `epoch`, rather than ended.
    pub began: bool,
}

impl FeedRow {
    /// The row's place in the feed.
    pub const fn key(&self) -> FeedKey {
        FeedKey {
            epoch: self.epoch,
            stream: self.stream,
            time: self.time,
            began: self.began,
        }
    }
}

/// One row of an edges batch: a reading found for request `request`.
#[derive(Clone, Debug, PartialEq)]
pub struct EdgeRow {
    /// The index of the request in the call.
    pub request: u32,
    /// The reading.
    pub reading: Reading,
}

/// How much of a stream lies in an interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extent {
    /// The stream.
    pub stream: StreamId,
    /// The number of readings. At least one.
    pub count: u64,
    /// The time of the first.
    pub first: Time,
    /// The time of the last.
    pub last: Time,
}

fn reading_fields() -> [Field; 4] {
    [
        Field::new("stream", DataType::UInt32, false),
        Field::new("time", DataType::Int64, false),
        Field::new("value", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
    ]
}

/// The schema of a readings batch.
pub fn readings_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| Arc::new(Schema::new(reading_fields().to_vec())))
        .clone()
}

/// The schema of a versions batch.
pub fn versions_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            let mut fields = reading_fields().to_vec();
            fields.push(Field::new("since", DataType::UInt64, false));
            fields.push(Field::new("until", DataType::UInt64, true));
            Arc::new(Schema::new(fields))
        })
        .clone()
}

/// The schema of an edges batch.
pub fn edges_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            let mut fields = vec![Field::new("request", DataType::UInt32, false)];
            fields.extend(reading_fields());
            Arc::new(Schema::new(fields))
        })
        .clone()
}

/// The schema of an extent batch.
pub fn extent_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("stream", DataType::UInt32, false),
                Field::new("count", DataType::UInt64, false),
                Field::new("first", DataType::Int64, false),
                Field::new("last", DataType::Int64, false),
            ]))
        })
        .clone()
}

/// The schema of a feed batch.
pub fn feed_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            let mut fields = vec![Field::new("epoch", DataType::UInt64, false)];
            fields.extend(reading_fields());
            fields.push(Field::new("since", DataType::UInt64, false));
            fields.push(Field::new("began", DataType::Boolean, false));
            Arc::new(Schema::new(fields))
        })
        .clone()
}

fn value_columns<'a>(values: impl Iterator<Item = &'a Value> + Clone) -> [ArrayRef; 2] {
    let numbers: Float64Array = values.clone().map(Value::as_number).collect();
    let text: StringArray = values.map(Value::as_text).collect();
    [Arc::new(numbers), Arc::new(text)]
}

/// A readings batch holding `rows`, in the order given.
pub fn readings_batch(rows: &[Reading]) -> RecordBatch {
    let stream: UInt32Array = rows.iter().map(|r| r.stream.0).collect();
    let time: Int64Array = rows.iter().map(|r| r.time).collect();
    let [value, text] = value_columns(rows.iter().map(|r| &r.value));
    RecordBatch::try_new(
        readings_schema(),
        vec![Arc::new(stream), Arc::new(time), value, text],
    )
    .expect("columns match the readings schema")
}

/// A versions batch holding `rows`, in the order given.
pub fn versions_batch(rows: &[Version]) -> RecordBatch {
    let stream: UInt32Array = rows.iter().map(|r| r.stream.0).collect();
    let time: Int64Array = rows.iter().map(|r| r.time).collect();
    let [value, text] = value_columns(rows.iter().map(|r| &r.value));
    let since: UInt64Array = rows.iter().map(|r| r.since).collect();
    let until: UInt64Array = rows.iter().map(|r| r.until).collect();
    RecordBatch::try_new(
        versions_schema(),
        vec![
            Arc::new(stream),
            Arc::new(time),
            value,
            text,
            Arc::new(since),
            Arc::new(until),
        ],
    )
    .expect("columns match the versions schema")
}

/// An edges batch holding `rows`, in the order given.
pub fn edges_batch(rows: &[EdgeRow]) -> RecordBatch {
    let request: UInt32Array = rows.iter().map(|r| r.request).collect();
    let stream: UInt32Array = rows.iter().map(|r| r.reading.stream.0).collect();
    let time: Int64Array = rows.iter().map(|r| r.reading.time).collect();
    let [value, text] = value_columns(rows.iter().map(|r| &r.reading.value));
    RecordBatch::try_new(
        edges_schema(),
        vec![
            Arc::new(request),
            Arc::new(stream),
            Arc::new(time),
            value,
            text,
        ],
    )
    .expect("columns match the edges schema")
}

/// A feed batch holding `rows`, in the order given.
pub fn feed_batch(rows: &[FeedRow]) -> RecordBatch {
    let epoch: UInt64Array = rows.iter().map(|r| r.epoch).collect();
    let stream: UInt32Array = rows.iter().map(|r| r.stream.0).collect();
    let time: Int64Array = rows.iter().map(|r| r.time).collect();
    let [value, text] = value_columns(rows.iter().map(|r| &r.value));
    let since: UInt64Array = rows.iter().map(|r| r.since).collect();
    let began: BooleanArray = rows.iter().map(|r| Some(r.began)).collect();
    RecordBatch::try_new(
        feed_schema(),
        vec![
            Arc::new(epoch),
            Arc::new(stream),
            Arc::new(time),
            value,
            text,
            Arc::new(since),
            Arc::new(began),
        ],
    )
    .expect("columns match the feed schema")
}

/// An extent batch holding `rows`, in the order given.
pub fn extent_batch(rows: &[Extent]) -> RecordBatch {
    let stream: UInt32Array = rows.iter().map(|r| r.stream.0).collect();
    let count: UInt64Array = rows.iter().map(|r| r.count).collect();
    let first: Int64Array = rows.iter().map(|r| r.first).collect();
    let last: Int64Array = rows.iter().map(|r| r.last).collect();
    RecordBatch::try_new(
        extent_schema(),
        vec![
            Arc::new(stream),
            Arc::new(count),
            Arc::new(first),
            Arc::new(last),
        ],
    )
    .expect("columns match the extent schema")
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

fn check_schema(batch: &RecordBatch, schema: &SchemaRef, name: &str) -> Result<()> {
    if batch.schema().fields() != schema.fields() {
        return Err(invalid(format!(
            "a {name} batch must have the schema {schema:?}, not {:?}",
            batch.schema()
        )));
    }
    Ok(())
}

fn column<T: 'static>(batch: &RecordBatch, i: usize) -> &T {
    batch
        .column(i)
        .as_any()
        .downcast_ref::<T>()
        .expect("the schema was checked")
}

/// Reads the value at row `i` from a value column and a text column.
fn value_at(numbers: &Float64Array, text: &StringArray, i: usize) -> Result<Value> {
    match (numbers.is_valid(i), text.is_valid(i)) {
        (true, false) => Value::number(numbers.value(i)),
        (false, true) => Ok(Value::Text(text.value(i).to_owned())),
        _ => Err(invalid("exactly one of value and text must be set")),
    }
}

fn readings_at(batch: &RecordBatch, offset: usize) -> Result<Vec<Reading>> {
    let stream: &UInt32Array = column(batch, offset);
    let time: &Int64Array = column(batch, offset + 1);
    let numbers: &Float64Array = column(batch, offset + 2);
    let text: &StringArray = column(batch, offset + 3);
    (0..batch.num_rows())
        .map(|i| {
            Ok(Reading {
                stream: StreamId(stream.value(i)),
                time: time.value(i),
                value: value_at(numbers, text, i)?,
            })
        })
        .collect()
}

/// The rows of a readings batch, after checking its schema, its values and
/// its order: strictly increasing by stream and time.
pub fn readings_rows(batch: &RecordBatch) -> Result<Vec<Reading>> {
    check_schema(batch, &readings_schema(), "readings")?;
    let rows = readings_at(batch, 0)?;
    if !rows.windows(2).all(|w| w[0].key() < w[1].key()) {
        return Err(invalid(
            "a readings batch must be ordered by stream and time, with each key once",
        ));
    }
    Ok(rows)
}

/// The rows of a versions batch, after checking its schema, its values and
/// its order: strictly increasing by stream, time and `since`. A version's
/// `until` is after its `since`.
pub fn versions_rows(batch: &RecordBatch) -> Result<Vec<Version>> {
    check_schema(batch, &versions_schema(), "versions")?;
    let since: &UInt64Array = column(batch, 4);
    let until: &UInt64Array = column(batch, 5);
    let rows: Vec<Version> = readings_at(batch, 0)?
        .into_iter()
        .enumerate()
        .map(|(i, r)| Version {
            stream: r.stream,
            time: r.time,
            value: r.value,
            since: since.value(i),
            until: until.is_valid(i).then(|| until.value(i)),
        })
        .collect();
    let order = |v: &Version| (v.stream, v.time, v.since);
    if !rows.windows(2).all(|w| order(&w[0]) < order(&w[1])) {
        return Err(invalid(
            "a versions batch must be ordered by stream, time and since, with each version once",
        ));
    }
    if rows.iter().any(|v| v.until.is_some_and(|u| u <= v.since)) {
        return Err(invalid("a version must end after it began"));
    }
    Ok(rows)
}

/// The rows of a feed batch, after checking its schema, its values and its
/// order: strictly increasing by [`FeedKey`]. A version that began in its
/// row's epoch was written then; one that ended was written before.
pub fn feed_rows(batch: &RecordBatch) -> Result<Vec<FeedRow>> {
    check_schema(batch, &feed_schema(), "feed")?;
    let epoch: &UInt64Array = column(batch, 0);
    let since: &UInt64Array = column(batch, 5);
    let began: &BooleanArray = column(batch, 6);
    let rows: Vec<FeedRow> = readings_at(batch, 1)?
        .into_iter()
        .enumerate()
        .map(|(i, r)| FeedRow {
            epoch: epoch.value(i),
            stream: r.stream,
            time: r.time,
            value: r.value,
            since: since.value(i),
            began: began.value(i),
        })
        .collect();
    if !rows.windows(2).all(|w| w[0].key() < w[1].key()) {
        return Err(invalid(
            "a feed batch must be ordered by epoch, stream, time and an ending before a \
             beginning, with each once",
        ));
    }
    if rows.iter().any(|r| {
        if r.began {
            r.since != r.epoch
        } else {
            r.since >= r.epoch
        }
    }) {
        return Err(invalid(
            "a feed row's version must begin in its epoch, or end after it began",
        ));
    }
    Ok(rows)
}

/// The rows of an edges batch, after checking its schema, its values, and
/// that each row answers its request: the request exists, the stream and
/// time match it, no request has more rows than its limit, and each
/// request's rows run from the end it asked for.
pub fn edges_rows(batch: &RecordBatch, requests: &[Edge]) -> Result<Vec<EdgeRow>> {
    check_schema(batch, &edges_schema(), "edges")?;
    let request: &UInt32Array = column(batch, 0);
    let rows: Vec<EdgeRow> = readings_at(batch, 1)?
        .into_iter()
        .enumerate()
        .map(|(i, reading)| EdgeRow {
            request: request.value(i),
            reading,
        })
        .collect();
    let mut count = 0u64;
    for (i, row) in rows.iter().enumerate() {
        let edge = requests
            .get(row.request as usize)
            .ok_or_else(|| invalid("an edges row names a request that was not made"))?;
        if row.reading.stream != edge.stream || !edge.interval.contains(row.reading.time) {
            return Err(invalid("an edges row lies outside its request"));
        }
        match i.checked_sub(1).map(|p| &rows[p]) {
            Some(prev) if prev.request == row.request => {
                let ordered = match edge.end {
                    End::Newest => prev.reading.time > row.reading.time,
                    End::Oldest => prev.reading.time < row.reading.time,
                };
                if !ordered {
                    return Err(invalid(
                        "an edges batch must run from the requested end, with each key once",
                    ));
                }
                count += 1;
            }
            Some(prev) if prev.request > row.request => {
                return Err(invalid("an edges batch must be ordered by request"));
            }
            _ => count = 1,
        }
        if count > edge.limit {
            return Err(invalid(
                "an edges request returned more rows than its limit",
            ));
        }
    }
    Ok(rows)
}

/// The rows of an extent batch, after checking its schema and its order:
/// strictly increasing by stream, with a count of at least one and `first`
/// no later than `last`.
pub fn extent_rows(batch: &RecordBatch) -> Result<Vec<Extent>> {
    check_schema(batch, &extent_schema(), "extent")?;
    let stream: &UInt32Array = column(batch, 0);
    let count: &UInt64Array = column(batch, 1);
    let first: &Int64Array = column(batch, 2);
    let last: &Int64Array = column(batch, 3);
    let rows: Vec<Extent> = (0..batch.num_rows())
        .map(|i| Extent {
            stream: StreamId(stream.value(i)),
            count: count.value(i),
            first: first.value(i),
            last: last.value(i),
        })
        .collect();
    if !rows.windows(2).all(|w| w[0].stream < w[1].stream) {
        return Err(invalid(
            "an extent batch must be ordered by stream, each once",
        ));
    }
    if rows
        .iter()
        .any(|e| e.count == 0 || e.first > e.last || (e.count == 1 && e.first != e.last))
    {
        return Err(invalid("an extent row must count at least one reading"));
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Interval;

    fn reading(stream: u32, time: i64, value: Value) -> Reading {
        Reading {
            stream: StreamId(stream),
            time,
            value,
        }
    }

    #[test]
    fn readings_round_trip() {
        let rows = vec![
            reading(0, 1, Value::Number(1.5)),
            reading(0, 2, Value::text("")),
            reading(1, -5, Value::Number(-0.0)),
        ];
        let back = readings_rows(&readings_batch(&rows)).unwrap();
        assert_eq!(back, rows);
        assert!(back[2].value.same_bits(&Value::Number(-0.0)));
    }

    #[test]
    fn out_of_order_and_repeated_keys_are_refused() {
        let a = reading(0, 1, Value::Number(1.0));
        assert!(readings_rows(&readings_batch(&[a.clone(), a.clone()])).is_err());
        let b = reading(0, 0, Value::Number(1.0));
        assert!(readings_rows(&readings_batch(&[a, b])).is_err());
    }

    #[test]
    fn edges_must_answer_their_requests() {
        let edge = Edge {
            stream: StreamId(0),
            interval: Interval::new(0, 10),
            limit: 2,
            end: End::Newest,
        };
        let row = |time| EdgeRow {
            request: 0,
            reading: reading(0, time, Value::Number(0.0)),
        };
        let ok = edges_batch(&[row(5), row(3)]);
        assert_eq!(edges_rows(&ok, &[edge]).unwrap().len(), 2);
        assert!(edges_rows(&edges_batch(&[row(3), row(5)]), &[edge]).is_err());
        assert!(edges_rows(&edges_batch(&[row(5), row(4), row(3)]), &[edge]).is_err());
        assert!(edges_rows(&edges_batch(&[row(11)]), &[edge]).is_err());
    }
}
