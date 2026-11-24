//! Decode a write's named Arrow columns in row order.

use crate::Refused;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, Float32Array, Float64Array, Int32Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt32Array, UInt64Array,
};
use escapement_engine::{Row, Value, schema::DataType};
use pyo3::{PyErr, PyResult};

fn bad(why: impl std::fmt::Display) -> PyErr {
    Refused::new_err(format!("invalid Arrow write: {why}"))
}

enum Text<'a> {
    Null,
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
    Dictionary(Box<Text<'a>>, Vec<usize>, &'a dyn Array),
}

impl<'a> Text<'a> {
    fn new(array: &'a dyn Array) -> PyResult<Self> {
        let found = match array.data_type() {
            DataType::Null => Self::Null,
            DataType::Utf8 => Self::Utf8(array.as_string()),
            DataType::LargeUtf8 => Self::Large(array.as_string()),
            DataType::Utf8View => Self::View(array.as_string_view()),
            DataType::Dictionary(_, _) => {
                let array = array.as_any_dictionary();
                Self::Dictionary(
                    Box::new(Self::new(array.values())?),
                    array.normalized_keys(),
                    array.keys(),
                )
            }
            other => return Err(bad(format!("expected a string column, got {other}"))),
        };
        Ok(found)
    }

    fn get(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Null => None,
            Self::Utf8(a) => a.is_valid(row).then(|| a.value(row)),
            Self::Large(a) => a.is_valid(row).then(|| a.value(row)),
            Self::View(a) => a.is_valid(row).then(|| a.value(row)),
            Self::Dictionary(values, indices, keys) => keys
                .is_valid(row)
                .then(|| values.get(indices[row]))
                .flatten(),
        }
    }
}

fn times(array: &dyn Array) -> PyResult<Vec<i64>> {
    use escapement_engine::schema::TimeUnit::*;
    macro_rules! read {
        ($type:ty, $units:expr) => {{
            let a = array
                .as_any()
                .downcast_ref::<$type>()
                .expect("type checked");
            a.values()
                .iter()
                .map(|&t| {
                    let raw = i64::try_from(t)
                        .map_err(|_| bad("time is outside the signed 64-bit range"))?;
                    raw.checked_mul($units)
                        .ok_or_else(|| bad("time is outside the signed 64-bit range"))
                })
                .collect()
        }};
    }
    if array.null_count() != 0 {
        return Err(bad("time cannot be null"));
    }
    match array.data_type() {
        DataType::Int64 => read!(Int64Array, 1),
        DataType::Int32 => read!(Int32Array, 1),
        DataType::UInt64 => read!(UInt64Array, 1),
        DataType::UInt32 => read!(UInt32Array, 1),
        DataType::Timestamp(Nanosecond, Some(_)) => read!(TimestampNanosecondArray, 1),
        DataType::Timestamp(Microsecond, Some(_)) => read!(TimestampMicrosecondArray, 1_000),
        DataType::Timestamp(Millisecond, Some(_)) => read!(TimestampMillisecondArray, 1_000_000),
        DataType::Timestamp(Second, Some(_)) => read!(TimestampSecondArray, 1_000_000_000),
        _ => Err(bad(
            "time must be integer nanoseconds or a timezone-aware timestamp",
        )),
    }
}

fn numbers(array: &dyn Array) -> PyResult<Vec<Option<f64>>> {
    macro_rules! read_float {
        ($type:ty) => {{
            let a = array
                .as_any()
                .downcast_ref::<$type>()
                .expect("type checked");
            Ok(a.iter().map(|x| x.map(f64::from)).collect())
        }};
    }
    macro_rules! read_integer {
        ($type:ty) => {{
            let a = array
                .as_any()
                .downcast_ref::<$type>()
                .expect("type checked");
            a.iter()
                .map(|x| {
                    x.map(|x| {
                        let value = x as f64;
                        if value as i128 == i128::from(x) {
                            Ok(value)
                        } else {
                            Err(bad(
                                "integer number cannot be represented exactly as float64",
                            ))
                        }
                    })
                    .transpose()
                })
                .collect()
        }};
    }

    match array.data_type() {
        DataType::Null => Ok(vec![None; array.len()]),
        DataType::Float64 => read_float!(Float64Array),
        DataType::Float32 => read_float!(Float32Array),
        DataType::Int64 => read_integer!(Int64Array),
        DataType::Int32 => read_integer!(Int32Array),
        DataType::UInt64 => read_integer!(UInt64Array),
        DataType::UInt32 => read_integer!(UInt32Array),
        other => Err(bad(format!("number must contain numbers, got {other}"))),
    }
}

pub(crate) fn extend(result: &mut Vec<Row>, batch: &RecordBatch, limit: usize) -> PyResult<()> {
    if batch.num_rows() > limit - result.len() {
        return Err(bad(format!("more than {limit} rows fit in this request")));
    }
    let column = |name| {
        let mut found = batch
            .schema_ref()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() == name);
        match (found.next(), found.next()) {
            (Some((i, _)), None) => Ok(batch.column(i).as_ref()),
            (None, _) => Err(bad(format!("missing column {name}"))),
            _ => Err(bad(format!("repeated column {name}"))),
        }
    };
    let stream = Text::new(column("stream")?)?;
    let time = times(column("time")?)?;
    let number = numbers(column("number")?)?;
    let text = Text::new(column("text")?)?;

    for (i, (time, number)) in time.into_iter().zip(number).enumerate() {
        let stream = stream.get(i).ok_or_else(|| bad("stream cannot be null"))?;
        let value = match (number, text.get(i)) {
            (Some(_), Some(_)) => return Err(bad("a row has both a number and text")),
            (Some(x), None) => Some(Value::Number(x)),
            (None, Some(s)) => Some(Value::text(s)),
            (None, None) => None,
        };
        result.push(Row {
            stream: stream.to_owned(),
            time,
            value,
        });
    }
    Ok(())
}
