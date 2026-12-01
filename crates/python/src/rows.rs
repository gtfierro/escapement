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

enum Times<'a> {
    Int64(&'a [i64]),
    Int32(&'a [i32]),
    UInt64(&'a [u64]),
    UInt32(&'a [u32]),
    TimestampNs(&'a [i64]),
    TimestampUs(&'a [i64]),
    TimestampMs(&'a [i64]),
    TimestampS(&'a [i64]),
}

impl<'a> Times<'a> {
    fn new(array: &'a dyn Array) -> PyResult<Self> {
        use escapement_engine::schema::TimeUnit::*;
        if array.null_count() != 0 {
            return Err(bad("time cannot be null"));
        }
        macro_rules! slice {
            ($type:ty) => {
                array
                    .as_any()
                    .downcast_ref::<$type>()
                    .expect("type checked")
                    .values()
                    .as_ref()
            };
        }
        Ok(match array.data_type() {
            DataType::Int64 => Self::Int64(slice!(Int64Array)),
            DataType::Int32 => Self::Int32(slice!(Int32Array)),
            DataType::UInt64 => Self::UInt64(slice!(UInt64Array)),
            DataType::UInt32 => Self::UInt32(slice!(UInt32Array)),
            DataType::Timestamp(Nanosecond, Some(_)) => {
                Self::TimestampNs(slice!(TimestampNanosecondArray))
            }
            DataType::Timestamp(Microsecond, Some(_)) => {
                Self::TimestampUs(slice!(TimestampMicrosecondArray))
            }
            DataType::Timestamp(Millisecond, Some(_)) => {
                Self::TimestampMs(slice!(TimestampMillisecondArray))
            }
            DataType::Timestamp(Second, Some(_)) => Self::TimestampS(slice!(TimestampSecondArray)),
            _ => {
                return Err(bad(
                    "time must be integer nanoseconds or a timezone-aware timestamp",
                ));
            }
        })
    }

    fn get(&self, row: usize) -> PyResult<i64> {
        let range_err = || bad("time is outside the signed 64-bit range");
        match *self {
            Self::Int64(v) | Self::TimestampNs(v) => Ok(v[row]),
            Self::Int32(v) => Ok(i64::from(v[row])),
            Self::UInt64(v) => i64::try_from(v[row]).map_err(|_| range_err()),
            Self::UInt32(v) => Ok(i64::from(v[row])),
            Self::TimestampUs(v) => v[row].checked_mul(1_000).ok_or_else(range_err),
            Self::TimestampMs(v) => v[row].checked_mul(1_000_000).ok_or_else(range_err),
            Self::TimestampS(v) => v[row].checked_mul(1_000_000_000).ok_or_else(range_err),
        }
    }
}

enum Numbers<'a> {
    Null,
    Float64(&'a Float64Array),
    Float32(&'a Float32Array),
    Int64(&'a Int64Array),
    Int32(&'a Int32Array),
    UInt64(&'a UInt64Array),
    UInt32(&'a UInt32Array),
}

impl<'a> Numbers<'a> {
    fn new(array: &'a dyn Array) -> PyResult<Self> {
        macro_rules! downcast {
            ($type:ty) => {
                array
                    .as_any()
                    .downcast_ref::<$type>()
                    .expect("type checked")
            };
        }
        Ok(match array.data_type() {
            DataType::Null => Self::Null,
            DataType::Float64 => Self::Float64(downcast!(Float64Array)),
            DataType::Float32 => Self::Float32(downcast!(Float32Array)),
            DataType::Int64 => Self::Int64(downcast!(Int64Array)),
            DataType::Int32 => Self::Int32(downcast!(Int32Array)),
            DataType::UInt64 => Self::UInt64(downcast!(UInt64Array)),
            DataType::UInt32 => Self::UInt32(downcast!(UInt32Array)),
            other => return Err(bad(format!("number must contain numbers, got {other}"))),
        })
    }

    fn get(&self, row: usize) -> PyResult<Option<f64>> {
        fn exact_int(x: i128) -> PyResult<f64> {
            let value = x as f64;
            if value as i128 == x {
                Ok(value)
            } else {
                Err(bad(
                    "integer number cannot be represented exactly as float64",
                ))
            }
        }
        match *self {
            Self::Null => Ok(None),
            Self::Float64(a) => Ok(a.is_valid(row).then(|| a.value(row))),
            Self::Float32(a) => Ok(a.is_valid(row).then(|| f64::from(a.value(row)))),
            Self::Int64(a) => a
                .is_valid(row)
                .then(|| exact_int(i128::from(a.value(row))))
                .transpose(),
            Self::Int32(a) => Ok(a.is_valid(row).then(|| f64::from(a.value(row)))),
            Self::UInt64(a) => a
                .is_valid(row)
                .then(|| exact_int(i128::from(a.value(row))))
                .transpose(),
            Self::UInt32(a) => Ok(a.is_valid(row).then(|| f64::from(a.value(row)))),
        }
    }
}

pub(crate) fn extend(result: &mut Vec<Row>, batch: &RecordBatch, limit: usize) -> PyResult<()> {
    let n = batch.num_rows();
    if n > limit - result.len() {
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
    let time = Times::new(column("time")?)?;
    let number = Numbers::new(column("number")?)?;
    let text = Text::new(column("text")?)?;

    result.reserve(n);
    for i in 0..n {
        let time = time.get(i)?;
        let number = number.get(i)?;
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
