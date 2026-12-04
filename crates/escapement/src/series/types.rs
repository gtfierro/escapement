//! Epochs, streams, keys and values.

use crate::geometry::{Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::series::error::{Error, Result};
use std::fmt;

/// A published state of the store. 0 is the empty store; the first
/// publication is epoch 1.
pub type Epoch = u64;

/// The integer that names a stream in the tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(pub u32);

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Whether a stream is written by requests or computed by the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StreamKind {
    /// Written by requests.
    Source,
    /// Owned by one operator instance.
    Derived,
}

impl StreamKind {
    /// The name stored in the `streams` table.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Derived => "derived",
        }
    }

    /// Reads a name stored in the `streams` table.
    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "source" => Ok(Self::Source),
            "derived" => Ok(Self::Derived),
            other => Err(Error::Invalid(format!("unknown stream kind {other:?}"))),
        }
    }
}

/// A row of the `streams` table.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StreamInfo {
    /// The integer in the `stream` column of `readings` and `history`.
    pub id: StreamId,
    /// The stream's name. Unique.
    pub name: String,
    /// Source or derived.
    pub kind: StreamKind,
}

/// A stream added by a publication.
pub type NewStream = StreamInfo;

/// A stream and an event time. A stream holds at most one reading at an
/// instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    /// The stream.
    pub stream: StreamId,
    /// The event time, in UTC nanoseconds.
    pub time: Time,
}

impl Key {
    /// The key of `stream` at `time`.
    pub const fn new(stream: StreamId, time: Time) -> Self {
        Self { stream, time }
    }

    /// Whether `time` is a valid reading time: neither unbounded end.
    pub const fn valid_time(time: Time) -> bool {
        time != UNBOUNDED_START && time != UNBOUNDED_END
    }
}

/// A reading's value: a finite number or text.
///
/// Two values are equal when both are numbers and `==`, so `0.0` equals
/// `-0.0`, or both are text with the same bytes. A number never equals text.
#[derive(Clone, Debug)]
pub enum Value {
    /// A finite number. [`Value::number`] refuses NaN and infinities, and
    /// every store refuses them on the way in.
    Number(f64),
    /// Text.
    Text(String),
}

impl Value {
    /// A number, refused unless finite.
    pub fn number(x: f64) -> Result<Self> {
        if x.is_finite() {
            Ok(Self::Number(x))
        } else {
            Err(Error::NotFinite)
        }
    }

    /// Text.
    pub fn text(s: impl Into<String>) -> Self {
        Self::Text(s.into())
    }

    /// Whether the value may be stored: text, or a finite number.
    pub fn is_finite(&self) -> bool {
        match self {
            Self::Number(x) => x.is_finite(),
            Self::Text(_) => true,
        }
    }

    /// Refuses a number that is not finite.
    pub fn check(&self) -> Result<()> {
        match self {
            Self::Number(x) if !x.is_finite() => Err(Error::NotFinite),
            _ => Ok(()),
        }
    }

    /// The number, if the value is one.
    pub fn as_number(&self) -> Option<f64> {
        match self {
            Self::Number(x) => Some(*x),
            Self::Text(_) => None,
        }
    }

    /// The text, if the value is text.
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Number(_) => None,
            Self::Text(s) => Some(s),
        }
    }

    /// Equality of the stored representation: numbers compare by their bits,
    /// so `0.0` and `-0.0` differ. For tests of round trips.
    pub fn same_bits(&self, other: &Value) -> bool {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => a.to_bits() == b.to_bits(),
            (Self::Text(a), Self::Text(b)) => a == b,
            _ => false,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => a == b,
            (Self::Text(a), Self::Text(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(x) => write!(f, "{x}"),
            Self::Text(t) => write!(f, "{t:?}"),
        }
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::Text(s.to_owned())
    }
}

/// Which readings a read returns, by the kind of value they hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Values {
    /// Only the readings that are numbers.
    Number,
    /// Only the readings that are text.
    Text,
}

impl Values {
    /// Whether a read for these values returns `value`.
    pub fn keeps(self, value: &Value) -> bool {
        matches!(
            (self, value),
            (Self::Number, Value::Number(_)) | (Self::Text, Value::Text(_))
        )
    }

    /// Whether a read with the filter `values` returns `value`: with no
    /// filter, every value is returned.
    pub fn admit(values: Option<Self>, value: &Value) -> bool {
        values.is_none_or(|v| v.keeps(value))
    }
}
