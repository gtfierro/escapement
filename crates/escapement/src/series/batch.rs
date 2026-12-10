//! Typed row structs returned by [`crate::series::Store`] reads.
//!
//! | Type | Ordering |
//! | --- | --- |
//! | [`Reading`] | `(stream, time)` |
//! | [`Version`] | `(stream, time, since)` |
//! | [`EdgeRow`] | `request`, then from the requested end |
//! | [`Extent`] | `stream` |

use crate::geometry::Time;
use crate::series::types::{Epoch, Key, StreamId, Value};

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

/// One row of an edges read: a reading found for request `request`.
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
