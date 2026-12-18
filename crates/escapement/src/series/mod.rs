//! What storage means for the Escapement engine.
//!
//! A version is one value a key has held, with the epoch that wrote it
//! (`since`) and, once it is replaced or deleted, the epoch that ended it
//! (`until`). The value of a key as of epoch `E` is its version with
//! `since <= E` and no `until` at or before `E`. A snapshot is an epoch
//! number.
//!
//! This module holds those rules once, in plain Rust:
//!
//! - [`Changes`]: the difference an epoch being built makes to the
//!   published snapshot;
//! - [`Store`]: the interface every backend implements;
//! - [`Streams`]: the streams a store holds, kept in memory;
//! - [`Record`]: maintenance records;
//! - [`Forced`]: the work a recompute request forces on an instance;
//! - [`Request`] and [`EpochRecord`]: the log, and what it keeps about each
//!   epoch;
//! - [`view`]: reads of the epoch being built, laid over any `Store`.

pub mod batch;
mod changes;
mod error;
mod history;
mod log;
mod maintenance;
mod recompute;
mod store;
mod streams;
mod types;
pub mod view;
mod write_ipc;

pub use batch::{EdgeRow, Extent, Reading, Version};
pub use changes::{Change, Changes, Op};
pub use error::{Error, Result};
pub use history::{Dated, PlanHistory};
pub use log::{
    Catalog, Entry, EpochNote, EpochRecord, Module, Request, RequestId, Row, Sequence,
    check_append, check_through, epoch_of, plan_from_text, plan_json,
};
pub use maintenance::{
    Record, RecordChanges, RecordError, Records, altering, check_records, intervals_from_json,
    intervals_from_text, intervals_json, intervals_text,
};
pub use recompute::{Forced, Recomputations};
pub use store::{
    CHANGED_POINTS, Count, Edge, End, LatestRequest, PauseChanges, Publication, ReadingPages,
    Store, by_stream, changed_buckets, changed_from_touched, changed_width, check_bounds,
    check_evaluated, check_plan, check_plan_read, check_plan_versions, check_prune, check_publish,
    check_read, check_span, check_versions, plan_streams,
};
pub use streams::Streams;
pub use types::{Epoch, Key, NewStream, StreamId, StreamInfo, StreamKind, Value, Values};
