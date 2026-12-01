//! What storage means for the Escapement engine.
//!
//! A version is one value a key has held, with the epoch that wrote it
//! (`since`) and, once it is replaced or deleted, the epoch that ended it
//! (`until`). The value of a key as of epoch `E` is its version with
//! `since <= E` and no `until` at or before `E`. A snapshot is an epoch
//! number.
//!
//! This crate holds those rules once, in plain Rust:
//!
//! - [`Changes`]: the difference an epoch being built makes to the
//!   published snapshot;
//! - [`Store`]: the interface every backend implements;
//! - [`Record`] and [`Staging`]: maintenance records and staged refreshes;
//! - [`Request`] and [`EpochRecord`]: the log, and what it keeps about each
//!   epoch;
//! - [`view`]: reads of the epoch being built, laid over any `Store`;
//! - [`MemoryStore`]: the reference implementation, slow and obviously
//!   right;
//! - `contract` (behind the `contract` feature): the tests every `Store` must
//!   pass.
//!
//! The design is `docs/plans/data-processing-model.md` in the Acquirium
//! repository, sections "Series and time" and "Storage".

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod batch;
mod changes;
mod error;
mod log;
mod maintenance;
mod memory;
mod store;
mod types;
pub mod view;
mod write_ipc;

#[cfg(feature = "contract")]
pub mod contract;

pub use batch::{EdgeRow, Extent, FeedRow, Reading, Version};
pub use changes::{Change, Changes, Op};
pub use error::{Error, Result};
pub use escapement_geometry::{Interval, IntervalSet, Time, UNBOUNDED_END, UNBOUNDED_START};
pub use log::{
    Catalog, Entry, EpochNote, EpochRecord, Module, Refresh, Request, RequestId, Row, Sequence,
    check_append, check_through, epoch_of, plan_from_text, plan_json,
};
pub use maintenance::{
    Record, RecordChanges, RecordError, Records, Staging, check_records, check_stage,
    intervals_from_json, intervals_from_text, intervals_json, intervals_text, unstaged,
};
pub use memory::{Dated, MemoryStore, PlanHistory};
pub use store::{
    CHANGED_POINTS, Edge, End, FeedKey, LatestRequest, Publication, Store, by_stream,
    changed_from_touched, check_feed, check_plan, check_plan_read, check_plan_versions,
    check_prune, check_publish, check_read, check_versions, plan_streams,
};
pub use types::{Epoch, Key, NewStream, StreamId, StreamInfo, StreamKind, Value};

/// Re-exported so that stores and their callers use the same plan types.
pub use escapement_plan as plan;

/// Re-exported so that implementations use the same Arrow types.
pub use arrow_array::RecordBatch;
