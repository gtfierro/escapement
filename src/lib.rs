//! Atomic epochs over keyed time-series relations. See CORE.md for the contract.
// Unused until partitions are built from chunks (storage 0.2, milestone 1).
#[allow(dead_code)]
mod chunk;
mod engine;
mod executor;
mod model;
mod plan;
mod processor;
mod python_pool;
mod python_telemetry;
mod scheduler;
mod store;

pub use engine::{Engine, Limits, SealPolicy, SealStatus};
pub use executor::{Executor, NativeExecutor, PythonExecutor, SequenceRun};
pub use model::*;
pub use plan::digest as artifact_digest;
pub use plan::validate_plan;
pub use processor::{
    CompletedEpoch, OperatorStats, Processor, ProcessorStats, ProcessorStatus, RefreshTiming,
};
pub use python_pool::PythonWorkerStats;
pub use python_telemetry::{
    PythonJobTiming, PythonPoolTelemetry, PythonWorkerDetail, TimingSummary,
};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid declaration or data: {0}")]
    Invalid(String),
    #[error("request identity reused with different content")]
    RetryConflict,
    #[error("admission limit exceeded: {0}")]
    Capacity(String),
    #[error("receipt {0} has not been applied")]
    Pending(u64),
    #[error("execution failed: {0}")]
    Execution(String),
    #[error("another epoch is running")]
    Busy,
    #[error("internal synchronization failure")]
    Poisoned,
    /// A failed write shared by every request admitted in the same transaction.
    #[error("storage failed: {0}")]
    Storage(String),
    #[error(transparent)]
    Database(#[from] duckdb::Error),
    #[cfg(feature = "postgres")]
    #[error(transparent)]
    Postgres(#[from] postgres::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Arrow(#[from] duckdb::arrow::error::ArrowError),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
}

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}
