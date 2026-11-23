//! The engine's one error type.

/// An engine result.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why a call was refused or failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Admission refused the request: it would fail when applied, or it
    /// reuses an identity with another payload. Nothing was appended.
    #[error("refused: {0}")]
    Refused(String),
    /// The inbox is full. Try again later.
    #[error("the inbox is full: {pending} requests are pending")]
    Capacity {
        /// The requests pending.
        pending: u64,
    },
    /// The engine is closing or closed.
    #[error("the engine is closed")]
    Closed,
    /// A wait ran out of time.
    #[error("timed out")]
    Timeout,
    /// What was asked for does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// The engine failed: it lost bytes it needs, or a thread could not
    /// start. Requests stay pending.
    #[error("{0}")]
    Fault(String),
    /// Storage refused a call or failed.
    #[error(transparent)]
    Store(#[from] escapement_series::Error),
    /// An epoch or a refresh could not be built.
    #[error(transparent)]
    Repair(#[from] escapement_repair::Error),
    /// An executor could not be started.
    #[error(transparent)]
    Exec(#[from] escapement_exec::Error),
}
