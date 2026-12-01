//! The one error type of the storage interface.

use crate::series::types::{Epoch, StreamId};

/// A storage result.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why a storage call was refused or failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A publication named an epoch other than the next one, or changes
    /// worked out against another epoch.
    #[error("epoch {got} cannot be published: the store is at epoch {published}")]
    OutOfOrder {
        /// The published epoch.
        published: Epoch,
        /// The epoch the call named.
        got: Epoch,
    },
    /// A read before the retention point, whose versions may be pruned.
    #[error("epoch {epoch} is before the retention point {retention}")]
    BeforeRetention {
        /// The epoch the call named.
        epoch: Epoch,
        /// The retention point.
        retention: Epoch,
    },
    /// A read of an epoch not yet published.
    #[error("epoch {epoch} is not published: the store is at epoch {published}")]
    NotPublished {
        /// The epoch the call named.
        epoch: Epoch,
        /// The published epoch.
        published: Epoch,
    },
    /// A number that is NaN or infinite.
    #[error("a reading's value must be a finite number")]
    NotFinite,
    /// A change to a stream that does not exist.
    #[error("stream {0} does not exist")]
    UnknownStream(StreamId),
    /// A new stream whose id or name is already taken.
    #[error("stream {name:?} or its id {id} already exists")]
    StreamExists {
        /// The id asked for.
        id: StreamId,
        /// The name asked for.
        name: String,
    },
    /// Changes that do not match the published snapshot. Nothing was
    /// published.
    #[error("the changes do not match the published snapshot: {0}")]
    Conflict(String),
    /// An argument the interface does not accept.
    #[error("{0}")]
    Invalid(String),
    /// The database failed.
    #[error("storage backend: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// A backend error from any error value. Its message includes the
    /// value's causes: a database client's own message can be as little as
    /// "db error", with the server's message in its source.
    pub fn backend(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Backend(Box::new(Causes(e.into())))
    }
}

/// An error that prints its causes after its own message.
#[derive(Debug)]
struct Causes(Box<dyn std::error::Error + Send + Sync>);

impl std::fmt::Display for Causes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)?;
        let mut cause = self.0.source();
        while let Some(e) = cause {
            write!(f, ": {e}")?;
            cause = e.source();
        }
        Ok(())
    }
}

impl std::error::Error for Causes {}

impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Self::Invalid(format!("record batch: {e}"))
    }
}
