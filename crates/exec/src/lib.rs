//! Runs for the Escapement engine.
//!
//! The engine never calls a function for a single window. It sends a
//! [`Run`]: many windows, across many instances of one template, with every
//! reading those windows read. This crate says what each window of a run
//! receives ([`WindowCall`]), checks what the function returns, and isolates
//! the instances that fail a run whole ([`run`]). An [`Executor`] evaluates
//! runs; the Python pool is one, and, behind the `testing` feature,
//! [`reference::Reference`] runs Rust closures by the same rules, as the
//! oracle the pool is held to.
//!
//! Which windows to run, where the readings come from and what is done with
//! the results are the caller's: this crate reads no storage.
//!
//! The design is `docs/plans/data-processing-model.md` in the Acquirium
//! repository, under Functions and Python execution; the build plan is
//! `docs/plans/escapement-exec-build-plan.md`.

#![deny(unsafe_code)]
#![warn(missing_docs)]

mod check;
mod context;
mod isolate;
mod pool;
#[cfg(feature = "testing")]
pub mod reference;
mod run;
#[cfg(feature = "testing")]
pub mod testing;
mod window;
mod wire;

pub use context::{Context, InstanceContext};
pub use escapement_geometry::{Interval, Time};
pub use escapement_plan::{Mode, Object, Plan};
pub use isolate::run;
pub use pool::{Held, Pool, Reloaded, Resolved, Retired, Settings, Source, Sourced, Stats};
pub use run::{
    Attempt, Executor, Failure, FailureKind, InputRow, Outcome, OutputRow, Run, RunResult, Value,
    WindowRef, input_batch, input_rows, input_schema, output_batch, output_rows, output_schema,
};
pub use window::{Input, Reading, WindowCall};

/// Why a run could not be attempted. A function's failure is never an
/// `Error`: it is an [`Outcome`].
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The run, its context, a batch or the pool's settings break the
    /// rules.
    #[error("invalid: {0}")]
    Invalid(String),
    /// A worker could not be started, or failed outside a run.
    #[error("worker: {0}")]
    Worker(String),
    /// No worker became free in time.
    #[error("no worker became free within {0:?}")]
    Busy(std::time::Duration),
    /// A module, or its function, could not be found or loaded.
    #[error("module: {0}")]
    Module(String),
}

/// What this crate returns.
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}
