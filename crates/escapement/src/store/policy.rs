//! Routing and sealing decisions shared by ingestion and maintenance.
//!
//! Event time chooses a span. Only the maintenance clock decides whether
//! that span is old enough to move to immutable files. A retained epoch
//! and a reading's event time are independent.

use super::DAY;
use crate::geometry::{Interval, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::series::{Error, Result};

/// The first Monday after the Unix epoch, in UTC nanoseconds.
pub const PARTITION_ORIGIN: Time = 4 * DAY;

/// Physical layout and upkeep settings for a DuckDB directory store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoragePolicy {
    /// Width of an event-time span in nanoseconds. Must be positive.
    pub partition_interval: i64,
    /// Target number of contiguous stream ID ranges per kind in a span.
    pub stream_groups: usize,
    /// Age in nanoseconds after the end of a span at which it can seal.
    /// None keeps data native. Zero also allows flushing an open span.
    pub seal_after: Option<i64>,
    /// Number of logged changes that wakes the maintenance worker early.
    pub change_log_rows: u64,
    /// Target changed rows per settlement transaction. Never split an epoch.
    pub settlement_rows: u64,
}

impl Default for StoragePolicy {
    fn default() -> Self {
        Self {
            partition_interval: 56 * DAY,
            stream_groups: 8,
            seal_after: Some(56 * DAY),
            change_log_rows: 1_000_000,
            settlement_rows: 1_000_000,
        }
    }
}

impl StoragePolicy {
    /// Check before opening a connection so a bad policy creates no files.
    pub fn validate(&self) -> Result<()> {
        if self.partition_interval <= 0 {
            return Err(Error::Invalid("partition_interval must be positive".into()));
        }
        if self.stream_groups == 0 || self.stream_groups > i32::MAX as usize {
            return Err(Error::Invalid(
                "stream_groups must fit a positive INTEGER".into(),
            ));
        }
        if self.seal_after.is_some_and(|age| age < 0) {
            return Err(Error::Invalid("seal_after cannot be negative".into()));
        }
        if self.change_log_rows == 0 || self.change_log_rows > i64::MAX as u64 {
            return Err(Error::Invalid(
                "change_log_rows must fit a positive BIGINT".into(),
            ));
        }
        if self.settlement_rows == 0 || self.settlement_rows > i64::MAX as u64 {
            return Err(Error::Invalid(
                "settlement_rows must fit a positive BIGINT".into(),
            ));
        }
        Ok(())
    }

    /// Return the half-open span of a valid reading. Use this for unrouted
    /// time only. Existing spans retain their catalog boundaries after a split.
    pub fn span(&self, time: Time) -> Result<Interval> {
        self.validate()?;
        if matches!(time, UNBOUNDED_START | UNBOUNDED_END) {
            return Err(Error::Invalid("a span needs a finite reading time".into()));
        }
        // Subtracting the origin can overflow i64 even for a valid time.
        // Round toward the past on both sides of the origin.
        let width = i128::from(self.partition_interval);
        let origin = i128::from(PARTITION_ORIGIN);
        let lo = origin + (i128::from(time) - origin).div_euclid(width) * width;
        Ok(Interval::new(
            lo.max(i128::from(UNBOUNDED_START)) as i64,
            (lo + width).min(i128::from(UNBOUNDED_END)) as i64,
        ))
    }

    /// Whether an already settled span may seal at this UTC time.
    /// An explicit flush can include today's partial span at age zero.
    pub fn can_seal(&self, span: Interval, now: Time, flush: bool) -> bool {
        self.seal_after.is_some_and(|age| {
            !span.is_empty()
                && age >= 0
                && (i128::from(span.end) + i128::from(age) <= i128::from(now)
                    || (age == 0 && flush && span.contains(now)))
        })
    }
}

/// Per-store test controls. Production callers always use the system
/// clock and cannot inject callbacks through configuration or the environment.
#[derive(Clone, Default)]
pub struct Hooks {
    #[cfg(feature = "bench")]
    clock: Option<std::sync::Arc<dyn Fn() -> i64 + Send + Sync>>,
    #[cfg(feature = "bench")]
    phase: Option<std::sync::Arc<Phase>>,
}

#[cfg(feature = "bench")]
type Phase = dyn Fn(&'static str) -> std::io::Result<()> + Send + Sync;

impl std::fmt::Debug for Hooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hooks").finish_non_exhaustive()
    }
}

impl Hooks {
    /// Install a fixture clock and phase callback for this store and its workers.
    #[cfg(feature = "bench")]
    pub fn new(
        clock: std::sync::Arc<dyn Fn() -> i64 + Send + Sync>,
        phase: std::sync::Arc<Phase>,
    ) -> Self {
        Self {
            clock: Some(clock),
            phase: Some(phase),
        }
    }

    /// UTC nanoseconds used for maintenance decisions.
    pub fn now(&self) -> Time {
        #[cfg(feature = "bench")]
        if let Some(clock) = &self.clock {
            return clock();
        }
        crate::now()
    }

    /// Tests can pause a worker or simulate an I/O error at this boundary.
    /// At post-commit boundaries the caller must preserve committed state.
    pub fn at(&self, _phase: &'static str) -> std::io::Result<()> {
        #[cfg(feature = "bench")]
        if let Some(callback) = &self.phase {
            return callback(_phase);
        }
        Ok(())
    }
}
