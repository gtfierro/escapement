//! Optional measurements for the replay harness. Keep one bounded buffer
//! per store. Workers record only numeric identifiers and timings, never
//! payloads, and never call Python or perform I/O while holding a commit
//! lock. A full buffer invalidates the measurement, not the transaction.

use std::sync::{LazyLock, Mutex};
use std::time::Instant;

/// Stage, request sequence or publication epoch, start and end in ns.
/// Admission stages use sequences. Driver and store publication stages
/// use epochs so a single commit can cover many requests. Maintenance
/// uses the requested or effective retention point. The same point can
/// occur multiple times. Wait samples can nest inside their parent stage.
/// Catalog open uses the verified replay checkpoint threshold in MiB,
/// or zero when no override was requested.
pub type Sample = (&'static str, u64, u64, u64);

/// Nanoseconds on a monotonic process clock. The Python harness samples
/// this clock between two monotonic_ns calls to align the two origins.
pub fn now() -> u64 {
    static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);
    ORIGIN.elapsed().as_nanos() as u64
}

#[derive(Default)]
struct Buffer {
    samples: Vec<Sample>,
    dropped: u64,
}

/// Profiling is compiled out of ordinary builds.
#[derive(Default)]
pub struct Profile(Mutex<Buffer>);

impl Profile {
    /// Append a completed stage. Take the timestamp before acquiring the
    /// buffer lock so contention cannot inflate a commit's reported end.
    pub fn record(&self, sample: Sample) {
        let mut buffer = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if buffer.samples.len() < 65_536 {
            buffer.samples.push(sample);
        } else {
            buffer.dropped += 1;
        }
    }

    /// Transfer the batch to the observer without holding the lock during
    /// conversion. Report dropped samples alongside that batch.
    pub fn drain(&self) -> (Vec<Sample>, u64) {
        let mut buffer = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let batch = std::mem::take(&mut *buffer);
        (batch.samples, batch.dropped)
    }
}
