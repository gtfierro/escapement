//! Bounded process-local diagnostics. No queue, progress, or state is persisted here.
use serde::Serialize;
use std::{collections::BTreeMap, sync::Mutex, time::Instant};

pub const HISTOGRAM_BOUNDS_MS: [f64; 16] = [
    0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 5000.0, 30_000.0,
    600_000.0,
];

#[derive(Clone, Debug, Default, Serialize)]
pub struct TimingSummary {
    pub count: u64,
    pub total_ms: f64,
    pub mean_ms: f64,
    pub max_ms: f64,
    /// Histogram upper bounds, not interpolated/exact quantiles. Overflow is None.
    pub p50_upper_ms: Option<f64>,
    pub p95_upper_ms: Option<f64>,
    pub buckets: [u64; 17],
}

#[derive(Default)]
struct Histogram {
    count: u64,
    total: f64,
    max: f64,
    buckets: [u64; 17],
}

impl Histogram {
    fn add(&mut self, ms: f64) {
        self.count += 1;
        self.total += ms;
        self.max = self.max.max(ms);
        self.buckets[HISTOGRAM_BOUNDS_MS.partition_point(|bound| *bound < ms)] += 1;
    }
    fn quantile(&self, fraction: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        let target = (self.count as f64 * fraction).ceil() as u64;
        let mut count = 0;
        for (index, bucket) in self.buckets.iter().enumerate() {
            count += bucket;
            if count >= target {
                return HISTOGRAM_BOUNDS_MS.get(index).copied();
            }
        }
        None
    }
    fn snapshot(&self) -> TimingSummary {
        TimingSummary {
            count: self.count,
            total_ms: self.total,
            mean_ms: if self.count == 0 {
                0.0
            } else {
                self.total / self.count as f64
            },
            max_ms: self.max,
            p50_upper_ms: self.quantile(0.5),
            p95_upper_ms: self.quantile(0.95),
            buckets: self.buckets,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct PythonJobTiming {
    pub operator: String,
    pub epoch: u64,
    pub groups: usize,
    pub cold_worker: bool,
    pub returned: bool,
    pub prepare_ms: f64,
    pub queue_wait_ms: f64,
    pub cold_start_ms: f64,
    /// From lease grant through native output decoding; excludes pool waiting.
    pub execution_ms: f64,
    /// Request/reply wall time with an acquired worker, including worker I/O.
    pub worker_roundtrip_ms: f64,
    /// Wall time inside requested Python functions, excluding worker I/O.
    pub function_ms: Option<f64>,
    /// Native preparation + leased execution, excluding waiting and cold start.
    pub service_ms: f64,
    pub total_ms: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct PythonWorkerDetail {
    pub pid: u32,
    pub artifact: String,
    pub state: String,
    pub age_ms: f64,
    pub jobs: u64,
    pub cold_start_ms: f64,
    pub rss_bytes: Option<u64>,
    pub last_job: Option<PythonJobTiming>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct PythonPoolTelemetry {
    pub lease_requests: u64,
    /// Worker results decoded, not necessarily published by the native epoch.
    pub returned_jobs: u64,
    pub failed_jobs: u64,
    pub startup_failures: u64,
    pub prepare: TimingSummary,
    pub queue_wait: TimingSummary,
    pub cold_start: TimingSummary,
    pub cold_service: TimingSummary,
    pub warm_service: TimingSummary,
    pub execution: TimingSummary,
    pub worker_roundtrip: TimingSummary,
    pub function: TimingSummary,
    pub total: TimingSummary,
    pub histogram_bounds_ms: Vec<f64>,
    /// Sum of registered root workers only, None when coverage is incomplete.
    pub rss_bytes: Option<u64>,
    pub rss_sampled_bytes: u64,
    pub rss_sampled_workers: usize,
    pub rss_complete: bool,
    pub rss_peak_observed_bytes: u64,
    pub workers: Vec<PythonWorkerDetail>,
}

struct LiveWorker {
    artifact: String,
    state: &'static str,
    born: Instant,
    jobs: u64,
    cold_start_ms: f64,
    last_job: Option<PythonJobTiming>,
}

#[derive(Default)]
pub(crate) struct Telemetry {
    workers: BTreeMap<u32, LiveWorker>,
    lease_requests: u64,
    returned_jobs: u64,
    failed_jobs: u64,
    startup_failures: u64,
    prepare: Histogram,
    queue_wait: Histogram,
    cold_start: Histogram,
    cold_service: Histogram,
    warm_service: Histogram,
    execution: Histogram,
    worker_roundtrip: Histogram,
    function: Histogram,
    total: Histogram,
    rss_peak: u64,
}

impl Telemetry {
    pub fn request(&mut self, prepare_ms: f64) {
        self.lease_requests += 1;
        self.prepare.add(prepare_ms);
    }
    pub fn waited(&mut self, ms: f64) {
        self.queue_wait.add(ms);
    }
    pub fn starting(&mut self, pid: u32, artifact: String) {
        self.workers.insert(
            pid,
            LiveWorker {
                artifact,
                state: "starting",
                born: Instant::now(),
                jobs: 0,
                cold_start_ms: 0.0,
                last_job: None,
            },
        );
    }
    pub fn startup(&mut self, pid: Option<u32>, ms: f64, succeeded: bool) {
        self.cold_start.add(ms);
        if !succeeded {
            self.startup_failures += 1;
        }
        if let Some(worker) = pid.and_then(|pid| self.workers.get_mut(&pid)) {
            worker.cold_start_ms = ms;
        }
    }
    pub fn busy(&mut self, pid: u32) {
        if let Some(worker) = self.workers.get_mut(&pid) {
            worker.state = "busy";
        }
    }
    pub fn finished(&mut self, pid: u32, timing: PythonJobTiming) {
        if timing.returned {
            self.returned_jobs += 1;
        } else {
            self.failed_jobs += 1;
        }
        if timing.cold_worker {
            self.cold_service.add(timing.service_ms);
        } else {
            self.warm_service.add(timing.service_ms);
        }
        self.execution.add(timing.execution_ms);
        self.worker_roundtrip.add(timing.worker_roundtrip_ms);
        if let Some(ms) = timing.function_ms {
            self.function.add(ms);
        }
        self.total.add(timing.total_ms);
        if let Some(worker) = self.workers.get_mut(&pid) {
            worker.jobs += 1;
            worker.last_job = Some(timing);
            worker.state = "idle";
        }
    }
    /// Re-registers a starting worker under the interpreter's own PID.
    pub fn rename(&mut self, from: u32, to: u32) {
        if let Some(worker) = self.workers.remove(&from) {
            self.workers.insert(to, worker);
        }
    }
    pub fn remove(&mut self, pid: u32) {
        // Sample before reaping. The worker PID cannot be reused while registered:
        // memory is sampled only on Linux and macOS, where it is the unreaped child's.
        let _ = self.memory();
        self.workers.remove(&pid);
    }
    fn memory(&mut self) -> Vec<(u32, Option<u64>)> {
        let samples: Vec<_> = self
            .workers
            .keys()
            .map(|&pid| (pid, rss_bytes(pid)))
            .collect();
        self.rss_peak = self
            .rss_peak
            .max(samples.iter().filter_map(|(_, bytes)| *bytes).sum());
        samples
    }
    pub fn snapshot(&mut self, resident: usize) -> PythonPoolTelemetry {
        let samples = self.memory();
        let sampled = samples.iter().filter(|(_, bytes)| bytes.is_some()).count();
        let bytes = samples.iter().filter_map(|(_, bytes)| *bytes).sum();
        let complete = sampled == resident && samples.len() == resident;
        PythonPoolTelemetry {
            lease_requests: self.lease_requests,
            returned_jobs: self.returned_jobs,
            failed_jobs: self.failed_jobs,
            startup_failures: self.startup_failures,
            prepare: self.prepare.snapshot(),
            queue_wait: self.queue_wait.snapshot(),
            cold_start: self.cold_start.snapshot(),
            cold_service: self.cold_service.snapshot(),
            warm_service: self.warm_service.snapshot(),
            execution: self.execution.snapshot(),
            worker_roundtrip: self.worker_roundtrip.snapshot(),
            function: self.function.snapshot(),
            total: self.total.snapshot(),
            histogram_bounds_ms: HISTOGRAM_BOUNDS_MS.to_vec(),
            rss_bytes: complete.then_some(bytes),
            rss_sampled_bytes: bytes,
            rss_sampled_workers: sampled,
            rss_complete: complete,
            rss_peak_observed_bytes: self.rss_peak,
            workers: samples
                .into_iter()
                .map(|(pid, rss_bytes)| {
                    let worker = &self.workers[&pid];
                    PythonWorkerDetail {
                        pid,
                        artifact: worker.artifact.clone(),
                        state: worker.state.into(),
                        age_ms: worker.born.elapsed().as_secs_f64() * 1000.0,
                        jobs: worker.jobs,
                        cold_start_ms: worker.cold_start_ms,
                        rss_bytes,
                        last_job: worker.last_job.clone(),
                    }
                })
                .collect(),
        }
    }
}

pub(crate) fn lock(telemetry: &Mutex<Telemetry>) -> std::sync::MutexGuard<'_, Telemetry> {
    telemetry.lock().unwrap_or_else(|error| error.into_inner())
}

#[cfg(target_os = "linux")]
fn rss_bytes(pid: u32) -> Option<u64> {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
    let resident: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // sysconf reads a process-independent kernel constant and writes no memory.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return None;
    }
    resident.checked_mul(page_size as u64)
}

#[cfg(target_os = "macos")]
fn rss_bytes(pid: u32) -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::proc_taskinfo>::uninit();
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    // proc_pidinfo writes at most `size` bytes; only assume initialization when
    // the kernel reports the complete struct. Failure/permissions return None.
    let received = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            libc::PROC_PIDTASKINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    (received == size).then(|| unsafe { info.assume_init() }.pti_resident_size)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rss_bytes(_pid: u32) -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn histogram_quantiles_are_bounds_and_overflow_is_explicit() {
        let mut histogram = Histogram::default();
        assert_eq!(histogram.snapshot().p95_upper_ms, None);
        for value in [0.01, 0.1, 0.3, 1.0, 2_000_000.0] {
            histogram.add(value);
        }
        let summary = histogram.snapshot();
        assert_eq!(summary.count, 5);
        assert_eq!(summary.buckets.iter().sum::<u64>(), 5);
        assert_eq!(summary.p50_upper_ms, Some(0.5));
        assert_eq!(summary.p95_upper_ms, None);
        assert_eq!(summary.max_ms, 2_000_000.0);
    }
    #[test]
    fn current_worker_rss_is_positive_when_platform_supports_sampling() {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        assert!(rss_bytes(std::process::id()).unwrap() > 0);
        assert_eq!(rss_bytes(u32::MAX), None);
    }
}
