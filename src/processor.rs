//! Optional background driving; the Engine still owns all durable semantics.
use crate::engine::RefreshEvent;
use crate::*;
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Condvar, Mutex, atomic::Ordering},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Control {
    stop: bool,
    drain_through: Option<u64>,
    error: Option<String>,
    seal_error: Option<String>,
    refresh: Option<CachedRun>,
    refresh_error: Option<String>,
    refresh_timing: Option<RefreshTiming>,
    last_report: Option<EpochReport>,
    running: bool,
    stats: ProcessorStats,
    reports: VecDeque<CompletedEpoch>,
}

/// Volatile counters for this driver lifetime, including plan/warmup epochs.
#[derive(Clone, Default, Serialize)]
pub struct ProcessorStats {
    pub completed_epochs: u64,
    /// Successful epochs that published staged activation blocks.
    pub staged_activations: u64,
    pub failed_attempts: u64,
    pub requests: u64,
    pub source_mutations: u64,
    pub changes: u64,
    pub evaluated_groups: u64,
    pub peak_workers: usize,
    pub prepare_ms: f64,
    pub compute_ms: f64,
    pub publish_ms: f64,
    pub total_ms: f64,
    pub reports_dropped: u64,
    /// Work per operator ID. Operators of earlier plans keep their totals.
    pub operators: BTreeMap<String, OperatorStats>,
}

/// Volatile per-operator counters, summed over completed epochs.
#[derive(Clone, Default, Serialize)]
pub struct OperatorStats {
    /// Epochs in which the operator evaluated at least one group.
    pub epochs: u64,
    pub groups: u64,
    pub input_rows: u64,
    pub changed_rows: u64,
    pub compute_ms: f64,
}

#[derive(Clone, Serialize)]
pub struct CompletedEpoch {
    /// Same monotonic origin as Processor::clock_ns(), sampled after step returns.
    pub completed_ns: u64,
    pub report: EpochReport,
}

/// Latest refresh computed by this processor, on the clock used for epochs.
#[derive(Clone, Serialize)]
pub struct RefreshTiming {
    pub run: CachedRun,
    pub started_ns: u64,
    pub ready_ns: Option<u64>,
    pub admitted_ns: Option<u64>,
    pub sequence: Option<u64>,
}

#[derive(Serialize)]
pub struct ProcessorStatus {
    pub engine: EngineStatus,
    pub running: bool,
    pub error: Option<String>,
    pub seal: Option<SealStatus>,
    pub seal_error: Option<String>,
    pub refresh: Option<CachedRun>,
    pub refresh_error: Option<String>,
    pub refresh_timing: Option<RefreshTiming>,
    pub last_report: Option<EpochReport>,
    pub stats: ProcessorStats,
    pub report_capacity: usize,
    pub reports_buffered: usize,
    pub uptime_ns: u64,
}

/// One background driver per Engine. Publication failures pause until retry();
/// isolated operator failures are recorded in the committed snapshot instead.
/// Drop stops after the current epoch; stop(true) also drains the accepted cut.
/// Stop producers before draining. Do not also drive Engine::step() manually.
pub struct Processor {
    engine: Arc<Engine>,
    control: Arc<(Mutex<Control>, Condvar)>,
    worker: Mutex<Option<JoinHandle<()>>>,
    started: Instant,
    report_capacity: usize,
}

impl Processor {
    pub fn start(engine: Arc<Engine>, interval: Duration) -> Result<Self> {
        Self::start_with_reports(engine, interval, 0)
    }

    /// Opt-in bounded timing history. A full buffer evicts the oldest report and
    /// increments reports_dropped; it never blocks computation. Zero disables it.
    pub fn start_with_reports(
        engine: Arc<Engine>,
        interval: Duration,
        report_capacity: usize,
    ) -> Result<Self> {
        if interval.is_zero() {
            return Err(invalid("processing interval must be positive"));
        }
        let seal_policy = engine.auto_seal_policy()?;
        let refresh = engine.supports_refresh()?;
        if engine.driver_active.swap(true, Ordering::AcqRel) {
            return Err(Error::Busy);
        }
        let control = Arc::new((
            Mutex::new(Control {
                running: true,
                ..Control::default()
            }),
            Condvar::new(),
        ));
        let shared = control.clone();
        let owned = engine.clone();
        let started = Instant::now();
        let worker = thread::Builder::new()
            .name("escapement-processor".into())
            .spawn(move || {
                thread::scope(|scope| {
                    if refresh {
                        let (engine, control) = (&owned, &shared);
                        let worker = thread::Builder::new()
                            .name("escapement-refresh".into())
                            .spawn_scoped(scope, move || {
                                let result =
                                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                        drive_refreshes(engine, control, started);
                                    }));
                                if result.is_err() {
                                    let mut state =
                                        control.0.lock().unwrap_or_else(|error| error.into_inner());
                                    state.refresh = None;
                                    state.refresh_error =
                                        Some("background refresh panicked".into());
                                }
                            });
                        if let Err(error) = worker {
                            control
                                .0
                                .lock()
                                .unwrap_or_else(|error| error.into_inner())
                                .refresh_error = Some(error.to_string());
                        }
                    }
                    if let Some(policy) = seal_policy {
                        let (engine, control) = (&owned, &shared);
                        let sealer = thread::Builder::new()
                            .name("escapement-seal".into())
                            .spawn_scoped(scope, move || {
                                let outcome =
                                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                        drive_seals(engine, control, policy);
                                    }));
                                if outcome.is_err() {
                                    control
                                        .0
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .seal_error = Some("background seal panicked".into());
                                }
                            });
                        if let Err(error) = sealer {
                            shared
                                .0
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .seal_error = Some(error.to_string());
                        }
                    }
                    // Even an unexpected panic must wake waiters and release ownership.
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        drive(&owned, &shared, interval, started, report_capacity);
                    }));
                    let (lock, wake) = &*shared;
                    let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
                    if outcome.is_err() {
                        state.error = Some("background processor panicked".into());
                    }
                    state.running = false;
                    wake.notify_all();
                });
                owned.driver_active.store(false, Ordering::Release);
            });
        match worker {
            Ok(worker) => Ok(Self {
                engine,
                control,
                worker: Mutex::new(Some(worker)),
                started,
                report_capacity,
            }),
            Err(error) => {
                engine.driver_active.store(false, Ordering::Release);
                Err(error.into())
            }
        }
    }

    /// Optional prompt wake after submission. Polling also discovers submissions
    /// made directly through Engine, including pending work from a previous run.
    pub fn wake(&self) {
        self.control.1.notify_all();
    }

    pub fn status(&self) -> Result<ProcessorStatus> {
        let (engine, seal) = self.engine.status_with_seal()?;
        let state = self.control.0.lock().map_err(|_| Error::Poisoned)?;
        Ok(ProcessorStatus {
            engine,
            running: state.running,
            error: state.error.clone(),
            seal,
            seal_error: state.seal_error.clone(),
            refresh: state.refresh.clone(),
            refresh_error: state.refresh_error.clone(),
            refresh_timing: state.refresh_timing.clone(),
            last_report: state.last_report.clone(),
            stats: state.stats.clone(),
            report_capacity: self.report_capacity,
            reports_buffered: state.reports.len(),
            uptime_ns: self.clock_ns(),
        })
    }

    /// A shared Rust/Python monotonic clock for benchmark correlation.
    pub fn clock_ns(&self) -> u64 {
        elapsed_ns(self.started)
    }

    /// Drain the timing buffer. Counters remain cumulative. Not a durable feed;
    /// use Engine::changes for durable consumer state.
    pub fn take_reports(&self) -> Result<Vec<CompletedEpoch>> {
        let mut state = self.control.0.lock().map_err(|_| Error::Poisoned)?;
        Ok(state.reports.drain(..).collect())
    }

    /// Retry failed operators against current inputs, even with no pending
    /// requests. Also resume a globally paused publication attempt.
    pub fn retry(&self) -> Result<()> {
        let mut state = self.control.0.lock().map_err(|_| Error::Poisoned)?;
        if state.stop || !state.running {
            return Err(invalid("processor is stopped"));
        }
        state.error = None;
        self.engine.retry_operators();
        self.control.1.notify_all();
        Ok(())
    }

    /// Wait for publication, surfacing a paused failure immediately.
    pub fn read_after(&self, receipt: Receipt, timeout: Duration) -> Result<Snapshot> {
        let started = Instant::now();
        let (lock, wake) = &*self.control;
        let mut state = lock.lock().map_err(|_| Error::Poisoned)?;
        loop {
            let snapshot = self.engine.snapshot()?;
            if snapshot.applied >= receipt.sequence {
                return Ok(snapshot);
            }
            if let Some(error) = &state.error {
                return Err(Error::Execution(error.clone()));
            }
            if !state.running || started.elapsed() >= timeout {
                return Err(Error::Pending(receipt.sequence));
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            state = wake
                .wait_timeout(state, remaining)
                .map_err(|_| Error::Poisoned)?
                .0;
        }
    }

    /// Drain at least the accepted frontier captured here, then join. An epoch
    /// may also include later admissions; callers should stop producers first.
    /// A failed prefix stops and returns an error without changing that prefix.
    /// Computation already running finishes; this is not a cancellation API.
    pub fn stop(&self, drain: bool) -> Result<()> {
        let mut worker = self.worker.lock().map_err(|_| Error::Poisoned)?;
        let target = if drain {
            Some(self.engine.status()?.accepted)
        } else {
            None
        };
        {
            let mut state = self.control.0.lock().map_err(|_| Error::Poisoned)?;
            state.stop = true;
            state.drain_through = target;
            self.control.1.notify_all();
        }
        if let Some(worker) = worker.take() {
            worker
                .join()
                .map_err(|_| Error::Execution("background processor panicked".into()))?;
        }
        if let Some(target) = target {
            let status = self.status()?;
            if status.engine.applied < target {
                return Err(Error::Execution(
                    status
                        .error
                        .unwrap_or_else(|| "processor stopped before draining".into()),
                ));
            }
        }
        Ok(())
    }
}

fn drive_refreshes(engine: &Engine, shared: &(Mutex<Control>, Condvar), started: Instant) {
    let executor = engine.background_executor();
    let (lock, wake) = shared;
    loop {
        let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
        if state.stop || !state.running {
            return;
        }
        if state.error.is_none() {
            drop(state);
            let result = engine.advance_refresh(executor.as_deref(), |event| {
                let now = elapsed_ns(started);
                let mut state = lock.lock().unwrap_or_else(|error| error.into_inner());
                match event {
                    RefreshEvent::Started(run) => {
                        state.refresh = Some(run.clone());
                        state.refresh_timing = Some(RefreshTiming {
                            run,
                            started_ns: now,
                            ready_ns: None,
                            admitted_ns: None,
                            sequence: None,
                        });
                    }
                    RefreshEvent::Ready => {
                        if let Some(timing) = &mut state.refresh_timing {
                            timing.ready_ns = Some(now);
                        }
                    }
                }
            });
            let now = elapsed_ns(started);
            state = lock.lock().unwrap_or_else(|error| error.into_inner());
            state.refresh = None;
            match result {
                Ok(Some(receipt)) => {
                    state.refresh_error = None;
                    if let Some(timing) = &mut state.refresh_timing
                        && timing.ready_ns.is_some()
                        && timing.sequence.is_none()
                    {
                        timing.admitted_ns = Some(now);
                        timing.sequence = Some(receipt.sequence);
                    }
                    wake.notify_all();
                }
                Ok(None) => {}
                Err(error) => state.refresh_error = Some(error.to_string()),
            }
        }
        drop(
            wake.wait_timeout(state, Duration::from_millis(100))
                .unwrap_or_else(|error| error.into_inner()),
        );
    }
}

fn drive_seals(engine: &Engine, shared: &(Mutex<Control>, Condvar), policy: SealPolicy) {
    let (lock, wake) = shared;
    loop {
        let state = lock.lock().unwrap_or_else(|e| e.into_inner());
        if state.stop || !state.running {
            return;
        }
        drop(state);
        let result = engine.seal_due(policy).and_then(|due| {
            if due {
                engine.seal().map(Some)
            } else {
                Ok(None)
            }
        });
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        match result {
            Ok(Some(_)) => state.seal_error = None,
            Ok(None) | Err(Error::Busy) => {}
            Err(error) => {
                state.seal_error = Some(error.to_string());
                drop(
                    wake.wait_timeout_while(state, Duration::from_secs(1), |s| {
                        s.running && !s.stop
                    })
                    .unwrap_or_else(|e| e.into_inner()),
                );
                continue;
            }
        }
        if state.stop || !state.running {
            return;
        }
        drop(
            wake.wait_timeout(state, Duration::from_millis(100))
                .unwrap_or_else(|e| e.into_inner()),
        );
    }
}

impl Drop for Processor {
    fn drop(&mut self) {
        let _ = self.stop(false);
    }
}

fn drive(
    engine: &Engine,
    shared: &(Mutex<Control>, Condvar),
    interval: Duration,
    started: Instant,
    report_capacity: usize,
) {
    let (lock, wake) = shared;
    loop {
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        if state.stop {
            if state.error.is_some() || state.drain_through.is_none() {
                return;
            }
            match engine.status() {
                Ok(status) if status.applied >= state.drain_through.unwrap() => return,
                Ok(_) => {}
                Err(error) => {
                    state.error = Some(error.to_string());
                    return;
                }
            }
        }
        if state.error.is_some() {
            drop(wake.wait(state).unwrap_or_else(|e| e.into_inner()));
            continue;
        }
        drop(state);
        let result = engine.step();
        let completed_ns = elapsed_ns(started);
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        match result {
            Ok(Some(report)) => {
                let stats = &mut state.stats;
                stats.completed_epochs += 1;
                stats.staged_activations += u64::from(report.staged_blocks != 0);
                stats.requests += report.requests as u64;
                stats.source_mutations += report.source_mutations as u64;
                stats.changes += report.changes as u64;
                stats.evaluated_groups +=
                    report.executions.iter().map(|e| e.groups).sum::<usize>() as u64;
                stats.peak_workers = stats.peak_workers.max(report.peak_workers);
                stats.prepare_ms += report.timings.prepare_ms;
                stats.compute_ms += report.timings.compute_ms;
                stats.publish_ms += report.timings.publish_ms;
                stats.total_ms += report.timings.total_ms;
                for execution in report.executions.iter().filter(|e| e.groups > 0) {
                    let operator = stats
                        .operators
                        .entry(execution.operator.clone())
                        .or_default();
                    operator.epochs += 1;
                    operator.groups += execution.groups as u64;
                    operator.changed_rows += execution.changed_rows as u64;
                    operator.input_rows += report
                        .operator_input_rows
                        .get(&execution.operator)
                        .copied()
                        .unwrap_or(0) as u64;
                    operator.compute_ms += report
                        .operator_ms
                        .get(&execution.operator)
                        .copied()
                        .unwrap_or(0.0);
                }
                if report_capacity > 0 {
                    if state.reports.len() == report_capacity {
                        state.reports.pop_front();
                        state.stats.reports_dropped += 1;
                    }
                    state.reports.push_back(CompletedEpoch {
                        completed_ns,
                        report: report.clone(),
                    });
                }
                state.last_report = Some(report);
                wake.notify_all();
            }
            Ok(None) => {
                if !state.stop {
                    drop(
                        wake.wait_timeout(state, interval)
                            .unwrap_or_else(|e| e.into_inner()),
                    );
                }
            }
            Err(error) => {
                state.stats.failed_attempts += 1;
                state.error = Some(error.to_string());
                wake.notify_all();
            }
        }
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}
