//! Bounded, synchronous leases over persistent trusted Python processes.
use crate::python_telemetry::{self, Telemetry};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const PROTOCOL: u64 = 1;
const MAX_FRAME: u64 = 64 * 1024;

#[derive(Clone, Debug, Default, Serialize)]
pub struct PythonWorkerStats {
    pub spawned: u64,
    pub reused: u64,
    pub discarded: u64,
    pub failures: u64,
    pub resets: u64,
    pub resident: usize,
    pub idle: usize,
    pub active: usize,
    pub peak_active: usize,
    pub queued: usize,
    pub peak_queued: usize,
    pub oldest_queue_age_ms: f64,
    pub queue_timeouts: u64,
    pub telemetry: crate::PythonPoolTelemetry,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Key {
    pub python: PathBuf,
    pub digest: String,
    pub max_address_space: Option<u64>,
}

#[derive(Clone, Copy)]
pub(crate) struct Settings {
    pub capacity: usize,
    pub max_jobs: u64,
    pub max_age: Duration,
    pub max_output_bytes: u64,
}

#[derive(Default)]
struct State {
    waiting: std::collections::BTreeMap<u64, Instant>,
    idle: Vec<Worker>,
    total: usize,
    generation: u64,
    stats: PythonWorkerStats,
}

#[derive(Default)]
pub(crate) struct PythonPool {
    state: Mutex<State>,
    changed: Condvar,
    telemetry: Arc<Mutex<Telemetry>>,
    next_request: AtomicU64,
}

impl PythonPool {
    pub fn stats(&self) -> PythonWorkerStats {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        PythonWorkerStats {
            resident: state.total,
            idle: state.idle.len(),
            active: state.total - state.idle.len(),
            queued: state.waiting.len(),
            oldest_queue_age_ms: state
                .waiting
                .values()
                .map(|start| start.elapsed().as_secs_f64() * 1000.0)
                .fold(0.0, f64::max),
            telemetry: python_telemetry::lock(&self.telemetry).snapshot(state.total),
            ..state.stats.clone()
        }
    }

    pub fn reset(&self) {
        let idle = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let idle = std::mem::take(&mut state.idle);
            state.stats.discarded += idle.len() as u64;
            state.stats.resets += 1;
            state.generation += 1;
            idle
        };
        let count = idle.len();
        drop(idle); // Keep resident slots reserved until processes are reaped.
        self.state.lock().unwrap_or_else(|e| e.into_inner()).total -= count;
        self.changed.notify_all();
    }

    /// Discards `worker`, which is no longer in `idle`. Its slot stays
    /// reserved until the process is reaped, outside the lock, and is then freed.
    fn retire<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        worker: Worker,
    ) -> MutexGuard<'a, State> {
        state.stats.discarded += 1;
        drop(state);
        drop(worker);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.total -= 1;
        self.changed.notify_all();
        state
    }

    pub fn acquire(
        &self,
        key: Key,
        code: &[u8],
        settings: Settings,
        deadline: Instant,
        job: crate::PythonJobTiming,
    ) -> Result<Lease<'_>> {
        if settings.capacity == 0 || settings.max_jobs == 0 || settings.max_age.is_zero() {
            return Err(crate::invalid(
                "Python pool and recycling limits must be positive",
            ));
        }
        let arrived = Instant::now();
        python_telemetry::lock(&self.telemetry).request(job.prepare_ms);
        let mut ticket = QueueTicket {
            pool: self,
            id: self.next_request.fetch_add(1, Ordering::Relaxed),
            queued: false,
        };
        let mut state = self.state.lock().map_err(|_| Error::Poisoned)?;
        loop {
            // Age/job limits are checked even when the artifact matches.
            if let Some(index) = state
                .idle
                .iter()
                .position(|worker| worker.expired(settings))
            {
                let worker = state.idle.swap_remove(index);
                state = self.retire(state, worker);
                continue;
            }
            if let Some(index) = state.idle.iter().position(|worker| worker.key == key) {
                let worker = state.idle.swap_remove(index);
                state.stats.reused += 1;
                state.stats.peak_active =
                    state.stats.peak_active.max(state.total - state.idle.len());
                ticket.release(&mut state);
                let mut job = job;
                job.queue_wait_ms = arrived.elapsed().as_secs_f64() * 1000.0;
                python_telemetry::lock(&self.telemetry).waited(job.queue_wait_ms);
                python_telemetry::lock(&self.telemetry).busy(worker.pid);
                return Ok(Lease {
                    pool: self,
                    worker: Some(worker),
                    healthy: false,
                    settings,
                    generation: state.generation,
                    job,
                    running: Instant::now(),
                });
            }
            if state.total >= settings.capacity && !state.idle.is_empty() {
                // A global resident bound, not a separate unbounded pool per artifact.
                let worker = state.idle.remove(0);
                state = self.retire(state, worker);
                continue;
            }
            if state.total < settings.capacity {
                state.total += 1; // Reserve before spawning outside the lock.
                state.stats.peak_active =
                    state.stats.peak_active.max(state.total - state.idle.len());
                let generation = state.generation;
                ticket.release(&mut state);
                let mut job = job;
                job.queue_wait_ms = arrived.elapsed().as_secs_f64() * 1000.0;
                job.cold_worker = true;
                python_telemetry::lock(&self.telemetry).waited(job.queue_wait_ms);
                drop(state);
                let cold_started = Instant::now();
                let worker = Worker::spawn(
                    key,
                    code,
                    settings.max_output_bytes,
                    deadline,
                    self.telemetry.clone(),
                );
                job.cold_start_ms = cold_started.elapsed().as_secs_f64() * 1000.0;
                python_telemetry::lock(&self.telemetry).startup(
                    worker.as_ref().ok().map(|w| w.pid),
                    job.cold_start_ms,
                    worker.is_ok(),
                );
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                match worker {
                    Ok(worker) => {
                        state.stats.spawned += 1;
                        python_telemetry::lock(&self.telemetry).busy(worker.pid);
                        return Ok(Lease {
                            pool: self,
                            worker: Some(worker),
                            healthy: false,
                            settings,
                            generation,
                            job,
                            running: Instant::now(),
                        });
                    }
                    Err(error) => {
                        state.total -= 1;
                        state.stats.failures += 1;
                        self.changed.notify_all();
                        return Err(error);
                    }
                }
            }
            if !ticket.queued {
                state.waiting.insert(ticket.id, arrived);
                ticket.queued = true;
                state.stats.peak_queued = state.stats.peak_queued.max(state.waiting.len());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                state.stats.queue_timeouts += 1;
                python_telemetry::lock(&self.telemetry)
                    .waited(arrived.elapsed().as_secs_f64() * 1000.0);
                return Err(Error::Execution(
                    "worker timeout waiting for pool lease".into(),
                ));
            }
            state = self
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| Error::Poisoned)?
                .0;
        }
    }
}

struct QueueTicket<'a> {
    pool: &'a PythonPool,
    id: u64,
    queued: bool,
}
impl QueueTicket<'_> {
    fn release(&mut self, state: &mut State) {
        state.waiting.remove(&self.id);
        self.queued = false;
    }
}
impl Drop for QueueTicket<'_> {
    fn drop(&mut self) {
        if self.queued {
            self.pool
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .waiting
                .remove(&self.id);
        }
    }
}

pub(crate) struct Lease<'a> {
    pool: &'a PythonPool,
    worker: Option<Worker>,
    healthy: bool,
    settings: Settings,
    generation: u64,
    job: crate::PythonJobTiming,
    running: Instant,
}

impl Lease<'_> {
    pub fn run(
        &mut self,
        directory: &Path,
        entrypoint: &str,
        groups: usize,
        deadline: Instant,
    ) -> Result<()> {
        let worker = self.worker.as_mut().expect("leased worker");
        worker.jobs += 1;
        let request = serde_json::json!({
            "protocol": PROTOCOL, "id": worker.jobs, "directory": directory,
            "entrypoint": entrypoint, "groups": groups,
        });
        let mut frame = serde_json::to_vec(&request)?;
        if frame.len() as u64 >= MAX_FRAME {
            return Err(crate::invalid("worker control frame too large"));
        }
        frame.push(b'\n');
        let started = Instant::now();
        worker
            .stdin
            .as_mut()
            .expect("worker stdin")
            .write_all(&frame)?;
        let response = worker.response(directory, self.settings.max_output_bytes, deadline)?;
        self.job.worker_roundtrip_ms = started.elapsed().as_secs_f64() * 1000.0;
        if response.protocol != PROTOCOL || response.id != Some(worker.jobs) {
            return Err(Error::Execution(
                "worker reply identity/protocol mismatch".into(),
            ));
        }
        if response.kind != "finished" {
            return Err(worker.log_error(directory, "Python function failed"));
        }
        self.job.function_ms = response.function_ns.map(|ns| ns as f64 / 1_000_000.0);
        Ok(())
    }

    /// Only called after native result decoding and port validation succeed.
    pub fn keep(&mut self) {
        self.healthy = true;
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let Some(worker) = self.worker.take() else {
            return;
        };
        self.job.execution_ms = self.running.elapsed().as_secs_f64() * 1000.0;
        self.job.service_ms = self.job.prepare_ms + self.job.execution_ms;
        self.job.total_ms = self.job.service_ms + self.job.queue_wait_ms + self.job.cold_start_ms;
        self.job.returned = self.healthy;
        python_telemetry::lock(&self.pool.telemetry).finished(worker.pid, self.job.clone());
        let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
        if self.healthy && self.generation == state.generation && !worker.expired(self.settings) {
            state.idle.push(worker);
        } else {
            if !self.healthy {
                state.stats.failures += 1;
            }
            drop(self.pool.retire(state, worker));
        }
        self.pool.changed.notify_all();
    }
}

#[derive(Deserialize)]
struct Response {
    protocol: u64,
    #[serde(rename = "type")]
    kind: String,
    id: Option<u64>,
    /// The interpreter's own process ID, sent with "ready".
    #[serde(default)]
    pid: Option<u32>,
    function_ns: Option<u64>,
}

struct Worker {
    key: Key,
    child: Child,
    /// The interpreter's process ID, which telemetry reports. It is the
    /// child's own except on Windows, where a virtual environment's
    /// python.exe is a launcher that runs the interpreter as its child, in a
    /// job object that kills it with the launcher.
    pid: u32,
    stdin: Option<ChildStdin>,
    replies: Option<mpsc::Receiver<std::result::Result<Response, String>>>,
    reader: Option<JoinHandle<()>>,
    directory: tempfile::TempDir,
    born: Instant,
    jobs: u64,
    telemetry: Arc<Mutex<Telemetry>>,
}

impl Worker {
    fn spawn(
        key: Key,
        code: &[u8],
        max_bytes: u64,
        deadline: Instant,
        telemetry: Arc<Mutex<Telemetry>>,
    ) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        fs::write(directory.path().join("function.py"), code)?;
        fs::write(
            directory.path().join("worker.py"),
            include_str!("../python/worker.py"),
        )?;
        let log = File::create(directory.path().join("worker.log"))?;
        let mut command = Command::new(&key.python);
        command
            .arg(directory.path().join("worker.py"))
            .arg("--pool")
            .arg(directory.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log);
        limit_threads(&mut command);
        limit_address_space(&mut command, key.max_address_space)?;
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child = command.spawn()?;
        python_telemetry::lock(&telemetry).starting(child.id(), key.digest.clone());
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("piped stdout");
        let (sender, receiver) = mpsc::sync_channel(1);
        let reader = thread::Builder::new()
            .name("escapement-python-replies".into())
            .spawn(move || {
                let mut reader = BufReader::new(stdout);
                loop {
                    let mut frame = Vec::new();
                    let message = match reader
                        .by_ref()
                        .take(MAX_FRAME + 1)
                        .read_until(b'\n', &mut frame)
                    {
                        Ok(0) => Err("worker control channel closed".into()),
                        Ok(_) if frame.len() as u64 > MAX_FRAME || frame.last() != Some(&b'\n') => {
                            Err("worker control frame too large or incomplete".into())
                        }
                        Ok(_) => serde_json::from_slice(&frame)
                            .map_err(|e| format!("invalid worker reply: {e}")),
                        Err(error) => Err(error.to_string()),
                    };
                    let failed = message.is_err();
                    if sender.send(message).is_err() || failed {
                        break;
                    }
                }
            });
        let reader = match reader {
            Ok(reader) => reader,
            Err(error) => {
                python_telemetry::lock(&telemetry).remove(child.id());
                terminate(&mut child);
                return Err(error.into());
            }
        };
        let mut worker = Self {
            key,
            pid: child.id(),
            child,
            stdin,
            replies: Some(receiver),
            reader: Some(reader),
            directory,
            born: Instant::now(),
            jobs: 0,
            telemetry,
        };
        let root = worker.directory.path().to_path_buf();
        let ready = worker.response(&root, max_bytes, deadline)?;
        if ready.protocol != PROTOCOL || ready.kind != "ready" || ready.id.is_some() {
            return Err(Error::Execution("invalid worker handshake".into()));
        }
        if let Some(pid) = ready.pid.filter(|&pid| pid != worker.pid) {
            python_telemetry::lock(&worker.telemetry).rename(worker.pid, pid);
            worker.pid = pid;
        }
        Ok(worker)
    }

    fn expired(&self, settings: Settings) -> bool {
        self.jobs >= settings.max_jobs || self.born.elapsed() >= settings.max_age
    }

    fn log_error(&self, directory: &Path, message: &str) -> Error {
        let mut log = String::new();
        if let Ok(file) = File::open(directory.join("worker.log")) {
            let _ = file.take(4000).read_to_string(&mut log);
        }
        Error::Execution(format!("{message}: {log}"))
    }

    fn response(
        &mut self,
        directory: &Path,
        max_bytes: u64,
        deadline: Instant,
    ) -> Result<Response> {
        loop {
            if oversized(directory, max_bytes) || oversized(self.directory.path(), max_bytes) {
                return Err(Error::Execution("worker output byte limit".into()));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Execution("worker timeout".into()));
            }
            match self
                .replies
                .as_ref()
                .expect("worker replies")
                .recv_timeout(remaining.min(Duration::from_millis(5)))
            {
                Ok(Ok(response)) => {
                    if oversized(directory, max_bytes) {
                        return Err(Error::Execution("worker output byte limit".into()));
                    }
                    return Ok(response);
                }
                Ok(Err(message)) => return Err(self.log_error(directory, &message)),
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(self.log_error(directory, "worker control channel closed"));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        python_telemetry::lock(&self.telemetry).remove(self.pid);
        terminate(&mut self.child);
        drop(self.stdin.take());
        drop(self.replies.take()); // Release a reader blocked on the bounded channel.
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

pub(crate) fn limit_address_space(command: &mut Command, bytes: Option<u64>) -> Result<()> {
    const KEY: &str = "ESCAPEMENT_WORKER_ADDRESS_SPACE";
    match bytes {
        Some(bytes) if bytes > 0 && cfg!(target_os = "linux") => {
            command.env(KEY, bytes.to_string());
        }
        Some(_) => {
            return Err(crate::invalid(
                "worker address-space limit requires Linux and a positive byte count",
            ));
        }
        None => {
            command.env_remove(KEY);
        }
    }
    Ok(())
}

/// Keeps a worker's numeric libraries to one thread, since the pool and the
/// scheduler already run workers in parallel.
pub(crate) fn limit_threads(command: &mut Command) {
    for variable in [
        "POLARS_MAX_THREADS",
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
    ] {
        command.env(variable, "1");
    }
}

pub(crate) fn oversized(directory: &Path, max_bytes: u64) -> bool {
    fs::read_dir(directory).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            (name.starts_with("output") || name == "ports.json" || name == "worker.log")
                && entry.metadata().is_ok_and(|m| m.len() > max_bytes)
        })
    })
}

fn terminate(child: &mut Child) {
    #[cfg(unix)]
    {
        // Each worker starts its own process group. Do not reap it before this
        // point: keeping its PID reserved prevents signaling a reused group ID.
        // Forked children may hold the protocol descriptor open after the parent
        // exits; kill the group before joining the reply reader.
        unsafe {
            libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL);
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_timeout_removes_waiter_without_claiming_a_worker_job() {
        let pool = PythonPool::default();
        // Model a reserved slot whose worker is still initializing elsewhere.
        pool.state.lock().unwrap().total = 1;
        let result = pool.acquire(
            Key {
                python: PathBuf::from("unused"),
                digest: "unused".into(),
                max_address_space: None,
            },
            b"",
            Settings {
                capacity: 1,
                max_jobs: 10,
                max_age: Duration::from_secs(60),
                max_output_bytes: 4096,
            },
            Instant::now() + Duration::from_millis(10),
            crate::PythonJobTiming::default(),
        );
        assert!(
            matches!(result, Err(Error::Execution(message)) if message.contains("waiting for pool lease"))
        );
        let stats = pool.stats();
        assert_eq!(
            (stats.queued, stats.peak_queued, stats.queue_timeouts),
            (0, 1, 1)
        );
        assert_eq!(stats.oldest_queue_age_ms, 0.0);
        assert_eq!(stats.telemetry.lease_requests, 1);
        assert_eq!(stats.telemetry.queue_wait.count, 1);
        assert_eq!(stats.telemetry.total.count, 0);
        assert_eq!(
            stats.telemetry.returned_jobs + stats.telemetry.failed_jobs,
            0
        );
        assert!(!stats.telemetry.rss_complete);
    }
}
