//! Bounded, synchronous leases over persistent trusted Python processes.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{Condvar, Mutex, mpsc},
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
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Key {
    pub python: PathBuf,
    pub digest: String,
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
    idle: Vec<Worker>,
    total: usize,
    generation: u64,
    stats: PythonWorkerStats,
}

#[derive(Default)]
pub(crate) struct PythonPool {
    state: Mutex<State>,
    changed: Condvar,
}

impl PythonPool {
    pub fn stats(&self) -> PythonWorkerStats {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        PythonWorkerStats {
            resident: state.total,
            idle: state.idle.len(),
            active: state.total - state.idle.len(),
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

    pub fn acquire(
        &self,
        key: Key,
        code: &[u8],
        settings: Settings,
        deadline: Instant,
    ) -> Result<Lease<'_>> {
        if settings.capacity == 0 || settings.max_jobs == 0 || settings.max_age.is_zero() {
            return Err(crate::invalid(
                "Python pool and recycling limits must be positive",
            ));
        }
        let mut state = self.state.lock().map_err(|_| Error::Poisoned)?;
        loop {
            // Age/job limits are checked even when the artifact matches.
            if let Some(index) = state
                .idle
                .iter()
                .position(|worker| worker.expired(settings))
            {
                let worker = state.idle.swap_remove(index);
                state.stats.discarded += 1;
                drop(state);
                drop(worker);
                state = self.state.lock().map_err(|_| Error::Poisoned)?;
                state.total -= 1;
                self.changed.notify_all();
                continue;
            }
            if let Some(index) = state.idle.iter().position(|worker| worker.key == key) {
                let worker = state.idle.swap_remove(index);
                state.stats.reused += 1;
                state.stats.peak_active =
                    state.stats.peak_active.max(state.total - state.idle.len());
                return Ok(Lease {
                    pool: self,
                    worker: Some(worker),
                    healthy: false,
                    settings,
                    generation: state.generation,
                });
            }
            if state.total >= settings.capacity && !state.idle.is_empty() {
                // A global resident bound, not a separate unbounded pool per artifact.
                let worker = state.idle.remove(0);
                state.stats.discarded += 1;
                drop(state);
                drop(worker);
                state = self.state.lock().map_err(|_| Error::Poisoned)?;
                state.total -= 1;
                self.changed.notify_all();
                continue;
            }
            if state.total < settings.capacity {
                state.total += 1; // Reserve before spawning outside the lock.
                state.stats.peak_active =
                    state.stats.peak_active.max(state.total - state.idle.len());
                let generation = state.generation;
                drop(state);
                let worker = Worker::spawn(key, code, settings.max_output_bytes, deadline);
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                match worker {
                    Ok(worker) => {
                        state.stats.spawned += 1;
                        return Ok(Lease {
                            pool: self,
                            worker: Some(worker),
                            healthy: false,
                            settings,
                            generation,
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
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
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

pub(crate) struct Lease<'a> {
    pool: &'a PythonPool,
    worker: Option<Worker>,
    healthy: bool,
    settings: Settings,
    generation: u64,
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
        worker
            .stdin
            .as_mut()
            .expect("worker stdin")
            .write_all(&frame)?;
        let response = worker.response(directory, self.settings.max_output_bytes, deadline)?;
        if response.protocol != PROTOCOL || response.id != Some(worker.jobs) {
            return Err(Error::Execution(
                "worker reply identity/protocol mismatch".into(),
            ));
        }
        if response.kind != "finished" {
            return Err(worker.log_error(directory, "Python function failed"));
        }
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
        let mut state = self.pool.state.lock().unwrap_or_else(|e| e.into_inner());
        if self.healthy && self.generation == state.generation && !worker.expired(self.settings) {
            state.idle.push(worker);
        } else {
            state.stats.discarded += 1;
            if !self.healthy {
                state.stats.failures += 1;
            }
            drop(state);
            drop(worker);
            self.pool
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .total -= 1;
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
}

struct Worker {
    key: Key,
    child: Child,
    stdin: Option<ChildStdin>,
    replies: Option<mpsc::Receiver<std::result::Result<Response, String>>>,
    reader: Option<JoinHandle<()>>,
    directory: tempfile::TempDir,
    born: Instant,
    jobs: u64,
}

impl Worker {
    fn spawn(key: Key, code: &[u8], max_bytes: u64, deadline: Instant) -> Result<Self> {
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
            .env("POLARS_MAX_THREADS", "1")
            .env("OMP_NUM_THREADS", "1")
            .env("OPENBLAS_NUM_THREADS", "1")
            .env("MKL_NUM_THREADS", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child = command.spawn()?;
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
                terminate(&mut child);
                return Err(error.into());
            }
        };
        let mut worker = Self {
            key,
            child,
            stdin,
            replies: Some(receiver),
            reader: Some(reader),
            directory,
            born: Instant::now(),
            jobs: 0,
        };
        let root = worker.directory.path().to_path_buf();
        let ready = worker.response(&root, max_bytes, deadline)?;
        if ready.protocol != PROTOCOL || ready.kind != "ready" || ready.id.is_some() {
            return Err(Error::Execution("invalid worker handshake".into()));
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
        terminate(&mut self.child);
        drop(self.stdin.take());
        drop(self.replies.take()); // Release a reader blocked on the bounded channel.
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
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
