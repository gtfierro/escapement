//! A pool of generic Python workers.
//!
//! Any worker can run any function. The pool reads each module's source
//! once and keeps the bytes under (module, digest), and workers load
//! modules from those bytes, never from disk: editing a file changes
//! nothing that runs until [`Pool::reload`] reads it again and a plan
//! naming the new digest is activated.

use crate::exec::run::Prepared;
use crate::exec::wire::{self, Message, PROTOCOL, ReadError};
use crate::exec::{Attempt, Error, Executor, Failure, FailureKind, Outcome, Result, Run};
use crate::plan::Mode;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

const WORKER: &str = include_str!("../../python/worker.py");

/// How long a discarded worker's output may take to arrive once it is
/// killed.
const LOG_GRACE: Duration = Duration::from_millis(500);

/// Where a pool finds a version of a module that it does not hold, in
/// place of the module's file.
pub trait Source: Send + Sync {
    /// The version of `module` at `digest`, or `None` if there is none. An
    /// error means it cannot be looked for now: the run fails as one that
    /// cannot be attempted.
    fn version(&self, module: &str, digest: &str) -> std::result::Result<Option<Held>, String>;
}

/// One version of a module, as a [`Source`] gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    /// The file it was read from, which the module sees as `__file__`.
    pub file: PathBuf,
    /// Whether it is a package, read from its `__init__.py`.
    pub package: bool,
    /// Its source.
    pub bytes: Vec<u8>,
}

/// A [`Source`] in [`Settings`].
#[derive(Clone)]
pub struct Sourced(pub Arc<dyn Source>);

impl std::fmt::Debug for Sourced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Sourced(..)")
    }
}

/// How a pool runs its workers.
#[derive(Clone, Debug)]
pub struct Settings {
    /// The Python interpreter.
    pub python: PathBuf,
    /// Directories put before the environment's `PYTHONPATH` for workers,
    /// where modules are found.
    pub path: Vec<PathBuf>,
    /// Workers, at most.
    pub workers: usize,
    /// A worker is retired after this many runs.
    pub max_runs: u64,
    /// A worker is retired at this age.
    pub max_age: Duration,
    /// Address-space ceiling per worker, in bytes. Linux only.
    pub memory: Option<u64>,
    /// How long a worker may take to start, to `ready`.
    pub start_allowance: Duration,
    /// A run's time allowance is `run_allowance + window_allowance ×
    /// windows`. Reading or checking a module is allowed `run_allowance`.
    pub run_allowance: Duration,
    /// See `run_allowance`.
    pub window_allowance: Duration,
    /// The most a worker may send in one message.
    pub max_output_bytes: u64,
    /// The most of what a run printed that is kept for its failure
    /// messages.
    pub max_log_bytes: usize,
    /// How long a run waits for a free worker.
    pub queue_wait: Duration,
    /// Where a version of a module the pool does not hold comes from: with
    /// `None`, its file, read through a worker. A module in a package still
    /// imports its parent packages from `path`.
    pub source: Option<Sourced>,
}

impl Settings {
    /// The defaults, with `python`: as many workers as the machine has
    /// threads, retired after 1,000 runs or an hour, no memory ceiling, 30
    /// seconds to start, 30 seconds a run and 10 milliseconds a window, 256 MiB of output, 64 KiB
    /// of printed output, a minute's wait for a worker, and modules read from
    /// their files.
    pub fn new(python: impl Into<PathBuf>) -> Self {
        Self {
            python: python.into(),
            path: Vec::new(),
            workers: thread::available_parallelism().map_or(1, usize::from),
            max_runs: 1000,
            max_age: Duration::from_secs(3600),
            memory: None,
            start_allowance: Duration::from_secs(30),
            run_allowance: Duration::from_secs(30),
            window_allowance: Duration::from_millis(10),
            max_output_bytes: 256 << 20,
            max_log_bytes: 64 << 10,
            queue_wait: Duration::from_secs(60),
            source: None,
        }
    }
}

/// A module the pool found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    /// Its source file.
    pub file: PathBuf,
    /// The lowercase hex SHA-256 of the file's bytes.
    pub digest: String,
}

/// A module whose file changed, as [`Pool::reload`] found it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reloaded {
    /// The module.
    pub module: String,
    /// Its source file.
    pub file: PathBuf,
    /// The digest `resolve` returned before.
    pub old: String,
    /// The digest it returns now; `None` when the module can no longer be
    /// found, and `resolve` keeps returning the old one.
    pub new: Option<String>,
}

/// Why a worker was retired while healthy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Retired {
    /// It reached `max_runs`.
    Runs,
    /// It reached `max_age`.
    Age,
    /// It held another version of a module a run needed, and the pool was
    /// full.
    Version,
}

/// What a pool has done.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stats {
    /// Workers started.
    pub started: u64,
    /// Times an idle worker was taken for a run or a lookup.
    pub reused: u64,
    /// Healthy workers retired, by reason.
    pub retired: BTreeMap<Retired, u64>,
    /// Workers killed after a failure.
    pub discarded: u64,
    /// Runs evaluated.
    pub runs: u64,
    /// Failures, by kind: one for a run that failed whole, and one for
    /// each instance that failed otherwise.
    pub failures: BTreeMap<FailureKind, u64>,
    /// Runs and lookups that had to wait for a worker.
    pub waits: u64,
    /// How long they waited, in all.
    pub waited: Duration,
    /// Waits that ran out.
    pub wait_timeouts: u64,
    /// Waiting now.
    pub waiting: usize,
    /// Modules and contexts sent to workers.
    pub modules_sent: u64,
    /// See `modules_sent`.
    pub contexts_sent: u64,
    /// Workers alive now, busy or idle.
    pub live: usize,
}

#[derive(Clone, Debug)]
struct Version {
    file: PathBuf,
    package: bool,
    bytes: Arc<[u8]>,
}

/// Every version of a module the pool holds, and the one `resolve`
/// returns. The bytes come from the module's file, read through a worker,
/// or from the pool's [`Source`].
#[derive(Default)]
struct Module {
    current: String,
    versions: BTreeMap<String, Version>,
}

impl Module {
    /// Holds `version` at `digest`, the current one if it is the first; a
    /// version already held is kept. The version held.
    fn insert(&mut self, digest: &str, version: Version) -> &Version {
        if self.versions.is_empty() {
            self.current = digest.to_owned();
        }
        self.versions.entry(digest.to_owned()).or_insert(version)
    }
}

struct State {
    idle: Vec<Worker>,
    live: usize,
    modules: BTreeMap<String, Module>,
    stats: Stats,
}

/// A bounded pool of Python workers. An [`Executor`].
pub struct Pool {
    settings: Settings,
    script: PathBuf,
    _directory: tempfile::TempDir,
    state: Mutex<State>,
    freed: Condvar,
}

/// What a worker is asked to load or run, so that the pool can pick a
/// worker that already holds it.
#[derive(Clone, Copy)]
struct Want<'a> {
    module: &'a str,
    digest: &'a str,
    context: Option<&'a str>,
}

impl Pool {
    /// A pool with no workers yet. Refuses zero workers, allowances or
    /// output limit, a memory ceiling off Linux, and an interpreter that
    /// does not exist.
    pub fn new(settings: Settings) -> Result<Self> {
        let refuse = |m: &str| Err(Error::Invalid(m.into()));
        if settings.workers == 0 {
            return refuse("a pool needs at least one worker");
        }
        if settings.start_allowance.is_zero()
            || settings.run_allowance.is_zero()
            || settings.window_allowance.is_zero()
        {
            return refuse("a run's allowances must be more than zero");
        }
        if settings.max_output_bytes == 0 || settings.max_runs == 0 {
            return refuse("the output limit and max_runs must be more than zero");
        }
        if settings.memory.is_some() && !cfg!(target_os = "linux") {
            return refuse("a memory ceiling is only enforced on Linux");
        }
        if settings.memory == Some(0) {
            return refuse("a memory ceiling must be more than zero");
        }
        if !settings.python.is_file() {
            return Err(Error::Invalid(format!(
                "no Python interpreter at {}",
                settings.python.display()
            )));
        }
        let directory = tempfile::Builder::new()
            .prefix("escapement-workers-")
            .tempdir()
            .map_err(|e| Error::Worker(format!("could not make the worker directory: {e}")))?;
        let script = directory.path().join("escapement_worker.py");
        std::fs::write(&script, WORKER)
            .map_err(|e| Error::Worker(format!("could not write the worker: {e}")))?;
        Ok(Self {
            settings,
            script,
            _directory: directory,
            state: Mutex::new(State {
                idle: Vec::new(),
                live: 0,
                modules: BTreeMap::new(),
                stats: Stats::default(),
            }),
            freed: Condvar::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// What the pool has done, and holds now.
    pub fn stats(&self) -> Stats {
        let state = self.lock();
        Stats {
            live: state.live,
            ..state.stats.clone()
        }
    }

    /// The process ids of the workers alive and idle now.
    pub fn pids(&self) -> Vec<u32> {
        self.lock().idle.iter().map(|w| w.pid).collect()
    }

    /// The digest of `module` as the pool holds it, reading its file only
    /// if the pool holds no version of it yet, for a caller filling in a
    /// plan's digests. The module is loaded in a worker to check that it
    /// imports and has the attribute `name`.
    pub fn resolve(&self, module: &str, name: &str) -> Result<Resolved> {
        let current = {
            let state = self.lock();
            state.modules.get(module).map(|m| {
                let v = &m.versions[&m.current];
                (m.current.clone(), v.clone())
            })
        };
        let (digest, version) = match current {
            Some(found) => found,
            None => {
                let found = self
                    .read(&[(module, None)])?
                    .remove(module)
                    .expect("asked for");
                let (digest, version) = found.map_err(Error::Module)?;
                let version = version.expect("read with no version held");
                let mut state = self.lock();
                let m = state.modules.entry(module.to_owned()).or_default();
                let v = m.insert(&digest, version).clone();
                (digest, v)
            }
        };
        let want = Want {
            module,
            digest: &digest,
            context: None,
        };
        let mut worker = self.lease(Some(want))?;
        let deadline = Instant::now() + self.settings.run_allowance;
        let checked = (|| {
            self.send_module(&mut worker, module, &digest, &version)?;
            let header = json!({"type": "check", "module": module, "digest": digest, "name": name});
            worker.send(header, &[])?;
            worker.receive(deadline)
        })();
        match checked {
            Ok(reply) if reply.kind() == "checked" && reply.header["error"].is_null() => {
                self.give_back(worker, true);
                Ok(Resolved {
                    file: version.file.clone(),
                    digest,
                })
            }
            Ok(reply) => {
                let error = reply.header["error"].as_str().unwrap_or("a broken reply");
                let error = format!("{module}:{name}: {error}");
                self.give_back(worker, false);
                Err(Error::Module(error))
            }
            Err(failure) => {
                let message = worker.discard(failure.message, self.settings.max_log_bytes);
                self.give_back(worker, false);
                Err(Error::Module(format!("{module}:{name}: {message}")))
            }
        }
    }

    /// Reads every module the pool holds from disk again, keeps the new
    /// versions beside the old, and returns the modules whose digest
    /// changed or that can no longer be found, by module. Afterwards
    /// `resolve` returns the new digests. Runs are unaffected: each names
    /// the digest it runs.
    pub fn reload(&self) -> Result<Vec<Reloaded>> {
        let held: Vec<(String, String, PathBuf)> = self
            .lock()
            .modules
            .iter()
            .map(|(name, m)| {
                (
                    name.clone(),
                    m.current.clone(),
                    m.versions[&m.current].file.clone(),
                )
            })
            .collect();
        if held.is_empty() {
            return Ok(Vec::new());
        }
        let asked: Vec<(&str, Option<&str>)> = held
            .iter()
            .map(|(m, d, _)| (m.as_str(), Some(d.as_str())))
            .collect();
        let mut found = self.read(&asked)?;
        let mut changed = Vec::new();
        let mut state = self.lock();
        for (module, old, file) in held {
            match found.remove(&module).expect("asked for") {
                Ok((digest, _)) if digest == old => {}
                Ok((digest, version)) => {
                    let version = version.expect("a changed module's bytes");
                    let m = state.modules.get_mut(&module).expect("held");
                    let file = version.file.clone();
                    m.versions.entry(digest.clone()).or_insert(version);
                    m.current = digest.clone();
                    changed.push(Reloaded {
                        module,
                        file,
                        old,
                        new: Some(digest),
                    });
                }
                Err(_) => changed.push(Reloaded {
                    module,
                    file,
                    old,
                    new: None,
                }),
            }
        }
        Ok(changed)
    }

    /// Reads modules' files through a worker: each module's digest, and its
    /// bytes unless the digest is the one given. A module that cannot be
    /// found is an `Err` with the reason.
    #[allow(clippy::type_complexity)]
    fn read(
        &self,
        modules: &[(&str, Option<&str>)],
    ) -> Result<BTreeMap<String, std::result::Result<(String, Option<Version>), String>>> {
        let mut worker = self.lease(None)?;
        let deadline = Instant::now() + self.settings.run_allowance;
        let asked: Vec<_> = modules
            .iter()
            .map(|(m, have)| json!({"module": m, "have": have}))
            .collect();
        let reply = worker
            .send(json!({"type": "resolve", "modules": asked}), &[])
            .and_then(|()| worker.receive(deadline));
        let reply = match reply {
            Ok(reply) if reply.kind() == "resolved" => reply,
            Ok(reply) => {
                let message = format!("a {:?} reply to resolve", reply.kind());
                let message = worker.discard(message, self.settings.max_log_bytes);
                self.give_back(worker, false);
                return Err(Error::Worker(message));
            }
            Err(failure) => {
                let message = worker.discard(failure.message, self.settings.max_log_bytes);
                self.give_back(worker, false);
                return Err(Error::Worker(message));
            }
        };
        self.give_back(worker, true);
        let broken = || Error::Worker("a malformed reply to resolve".into());
        let entries = reply.header["modules"].as_array().ok_or_else(broken)?;
        let mut payloads = reply.payloads.into_iter();
        let mut found = BTreeMap::new();
        for ((module, _), entry) in modules.iter().zip(entries) {
            let result = match entry["error"].as_str() {
                Some(error) => Err(error.to_owned()),
                None => {
                    let digest = entry["digest"].as_str().ok_or_else(broken)?.to_owned();
                    let version = if entry["sent"].as_bool() == Some(true) {
                        Some(Version {
                            file: PathBuf::from(entry["file"].as_str().ok_or_else(broken)?),
                            package: entry["package"].as_bool().ok_or_else(broken)?,
                            bytes: payloads.next().ok_or_else(broken)?.into(),
                        })
                    } else {
                        None
                    };
                    Ok((digest, version))
                }
            };
            found.insert((*module).to_owned(), result);
        }
        if found.len() != modules.len() {
            return Err(broken());
        }
        Ok(found)
    }

    /// The version of `module` at `digest`, reading the file if the pool
    /// holds no such version, or the `Load` failure if it cannot be had.
    fn version(&self, module: &str, digest: &str) -> Result<std::result::Result<Version, Failure>> {
        if let Some(v) = self
            .lock()
            .modules
            .get(module)
            .and_then(|m| m.versions.get(digest))
        {
            return Ok(Ok(v.clone()));
        }
        if let Some(Sourced(source)) = &self.settings.source {
            let Some(held) = source.version(module, digest).map_err(Error::Worker)? else {
                return Ok(Err(Failure::new(
                    FailureKind::Load,
                    format!("no version of {module} at digest {digest} is stored"),
                )));
            };
            let version = Version {
                file: held.file,
                package: held.package,
                bytes: held.bytes.into(),
            };
            let mut state = self.lock();
            let m = state.modules.entry(module.to_owned()).or_default();
            return Ok(Ok(m.insert(digest, version).clone()));
        }
        let found = self
            .read(&[(module, None)])?
            .remove(module)
            .expect("asked for");
        let (read, version) = match found {
            Ok(found) => found,
            Err(error) => return Ok(Err(Failure::new(FailureKind::Load, error))),
        };
        let version = version.expect("read with no version held");
        let mut state = self.lock();
        let m = state.modules.entry(module.to_owned()).or_default();
        m.insert(&read, version.clone());
        Ok(if read == digest {
            Ok(version)
        } else {
            Err(Failure::new(
                FailureKind::Load,
                format!(
                    "the file of {module}, {}, has changed since the plan named it: its digest is {read}, the plan's {digest}",
                    version.file.display()
                ),
            ))
        })
    }

    /// An idle worker, the best for `want`; or a new one; or one freed
    /// within `queue_wait`.
    fn lease(&self, want: Option<Want>) -> Result<Worker> {
        let started = Instant::now();
        let deadline = started + self.settings.queue_wait;
        let mut waited = false;
        let mut state = self.lock();
        loop {
            if let Some(i) = best(&state.idle, want) {
                let worker = state.idle.swap_remove(i);
                state.stats.reused += 1;
                if waited {
                    state.stats.waited += started.elapsed();
                }
                return Ok(worker);
            }
            let mut retired = None;
            if state.live >= self.settings.workers
                && let Some(i) = state.idle.iter().position(|w| conflicts(w, want))
            {
                retired = Some(state.idle.swap_remove(i));
                state.live -= 1;
                *state.stats.retired.entry(Retired::Version).or_default() += 1;
            }
            if state.live < self.settings.workers {
                state.live += 1;
                if waited {
                    state.stats.waited += started.elapsed();
                }
                drop(state);
                drop(retired);
                return self.start().inspect_err(|_| {
                    self.lock().live -= 1;
                    self.freed.notify_one();
                });
            }
            let now = Instant::now();
            if now >= deadline {
                state.stats.wait_timeouts += 1;
                state.stats.waited += started.elapsed();
                return Err(Error::Busy(self.settings.queue_wait));
            }
            if !waited {
                waited = true;
                state.stats.waits += 1;
            }
            state.stats.waiting += 1;
            state = self
                .freed
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
            state.stats.waiting -= 1;
        }
    }

    /// Takes a worker back: idle if it is healthy and young enough,
    /// otherwise gone.
    fn give_back(&self, worker: Worker, healthy: bool) {
        let mut state = self.lock();
        let retired = if !healthy {
            state.stats.discarded += 1;
            Some(worker)
        } else if worker.runs >= self.settings.max_runs {
            *state.stats.retired.entry(Retired::Runs).or_default() += 1;
            Some(worker)
        } else if worker.born.elapsed() >= self.settings.max_age {
            *state.stats.retired.entry(Retired::Age).or_default() += 1;
            Some(worker)
        } else {
            state.idle.push(worker);
            None
        };
        if retired.is_some() {
            state.live -= 1;
        }
        drop(state);
        self.freed.notify_one();
        drop(retired);
    }

    fn start(&self) -> Result<Worker> {
        let worker = Worker::start(&self.settings, &self.script)?;
        self.lock().stats.started += 1;
        Ok(worker)
    }

    fn send_module(
        &self,
        worker: &mut Worker,
        module: &str,
        digest: &str,
        version: &Version,
    ) -> std::result::Result<(), Failure> {
        if worker.modules.get(module).map(String::as_str) == Some(digest) {
            return Ok(());
        }
        let header = json!({
            "type": "module",
            "module": module,
            "digest": digest,
            "file": version.file.to_string_lossy(),
            "package": version.package,
        });
        worker.send(header, &[&version.bytes])?;
        worker.modules.insert(module.to_owned(), digest.to_owned());
        self.lock().stats.modules_sent += 1;
        Ok(())
    }

    fn attempt(
        &self,
        worker: &mut Worker,
        prepared: &Prepared,
        run: &Run,
        version: &Version,
    ) -> std::result::Result<Attempt, Failure> {
        let context = prepared.context;
        let function = &context.template().function;
        let encoded = wire::encode(prepared, &run.stored)
            .map_err(|e| Failure::new(FailureKind::Crashed, e.to_string()))?;
        let windows = u32::try_from(encoded.windows).unwrap_or(u32::MAX);
        let deadline = Instant::now()
            + self.settings.run_allowance
            + self.settings.window_allowance.saturating_mul(windows);
        worker.clear_log();
        self.send_module(worker, &function.module, &function.digest, version)?;
        if !worker.contexts.contains(context.digest()) {
            let header = json!({"type": "context", "digest": context.digest()});
            worker.send(header, &[context.json().as_bytes()])?;
            worker.contexts.insert(context.digest().to_owned());
            self.lock().stats.contexts_sent += 1;
        }
        let header = json!({
            "type": "run",
            "module": function.module,
            "digest": function.digest,
            "name": function.name,
            "mode": match function.mode {
                Mode::PerWindow => "per_window",
                Mode::Vectorized => "vectorized",
            },
            "context": context.digest(),
            "windows": encoded.windows,
        });
        let tables: Vec<&[u8]> = encoded.tables.iter().map(Vec::as_slice).collect();
        worker.send(header, &tables)?;
        worker.runs += 1;
        let reply = worker.receive(deadline)?;
        wire::decode(prepared, &reply).map_err(|e| {
            Failure::new(
                FailureKind::Crashed,
                format!("the worker broke the protocol: {e}"),
            )
        })
    }
}

impl Executor for Pool {
    fn evaluate(&self, run: &Run) -> Result<Attempt> {
        let prepared = Prepared::new(run)?;
        let context = prepared.context;
        let function = &context.template().function;
        let version = match self.version(&function.module, &function.digest)? {
            Ok(version) => version,
            Err(failure) => {
                self.count(&Attempt::Failed(failure.clone()));
                return Ok(Attempt::Failed(failure));
            }
        };
        let want = Want {
            module: &function.module,
            digest: &function.digest,
            context: Some(context.digest()),
        };
        let mut worker = self.lease(Some(want))?;
        let mut attempt = match self.attempt(&mut worker, &prepared, run, &version) {
            Ok(attempt) => attempt,
            Err(failure) => Attempt::Failed(failure),
        };
        let healthy = match &attempt {
            Attempt::Finished(result) => result
                .instances
                .values()
                .all(|o| matches!(o, Outcome::Done { .. })),
            Attempt::Failed(_) => false,
        };
        if !healthy {
            let log = worker.kill_and_log(self.settings.max_log_bytes);
            append_log(&mut attempt, &log);
        }
        self.give_back(worker, healthy);
        self.count(&attempt);
        Ok(attempt)
    }
}

impl Pool {
    fn count(&self, attempt: &Attempt) {
        let mut state = self.lock();
        state.stats.runs += 1;
        let mut add = |kind| *state.stats.failures.entry(kind).or_default() += 1;
        match attempt {
            Attempt::Failed(failure) => add(failure.kind),
            Attempt::Finished(result) => {
                for outcome in result.instances.values() {
                    if let Outcome::Failed { failure, .. } = outcome {
                        add(failure.kind);
                    }
                }
            }
        }
    }
}

fn append_log(attempt: &mut Attempt, log: &str) {
    if log.is_empty() {
        return;
    }
    let add = |failure: &mut Failure| {
        failure.message = format!("{}\n\nThe run printed:\n{log}", failure.message);
    };
    match attempt {
        Attempt::Failed(failure) => add(failure),
        Attempt::Finished(result) => {
            for outcome in result.instances.values_mut() {
                if let Outcome::Failed { failure, .. } = outcome {
                    add(failure);
                }
            }
        }
    }
}

/// How well an idle worker suits `want`: holding its module and context,
/// then its module, then not holding the module at all. `None` for a
/// worker that holds another version of the module.
fn score(worker: &Worker, want: Option<Want>) -> Option<u8> {
    let Some(want) = want else { return Some(1) };
    match worker.modules.get(want.module) {
        Some(d) if d != want.digest => None,
        Some(_) => Some(match want.context {
            Some(c) if worker.contexts.contains(c) => 3,
            _ => 2,
        }),
        None => Some(1),
    }
}

fn best(idle: &[Worker], want: Option<Want>) -> Option<usize> {
    // The most recently returned first among equals, so that the others
    // age and retire.
    (0..idle.len())
        .rev()
        .filter_map(|i| score(&idle[i], want).map(|s| (s, i)))
        .max_by_key(|(s, _)| *s)
        .map(|(_, i)| i)
}

fn conflicts(worker: &Worker, want: Option<Want>) -> bool {
    score(worker, want).is_none()
}

/// What a worker printed, up to a limit.
#[derive(Default)]
struct Log {
    kept: Vec<u8>,
    dropped: u64,
}

/// A worker process.
struct Worker {
    child: Child,
    /// The interpreter's process id, which on Windows may not be the
    /// child's: a virtual environment's `python.exe` is a launcher.
    pid: u32,
    stdin: Option<ChildStdin>,
    replies: Receiver<std::result::Result<Message, ReadError>>,
    log: Arc<Mutex<Log>>,
    log_closed: Receiver<()>,
    born: Instant,
    runs: u64,
    modules: BTreeMap<String, String>,
    contexts: BTreeSet<String>,
    killed: bool,
}

impl Worker {
    fn start(settings: &Settings, script: &std::path::Path) -> Result<Self> {
        let mut command = Command::new(&settings.python);
        command
            .arg(script)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("PYTHONUNBUFFERED", "1")
            .env("PYTHONDONTWRITEBYTECODE", "1");
        let mut path: Vec<OsString> = settings.path.iter().map(|p| p.clone().into()).collect();
        if let Some(existing) = std::env::var_os("PYTHONPATH") {
            path.extend(std::env::split_paths(&existing).map(Into::into));
        }
        if !path.is_empty() {
            let joined = std::env::join_paths(path)
                .map_err(|e| Error::Invalid(format!("a path that cannot be joined: {e}")))?;
            command.env("PYTHONPATH", joined);
        }
        for variable in [
            "POLARS_MAX_THREADS",
            "OMP_NUM_THREADS",
            "OPENBLAS_NUM_THREADS",
            "MKL_NUM_THREADS",
        ] {
            command.env(variable, "1");
        }
        match settings.memory {
            Some(bytes) => command.env("ESCAPEMENT_WORKER_MEMORY", bytes.to_string()),
            None => command.env_remove("ESCAPEMENT_WORKER_MEMORY"),
        };
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child = command
            .spawn()
            .map_err(|e| Error::Worker(format!("could not start Python: {e}")))?;
        let stdin = child.stdin.take();
        let mut stdout = child.stdout.take().expect("a piped stdout");
        let mut stderr = child.stderr.take().expect("a piped stderr");
        let limit = settings.max_output_bytes;
        let (send, replies) = mpsc::sync_channel(1);
        let log = Arc::new(Mutex::new(Log::default()));
        let (closed, log_closed) = mpsc::sync_channel(1);
        let spawned = thread::Builder::new()
            .name("escapement-worker-replies".into())
            .spawn(move || {
                loop {
                    let message = wire::read(&mut stdout, limit);
                    let done = message.is_err();
                    if send.send(message).is_err() || done {
                        break;
                    }
                }
            })
            .and_then(|_| {
                let log = log.clone();
                let max = settings.max_log_bytes;
                thread::Builder::new()
                    .name("escapement-worker-log".into())
                    .spawn(move || {
                        let mut chunk = [0u8; 8192];
                        while let Ok(n @ 1..) = stderr.read(&mut chunk) {
                            let mut log = log.lock().unwrap_or_else(|e| e.into_inner());
                            let room = max.saturating_sub(log.kept.len()).min(n);
                            log.kept.extend_from_slice(&chunk[..room]);
                            log.dropped += (n - room) as u64;
                        }
                        let _ = closed.send(());
                    })
            });
        let mut worker = Self {
            pid: child.id(),
            child,
            stdin,
            replies,
            log,
            log_closed,
            born: Instant::now(),
            runs: 0,
            modules: BTreeMap::new(),
            contexts: BTreeSet::new(),
            killed: false,
        };
        if let Err(e) = spawned {
            return Err(Error::Worker(format!("could not start a thread: {e}")));
        }
        let ready = worker.receive(Instant::now() + settings.start_allowance);
        let ready = match ready {
            Ok(ready) => ready,
            Err(failure) => {
                let message = worker.discard(failure.message, settings.max_log_bytes);
                return Err(Error::Worker(format!(
                    "the worker did not start: {message}"
                )));
            }
        };
        let protocol = ready.header["protocol"].as_u64();
        if ready.kind() != "ready" || protocol != Some(PROTOCOL) {
            return Err(Error::Worker(format!(
                "the worker speaks protocol {protocol:?}, not {PROTOCOL}"
            )));
        }
        if let Some(pid) = ready.header["pid"].as_u64() {
            worker.pid = pid as u32;
        }
        Ok(worker)
    }

    fn send(
        &mut self,
        header: serde_json::Value,
        payloads: &[&[u8]],
    ) -> std::result::Result<(), Failure> {
        let stdin = self.stdin.as_mut().expect("an open stdin");
        wire::write(stdin, header, payloads).map_err(|e| {
            Failure::new(
                FailureKind::Crashed,
                format!("the worker stopped reading: {e}"),
            )
        })
    }

    fn receive(&mut self, deadline: Instant) -> std::result::Result<Message, Failure> {
        let wait = deadline.saturating_duration_since(Instant::now());
        match self.replies.recv_timeout(wait) {
            Ok(Ok(message)) => Ok(message),
            Ok(Err(ReadError::Limit(n))) => Err(Failure::new(
                FailureKind::OutputLimit,
                format!("the worker sent a message of {n} bytes, more than the limit"),
            )),
            Ok(Err(ReadError::Malformed(e))) => Err(Failure::new(
                FailureKind::Crashed,
                format!("the worker broke the protocol: {e}"),
            )),
            Ok(Err(ReadError::Closed)) | Err(RecvTimeoutError::Disconnected) => {
                let status = self.exit_status();
                Err(Failure::new(
                    FailureKind::Crashed,
                    format!("the worker exited{status}"),
                ))
            }
            Err(RecvTimeoutError::Timeout) => Err(Failure::new(
                FailureKind::TimedOut,
                "the run took longer than its allowance",
            )),
        }
    }

    /// How the process ended, if it did, for a message.
    fn exit_status(&mut self) -> String {
        // The reply pipe can close a moment before the process is gone.
        for _ in 0..50 {
            if let Ok(Some(status)) = self.child.try_wait() {
                return format!(" ({status})");
            }
            thread::sleep(Duration::from_millis(2));
        }
        String::new()
    }

    fn clear_log(&self) {
        *self.log.lock().unwrap_or_else(|e| e.into_inner()) = Log::default();
    }

    /// Kills the worker and returns what it printed since the log was last
    /// cleared.
    fn kill_and_log(&mut self, limit: usize) -> String {
        self.kill();
        let _ = self.log_closed.recv_timeout(LOG_GRACE);
        let log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        let mut text = String::from_utf8_lossy(&log.kept[..log.kept.len().min(limit)]).into_owned();
        if log.dropped > 0 {
            text.push_str(&format!("\n[{} more bytes dropped]", log.dropped));
        }
        text
    }

    /// `message`, with what the worker printed, after killing it.
    fn discard(&mut self, message: String, limit: usize) -> String {
        let log = self.kill_and_log(limit);
        if log.is_empty() {
            message
        } else {
            format!("{message}\n\nThe worker printed:\n{log}")
        }
    }

    fn kill(&mut self) {
        if self.killed {
            return;
        }
        self.killed = true;
        drop(self.stdin.take());
        // Kill the whole process group before reaping the child: until it
        // is reaped its pid, which is the group's id, cannot be reused.
        #[cfg(unix)]
        kill_group(self.child.id());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Sends `SIGKILL` to the process group `group`, so that a subprocess a
/// function started dies with its worker.
#[cfg(unix)]
#[allow(unsafe_code)]
fn kill_group(group: u32) {
    let Ok(group) = libc::pid_t::try_from(group) else {
        return;
    };
    // SAFETY: `kill` takes no pointers and has no memory effects; a negative
    // pid names the process group the worker leads.
    unsafe {
        libc::kill(-group, libc::SIGKILL);
    }
}
