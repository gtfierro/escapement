//! Thin Python ownership/conversion layer; all epoch semantics remain in Rust.
use escapement_core as core;
use pyo3::{
    create_exception,
    exceptions::{PyOSError, PyRuntimeError, PyTimeoutError, PyValueError},
    prelude::*,
    types::{PyBytes, PyDict, PyString},
};
use serde::Serialize;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

create_exception!(escapement, EngineError, PyRuntimeError);
create_exception!(escapement, ValidationError, PyValueError);
create_exception!(escapement, RetryConflictError, PyValueError);
create_exception!(escapement, PendingError, PyTimeoutError);
create_exception!(escapement, CapacityError, EngineError);
create_exception!(escapement, BusyError, EngineError);
create_exception!(escapement, ExecutionError, EngineError);
create_exception!(escapement, ClosedError, EngineError);

fn error(error: core::Error) -> PyErr {
    let message = error.to_string();
    match error {
        core::Error::Invalid(_) | core::Error::Json(_) => ValidationError::new_err(message),
        core::Error::RetryConflict => RetryConflictError::new_err(message),
        core::Error::Pending(_) => PendingError::new_err(message),
        core::Error::Capacity(_) => CapacityError::new_err(message),
        core::Error::Busy => BusyError::new_err(message),
        core::Error::Execution(_) => ExecutionError::new_err(message),
        core::Error::Io(_) => PyOSError::new_err(message),
        _ => EngineError::new_err(message),
    }
}

// JSON conversion is confined to small declarations/inspection records. Reading
// batches use typed native Mutation/Reading objects rather than a JSON protocol.
fn to_python(py: Python<'_>, value: impl Serialize) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_string(&value).map_err(|e| EngineError::new_err(e.to_string()))?;
    Ok(py.import("json")?.call_method1("loads", (json,))?.unbind())
}

fn declaration_json(value: &Bound<'_, PyAny>) -> PyResult<String> {
    let value = if value.hasattr("to_dict")? {
        value.call_method0("to_dict")?
    } else {
        value.clone()
    };
    let py = value.py();
    let kwargs = PyDict::new(py);
    kwargs.set_item("allow_nan", false)?;
    py.import("json")?
        .call_method("dumps", (value,), Some(&kwargs))?
        .extract()
}

/// A database-scoped durable acceptance receipt. It does not mean applied yet.
#[pyclass(name = "Receipt", module = "escapement._native", frozen, get_all, eq)]
#[derive(PartialEq)]
struct Receipt {
    sequence: u64,
}

#[pymethods]
impl Receipt {
    /// A receipt for a sequence stored earlier, to wait on with `read_after`.
    #[new]
    fn new(sequence: u64) -> Self {
        Self { sequence }
    }

    fn __repr__(&self) -> String {
        format!("Receipt(sequence={})", self.sequence)
    }
}

impl From<core::Receipt> for Receipt {
    fn from(receipt: core::Receipt) -> Self {
        Self {
            sequence: receipt.sequence,
        }
    }
}

impl From<&Receipt> for core::Receipt {
    fn from(receipt: &Receipt) -> Self {
        Self {
            sequence: receipt.sequence,
        }
    }
}

fn key(stream: String, time: i64, sample: i64) -> core::Key {
    core::Key {
        stream,
        time,
        sample,
    }
}

fn timeout(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|_| PyValueError::new_err("timeout must be finite, nonnegative and representable"))
}

/// A reading's value: a float, or a str for text.
#[derive(Clone, IntoPyObject, IntoPyObjectRef)]
enum Scalar {
    Text(String),
    Number(f64),
}

impl<'py> FromPyObject<'_, 'py> for Scalar {
    type Error = PyErr;

    // A str is told apart by its type: trying it as one and failing would
    // raise an exception for every number, which costs several times the
    // rest of `Mutation.put` and contends for the GIL across threads.
    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        match obj.cast::<PyString>() {
            Ok(text) => Ok(Self::Text(text.to_str()?.to_owned())),
            Err(_) => Ok(Self::Number(obj.extract()?)),
        }
    }
}

impl From<core::Scalar> for Scalar {
    fn from(value: core::Scalar) -> Self {
        match value {
            core::Scalar::Number(value) => Self::Number(value),
            core::Scalar::Text(value) => Self::Text(value),
        }
    }
}

impl From<Scalar> for core::Scalar {
    fn from(value: Scalar) -> Self {
        match value {
            Scalar::Number(value) => Self::Number(value),
            Scalar::Text(value) => Self::Text(value),
        }
    }
}

impl std::fmt::Display for Scalar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(value) => write!(f, "{value}"),
            Self::Text(value) => write!(f, "{value:?}"),
        }
    }
}

/// A source upsert or deletion of one key, or a deletion of a time range.
#[pyclass(name = "Mutation", module = "escapement._native", frozen)]
struct Mutation {
    inner: core::Mutation,
}

#[pymethods]
impl Mutation {
    #[staticmethod]
    #[pyo3(signature = (stream, event_time_ns, value, *, sample_key=0, quality=0))]
    fn put(
        stream: String,
        event_time_ns: i64,
        value: Scalar,
        sample_key: i64,
        quality: u32,
    ) -> Self {
        Self {
            inner: core::Mutation::Put {
                key: key(stream, event_time_ns, sample_key),
                data: core::Value {
                    value: value.into(),
                    quality,
                },
            },
        }
    }
    #[staticmethod]
    #[pyo3(signature = (stream, event_time_ns, *, sample_key=0))]
    fn delete(stream: String, event_time_ns: i64, sample_key: i64) -> Self {
        Self {
            inner: core::Mutation::Delete {
                key: key(stream, event_time_ns, sample_key),
            },
        }
    }
    /// Deletes every reading of `stream` with event time in [start, end);
    /// an omitted bound is unbounded.
    #[staticmethod]
    #[pyo3(signature = (stream, *, start=None, end=None))]
    fn delete_range(stream: String, start: Option<i64>, end: Option<i64>) -> Self {
        Self {
            inner: core::Mutation::DeleteRange { stream, start, end },
        }
    }
    fn __repr__(&self) -> String {
        format!("Mutation({:?})", self.inner)
    }
}

/// Immutable committed observation; material revisions survive no-op epochs.
#[pyclass(name = "Reading", module = "escapement._native", frozen, get_all)]
struct Reading {
    stream: String,
    event_time_ns: i64,
    sample_key: i64,
    value: Scalar,
    quality: u32,
    revision: u64,
}

impl From<core::Reading> for Reading {
    fn from(row: core::Reading) -> Self {
        Self {
            stream: row.key.stream,
            event_time_ns: row.key.time,
            sample_key: row.key.sample,
            value: row.data.value.into(),
            quality: row.data.quality,
            revision: row.revision,
        }
    }
}

#[pymethods]
impl Reading {
    fn __repr__(&self) -> String {
        format!(
            "Reading(stream={:?}, event_time_ns={}, sample_key={}, value={})",
            self.stream, self.event_time_ns, self.sample_key, self.value
        )
    }
}

/// One version of a reading, current from since_epoch until until_epoch
/// (exclusive; None while still current).
#[pyclass(name = "Version", module = "escapement._native", frozen, get_all)]
struct Version {
    stream: String,
    event_time_ns: i64,
    sample_key: i64,
    value: Scalar,
    quality: u32,
    revision: u64,
    since_epoch: u64,
    until_epoch: Option<u64>,
}

impl From<core::Version> for Version {
    fn from(version: core::Version) -> Self {
        let row = version.reading;
        Self {
            stream: row.key.stream,
            event_time_ns: row.key.time,
            sample_key: row.key.sample,
            value: row.data.value.into(),
            quality: row.data.quality,
            revision: row.revision,
            since_epoch: version.since_epoch,
            until_epoch: version.until_epoch,
        }
    }
}

#[pymethods]
impl Version {
    fn __repr__(&self) -> String {
        format!(
            "Version(stream={:?}, event_time_ns={}, value={}, since_epoch={}, until_epoch={:?})",
            self.stream, self.event_time_ns, self.value, self.since_epoch, self.until_epoch
        )
    }
}

fn range(start: Option<i64>, end: Option<i64>, limit: usize, descending: bool) -> core::Range {
    core::Range {
        start,
        end,
        limit,
        descending,
    }
}

/// Pinned committed snapshot. Remains readable after new epochs or Engine.close().
#[pyclass(name = "Snapshot", module = "escapement._native", frozen)]
struct Snapshot {
    inner: core::Snapshot,
}

#[pymethods]
impl Snapshot {
    #[getter]
    fn epoch(&self) -> u64 {
        self.inner.epoch
    }
    #[getter]
    fn applied(&self) -> u64 {
        self.inner.applied
    }
    #[getter]
    fn plan(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, &self.inner.plan)
    }
    #[getter]
    fn failures(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, &self.inner.failures)
    }
    #[getter]
    fn cached(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, &self.inner.cached)
    }
    #[pyo3(signature = (stream, event_time_ns, *, sample_key=0))]
    fn value(
        &self,
        stream: String,
        event_time_ns: i64,
        sample_key: i64,
    ) -> PyResult<Option<Scalar>> {
        Ok(self
            .inner
            .get(&key(stream, event_time_ns, sample_key))
            .map_err(error)?
            .map(|r| r.data.value.into()))
    }
    /// `{"count", "first_ns", "last_ns"}` for one stream, or None when it
    /// has no readings.
    fn stats<'py>(&self, py: Python<'py>, stream: &str) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(stats) = self.inner.stats(stream).map_err(error)? else {
            return Ok(None);
        };
        let result = PyDict::new(py);
        result.set_item("count", stats.count)?;
        result.set_item("first_ns", stats.first)?;
        result.set_item("last_ns", stats.last)?;
        Ok(Some(result))
    }
    #[pyo3(signature = (stream=None))]
    fn readings(&self, py: Python<'_>, stream: Option<String>) -> PyResult<Vec<Reading>> {
        py.detach(|| -> core::Result<Vec<Reading>> {
            match stream {
                Some(stream) => self
                    .inner
                    .range(&stream, None, None)
                    .map(|r| r.map(Reading::from))
                    .collect(),
                None => self
                    .inner
                    .all_readings()
                    .map(|r| r.map(Reading::from))
                    .collect(),
            }
        })
        .map_err(error)
    }

    #[pyo3(signature = (stream, *, start=None, end=None, limit=10_000, descending=false))]
    fn query(
        &self,
        py: Python<'_>,
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        limit: usize,
        descending: bool,
    ) -> PyResult<Vec<Reading>> {
        py.detach(|| self.inner.query(&stream, start, end, limit, descending))
            .map(|rows| rows.into_iter().map(Reading::from).collect())
            .map_err(error)
    }

    /// `query` as one `pyarrow.RecordBatch`; see `record_batch`.
    #[pyo3(signature = (stream, *, start=None, end=None, limit=10_000, descending=false))]
    fn query_arrow<'py>(
        &self,
        py: Python<'py>,
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        limit: usize,
        descending: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let ipc = py
            .detach(|| {
                let batch = self
                    .inner
                    .query_batch(&stream, start, end, limit, descending)?;
                core::ipc_stream(&batch)
            })
            .map_err(error)?;
        record_batch(py, ipc)
    }
}

/// Readings as a `pyarrow.RecordBatch` with columns `event_time_ns`,
/// `sample_key`, `value` (numbers; null on text rows), `text` and `quality`.
/// It arrives as an Arrow IPC stream, which pyarrow reads without copying.
fn record_batch(py: Python<'_>, ipc: Vec<u8>) -> PyResult<Bound<'_, PyAny>> {
    py.import("pyarrow.ipc")?
        .call_method1("open_stream", (PyBytes::new(py, &ipc),))?
        .call_method0("read_next_batch")
}

/// Background driver owns a shared engine reference until it is dropped.
#[pyclass(name = "Processor", module = "escapement._native", frozen)]
struct Processor {
    inner: core::Processor,
}

#[pymethods]
impl Processor {
    fn clock_ns(&self) -> u64 {
        self.inner.clock_ns()
    }

    fn take_reports(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, py.detach(|| self.inner.take_reports()).map_err(error)?)
    }
    fn status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, py.detach(|| self.inner.status()).map_err(error)?)
    }

    fn wake(&self) {
        self.inner.wake();
    }

    fn retry(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.inner.retry()).map_err(error)
    }

    #[pyo3(signature = (receipt, *, timeout=30.0))]
    fn read_after(&self, py: Python<'_>, receipt: &Receipt, timeout: f64) -> PyResult<Snapshot> {
        let (receipt, timeout) = (receipt.into(), self::timeout(timeout)?);
        Ok(Snapshot {
            inner: py
                .detach(|| self.inner.read_after(receipt, timeout))
                .map_err(error)?,
        })
    }

    #[pyo3(signature = (*, drain=true))]
    fn stop(&self, py: Python<'_>, drain: bool) -> PyResult<()> {
        py.detach(|| self.inner.stop(drain)).map_err(error)
    }
}

/// Embedded Rust engine. Drive step() explicitly or keep a start() Processor.
/// Blocking operations detach from Python so ingestion/queries can use other threads.
#[pyclass(name = "Engine", module = "escapement._native", frozen)]
struct Engine {
    inner: Mutex<Option<Arc<core::Engine>>>,
}

impl Engine {
    fn engine(&self) -> PyResult<Arc<core::Engine>> {
        self.inner
            .lock()
            .map_err(|_| EngineError::new_err("owner lock poisoned"))?
            .clone()
            .ok_or_else(|| ClosedError::new_err("engine is closed"))
    }
}

#[pymethods]
impl Engine {
    #[new]
    #[allow(clippy::too_many_arguments)] // Public keyword-only engine configuration.
    #[pyo3(signature = (path, *, python=None, workers=4, python_pool_size=None, python_max_worker_jobs=10_000, python_max_worker_age=1800.0, epoch_requests=128, max_pending_requests=10_000, retry_window=100_000, isolate_failures=true, stage_rebuilds=false, profile_operator=None))]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        python: Option<PathBuf>,
        workers: usize,
        python_pool_size: Option<usize>,
        python_max_worker_jobs: u64,
        python_max_worker_age: f64,
        epoch_requests: usize,
        max_pending_requests: usize,
        retry_window: usize,
        isolate_failures: bool,
        stage_rebuilds: bool,
        profile_operator: Option<String>,
    ) -> PyResult<Self> {
        let python = match python {
            Some(python) => python,
            None => py.import("sys")?.getattr("executable")?.extract()?,
        };
        let limits = core::Limits {
            isolate_failures,
            stage_rebuilds,
            profile_operator,
            workers,
            epoch_requests,
            max_pending_requests,
            retry_window,
            ..core::Limits::default()
        };
        let max_age = Duration::try_from_secs_f64(python_max_worker_age)
            .map_err(|_| PyValueError::new_err("Python worker age must be finite and positive"))?;
        if max_age.is_zero() || python_max_worker_jobs == 0 {
            return Err(PyValueError::new_err(
                "Python worker recycling limits must be positive",
            ));
        }
        let mut executor = core::PythonExecutor::new(python);
        executor.pool_size = python_pool_size.unwrap_or(workers);
        executor.max_worker_jobs = python_max_worker_jobs;
        executor.max_worker_age = max_age;
        let engine = py
            .detach(|| core::Engine::open(path, limits, Arc::new(executor)))
            .map_err(error)?;
        Ok(Self {
            inner: Mutex::new(Some(Arc::new(engine))),
        })
    }

    #[pyo3(signature = (source, request_id, mutations))]
    fn ingest(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        mutations: Vec<PyRef<'_, Mutation>>,
    ) -> PyResult<Receipt> {
        let engine = self.engine()?;
        let mutations = mutations.iter().map(|m| m.inner.clone()).collect();
        let receipt = py
            .detach(|| engine.submit(&source, &request_id, core::Request::Mutations { mutations }))
            .map_err(error)?;
        Ok(receipt.into())
    }

    /// `ingest` for each `(request_id, mutations)`, in order, in as few
    /// transactions as limits allow. Returns, for each, its `Receipt` or the
    /// exception `ingest` would have raised; a rejected request does not
    /// prevent the others.
    #[pyo3(signature = (source, requests))]
    fn ingest_many(
        &self,
        py: Python<'_>,
        source: String,
        requests: Vec<(String, Vec<PyRef<'_, Mutation>>)>,
    ) -> PyResult<Vec<Py<PyAny>>> {
        let engine = self.engine()?;
        let requests = requests
            .into_iter()
            .map(|(request_id, mutations)| {
                let mutations = mutations.iter().map(|m| m.inner.clone()).collect();
                (request_id, core::Request::Mutations { mutations })
            })
            .collect();
        py.detach(|| engine.submit_many(&source, requests))
            .into_iter()
            .map(|result| match result {
                Ok(receipt) => Ok(Py::new(py, Receipt::from(receipt))?.into_any()),
                Err(e) => Ok(error(e).into_value(py).into_any()),
            })
            .collect()
    }

    #[pyo3(signature = (request_id, plan, *, source="admin"))]
    fn activate(
        &self,
        py: Python<'_>,
        request_id: String,
        plan: &Bound<'_, PyAny>,
        source: &str,
    ) -> PyResult<Receipt> {
        let engine = self.engine()?;
        let json = declaration_json(plan)?;
        let receipt = py
            .detach(|| -> core::Result<_> {
                let plan = serde_json::from_str(&json)?;
                engine.submit(source, &request_id, core::Request::Activate { plan })
            })
            .map_err(error)?;
        Ok(receipt.into())
    }

    /// What activating `plan` would do, as a dict, without accepting it.
    fn preview(&self, py: Python<'_>, plan: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        let json = declaration_json(plan)?;
        let preview = py
            .detach(|| -> core::Result<_> { engine.preview(serde_json::from_str(&json)?) })
            .map_err(error)?;
        to_python(py, preview)
    }

    fn step(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        let report = py.detach(|| engine.step()).map_err(error)?;
        to_python(py, report)
    }

    fn refresh_once(&self, py: Python<'_>) -> PyResult<Option<Receipt>> {
        let engine = self.engine()?;
        py.detach(|| engine.refresh_once())
            .map(|receipt| receipt.map(Receipt::from))
            .map_err(error)
    }

    fn seal(&self, py: Python<'_>) -> PyResult<u64> {
        let engine = self.engine()?;
        py.detach(|| engine.seal()).map_err(error)
    }

    fn python_worker_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, self.engine()?.python_worker_stats())
    }

    fn snapshot(&self, py: Python<'_>) -> PyResult<Snapshot> {
        let engine = self.engine()?;
        Ok(Snapshot {
            inner: py.detach(|| engine.snapshot()).map_err(error)?,
        })
    }

    fn plan_at(&self, py: Python<'_>, epoch: u64) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        to_python(py, py.detach(|| engine.plan_at(epoch)).map_err(error)?)
    }

    fn status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        to_python(py, py.detach(|| engine.status()).map_err(error)?)
    }

    #[pyo3(signature = (*, interval=0.05, report_capacity=0))]
    fn start(&self, py: Python<'_>, interval: f64, report_capacity: usize) -> PyResult<Processor> {
        let engine = self.engine()?;
        let interval = Duration::try_from_secs_f64(interval).map_err(|_| {
            PyValueError::new_err("interval must be finite, positive and representable")
        })?;
        Ok(Processor {
            inner: py
                .detach(|| core::Processor::start_with_reports(engine, interval, report_capacity))
                .map_err(error)?,
        })
    }

    #[pyo3(signature = (receipt, *, timeout=0.0))]
    fn read_after(&self, py: Python<'_>, receipt: &Receipt, timeout: f64) -> PyResult<Snapshot> {
        let engine = self.engine()?;
        let (receipt, timeout) = (receipt.into(), self::timeout(timeout)?);
        Ok(Snapshot {
            inner: py
                .detach(|| engine.read_after(receipt, timeout))
                .map_err(error)?,
        })
    }

    #[pyo3(signature = (*, epoch=0, ordinal=0, limit=1000))]
    fn changes(
        &self,
        py: Python<'_>,
        epoch: u64,
        ordinal: u64,
        limit: usize,
    ) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        to_python(
            py,
            py.detach(|| engine.changes(epoch, ordinal, limit))
                .map_err(error)?,
        )
    }

    #[pyo3(signature = (*, epoch=0, limit=1000))]
    fn epochs(&self, py: Python<'_>, epoch: u64, limit: usize) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        to_python(
            py,
            py.detach(|| engine.epochs(epoch, limit)).map_err(error)?,
        )
    }

    /// The epoch that published each request sequence; None for one not
    /// yet published.
    fn epochs_of(&self, py: Python<'_>, sequences: Vec<u64>) -> PyResult<Vec<Option<u64>>> {
        let engine = self.engine()?;
        py.detach(|| engine.epochs_of(&sequences)).map_err(error)
    }

    /// Readings as published by `epoch` (default: the latest).
    #[pyo3(signature = (stream, *, start=None, end=None, epoch=None, limit=10_000, descending=false))]
    #[allow(clippy::too_many_arguments)]
    fn query(
        &self,
        py: Python<'_>,
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        epoch: Option<u64>,
        limit: usize,
        descending: bool,
    ) -> PyResult<Vec<Reading>> {
        let engine = self.engine()?;
        let range = range(start, end, limit, descending);
        py.detach(|| engine.query(&stream, range, epoch))
            .map(|rows| rows.into_iter().map(Reading::from).collect())
            .map_err(error)
    }

    /// `query` as one `pyarrow.RecordBatch`; see `Snapshot.query_arrow`.
    #[pyo3(signature = (stream, *, start=None, end=None, epoch=None, limit=10_000, descending=false))]
    #[allow(clippy::too_many_arguments)]
    fn query_arrow<'py>(
        &self,
        py: Python<'py>,
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        epoch: Option<u64>,
        limit: usize,
        descending: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine()?;
        let range = range(start, end, limit, descending);
        let ipc = py
            .detach(|| core::ipc_stream(&engine.query_batch(&stream, range, epoch)?))
            .map_err(error)?;
        record_batch(py, ipc)
    }

    /// Every version of the stream's readings in [start, end), oldest first per key.
    #[pyo3(signature = (stream, *, start=None, end=None, limit=10_000))]
    fn versions(
        &self,
        py: Python<'_>,
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        limit: usize,
    ) -> PyResult<Vec<Version>> {
        let engine = self.engine()?;
        let range = range(start, end, limit, false);
        py.detach(|| engine.versions(&stream, range))
            .map(|rows| rows.into_iter().map(Version::from).collect())
            .map_err(error)
    }

    #[pyo3(signature = (stream, event_time_ns, *, sample_key=0, epoch=None))]
    fn explain(
        &self,
        py: Python<'_>,
        stream: String,
        event_time_ns: i64,
        sample_key: i64,
        epoch: Option<u64>,
    ) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        let key = key(stream, event_time_ns, sample_key);
        to_python(
            py,
            py.detach(|| engine.explain(&key, epoch)).map_err(error)?,
        )
    }

    /// Prevent new operations and release ownership once any in-flight calls finish.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let engine = self
            .inner
            .lock()
            .map_err(|_| EngineError::new_err("owner lock poisoned"))?
            .take();
        py.detach(|| drop(engine));
        Ok(())
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyResult<PyRef<'_, Self>> {
        slf.engine()?;
        Ok(slf)
    }
    fn __exit__(
        &self,
        py: Python<'_>,
        _ty: &Bound<'_, PyAny>,
        _value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.close(py)
    }
}

#[pyfunction]
fn artifact_digest(code: &[u8]) -> String {
    core::artifact_digest(code)
}

#[pyfunction]
fn build_info(py: Python<'_>) -> PyResult<Py<PyAny>> {
    to_python(
        py,
        serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "debug_assertions": cfg!(debug_assertions),
            "arch": std::env::consts::ARCH,
            "os": std::env::consts::OS,
        }),
    )
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_class::<Engine>()?;
    module.add_class::<Processor>()?;
    module.add_class::<Receipt>()?;
    module.add_class::<Mutation>()?;
    module.add_class::<Snapshot>()?;
    module.add_class::<Reading>()?;
    module.add_class::<Version>()?;
    module.add_function(wrap_pyfunction!(artifact_digest, module)?)?;
    module.add_function(wrap_pyfunction!(build_info, module)?)?;
    let py = module.py();
    module.add("EngineError", py.get_type::<EngineError>())?;
    module.add("ValidationError", py.get_type::<ValidationError>())?;
    module.add("RetryConflictError", py.get_type::<RetryConflictError>())?;
    module.add("PendingError", py.get_type::<PendingError>())?;
    module.add("CapacityError", py.get_type::<CapacityError>())?;
    module.add("BusyError", py.get_type::<BusyError>())?;
    module.add("ExecutionError", py.get_type::<ExecutionError>())?;
    module.add("ClosedError", py.get_type::<ClosedError>())?;
    Ok(())
}
