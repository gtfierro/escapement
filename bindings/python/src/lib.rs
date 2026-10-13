//! Thin Python ownership/conversion layer; all epoch semantics remain in Rust.
use pyo3::{
    create_exception,
    exceptions::{PyOSError, PyRuntimeError, PyTimeoutError, PyValueError},
    prelude::*,
    types::PyDict,
};
use serde::Serialize;
use softsensor_core as core;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

create_exception!(softsensor, EngineError, PyRuntimeError);
create_exception!(softsensor, ValidationError, PyValueError);
create_exception!(softsensor, RetryConflictError, PyValueError);
create_exception!(softsensor, PendingError, PyTimeoutError);
create_exception!(softsensor, CapacityError, EngineError);
create_exception!(softsensor, BusyError, EngineError);
create_exception!(softsensor, ExecutionError, EngineError);
create_exception!(softsensor, ClosedError, EngineError);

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
#[pyclass(name = "Receipt", module = "softsensor._native", frozen, get_all, eq)]
#[derive(PartialEq)]
struct Receipt {
    sequence: u64,
}

#[pymethods]
impl Receipt {
    fn __repr__(&self) -> String {
        format!("Receipt(sequence={})", self.sequence)
    }
}

/// A source upsert or deletion, identified by stream, time and sample key.
#[pyclass(name = "Mutation", module = "softsensor._native", frozen)]
struct Mutation {
    inner: core::Mutation,
}

#[pymethods]
impl Mutation {
    #[staticmethod]
    #[pyo3(signature = (stream, event_time_ns, value, *, sample_key=0, quality=0))]
    fn put(stream: String, event_time_ns: i64, value: f64, sample_key: i64, quality: u32) -> Self {
        Self {
            inner: core::Mutation::Put {
                key: core::Key {
                    stream,
                    time: event_time_ns,
                    sample: sample_key,
                },
                data: core::Value { value, quality },
            },
        }
    }
    #[staticmethod]
    #[pyo3(signature = (stream, event_time_ns, *, sample_key=0))]
    fn delete(stream: String, event_time_ns: i64, sample_key: i64) -> Self {
        Self {
            inner: core::Mutation::Delete {
                key: core::Key {
                    stream,
                    time: event_time_ns,
                    sample: sample_key,
                },
            },
        }
    }
    fn __repr__(&self) -> String {
        format!("Mutation({:?})", self.inner)
    }
}

/// Immutable committed observation; material revisions survive no-op epochs.
#[pyclass(name = "Reading", module = "softsensor._native", frozen, get_all)]
struct Reading {
    stream: String,
    event_time_ns: i64,
    sample_key: i64,
    value: f64,
    quality: u32,
    revision: u64,
}

impl From<core::Reading> for Reading {
    fn from(row: core::Reading) -> Self {
        Self {
            stream: row.key.stream,
            event_time_ns: row.key.time,
            sample_key: row.key.sample,
            value: row.data.value,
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

/// Pinned committed snapshot. Remains readable after new epochs or Engine.close().
#[pyclass(name = "Snapshot", module = "softsensor._native", frozen)]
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
    #[pyo3(signature = (stream, event_time_ns, *, sample_key=0))]
    fn value(&self, stream: String, event_time_ns: i64, sample_key: i64) -> Option<f64> {
        self.inner
            .get(&core::Key {
                stream,
                time: event_time_ns,
                sample: sample_key,
            })
            .map(|r| r.data.value)
    }
    #[pyo3(signature = (stream=None))]
    fn readings(&self, py: Python<'_>, stream: Option<String>) -> Vec<Reading> {
        py.detach(|| match stream {
            Some(stream) => self
                .inner
                .readings(&stream)
                .into_iter()
                .map(Reading::from)
                .collect(),
            None => self
                .inner
                .all_readings()
                .cloned()
                .map(Reading::from)
                .collect(),
        })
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
}

/// Background driver owns a shared engine reference until it is dropped.
#[pyclass(name = "Processor", module = "softsensor._native", frozen)]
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
        let timeout = Duration::try_from_secs_f64(timeout).map_err(|_| {
            PyValueError::new_err("timeout must be finite, nonnegative and representable")
        })?;
        let receipt = core::Receipt {
            sequence: receipt.sequence,
        };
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
#[pyclass(name = "Engine", module = "softsensor._native", frozen)]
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
    #[pyo3(signature = (path, *, python=None, workers=4, epoch_requests=128, max_pending_requests=10_000, retry_window=100_000))]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        python: Option<PathBuf>,
        workers: usize,
        epoch_requests: usize,
        max_pending_requests: usize,
        retry_window: usize,
    ) -> PyResult<Self> {
        let python = match python {
            Some(python) => python,
            None => py.import("sys")?.getattr("executable")?.extract()?,
        };
        let limits = core::Limits {
            workers,
            epoch_requests,
            max_pending_requests,
            retry_window,
            ..core::Limits::default()
        };
        let engine = py
            .detach(|| {
                core::Engine::open(path, limits, Arc::new(core::PythonExecutor::new(python)))
            })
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
        Ok(Receipt {
            sequence: receipt.sequence,
        })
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
        Ok(Receipt {
            sequence: receipt.sequence,
        })
    }

    fn step(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        let report = py.detach(|| engine.step()).map_err(error)?;
        to_python(py, report)
    }

    fn snapshot(&self, py: Python<'_>) -> PyResult<Snapshot> {
        let engine = self.engine()?;
        Ok(Snapshot {
            inner: py.detach(|| engine.snapshot()).map_err(error)?,
        })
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
        let timeout = Duration::try_from_secs_f64(timeout).map_err(|_| {
            PyValueError::new_err("timeout must be finite, nonnegative and representable")
        })?;
        let receipt = core::Receipt {
            sequence: receipt.sequence,
        };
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

    #[pyo3(signature = (*, limit=1000))]
    fn provenance(&self, py: Python<'_>, limit: usize) -> PyResult<Py<PyAny>> {
        let engine = self.engine()?;
        to_python(py, py.detach(|| engine.provenance(limit)).map_err(error)?)
    }

    fn ack_provenance(&self, py: Python<'_>, id: u64) -> PyResult<()> {
        let engine = self.engine()?;
        py.detach(|| engine.ack_provenance(id)).map_err(error)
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
        let key = core::Key {
            stream,
            time: event_time_ns,
            sample: sample_key,
        };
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

/// Run the same Rust RDF/SPARQL adapter used by the Rust demo.
#[pyfunction]
fn resolve_turtle(
    py: Python<'_>,
    revision: String,
    selection: String,
    turtle: String,
    query: String,
    default_valid_from: i64,
) -> PyResult<Py<PyAny>> {
    let graph = py
        .detach(|| {
            core::graph::resolve_turtle(&revision, &selection, &turtle, &query, default_valid_from)
        })
        .map_err(error)?;
    to_python(py, graph)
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
    module.add_class::<Engine>()?;
    module.add_class::<Processor>()?;
    module.add_class::<Receipt>()?;
    module.add_class::<Mutation>()?;
    module.add_class::<Snapshot>()?;
    module.add_class::<Reading>()?;
    module.add_function(wrap_pyfunction!(resolve_turtle, module)?)?;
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
