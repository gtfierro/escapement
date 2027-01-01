#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod arrow;
mod rows;

use escapement as engine;
use escapement::{Error, InstanceId, Module, Plan, Range, RequestId, StoreError};
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyBytes, PyDict, PyInt, PyList};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

create_exception!(
    _native,
    EscapementError,
    PyException,
    "The base of every error the engine raises."
);
create_exception!(
    _native,
    Refused,
    EscapementError,
    "The request is invalid and nothing was done: malformed rows or plan JSON, a time \
     outside the signed 64-bit range, a plan that does not fit the streams, an epoch \
     before the retention point, or arguments that contradict each other."
);
create_exception!(
    _native,
    Capacity,
    EscapementError,
    "The inbox holds `max_pending` requests already. Retry once epochs have applied some."
);
create_exception!(
    _native,
    Closed,
    EscapementError,
    "The engine is closed, or an Arrow stream has already been consumed."
);
create_exception!(
    _native,
    Timeout,
    EscapementError,
    "A wait for a request ran out of time before what it waits for was published: the epoch \
     that applies it, the pass that brings the derived values to it, or the builds it started. \
     The request is still pending or being evaluated."
);
create_exception!(
    _native,
    NotFound,
    EscapementError,
    "`describe` was asked about a name no stream has, the epoch is not published, or the \
     request was not accepted."
);
create_exception!(
    _native,
    Fault,
    EscapementError,
    "The engine or its storage failed. The epoch driver and the evaluator retry after a \
     pause; `Engine.status()` reports the last fault of each."
);

fn error(error: Error) -> PyErr {
    let message = error.to_string();
    match error {
        Error::Refused(_) | Error::Store(StoreError::Invalid(_) | StoreError::NotFinite) => {
            Refused::new_err(message)
        }
        Error::Capacity { .. } => Capacity::new_err(message),
        Error::Closed => Closed::new_err(message),
        Error::Timeout => Timeout::new_err(message),
        Error::NotFound(_)
        | Error::Store(StoreError::UnknownStream(_) | StoreError::NotPublished { .. }) => {
            NotFound::new_err(message)
        }
        Error::Store(StoreError::BeforeRetention { .. }) => Refused::new_err(message),
        _ => Fault::new_err(message),
    }
}

fn plan(text: &str) -> PyResult<Plan> {
    engine::plan_from_text(text).map_err(|e| Refused::new_err(e.to_string()))
}

/// Use the same positive size syntax for all per-open resource controls.
/// Python bool is an int subclass but never a meaningful byte count.
fn byte_limit(name: &str, value: Option<&Bound<'_, PyAny>>) -> PyResult<Option<u64>> {
    let invalid = || {
        Refused::new_err(format!(
            "{name} must be a positive byte integer or size string"
        ))
    };
    Ok(match value {
        None => None,
        Some(value) if value.is_instance_of::<PyInt>() && !value.is_instance_of::<PyBool>() => {
            let bytes: u64 = value.extract().map_err(|_| invalid())?;
            if bytes == 0 {
                return Err(invalid());
            }
            Some(bytes)
        }
        Some(value) => {
            let text: String = value.extract().map_err(|_| invalid())?;
            Some(engine::store::parse_memory_limit(&text).map_err(|_| invalid())?)
        }
    })
}

/// Keep byte counts as Python integers, including for very large stores.
fn disk_usage(py: Python<'_>, size: engine::store::DiskUsage) -> PyResult<Bound<'_, PyDict>> {
    let row = PyDict::new(py);
    row.set_item("used_bytes", size.used_bytes)?;
    row.set_item("reusable_bytes", size.reusable_bytes)?;
    row.set_item("catalog_bytes", size.catalog_bytes)?;
    row.set_item("segment_bytes", size.segment_bytes)?;
    row.set_item("file_bytes", size.file_bytes)?;
    row.set_item("on_disk_bytes", size.on_disk_bytes)?;
    Ok(row)
}

/// Convert public seconds once. Reject negative, nonfinite and overflowing
/// values before a store directory is created.
fn nanos(seconds: f64, name: &str) -> PyResult<i64> {
    i64::try_from(duration(seconds, name)?.as_nanos())
        .map_err(|_| Refused::new_err(format!("{name} exceeds the timestamp range")))
}

fn duration(seconds: f64, name: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|_| Refused::new_err(format!("{name} must be a finite nonnegative duration")))
}

fn datetime_helpers(py: Python<'_>) -> PyResult<(&Bound<'_, PyAny>, &Bound<'_, PyAny>)> {
    static HELPERS: PyOnceLock<(Py<PyAny>, Py<PyAny>)> = PyOnceLock::new();
    let (class, origin) = HELPERS.get_or_try_init(py, || -> PyResult<_> {
        let datetime = py.import("datetime")?;
        let class = datetime.getattr("datetime")?;
        let utc = datetime.getattr("timezone")?.getattr("utc")?;
        let origin = class.call_method1("fromtimestamp", (0, utc))?;
        Ok((class.unbind(), origin.unbind()))
    })?;
    Ok((class.bind(py), origin.bind(py)))
}

fn ns(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    const INVALID: &str =
        "time must be an integer nanosecond timestamp or a timezone-aware datetime";
    if value.is_instance_of::<PyInt>() && !value.is_instance_of::<PyBool>() {
        return value
            .extract()
            .map_err(|_| Refused::new_err("time is outside the signed 64-bit range"));
    }
    let (class, origin) = datetime_helpers(value.py())?;
    if !value.is_instance(class)? || value.call_method0("utcoffset")?.is_none() {
        return Err(Refused::new_err(INVALID));
    }
    let delta = value.call_method1("__sub__", (origin,))?;
    let days: i128 = delta.getattr("days")?.extract::<i64>()?.into();
    let seconds: i128 = delta.getattr("seconds")?.extract::<i64>()?.into();
    let micros: i128 = delta.getattr("microseconds")?.extract::<i64>()?.into();
    i64::try_from((days * 86_400 + seconds) * 1_000_000_000 + micros * 1_000)
        .map_err(|_| Refused::new_err("time is outside the signed 64-bit range"))
}

fn range(start: Option<&Bound<'_, PyAny>>, end: Option<&Bound<'_, PyAny>>) -> PyResult<Range> {
    Ok(Range::new(
        start.map(ns).transpose()?,
        end.map(ns).transpose()?,
    ))
}

fn json<'py>(py: Python<'py>, text: String) -> PyResult<Bound<'py, PyAny>> {
    static LOADS: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let loads = LOADS.get_or_try_init(py, || -> PyResult<_> {
        Ok(py.import("json")?.getattr("loads")?.unbind())
    })?;
    loads.bind(py).call1((text,))
}

/// Proof that a request is durable and will be applied: its place in the
/// log.
///
/// `Engine.write`, `activate` and `retry` return one. Keep its `sequence` to
/// rebuild it with `Receipt(sequence)` after reopening the store.
#[derive(Clone)]
#[pyclass(frozen, from_py_object, module = "escapement")]
struct Receipt {
    /// The request's sequence in the log, counted from 1.
    #[pyo3(get)]
    sequence: u64,
}

impl From<engine::Receipt> for Receipt {
    fn from(receipt: engine::Receipt) -> Self {
        Self {
            sequence: receipt.sequence,
        }
    }
}

impl From<Receipt> for engine::Receipt {
    fn from(receipt: Receipt) -> Self {
        Self {
            sequence: receipt.sequence,
        }
    }
}

#[pymethods]
impl Receipt {
    #[new]
    fn new(sequence: u64) -> Self {
        Self { sequence }
    }

    fn __repr__(&self) -> String {
        format!("Receipt(sequence={})", self.sequence)
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.sequence == other.sequence
    }

    fn __hash__(&self) -> u64 {
        self.sequence
    }
}

#[pyclass(frozen, module = "escapement._native")]
struct NativeEngine {
    inner: Mutex<Option<Arc<engine::Engine>>>,
    max_request_rows: usize,
}

impl NativeEngine {
    fn engine(&self) -> PyResult<Arc<engine::Engine>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Closed::new_err("the engine is closed"))
    }
}

impl Drop for NativeEngine {
    fn drop(&mut self) {
        let inner = self.inner.get_mut().unwrap_or_else(|e| e.into_inner());
        // Python can destroy the last handle without an explicit close.
        // Keep the interpreter available while the engine stops its workers.
        Python::try_attach(|py| py.detach(|| drop(inner.take())));
    }
}

type Delete<'py> = (String, Option<Bound<'py, PyAny>>, Option<Bound<'py, PyAny>>);
type Captured = (String, String, String, bool, Vec<u8>);
type Span = (Option<i64>, Option<i64>);

#[pymethods]
impl NativeEngine {
    #[staticmethod]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (target, *, schema, python, paths, workers, epoch_requests, epoch_rows, max_pending, max_request_rows, batch_rows, partition_interval, stream_groups, seal_after, retention, change_log_rows, settlement_rows, max_request_bytes, history_epochs=None, memory_limit=None, spill_limit=None, staging_reserve=None, pass_rows=None, build_workers=None))]
    fn open(
        py: Python<'_>,
        target: &str,
        schema: Option<String>,
        python: PathBuf,
        paths: Vec<PathBuf>,
        workers: usize,
        epoch_requests: usize,
        epoch_rows: usize,
        max_pending: u64,
        max_request_rows: usize,
        batch_rows: usize,
        partition_interval: f64,
        stream_groups: usize,
        seal_after: Option<f64>,
        retention: Option<f64>,
        change_log_rows: u64,
        settlement_rows: u64,
        max_request_bytes: usize,
        history_epochs: Option<u64>,
        memory_limit: Option<&Bound<'_, PyAny>>,
        spill_limit: Option<&Bound<'_, PyAny>>,
        staging_reserve: Option<&Bound<'_, PyAny>>,
        pass_rows: Option<usize>,
        build_workers: Option<usize>,
    ) -> PyResult<Self> {
        if workers == 0 || batch_rows == 0 || pass_rows == Some(0) || build_workers == Some(0) {
            return Err(Refused::new_err(
                "workers, build_workers, batch_rows and pass_rows must be positive",
            ));
        }
        if max_request_bytes == 0 {
            return Err(Refused::new_err("max_request_bytes must be positive"));
        }
        let storage = engine::store::StoragePolicy {
            partition_interval: nanos(partition_interval, "partition_interval")?,
            stream_groups,
            change_log_rows,
            settlement_rows,
            seal_after: seal_after.map(|s| nanos(s, "seal_after")).transpose()?,
        };
        storage
            .validate()
            .map_err(|e| Refused::new_err(e.to_string()))?;
        let retention = retention.map(|s| nanos(s, "retention")).transpose()?;
        let build_workers = build_workers.unwrap_or(workers);
        let memory_limit = byte_limit("memory_limit", memory_limit)?;
        let mut pool = engine::PythonSettings::new(python);
        pool.path = paths;
        pool.workers = workers;
        let mut settings = engine::Settings {
            epoch_requests,
            epoch_rows,
            max_pending,
            max_request_rows,
            max_request_bytes,
            batch_rows,
            history_epochs,
            ..engine::Settings::default()
        };
        // Bound concurrent in-flight instances to at most twice the Python
        // worker pool size (capped by host parallelism) so workers stay
        // pipelined with storage reads without piling dozens of full stream
        // histories in memory waiting on `Pool::lease`. Build passes have
        // their own pool, and their own threads in proportion to it.
        let max_threads = std::thread::available_parallelism().map_or(1, usize::from);
        settings.repair.threads = workers.saturating_mul(2).min(max_threads).max(1);
        settings.repair.build_threads = build_workers.saturating_mul(2).min(max_threads).max(1);
        if let Some(rows) = pass_rows {
            settings.repair.pass_rows = rows;
        }
        let store = engine::StoreOptions {
            storage,
            retention,
            schema,
            memory_limit,
            spill_limit: byte_limit("spill_limit", spill_limit)?,
            staging_reserve: byte_limit("staging_reserve", staging_reserve)?,
            ..engine::StoreOptions::default()
        };
        let inner = py
            .detach(|| engine::Engine::open_python(target, &store, pool, build_workers, settings))
            .map_err(error)?;
        Ok(Self {
            inner: Mutex::new(Some(Arc::new(inner))),
            max_request_rows,
        })
    }

    /// Reference clock for aligning Python deadlines with Rust commits.
    #[cfg(feature = "replay-profile")]
    fn _profile_clock(&self) -> u64 {
        engine::profile::now()
    }

    /// Transfer per-store stage timings and the overflow count to the runner.
    #[cfg(feature = "replay-profile")]
    fn _drain_profile(&self) -> PyResult<(Vec<engine::profile::Sample>, u64)> {
        let inner = self.engine()?;
        let profile = inner
            .profile()
            .ok_or_else(|| Refused::new_err("store lacks profiling"))?;
        Ok(profile.drain())
    }

    #[pyo3(signature = (source, request_id, rows=None, *, deletes=None))]
    fn write(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        rows: Option<&Bound<'_, PyAny>>,
        deletes: Option<Vec<Delete<'_>>>,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        let deletes = deletes
            .unwrap_or_default()
            .into_iter()
            .map(|(name, start, end)| Ok((name, range(start.as_ref(), end.as_ref())?.interval())))
            .collect::<PyResult<Vec<_>>>()?;
        let room = self
            .max_request_rows
            .checked_sub(deletes.len())
            .ok_or_else(|| Refused::new_err("too many range deletes in one write"))?;
        #[cfg(feature = "replay-profile")]
        let start = engine::profile::now();
        let rows = match rows {
            Some(rows) => arrow::import(rows, room)?,
            None => Vec::new(),
        };
        #[cfg(feature = "replay-profile")]
        let imported = engine::profile::now();
        let id = RequestId::new(source, request_id);
        let receipt = py
            .detach(|| inner.write(id, deletes, rows))
            .map_err(error)?;
        #[cfg(feature = "replay-profile")]
        if let Some(profile) = inner.profile() {
            profile.record(("arrow", receipt.sequence, start, imported));
        }
        Ok(receipt.into())
    }

    fn write_group(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        rows: &Bound<'_, PyAny>,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        let rows = arrow::import(rows, engine::MAX_GROUP_ROWS)?;
        let id = RequestId::new(source, request_id);
        py.detach(|| inner.write_group(id, rows))
            .map(Into::into)
            .map_err(error)
    }

    fn acknowledge_group(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        receipt: Receipt,
    ) -> PyResult<()> {
        let inner = self.engine()?;
        let id = RequestId::new(source, request_id);
        py.detach(|| inner.acknowledge_group(id, receipt.into()))
            .map_err(error)
    }

    fn missing_modules(&self, py: Python<'_>, text: &str) -> PyResult<Vec<(String, String)>> {
        let inner = self.engine()?;
        py.detach(|| inner.missing_modules(&plan(text)?).map_err(error))
    }

    fn activate(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        text: &str,
        modules: Vec<Captured>,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        py.detach(|| {
            let modules = modules
                .into_iter()
                .map(|(module, digest, file, package, bytes)| Module {
                    module,
                    digest,
                    file,
                    package,
                    bytes,
                })
                .collect();
            inner
                .activate(RequestId::new(source, request_id), plan(text)?, modules)
                .map(Into::into)
                .map_err(error)
        })
    }

    fn retire(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        streams: std::collections::BTreeMap<String, u32>,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        let streams = streams
            .into_iter()
            .map(|(name, id)| (name, engine::series::StreamId(id)))
            .collect();
        py.detach(|| inner.retire(RequestId::new(source, request_id), streams))
            .map(Into::into)
            .map_err(error)
    }

    #[pyo3(signature = (request_id, instances=None, *, source="admin"))]
    fn retry(
        &self,
        py: Python<'_>,
        request_id: String,
        instances: Option<Vec<(String, String)>>,
        source: &str,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        let instances = instances
            .unwrap_or_default()
            .into_iter()
            .map(|(template, key)| InstanceId::new(template, key))
            .collect();
        py.detach(|| inner.retry(RequestId::new(source, request_id), instances))
            .map(Into::into)
            .map_err(error)
    }

    /// Admits a pause of `template`'s instances. Returns the receipt once
    /// admitted; the pause applies with its epoch, and takes full effect
    /// once the passes evaluating the template have published
    /// (`wait_paused`).
    #[pyo3(signature = (request_id, template, *, source="admin"))]
    fn pause(
        &self,
        py: Python<'_>,
        request_id: String,
        template: String,
        source: &str,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        py.detach(|| inner.pause(RequestId::new(source, request_id), &template))
            .map(Into::into)
            .map_err(error)
    }

    /// Admits the end of `template`'s pause, without waiting for the work
    /// it lets go on.
    #[pyo3(signature = (request_id, template, *, source="admin"))]
    fn resume(
        &self,
        py: Python<'_>,
        request_id: String,
        template: String,
        source: &str,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        py.detach(|| inner.resume(RequestId::new(source, request_id), &template))
            .map(Into::into)
            .map_err(error)
    }

    /// Each paused template: `{"since": epoch, "state": "pausing" |
    /// "paused"}`.
    fn pauses<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let result = PyDict::new(py);
        for (template, status) in inner.pauses() {
            result.set_item(template, pause_status(py, status)?)?;
        }
        Ok(result)
    }

    /// Waits up to `timeout` seconds until `template`'s pause has taken full
    /// effect, and returns its status. Raises a timeout error if it has
    /// not, and a not-found error if the template is not paused.
    fn wait_paused<'py>(
        &self,
        py: Python<'py>,
        template: String,
        timeout: f64,
    ) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let timeout = duration(timeout, "timeout")?;
        let status = py
            .detach(|| inner.wait_paused(&template, timeout))
            .map_err(error)?;
        pause_status(py, status)
    }

    #[pyo3(signature = (request_id, instances, ranges=None, *, source="admin"))]
    fn recompute(
        &self,
        py: Python<'_>,
        request_id: String,
        instances: Vec<(String, String)>,
        ranges: Option<Vec<Span>>,
        source: &str,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        let instances = instance_ids(instances);
        let ranges = ranges.map(|r| r.into_iter().map(interval).collect());
        py.detach(|| inner.recompute(RequestId::new(source, request_id), instances, ranges))
            .map(Into::into)
            .map_err(error)
    }

    #[pyo3(signature = (instances, ranges=None))]
    fn preview_recompute<'py>(
        &self,
        py: Python<'py>,
        instances: Vec<(String, String)>,
        ranges: Option<Vec<Span>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let instances = instance_ids(instances);
        let ranges: Option<Vec<engine::Interval>> =
            ranges.map(|r| r.into_iter().map(interval).collect());
        let preview = py
            .detach(|| inner.preview_recompute(&instances, ranges.as_deref()))
            .map_err(error)?;
        let result = PyDict::new(py);
        result.set_item("base", preview.base)?;
        let rows = PyDict::new(py);
        for (id, info) in preview.instances {
            let row = PyDict::new(py);
            row.set_item("requested", spans(&info.requested))?;
            row.set_item("effective", spans(&info.effective))?;
            row.set_item("skipped", info.skipped)?;
            row.set_item("reevaluated", spans(&info.reevaluated))?;
            row.set_item("pending", spans(&info.pending))?;
            row.set_item("windows", info.windows)?;
            row.set_item("pending_windows", info.pending_windows)?;
            row.set_item("input_rows", info.input_rows)?;
            row.set_item("output_rows", info.output_rows)?;
            row.set_item("sequential", info.sequential)?;
            row.set_item(
                "downstream",
                info.downstream
                    .into_iter()
                    .map(|id| (id.template, id.key))
                    .collect::<Vec<_>>(),
            )?;
            row.set_item("within_limits", info.within_limits)?;
            row.set_item("potential", potential(py, &info.potential)?)?;
            row.set_item("earliest", info.earliest)?;
            rows.set_item((id.template, id.key), row)?;
        }
        result.set_item("instances", rows)?;
        let downstream = PyDict::new(py);
        for (id, info) in preview.downstream {
            let row = PyDict::new(py);
            row.set_item("potential", potential(py, &info.potential)?)?;
            row.set_item("sequential", info.sequential)?;
            row.set_item("earliest", info.earliest)?;
            row.set_item(
                "via",
                info.via
                    .into_iter()
                    .map(|id| (id.template, id.key))
                    .collect::<Vec<_>>(),
            )?;
            downstream.set_item((id.template, id.key), row)?;
        }
        result.set_item("downstream", downstream)?;
        Ok(result)
    }

    #[pyo3(signature = (request_id, *, source="admin"))]
    fn recomputation<'py>(
        &self,
        py: Python<'py>,
        request_id: String,
        source: &str,
    ) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let id = RequestId::new(source, request_id);
        let status = py.detach(|| inner.recomputation(&id)).map_err(error)?;
        recomputation(py, status)
    }

    #[pyo3(signature = (request_id, timeout, *, source="admin"))]
    fn wait_recomputation<'py>(
        &self,
        py: Python<'py>,
        request_id: String,
        timeout: f64,
        source: &str,
    ) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let timeout = duration(timeout, "timeout")?;
        let id = RequestId::new(source, request_id);
        let status = py
            .detach(|| inner.wait_recomputation(&id, timeout))
            .map_err(error)?;
        recomputation(py, status)
    }

    #[pyo3(signature = (epoch=None, *, after=None, derived=true, built=false, timeout=30.0))]
    fn snapshot(
        &self,
        py: Python<'_>,
        epoch: Option<u64>,
        after: Option<Receipt>,
        derived: bool,
        built: bool,
        timeout: f64,
    ) -> PyResult<Snapshot> {
        let inner = self.engine()?;
        let timeout = duration(timeout, "timeout")?;
        py.detach(|| match (epoch, after) {
            (Some(_), Some(_)) => Err(Error::Refused(
                "snapshot takes either epoch or after".into(),
            )),
            (_, None) if built => Err(Error::Refused("built waits for after".into())),
            (Some(epoch), None) => inner.snapshot_at(epoch),
            (None, Some(_)) if built && !derived => Err(Error::Refused(
                "built waits for derived values: derived=False contradicts it".into(),
            )),
            (None, Some(receipt)) if built => inner.snapshot_built(receipt.into(), timeout),
            (None, Some(receipt)) if derived => inner.snapshot_after(receipt.into(), timeout),
            (None, Some(receipt)) => inner.snapshot_applied(receipt.into(), timeout),
            (None, None) => Ok(inner.snapshot()),
        })
        .map(|inner| Snapshot { inner })
        .map_err(error)
    }

    fn publish_catalog(
        &self,
        py: Python<'_>,
        source: String,
        request_id: String,
        catalog: Vec<u8>,
        text: Option<&str>,
        modules: Vec<Captured>,
    ) -> PyResult<Receipt> {
        let inner = self.engine()?;
        let modules = modules
            .into_iter()
            .map(|(module, digest, file, package, bytes)| Module {
                module,
                digest,
                file,
                package,
                bytes,
            })
            .collect();
        py.detach(|| {
            let plan = text.map(plan).transpose()?;
            inner
                .publish_catalog(RequestId::new(source, request_id), catalog, plan, modules)
                .map(Into::into)
                .map_err(error)
        })
    }

    fn preview<'py>(&self, py: Python<'py>, text: &str) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let preview = py.detach(|| inner.preview(&plan(text)?).map_err(error))?;
        let result = PyDict::new(py);
        result.set_item("base", preview.base)?;
        let instances = PyDict::new(py);
        for (id, info) in preview.instances {
            let row = PyDict::new(py);
            row.set_item("change", format!("{:?}", info.change).to_lowercase())?;
            row.set_item(
                "reasons",
                info.reasons.iter().map(|r| r.name()).collect::<Vec<_>>(),
            )?;
            row.set_item("windows", info.windows)?;
            row.set_item("input_rows", info.input_rows)?;
            row.set_item("output_rows", info.output_rows)?;
            row.set_item(
                "calculate",
                info.calculate.iter().map(|i| span(*i)).collect::<Vec<_>>(),
            )?;
            row.set_item(
                "retract",
                info.retract.iter().map(|i| span(*i)).collect::<Vec<_>>(),
            )?;
            row.set_item("may_change", info.may_change)?;
            row.set_item(
                "affected_by",
                info.affected_by
                    .into_iter()
                    .map(|id| (id.template, id.key))
                    .collect::<Vec<_>>(),
            )?;
            row.set_item("within_limits", info.within_limits)?;
            row.set_item("potential", potential(py, &info.potential)?)?;
            row.set_item("sequential", info.sequential)?;
            row.set_item("earliest", info.earliest)?;
            instances.set_item((id.template, id.key), row)?;
        }
        result.set_item("instances", instances)?;
        Ok(result)
    }

    fn status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let inner = self.engine()?;
        let status = py.detach(|| inner.status());
        let result = PyDict::new(py);
        result.set_item("published", status.published)?;
        result.set_item("retention", status.retention)?;
        result.set_item("accepted", status.accepted)?;
        result.set_item("applied", status.applied)?;
        result.set_item("evaluated", status.evaluated)?;
        result.set_item("eligible", status.eligible)?;
        result.set_item("oldest_evaluator_pin", status.oldest_evaluator_pin)?;
        result.set_item("evaluator_pins", status.evaluator_pins)?;
        result.set_item("settled", status.settled)?;
        result.set_item("generation", status.generation)?;
        result.set_item("layout", status.layout)?;
        result.set_item("change_log", status.change_log)?;
        result.set_item("sealed_files", status.sealed_files)?;
        result.set_item("retired_files", status.retired_files)?;
        let upkeep = PyDict::new(py);
        upkeep.set_item("cuts", status.upkeep.cuts)?;
        upkeep.set_item("settled_rows", status.upkeep.settled_rows)?;
        upkeep.set_item("max_cut_rows", status.upkeep.max_cut_rows)?;
        upkeep.set_item("max_swap_bytes", status.upkeep.max_swap_bytes)?;
        upkeep.set_item("cut_ns", status.upkeep.cut_ns)?;
        upkeep.set_item("settle_ns", status.upkeep.settle_ns)?;
        upkeep.set_item("swaps", status.upkeep.swaps)?;
        upkeep.set_item("swap_wait_ns", status.upkeep.swap_wait_ns)?;
        upkeep.set_item("swap_hold_ns", status.upkeep.swap_hold_ns)?;
        upkeep.set_item("max_swap_hold_ns", status.upkeep.max_swap_hold_ns)?;
        upkeep.set_item("parquet_rows", status.upkeep.parquet_rows)?;
        upkeep.set_item("parquet_bytes", status.upkeep.parquet_bytes)?;
        upkeep.set_item("max_group_rows", status.upkeep.max_group_rows)?;
        result.set_item("upkeep", upkeep)?;
        result.set_item("upkeep_fault", &status.upkeep_fault)?;
        result.set_item("pending", status.pending())?;
        result.set_item("admissions", status.admissions)?;
        result.set_item("fault", status.fault)?;
        result.set_item("evaluator_fault", status.evaluator_fault)?;
        result.set_item("prune_fault", status.prune_fault)?;
        let evaluating = match status.evaluating {
            Some(e) => {
                let d = PyDict::new(py);
                d.set_item("kind", e.kind)?;
                d.set_item("after", e.after)?;
                d.set_item("through", e.through)?;
                d.set_item("epoch", e.epoch)?;
                d.set_item("phase", e.phase)?;
                d.set_item("instances_total", e.instances_total)?;
                d.set_item("instances_done", e.instances_done)?;
                d.set_item("windows_done", e.windows_done)?;
                d.set_item("output_rows", e.output_rows)?;
                d.set_item("rows", e.rows)?;
                d.set_item("differences", e.differences)?;
                Some(d)
            }
            None => None,
        };
        result.set_item("evaluating", evaluating)?;
        let backfilling = match status.backfilling {
            Some(b) => {
                let d = PyDict::new(py);
                d.set_item("instances_remaining", b.instances_remaining)?;
                Some(d)
            }
            None => None,
        };
        result.set_item("backfilling", backfilling)?;
        Ok(result)
    }

    #[pyo3(signature = (after=0, limit=1000))]
    fn epochs<'py>(
        &self,
        py: Python<'py>,
        after: u64,
        limit: usize,
    ) -> PyResult<Bound<'py, PyList>> {
        let inner = self.engine()?;
        let epochs = py.detach(|| inner.epochs(after, limit)).map_err(error)?;
        let result = PyList::empty(py);
        for epoch in epochs {
            let row = PyDict::new(py);
            row.set_item("epoch", epoch.epoch)?;
            row.set_item("requests", epoch.requests)?;
            row.set_item("activated", epoch.activated)?;
            row.set_item("evaluated", epoch.evaluated)?;
            let (committed, report) = match epoch.note {
                Some(note) => (
                    Some(note.committed),
                    Some(json(py, note.report.to_string())?),
                ),
                None => (None, None),
            };
            row.set_item("committed", committed)?;
            row.set_item("report", report)?;
            result.append(row)?;
        }
        Ok(result)
    }

    fn epochs_of(&self, py: Python<'_>, receipts: Vec<Receipt>) -> PyResult<Vec<Option<u64>>> {
        let inner = self.engine()?;
        let receipts: Vec<_> = receipts.into_iter().map(Into::into).collect();
        py.detach(|| inner.epochs_of(&receipts)).map_err(error)
    }

    /// The import policy shares the maintenance connection with settlement.
    /// Release the GIL before waiting on it so other producers can proceed.
    fn begin_import(&self, py: Python<'_>, kind: &str, start: i64, end: i64) -> PyResult<()> {
        let inner = self.engine()?;
        let kind = engine::series::StreamKind::parse(kind).map_err(|e| error(e.into()))?;
        py.detach(|| inner.begin_import(kind, engine::Interval::new(start, end)))
            .map_err(error)
    }

    /// Release the completed prefix without waiting for a Parquet write.
    fn advance_import(&self, py: Python<'_>, kind: &str, through: i64) -> PyResult<()> {
        let inner = self.engine()?;
        let kind = engine::series::StreamKind::parse(kind).map_err(|e| error(e.into()))?;
        py.detach(|| inner.advance_import(kind, through))
            .map_err(error)
    }

    /// Return the durable unfinished interval after a restart.
    fn pending_import(&self, py: Python<'_>, kind: &str) -> PyResult<Option<(i64, i64)>> {
        let inner = self.engine()?;
        let kind = engine::series::StreamKind::parse(kind).map_err(|e| error(e.into()))?;
        py.detach(|| inner.pending_import(kind))
            .map(|interval| interval.map(|span| (span.start, span.end)))
            .map_err(error)
    }

    /// Release the GIL while the maintenance writer drains a fixed cut.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.engine()?;
        py.detach(|| inner.flush()).map_err(error)
    }

    fn prune(&self, py: Python<'_>, before: u64) -> PyResult<u64> {
        let inner = self.engine()?;
        py.detach(|| inner.prune(before)).map_err(error)
    }

    /// Acquire an offline owner and release the GIL through verification.
    #[staticmethod]
    #[pyo3(signature = (source, destination, *, memory_limit=None))]
    fn repack<'py>(
        py: Python<'py>,
        source: PathBuf,
        destination: PathBuf,
        memory_limit: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let options = engine::StoreOptions {
            memory_limit: byte_limit("memory_limit", memory_limit)?,
            ..Default::default()
        };
        let report = py
            .detach(|| engine::store::DuckStore::repack(&source, &destination, &options))
            .map_err(|e| error(Error::Store(e)))?;
        let result = PyDict::new(py);
        result.set_item("epoch", report.epoch)?;
        result.set_item("before", disk_usage(py, report.before)?)?;
        result.set_item("after", disk_usage(py, report.after)?)?;
        Ok(result)
    }

    /// Copies the store to a new DuckDB directory. See `Engine.backup`.
    /// The GIL is released for the copy, which can take minutes.
    fn backup(&self, py: Python<'_>, path: std::path::PathBuf) -> PyResult<u64> {
        let inner = self.engine()?;
        py.detach(|| inner.backup(&path)).map_err(error)
    }

    #[pyo3(signature = (*, drain=true, timeout=None))]
    fn close(&self, py: Python<'_>, drain: bool, timeout: Option<f64>) -> PyResult<bool> {
        let timeout = timeout.map(|t| duration(t, "timeout")).transpose()?;
        // The handle stays until the engine has stopped, so that a close
        // that runs out of time can be waited on again, and `status` still
        // reports the drain meanwhile. Submissions are refused by the
        // engine itself from the moment the close begins.
        let Some(inner) = self.inner.lock().unwrap_or_else(|e| e.into_inner()).clone() else {
            return Ok(true);
        };
        let closed = py.detach(|| inner.shutdown(drain, timeout));
        // A fault is returned only once the engine has stopped.
        if !matches!(closed, Ok(false)) {
            self.inner.lock().unwrap_or_else(|e| e.into_inner()).take();
        }
        closed.map_err(error)
    }
}

/// A published epoch to read as of.
///
/// Every read on a snapshot sees its epoch, however many are published
/// meanwhile, and no read waits for an epoch being built. Each snapshot holds
/// a retention lease on its epoch until it is dropped. Times are UTC
/// nanoseconds. A `start` or `end` is an integer or a timezone-aware
/// `datetime`; the start is included, the end excluded, and `None` leaves
/// that side open.
///
/// Methods that return readings return `Batches`, an Arrow stream read from
/// storage as it is consumed. A snapshot and its streams keep the store
/// open until they are released.
#[pyclass(frozen, module = "escapement")]
struct Snapshot {
    inner: engine::Snapshot,
}

fn names(streams: &[String]) -> Vec<&str> {
    streams.iter().map(String::as_str).collect()
}

#[pymethods]
impl Snapshot {
    /// The epoch every read on the snapshot is as of.
    #[getter]
    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    /// The sequence of the last request the snapshot reflects, 0 for none.
    /// It reflects that request and every one before it.
    #[getter]
    fn applied(&self) -> u64 {
        self.inner.applied()
    }

    /// The cursor `G` at the snapshot: the epoch whose source readings its
    /// derived values reflect. A derived stream whose `describe` has no
    /// `behind` holds its function applied to the sources as of this epoch.
    #[getter]
    fn evaluated(&self, py: Python<'_>) -> PyResult<u64> {
        py.detach(|| self.inner.evaluated()).map_err(error)
    }

    /// The SHA-256 digest of the application catalog published at this epoch, if any.
    #[getter]
    fn catalog_revision(&self, py: Python<'_>) -> PyResult<Option<String>> {
        py.detach(|| self.inner.catalog_revision()).map_err(error)
    }

    /// The opaque application catalog bytes published at this epoch, if any.
    fn catalog<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let bytes = py.detach(|| self.inner.catalog()).map_err(error)?;
        Ok(bytes.map(|b| PyBytes::new(py, &b)))
    }

    /// The readings of each named stream in the range.
    ///
    /// Returns `Batches` with columns `stream` (dictionary-encoded), `time`
    /// (UTC nanosecond timestamps), `number` and `text`; each row sets one of
    /// the last two. Rows are ordered by stream name, then time. With
    /// `newest_first`, each stream's readings run newest first. With
    /// `limit`, each stream gives at most that many: its first, or with
    /// `newest_first` its last.
    ///
    /// `values="number"` returns only the readings that are numbers, and
    /// `values="text"` only those that are text; the limit counts only
    /// those. `None` returns both.
    ///
    /// A name no stream has gives no rows, as a stream nothing has been
    /// written to yet: the result still has the columns above.
    #[pyo3(signature = (streams, *, start=None, end=None, limit=None, newest_first=false, values=None))]
    #[allow(clippy::too_many_arguments)]
    fn read(
        &self,
        py: Python<'_>,
        streams: Vec<String>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        newest_first: bool,
        values: Option<&str>,
    ) -> PyResult<arrow::Batches> {
        let range = range(start, end)?;
        let values = match values {
            None => None,
            Some("number") => Some(engine::Values::Number),
            Some("text") => Some(engine::Values::Text),
            Some(other) => {
                return Err(Refused::new_err(format!(
                    "values must be \"number\", \"text\" or None, not {other:?}"
                )));
            }
        };
        py.detach(|| {
            self.inner.read(&engine::Read {
                streams: &names(&streams),
                range,
                limit,
                newest_first,
                values,
            })
        })
        .map(arrow::Batches::new)
        .map_err(error)
    }

    /// How much of each stream lies in the range.
    ///
    /// Returns a list of dictionaries with `stream`, `count`, and the times
    /// of the `first` and `last` readings, in name order, for the streams
    /// with a reading in the range. `streams=None` asks about every stream.
    /// Names no stream has are left out, as they have no readings.
    #[pyo3(signature = (streams=None, *, start=None, end=None))]
    fn extent<'py>(
        &self,
        py: Python<'py>,
        streams: Option<Vec<String>>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let range = range(start, end)?;
        let named = streams.as_deref().map(names);
        let extents = py
            .detach(|| self.inner.extent(named.as_deref(), range))
            .map_err(error)?;
        let result = PyList::empty(py);
        for extent in extents {
            let row = PyDict::new(py);
            row.set_item("stream", extent.stream)?;
            row.set_item("count", extent.count)?;
            row.set_item("first", extent.first)?;
            row.set_item("last", extent.last)?;
            result.append(row)?;
        }
        Ok(result)
    }

    /// What each stream is, and for a derived one, how current.
    ///
    /// Returns a list of dictionaries in name order, for every stream when
    /// `streams` is `None`:
    ///
    /// - `stream`: the name;
    /// - `id`: the stream's ID at the snapshot, which names this lifetime
    ///   of the name and is what `Engine.retire` checks;
    /// - `kind`: `"source"` or `"derived"`;
    /// - `instance`: the `(template, key)` that outputs a derived stream at
    ///   the snapshot, or `None`;
    /// - `behind`: `None` when the stream reflects the snapshot's
    ///   `evaluated` epoch. Otherwise a dictionary with `frontier`, the first
    ///   anchor not built (windows anchored before it are current; `None`
    ///   when nothing is), `reflects`, the epoch the output from the
    ///   frontier on reflects, or an earlier one, and `reason`, the first
    ///   that applies:
    ///   - `"activating"`: a plan activated after `evaluated` adds,
    ///     redefines or rebinds the instance, and the evaluator has not
    ///     reached it yet;
    ///   - `"failed"`, with `kind`, `message` and the failed `windows`: its
    ///     function failed, and its frontier stays at the first failure
    ///     until a retry is due;
    ///   - `"held"`, with `by`, the failed, building or activating
    ///     instances upstream: it reads an instance that is behind, and is
    ///     built only as far as that input is;
    ///   - `"backfilling"`: its own windows from the frontier on are being
    ///     built, in build passes.
    ///
    /// Raises `NotFound` for a name absent at this snapshot. On DuckDB
    /// this includes an output or a source between retirement and reuse.
    #[pyo3(signature = (streams=None))]
    fn describe<'py>(
        &self,
        py: Python<'py>,
        streams: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let named = streams.as_deref().map(names);
        let descriptions = py
            .detach(|| self.inner.describe(named.as_deref()))
            .map_err(error)?;
        let result = PyList::empty(py);
        for description in descriptions {
            let row = PyDict::new(py);
            row.set_item("stream", description.stream)?;
            row.set_item("id", description.id.0)?;
            row.set_item("kind", description.kind.as_str())?;
            row.set_item(
                "instance",
                description.instance.map(|id| (id.template, id.key)),
            )?;
            let behind = description
                .behind
                .map(|behind| describe_behind(py, behind))
                .transpose()?;
            row.set_item("behind", behind)?;
            result.append(row)?;
        }
        Ok(result)
    }

    /// The plan active at the snapshot, as plan JSON: a dictionary of
    /// `templates`, `instances` and `bindings`.
    fn plan<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        json(
            py,
            py.detach(|| {
                self.inner
                    .plan()
                    .map(|plan| engine::plan_json(&plan).to_string())
            })
            .map_err(error)?,
        )
    }

    /// Where each stream may differ between epoch `epoch` and the
    /// snapshot.
    ///
    /// Returns a dictionary from stream name to a list of `(start, end)`
    /// spans, `None` marking an open side, that holds every reading that
    /// differs. It is exact for a few changes, and otherwise a few intervals
    /// that cover them. Streams that did not change are left out, as are
    /// names no stream has. `streams=None` asks about every stream.
    /// On DuckDB a name that ended or changed identity since `epoch`
    /// returns `[(None, None)]`. Discard the old contents for that name.
    #[pyo3(signature = (epoch, streams=None))]
    fn changed_since<'py>(
        &self,
        py: Python<'py>,
        epoch: u64,
        streams: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let named = streams.as_deref().map(names);
        let changed = py
            .detach(|| self.inner.changed_since(epoch, named.as_deref()))
            .map_err(error)?;
        let result = PyDict::new(py);
        for (stream, intervals) in changed {
            result.set_item(
                stream,
                intervals.iter().map(|i| span(*i)).collect::<Vec<_>>(),
            )?;
        }
        Ok(result)
    }

    /// Every version of each stream in the range that the snapshot can
    /// see.
    ///
    /// Returns `Batches` with the columns of `read`, then `since`, the epoch
    /// that wrote the version, and `until`, the epoch that ended it, null
    /// for a version current at the snapshot. Rows are ordered by stream
    /// name, time and `since`. With `after`, only the versions that began
    /// or ended after that epoch are returned. Each name selects the
    /// lifetime visible at this snapshot. Retirement emits no per-row
    /// deletions. When updating a copy, use `changed_since` to invalidate
    /// ended or reused names. `streams=None` reads every visible stream.
    #[pyo3(signature = (streams=None, *, start=None, end=None, after=None))]
    fn versions(
        &self,
        py: Python<'_>,
        streams: Option<Vec<String>>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        after: Option<u64>,
    ) -> PyResult<arrow::Batches> {
        let range = range(start, end)?;
        let named = streams.as_deref().map(names);
        py.detach(|| self.inner.versions(named.as_deref(), range, after))
            .map(arrow::Batches::new)
            .map_err(error)
    }

    /// Map unfinished (template, key) pairs to their describe() behind
    /// records. Current instances are omitted. Check evaluated before
    /// comparing reflects with a fixed input epoch.
    fn behind<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let records = py.detach(|| self.inner.behind()).map_err(error)?;
        let result = PyDict::new(py);
        for (id, record) in records {
            result.set_item((id.template, id.key), describe_behind(py, record)?)?;
        }
        Ok(result)
    }

    /// The rows the plan tables have held that the snapshot can see.
    ///
    /// Returns a dictionary of `templates`, `instances` and `bindings`, each
    /// row with the fields of plan JSON plus `since` and `until` epochs,
    /// `until` being `None` for a row active at the snapshot. With `after`,
    /// only the rows that began or ended after that epoch.
    /// With `template`, filter all three tables before JSON conversion.
    /// For one template, `through` limits the page to an inclusive epoch
    /// at or before the snapshot, even before reading retention.
    #[pyo3(signature = (after=None, *, template=None, through=None))]
    fn plan_versions<'py>(
        &self,
        py: Python<'py>,
        after: Option<u64>,
        template: Option<String>,
        through: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        json(
            py,
            py.detach(|| {
                let rows = match template {
                    Some(name) => self.inner.template_versions(
                        &name,
                        after,
                        through.unwrap_or(self.inner.epoch()),
                    ),
                    None if through.is_none() => self.inner.plan_versions(after),
                    None => Err(engine::Error::Refused("through requires a template".into())),
                };
                rows.map(|rows| rows.json().to_string())
            })
            .map_err(error)?,
        )
    }
}

/// `(start, end)` pairs, either `None` for no bound, as an interval.
fn interval((start, end): Span) -> engine::Interval {
    engine::Interval::new(start.unwrap_or(i64::MIN), end.unwrap_or(i64::MAX))
}

fn instance_ids(pairs: Vec<(String, String)>) -> std::collections::BTreeSet<InstanceId> {
    pairs
        .into_iter()
        .map(|(template, key)| InstanceId::new(template, key))
        .collect()
}

fn spans(set: &engine::geometry::IntervalSet) -> Vec<Span> {
    set.iter().map(|i| span(*i)).collect()
}

/// Potential downstream work as a dictionary (`Engine.preview`,
/// `Engine.preview_recompute`).
fn potential<'py>(py: Python<'py>, work: &engine::Potential) -> PyResult<Bound<'py, PyDict>> {
    let row = PyDict::new(py);
    row.set_item("anchors", spans(&work.anchors))?;
    row.set_item("windows", work.windows)?;
    row.set_item("input_rows", work.input_rows)?;
    row.set_item("uncertain", work.uncertain)?;
    Ok(row)
}

/// A pause's status as a dictionary (`Engine.pauses`).
fn pause_status(py: Python<'_>, status: engine::PauseStatus) -> PyResult<Bound<'_, PyDict>> {
    let row = PyDict::new(py);
    row.set_item("since", status.since)?;
    let state = match status.state {
        engine::PauseState::Pausing => "pausing",
        engine::PauseState::Paused => "paused",
    };
    row.set_item("state", state)?;
    Ok(row)
}

/// A recomputation's status as a dictionary (`Engine.recomputation`).
fn recomputation(py: Python<'_>, status: engine::Recomputation) -> PyResult<Bound<'_, PyDict>> {
    let result = PyDict::new(py);
    result.set_item("source", &status.request.source)?;
    result.set_item("request_id", &status.request.id)?;
    result.set_item("sequence", status.sequence)?;
    result.set_item("applied", status.applied)?;
    result.set_item("epoch", status.epoch)?;
    result.set_item("state", format!("{:?}", status.state).to_lowercase())?;
    let rows = PyDict::new(py);
    for (id, info) in status.instances {
        let row = PyDict::new(py);
        row.set_item("state", format!("{:?}", info.state).to_lowercase())?;
        row.set_item("requested", spans(&info.requested))?;
        row.set_item("completed", spans(&info.completed))?;
        row.set_item("remaining", spans(&info.remaining))?;
        row.set_item("superseded", spans(&info.superseded))?;
        row.set_item("reason", info.reason)?;
        let error = match info.error {
            Some(engine::RecordError::Failed {
                kind,
                message,
                windows,
            }) => {
                let e = PyDict::new(py);
                e.set_item("kind", kind)?;
                e.set_item("message", message)?;
                e.set_item(
                    "windows",
                    windows.iter().map(|i| span(*i)).collect::<Vec<_>>(),
                )?;
                Some(e)
            }
            None => None,
        };
        row.set_item("error", error)?;
        row.set_item(
            "held_by",
            info.held_by
                .into_iter()
                .map(|id| (id.template, id.key))
                .collect::<Vec<_>>(),
        )?;
        let windows = PyDict::new(py);
        windows.set_item("evaluated", info.windows.evaluated)?;
        windows.set_item("remaining", info.windows.remaining)?;
        row.set_item("windows", windows)?;
        rows.set_item((id.template, id.key), row)?;
    }
    result.set_item("instances", rows)?;
    Ok(result)
}

fn span(interval: engine::Interval) -> Span {
    (
        (interval.start != i64::MIN).then_some(interval.start),
        (interval.end != i64::MAX).then_some(interval.end),
    )
}

fn describe_behind(py: Python<'_>, behind: engine::Behind) -> PyResult<Bound<'_, PyDict>> {
    let row = PyDict::new(py);
    row.set_item(
        "frontier",
        (behind.frontier != i64::MIN).then_some(behind.frontier),
    )?;
    row.set_item("reflects", behind.reflects)?;
    match behind.reason {
        engine::Reason::Backfilling => row.set_item("reason", "backfilling")?,
        engine::Reason::Paused { since } => {
            row.set_item("reason", "paused")?;
            row.set_item("since", since)?;
        }
        engine::Reason::Activating => row.set_item("reason", "activating")?,
        engine::Reason::Held { by } => {
            row.set_item("reason", "held")?;
            row.set_item(
                "by",
                by.into_iter()
                    .map(|id| (id.template, id.key))
                    .collect::<Vec<_>>(),
            )?;
        }
        engine::Reason::Error(engine::RecordError::Failed {
            kind,
            message,
            windows,
        }) => {
            row.set_item("reason", "failed")?;
            row.set_item("kind", kind)?;
            row.set_item("message", message)?;
            row.set_item(
                "windows",
                windows.iter().map(|i| span(*i)).collect::<Vec<_>>(),
            )?;
        }
    }
    Ok(row)
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<NativeEngine>()?;
    module.add_class::<Receipt>()?;
    module.add_class::<Snapshot>()?;
    module.add_class::<arrow::Batches>()?;
    let py = module.py();
    module.add("EscapementError", py.get_type::<EscapementError>())?;
    module.add("Refused", py.get_type::<Refused>())?;
    module.add("Capacity", py.get_type::<Capacity>())?;
    module.add("Closed", py.get_type::<Closed>())?;
    module.add("Timeout", py.get_type::<Timeout>())?;
    module.add("NotFound", py.get_type::<NotFound>())?;
    module.add("Fault", py.get_type::<Fault>())?;
    // The workspace version; a release tag's must match it.
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
