#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod arrow;
mod rows;

use engine::{Error, InstanceId, Module, Plan, Range, RequestId, StoreError};
use escapement_engine as engine;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyInt, PyList};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

create_exception!(_next, EscapementError, PyException);
create_exception!(_next, Refused, EscapementError);
create_exception!(_next, Capacity, EscapementError);
create_exception!(_next, Closed, EscapementError);
create_exception!(_next, Timeout, EscapementError);
create_exception!(_next, NotFound, EscapementError);
create_exception!(_next, Fault, EscapementError);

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

fn duration(seconds: f64, name: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|_| Refused::new_err(format!("{name} must be a finite nonnegative duration")))
}

fn ns(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    const INVALID: &str =
        "time must be an integer nanosecond timestamp or a timezone-aware datetime";
    if value.is_instance_of::<PyInt>() && !value.is_instance_of::<PyBool>() {
        return value
            .extract()
            .map_err(|_| Refused::new_err("time is outside the signed 64-bit range"));
    }
    let datetime = value.py().import("datetime")?;
    let class = datetime.getattr("datetime")?;
    if !value.is_instance(&class)? || value.call_method0("utcoffset")?.is_none() {
        return Err(Refused::new_err(INVALID));
    }
    let utc = datetime.getattr("timezone")?.getattr("utc")?;
    let origin = class.call_method1("fromtimestamp", (0, utc))?;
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
    py.import("json")?.call_method1("loads", (text,))
}

#[derive(Clone)]
#[pyclass(frozen, from_py_object, module = "escapement_next")]
struct Receipt {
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

#[pyclass(frozen, module = "escapement_next._next")]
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
    #[pyo3(signature = (target, *, schema, python, paths, workers, refresh_workers, epoch_requests, max_pending, max_request_rows, batch_rows, refresh_interval))]
    fn open(
        py: Python<'_>,
        target: &str,
        schema: Option<String>,
        python: PathBuf,
        paths: Vec<PathBuf>,
        workers: usize,
        refresh_workers: usize,
        epoch_requests: usize,
        max_pending: u64,
        max_request_rows: usize,
        batch_rows: usize,
        refresh_interval: f64,
    ) -> PyResult<Self> {
        if workers == 0 || refresh_workers == 0 || batch_rows == 0 {
            return Err(Refused::new_err(
                "worker counts and batch_rows must be positive",
            ));
        }
        let mut epochs = engine::PythonSettings::new(python);
        epochs.path = paths;
        epochs.workers = workers;
        let mut refresh = epochs.clone();
        refresh.workers = refresh_workers;
        let settings = engine::Settings {
            epoch_requests,
            max_pending,
            max_request_rows,
            batch_rows,
            refresh_interval: duration(refresh_interval, "refresh_interval")?,
            ..engine::Settings::default()
        };
        let store = engine::StoreOptions {
            schema,
            ..engine::StoreOptions::default()
        };
        let inner = py
            .detach(|| engine::Engine::open_python(target, &store, epochs, refresh, settings))
            .map_err(error)?;
        Ok(Self {
            inner: Mutex::new(Some(Arc::new(inner))),
            max_request_rows,
        })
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
        let rows = match rows {
            Some(rows) => arrow::import(rows, room)?,
            None => Vec::new(),
        };
        py.detach(|| inner.write(RequestId::new(source, request_id), deletes, rows))
            .map(Into::into)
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

    #[pyo3(signature = (epoch=None, *, after=None, timeout=30.0))]
    fn snapshot(
        &self,
        py: Python<'_>,
        epoch: Option<u64>,
        after: Option<Receipt>,
        timeout: f64,
    ) -> PyResult<Snapshot> {
        let inner = self.engine()?;
        let timeout = duration(timeout, "timeout")?;
        py.detach(|| match (epoch, after) {
            (Some(_), Some(_)) => Err(Error::Refused(
                "snapshot takes either epoch or after".into(),
            )),
            (Some(epoch), None) => inner.snapshot_at(epoch),
            (None, Some(receipt)) => inner.snapshot_after(receipt.into(), timeout),
            (None, None) => Ok(inner.snapshot()),
        })
        .map(|inner| Snapshot { inner })
        .map_err(error)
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
            row.set_item("windows", info.windows)?;
            row.set_item("input_rows", info.input_rows)?;
            row.set_item("output_rows", info.output_rows)?;
            row.set_item("may_change", info.may_change)?;
            row.set_item("within_limits", info.within_limits)?;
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
        result.set_item("pending", status.pending())?;
        result.set_item("admissions", status.admissions)?;
        result.set_item("fault", status.fault)?;
        result.set_item(
            "refreshing",
            status
                .refreshing
                .map(|(id, epoch)| ((id.template, id.key), epoch)),
        )?;
        result.set_item("refresh_fault", status.refresh_fault)?;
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

    fn prune(&self, py: Python<'_>, before: u64) -> PyResult<u64> {
        let inner = self.engine()?;
        py.detach(|| inner.prune(before)).map_err(error)
    }

    #[pyo3(signature = (*, drain=true))]
    fn close(&self, py: Python<'_>, drain: bool) -> PyResult<()> {
        py.detach(|| {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner()).take();
            match inner {
                Some(inner) => inner.shutdown(drain).map_err(error),
                None => Ok(()),
            }
        })
    }
}

#[pyclass(frozen, module = "escapement_next")]
struct Snapshot {
    inner: engine::Snapshot,
}

fn names(streams: &[String]) -> Vec<&str> {
    streams.iter().map(String::as_str).collect()
}

#[pymethods]
impl Snapshot {
    #[getter]
    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    #[pyo3(signature = (streams, *, start=None, end=None, limit=None, newest_first=false))]
    fn read(
        &self,
        py: Python<'_>,
        streams: Vec<String>,
        start: Option<&Bound<'_, PyAny>>,
        end: Option<&Bound<'_, PyAny>>,
        limit: Option<usize>,
        newest_first: bool,
    ) -> PyResult<arrow::Batches> {
        let range = range(start, end)?;
        py.detach(|| {
            self.inner.read(&engine::Read {
                streams: &names(&streams),
                range,
                limit,
                newest_first,
            })
        })
        .map(arrow::Batches::new)
        .map_err(error)
    }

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

    #[pyo3(signature = (after=None))]
    fn plan_versions<'py>(
        &self,
        py: Python<'py>,
        after: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        json(
            py,
            py.detach(|| {
                self.inner
                    .plan_versions(after)
                    .map(|rows| rows.json().to_string())
            })
            .map_err(error)?,
        )
    }
}

fn span(interval: engine::Interval) -> Span {
    (
        (interval.start != i64::MIN).then_some(interval.start),
        (interval.end != i64::MAX).then_some(interval.end),
    )
}

fn describe_behind(py: Python<'_>, behind: engine::Behind) -> PyResult<Bound<'_, PyDict>> {
    let row = PyDict::new(py);
    row.set_item("reflects", behind.reflects)?;
    match behind.reason {
        engine::Reason::Refreshing => row.set_item("reason", "refreshing")?,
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
        engine::Reason::Error(engine::RecordError::Rejected { reader, message }) => {
            row.set_item("reason", "rejected")?;
            row.set_item("reader", (reader.template, reader.key))?;
            row.set_item("message", message)?;
        }
    }
    Ok(row)
}

#[pymodule]
fn _next(module: &Bound<'_, PyModule>) -> PyResult<()> {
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
    Ok(())
}
