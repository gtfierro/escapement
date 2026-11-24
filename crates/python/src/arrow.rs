//! Ownership transfer for the Arrow PyCapsule interface.
//!
//! The Python capsule retains the C struct allocation. Arrow moves the
//! contents and marks the original released when a consumer takes it.

use crate::{Closed, Refused, rows};
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{
    Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StructArray, make_array,
};
use engine::schema::ArrowError;
use escapement_engine as engine;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyTuple};
use std::sync::Mutex;

/// Arrow record batches, read from storage as they are consumed.
///
/// `Batches` implements the Arrow PyCapsule stream interface, so
/// `pyarrow.RecordBatchReader.from_stream`, `pyarrow.table`,
/// `polars.DataFrame` and other Arrow consumers take it without a copy. It
/// can be consumed once. An error met while reading reaches the consuming
/// library as an Arrow error.
#[pyclass(frozen, module = "escapement_next")]
pub(crate) struct Batches {
    inner: Mutex<Option<engine::Batches>>,
}

impl Batches {
    pub fn new(inner: engine::Batches) -> Self {
        Self {
            inner: Mutex::new(Some(inner)),
        }
    }
}

#[pymethods]
impl Batches {
    /// Exports the batches as an Arrow C stream capsule. The requested
    /// schema is ignored: consumers can cast after import.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        // Schema requests are best-effort. Read streams always offer their
        // engine schema, and the consumer can cast after import.
        let _ = requested_schema;
        let mut batches = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| Closed::new_err("this Arrow stream has already been exported"))?;
        let schema = batches.schema();
        let pending = std::iter::from_fn(move || {
            // The consumer can invoke get_next with the GIL already held.
            // Release it while the engine fetches and assembles each page.
            Python::attach(|py| py.detach(|| batches.next()))
                .map(|batch| batch.map_err(|error| ArrowError::ExternalError(Box::new(error))))
        });
        let reader = RecordBatchIterator::new(pending, schema);
        PyCapsule::new_with_value(
            py,
            FFI_ArrowArrayStream::new(Box::new(reader)),
            c"arrow_array_stream",
        )
    }
}

fn invalid(error: impl std::fmt::Display) -> PyErr {
    Refused::new_err(format!("invalid Arrow write: {error}"))
}

pub(crate) fn import(object: &Bound<'_, PyAny>, limit: usize) -> PyResult<Vec<engine::Row>> {
    let py = object.py();
    if object.hasattr("__arrow_c_stream__")? {
        let capsule = object.call_method0("__arrow_c_stream__")?;
        let pointer = capsule
            .cast::<PyCapsule>()
            .map_err(invalid)?
            .pointer_checked(Some(c"arrow_array_stream"))
            .map_err(invalid)?;
        // SAFETY: the exporter returned a named Arrow C stream capsule,
        // which stays alive as Arrow moves its callbacks and private data.
        let mut reader = unsafe { RecordBatchStreamReader::from_raw(pointer.as_ptr().cast()) }
            .map_err(invalid)?;
        return py.detach(|| {
            let mut result = Vec::new();
            // Check the schema even for a stream that yields no batches.
            rows::extend(&mut result, &RecordBatch::new_empty(reader.schema()), limit)?;
            for batch in &mut reader {
                rows::extend(&mut result, &batch.map_err(invalid)?, limit)?;
            }
            Ok(result)
        });
    }

    if !object.hasattr("__arrow_c_array__")? {
        return Err(invalid("expected an Arrow stream or record batch"));
    }
    let exported = object.call_method0("__arrow_c_array__")?;
    let pair = exported.cast::<PyTuple>().map_err(invalid)?;
    if pair.len() != 2 {
        return Err(invalid(
            "an Arrow array must export a schema and an array capsule",
        ));
    }
    let schema = pair
        .get_item(0)?
        .cast_into::<PyCapsule>()
        .map_err(invalid)?;
    let array = pair
        .get_item(1)?
        .cast_into::<PyCapsule>()
        .map_err(invalid)?;
    let schema_ptr = schema
        .pointer_checked(Some(c"arrow_schema"))
        .map_err(invalid)?;
    let array_ptr = array
        .pointer_checked(Some(c"arrow_array"))
        .map_err(invalid)?;
    // SAFETY: the names identify valid Arrow C structs, and the capsules
    // remain alive throughout import. Only the array's ownership moves.
    let array = unsafe {
        let schema = &*schema_ptr.as_ptr().cast::<FFI_ArrowSchema>();
        let array = FFI_ArrowArray::from_raw(array_ptr.as_ptr().cast());
        if array.is_released() {
            return Err(invalid("the Arrow array was already released"));
        }
        make_array(from_ffi(array, schema).map_err(invalid)?)
    };
    py.detach(|| {
        let array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("expected a record batch or struct array"))?;
        if array.null_count() != 0 {
            return Err(invalid("the struct has null rows"));
        }
        let mut result = Vec::new();
        rows::extend(&mut result, &RecordBatch::from(array.clone()), limit)?;
        Ok(result)
    })
}
