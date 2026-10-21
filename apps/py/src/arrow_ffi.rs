//! Arrow batches between Rust and pyarrow through the C stream interface (no copies).
#![allow(unsafe_code)]

use arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use pyo3::prelude::*;

/// Hand a reader to pyarrow as a `pyarrow.RecordBatchReader`.
pub fn to_reader(py: Python<'_>, reader: Box<dyn RecordBatchReader + Send>) -> PyResult<Py<PyAny>> {
    let mut stream = Box::new(FFI_ArrowArrayStream::new(reader));
    let addr = &mut *stream as *mut FFI_ArrowArrayStream as usize;
    let pa = py.import("pyarrow")?;
    // pyarrow moves the stream out of `stream` (leaving it released), so dropping the box
    // afterwards frees only the empty struct.
    let r = pa
        .getattr("RecordBatchReader")?
        .call_method1("_import_from_c", (addr,))?;
    drop(stream);
    Ok(r.unbind())
}

pub fn batch_to_reader(py: Python<'_>, batch: RecordBatch) -> PyResult<Py<PyAny>> {
    let schema = batch.schema();
    to_reader(py, Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
}

/// Read every batch (at least one, possibly empty) of a pyarrow `RecordBatchReader`, `RecordBatch` or `Table`.
pub fn from_py(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let pa = py.import("pyarrow")?;
    let reader = if obj.is_instance(&pa.getattr("RecordBatchReader")?)? {
        obj.clone()
    } else if obj.is_instance(&pa.getattr("RecordBatch")?)? {
        pa.getattr("RecordBatchReader")?
            .call_method1("from_batches", (obj.getattr("schema")?, vec![obj.clone()]))?
    } else {
        obj.call_method0("to_reader")?
    };
    let mut stream = Box::new(FFI_ArrowArrayStream::empty());
    let addr = &mut *stream as *mut FFI_ArrowArrayStream as usize;
    reader.call_method1("_export_to_c", (addr,))?;
    // SAFETY: pyarrow filled `stream` with a valid Arrow C stream; the reader takes it over.
    let reader =
        unsafe { ArrowArrayStreamReader::from_raw(&mut *stream as *mut FFI_ArrowArrayStream) }
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    let schema = reader.schema();
    let batches = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    if batches.is_empty() {
        return Ok(vec![RecordBatch::new_empty(schema)]);
    }
    Ok(batches)
}

/// One batch from Python (several are concatenated).
pub fn batch_from_py(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let batches = from_py(py, obj)?;
    match batches.len() {
        1 => Ok(batches.into_iter().next().unwrap()),
        _ => arrow::compute::concat_batches(&batches[0].schema(), &batches)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string())),
    }
}
