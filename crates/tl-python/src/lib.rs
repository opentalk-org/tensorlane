//! Native Python worker bindings. Convert typed projections and results
//! at the Python boundary and deliver bounded Arrow batches.
#![forbid(unsafe_code)]
mod frame;
mod input;
mod keys;
mod output;
mod values;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

const FRAME_ROWS: usize = 1024;
const MAX_BYTES: usize = 256 << 20;
fn invalid(e: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(e.to_string())
}

#[pymodule]
fn tensorlane_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("FRAME_ROWS", FRAME_ROWS)?;
    m.add("FRAME", MAX_BYTES)?;
    m.add_class::<input::Inputs>()?;
    m.add_class::<input::Call>()?;
    m.add_class::<output::Output>()?;
    m.add_class::<output::Writer>()?;
    m.add_class::<frame::Frame>()?;
    Ok(())
}
