//! `fieldgraph._native` (docs/contracts.md §5.6): the local `Runtime`, the cluster `Client`, and
//! the worker's link to its node. Arguments and results are Arrow (C data interface), `str`,
//! `bytes` or JSON-able values; every call releases the GIL while it waits on the runtime.

mod actor;
mod errors;
mod runtime;

use arrow_array::builder::BufferBuilder;
use errors::Raise;
use fg_link::{Link, Stream};
use fg_model::wire::Msg;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyMemoryView};
use std::sync::OnceLock;

/// The process's async runtime; every native call blocks on it with the GIL released.
pub(crate) fn rt() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        let mut b = tokio::runtime::Builder::new_multi_thread();
        b.enable_all().thread_name("fg").build().expect("a tokio runtime")
    })
}

/// Runs `f` on the runtime with the GIL released.
pub(crate) fn block<T: Send>(py: Python<'_>, f: impl Future<Output = T> + Send) -> T {
    py.detach(|| rt().block_on(f))
}

/// `{hash: path}` as a run's blob rows (`hash` utf8, `bytes` large_binary), each file read once.
pub(crate) fn blob_rows(
    blobs: Option<&Bound<pyo3::types::PyDict>>,
) -> PyResult<Vec<arrow_array::RecordBatch>> {
    use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch, StringArray};
    use fg_model::rpc::BLOBS;
    let Some(blobs) = blobs.filter(|b| !b.is_empty()) else { return Ok(vec![]) };
    let (mut hashes, mut bytes) = (vec![], vec![]);
    for (hash, path) in blobs.iter() {
        hashes.push(hash.extract::<String>()?);
        bytes.push(std::fs::read(path.str()?.to_str()?)?);
    }
    let hash: ArrayRef = std::sync::Arc::new(StringArray::from(hashes));
    let bytes: ArrayRef = std::sync::Arc::new(LargeBinaryArray::from_iter_values(bytes));
    let rows = RecordBatch::try_from_iter([("hash", hash), ("bytes", bytes)]).and_then(|b| {
        let marked = b.schema().as_ref().clone().with_metadata([(BLOBS.into(), String::new())].into());
        b.with_schema(std::sync::Arc::new(marked))
    });
    Ok(vec![rows.map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?])
}

/// The worker's link to its node; each accepted stream is one call.
#[pyclass(frozen)]
struct WorkerLink {
    link: Link,
}

#[pymethods]
impl WorkerLink {
    /// The next call stream, or `None` once the node is gone.
    fn accept(&self, py: Python<'_>) -> Option<CallStream> {
        block(py, self.link.accept()).map(|stream| CallStream { stream })
    }
}

/// One call stream: encoded messages in and out.
#[pyclass(frozen)]
struct CallStream {
    stream: Stream,
}

#[pymethods]
impl CallStream {
    /// The next message, encoded; `None` once the node closed the stream.
    fn recv(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let Some(msg) = block(py, self.stream.recv()).py()? else { return Ok(None) };
        let bytes = PyBytes::new(py, &msg.encode().py()?);
        Ok(Some(PyMemoryView::from(&bytes)?.into_any().unbind()))
    }

    fn send(&self, py: Python<'_>, data: &[u8]) -> PyResult<()> {
        let mut buf = BufferBuilder::<u8>::new(data.len());
        buf.append_slice(data);
        let msg = Msg::decode(buf.finish()).py()?;
        block(py, self.stream.send(msg)).py()
    }
}

/// The worker's link: dials `FG_WORKER_LINK`.
#[pyfunction]
fn worker_link(py: Python<'_>) -> PyResult<WorkerLink> {
    let path = std::env::var(fg_link::WORKER_ENV).map_err(|_| {
        errors::FieldgraphError::new_err(format!("{} is not set: not a worker", fg_link::WORKER_ENV))
    })?;
    let link = block(py, Link::dial(path.as_ref())).py()?;
    Ok(WorkerLink { link })
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("PlanningError", m.py().get_type::<errors::PlanningError>())?;
    m.add("FieldgraphError", m.py().get_type::<errors::FieldgraphError>())?;
    m.add_class::<runtime::Runtime>()?;
    m.add_class::<runtime::Client>()?;
    m.add_class::<runtime::Batches>()?;
    m.add_class::<runtime::Lines>()?;
    m.add_class::<actor::ActorReply>()?;
    m.add_class::<WorkerLink>()?;
    m.add_class::<CallStream>()?;
    m.add_function(wrap_pyfunction!(worker_link, m)?)
}
