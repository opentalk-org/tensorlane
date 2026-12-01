//! `fieldgraph._native` (docs/contracts.md §5.6): the local `Runtime`, the cluster `Client`, and
//! the worker's link to its node. Arguments and results are Arrow (C data interface), `str`,
//! `bytes` or JSON-able values; every call releases the GIL while it waits on the runtime.

mod actor;
mod errors;
mod runtime;

use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
use arrow_pyarrow::PyArrowType;
use errors::Raise;
use fg_link::{Link, Stream};
use fg_model::wire::Msg;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::sync::Arc;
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

/// One call stream: messages in and out as (meta JSON, batch or None), framed here (wire.rs).
#[pyclass(frozen)]
struct CallStream {
    stream: Stream,
}

type Message = (String, Option<PyArrowType<RecordBatch>>);

#[pymethods]
impl CallStream {
    /// The next message's meta and batch (a view of the received bytes); `None` once the node
    /// closed the stream.
    fn recv(&self, py: Python<'_>) -> PyResult<Option<Message>> {
        let Some(mut msg) = block(py, self.stream.recv()).py()? else { return Ok(None) };
        let batch = msg.batch_mut().map(|b| std::mem::replace(b, RecordBatch::new_empty(b.schema())));
        let meta = serde_json::to_string(&msg).map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Some((meta, batch.map(PyArrowType))))
    }

    #[pyo3(signature = (meta, batch=None))]
    fn send(&self, py: Python<'_>, meta: &str, batch: Option<PyArrowType<RecordBatch>>) -> PyResult<()> {
        let mut msg: Msg = serde_json::from_str(meta).map_err(|e| PyValueError::new_err(e.to_string()))?;
        match (msg.batch_mut(), batch) {
            (Some(slot), Some(b)) => *slot = b.0,
            (None, Some(_)) => return Err(PyValueError::new_err(format!("{meta} carries no batch"))),
            _ => {}
        }
        block(py, self.stream.send(msg)).py()
    }

    /// Sends the file at `path` as a new blob: `BlobPut{hash: null, len}`, then `Batch [data]`
    /// pieces of `chunk` bytes, read here without passing through Python.
    fn send_file(&self, py: Python<'_>, path: &str, chunk: usize) -> PyResult<()> {
        use std::io::Read;
        let mut file = std::fs::File::open(path)?;
        let len = file.metadata()?.len();
        let put = Msg::BlobPut(fg_model::wire::BlobPut { hash: None, len });
        block(py, self.stream.send(put)).py()?;
        let mut buf = vec![0; chunk.max(1)];
        loop {
            let n = py.detach(|| file.read(&mut buf))?;
            if n == 0 {
                return Ok(());
            }
            let data: ArrayRef = Arc::new(BinaryArray::from_iter_values([&buf[..n]]));
            let piece = RecordBatch::try_from_iter([("data", data)])
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            block(py, self.stream.send(Msg::Batch(piece))).py()?;
        }
    }
}

/// The hash of each value of a one-column batch, as cell keys hash argument values (fg-logic
/// keys.rs).
#[pyfunction]
fn value_keys<'py>(py: Python<'py>, batch: PyArrowType<RecordBatch>) -> PyResult<Vec<Bound<'py, PyBytes>>> {
    let [column] = batch.0.columns() else {
        return Err(PyValueError::new_err("value_keys takes a batch of one column"));
    };
    let keys = fg_logic::keys::value_keys(column.as_ref()).py()?;
    Ok(keys.iter().map(|k| PyBytes::new(py, &k.0)).collect())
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

/// Bytes this process's Link carriers have copied so far (the speed suite's copy count).
#[pyfunction]
fn copied_bytes() -> u64 {
    fg_link::copied_bytes()
}

/// Requests `rt` has sent to its coordinator so far (docs/requests.md counts them).
#[pyfunction]
fn requests(rt: PyRef<runtime::Runtime>) -> u64 {
    rt.client().next.load(std::sync::atomic::Ordering::Relaxed)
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
    m.add_function(wrap_pyfunction!(copied_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(requests, m)?)?;
    m.add_function(wrap_pyfunction!(value_keys, m)?)?;
    m.add_function(wrap_pyfunction!(worker_link, m)?)
}
