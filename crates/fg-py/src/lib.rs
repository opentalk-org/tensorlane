//! `fieldgraph._native` (docs/contracts.md §5.6): the local `Runtime`, the cluster `Client`, and
//! the worker's link to its node. Arguments and results are Arrow (C data interface), `str`,
//! `bytes` or JSON-able values; every call releases the GIL while it waits on the runtime.

mod actor;
mod blobs;
mod errors;
mod lane;
mod rows;
mod runtime;

use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
use arrow_pyarrow::{FromPyArrow, PyArrowType, ToPyArrow};
use errors::Raise;
use fg_embed::Answer;
use fg_link::{Link, Stream};
use fg_model::wire::Msg;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Weak};

/// The process's async runtime while a native object holds a `Hold` of it: the last one to go
/// stops it, so a process with no project open keeps no runtime threads or descriptors.
static RT: Mutex<Weak<Shared>> = Mutex::new(Weak::new());

struct Shared(Option<tokio::runtime::Runtime>);

impl Drop for Shared {
    fn drop(&mut self) {
        if let Some(rt) = self.0.take() {
            rt.shutdown_background(); // joins nothing: a runtime thread may be waiting for the GIL
        }
    }
}

/// A share of the runtime, held (as the last field) by each object whose sockets and tasks live
/// on it.
#[derive(Clone)]
pub(crate) struct Hold(Arc<Shared>);

impl Hold {
    pub(crate) fn new() -> Hold {
        let mut held = RT.lock().unwrap();
        if let Some(shared) = held.upgrade() {
            return Hold(shared);
        }
        let mut b = tokio::runtime::Builder::new_multi_thread();
        let rt = b.enable_all().thread_name("fg").build().expect("a tokio runtime");
        let shared = Arc::new(Shared(Some(rt)));
        *held = Arc::downgrade(&shared);
        Hold(shared)
    }
}

/// Runs `f` on the runtime with the GIL released.
pub(crate) fn block<T: Send>(py: Python<'_>, f: impl Future<Output = T> + Send) -> T {
    let hold = Hold::new();
    py.detach(|| hold.0.0.as_ref().expect("a runtime until its last Hold goes").block_on(f))
}

/// `block` for a wait of any length: it checks Python's signals every 50 ms, so ctrl-c raises
/// `KeyboardInterrupt` at once (dropping `f`).
pub(crate) fn block_signals<T: Send>(py: Python<'_>, f: impl Future<Output = T> + Send) -> PyResult<T> {
    let (hold, mut f) = (Hold::new(), Box::pin(f));
    let rt = hold.0.0.as_ref().expect("a runtime until its last Hold goes");
    loop {
        let tick = std::time::Duration::from_millis(50);
        match py.detach(|| rt.block_on(async { tokio::time::timeout(tick, &mut f).await })) {
            Ok(out) => return Ok(out),
            Err(_) => py.check_signals()?,
        }
    }
}

/// Answer rows as `pyarrow.RecordBatch`es, read with credit.
#[pyclass(frozen)]
pub(crate) struct Batches {
    pub(crate) answer: tokio::sync::Mutex<Answer>,
    pub(crate) _hold: Hold,
}

#[pymethods]
impl Batches {
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let next = block(py, async { self.answer.lock().await.next().await }).py()?;
        next.map(|b| b.to_pyarrow(py)).transpose()
    }
}

/// Log lines: the `line` column of the answer rows.
#[pyclass]
pub(crate) struct Lines {
    rows: Batches,
    lines: VecDeque<String>,
}

#[pymethods]
impl Lines {
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<String>> {
        while self.lines.is_empty() {
            let Some(batch) = self.rows.__next__(py)? else { return Ok(None) };
            let batch = RecordBatch::from_pyarrow_bound(&batch)?;
            let column = batch
                .column_by_name("line")
                .ok_or_else(|| errors::FieldgraphError::new_err("logs: no line column"))?;
            let column = arrow_array::cast::AsArray::as_string_opt::<i32>(column.as_ref());
            let column = column.ok_or_else(|| errors::FieldgraphError::new_err("logs: line is not utf8"))?;
            self.lines.extend(column.iter().map(|l| l.unwrap_or_default().to_owned()));
        }
        Ok(self.lines.pop_front())
    }
}

/// The worker's link to its node; each accepted stream is one call.
#[pyclass(frozen)]
struct WorkerLink {
    link: Link,
    hold: Hold,
}

#[pymethods]
impl WorkerLink {
    /// The next call stream, or `None` once the node is gone.
    fn accept(&self, py: Python<'_>) -> Option<CallStream> {
        block(py, self.link.accept()).map(|stream| CallStream { stream, _hold: self.hold.clone() })
    }
}

/// One call stream: messages in and out as (meta JSON, batch or None), framed here (wire.rs).
#[pyclass(frozen)]
struct CallStream {
    stream: Stream,
    _hold: Hold,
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

/// The seed for the next chain link after checkpoint `state` (docs/contracts.md §6).
#[pyfunction]
fn link_seed(call_key: &str, state: &[u8]) -> PyResult<u64> {
    let call: fg_model::ids::Key = call_key.parse().py()?;
    let state_hash = blake3::hash(state);
    let parts = [&call.0[..], &state_hash.as_bytes()[..fg_model::ids::WIDTH]];
    let key = fg_model::ids::Key::derive(fg_model::ids::Domain::Link, &parts);
    Ok(fg_logic::keys::seed(&key))
}

/// The worker's link: dials `FG_WORKER_LINK`.
#[pyfunction]
fn worker_link(py: Python<'_>) -> PyResult<WorkerLink> {
    let path = std::env::var(fg_link::WORKER_ENV).map_err(|_| {
        errors::FieldgraphError::new_err(format!("{} is not set: not a worker", fg_link::WORKER_ENV))
    })?;
    let hold = Hold::new();
    let link = block(py, Link::dial(path.as_ref())).py()?;
    Ok(WorkerLink { link, hold })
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

/// Closes the stores this process hosts (registered with `atexit`).
#[pyfunction]
fn close_all(py: Python<'_>) {
    py.detach(fg_embed::close_all)
}

#[pyfunction]
fn unpin_job(py: Python<'_>, rt: PyRef<runtime::Runtime>, id: &str) -> PyResult<()> {
    let jid: fg_model::ids::JobId = id.parse().py()?;
    let c = rt.client();
    block(py, async move { c.rpc(fg_model::wire::Rpc::Unpin { job: jid }, vec![]).await }).py().map(drop)
}

#[pyfunction]
#[pyo3(signature = (rt, pin_key, kind, label=None))]
fn pin_edge(
    py: Python<'_>,
    rt: PyRef<runtime::Runtime>,
    pin_key: String,
    kind: String,
    label: Option<String>,
) -> PyResult<()> {
    let c = rt.client();
    block(py, async move { c.rpc(fg_model::wire::Rpc::PinEdge { pin_key, kind, label }, vec![]).await })
        .py()
        .map(drop)
}

#[pyfunction]
fn unpin_edge(py: Python<'_>, rt: PyRef<runtime::Runtime>, pin_key: String) -> PyResult<()> {
    let c = rt.client();
    block(py, async move { c.rpc(fg_model::wire::Rpc::UnpinEdge { pin_key }, vec![]).await }).py().map(drop)
}

#[pyfunction]
#[pyo3(signature = (rt, target, dry_run=true, force=false))]
fn cache_drop(
    py: Python<'_>,
    rt: PyRef<runtime::Runtime>,
    target: String,
    dry_run: bool,
    force: bool,
) -> PyResult<String> {
    let c = rt.client();
    let (reply, _) =
        block(
            py,
            async move { c.rpc(fg_model::wire::Rpc::CacheDrop { target, dry_run, force }, vec![]).await },
        )
        .py()?;
    match reply {
        fg_model::wire::Reply::Json(s) => Ok(s),
        other => Err(errors::FieldgraphError::new_err(format!("cache_drop: unexpected reply {other:?}"))),
    }
}

#[pyfunction]
#[pyo3(signature = (tlane, tvar=None))]
fn inspect_lane<'py>(py: Python<'py>, tlane: &str, tvar: Option<&str>) -> PyResult<Bound<'py, PyAny>> {
    let rep = fg_lane::inspect::inspect_lane_source(tlane, tvar).map_err(errors::PlanningError::new_err)?;
    let text = serde_json::to_string(&rep).map_err(|e| errors::PlanningError::new_err(e.to_string()))?;
    py.import("json")?.call_method1("loads", (text,))
}

#[pyfunction]
#[pyo3(signature = (rt, pricing_json=None))]
fn cache_summary(
    py: Python<'_>,
    rt: PyRef<runtime::Runtime>,
    pricing_json: Option<String>,
) -> PyResult<String> {
    let c = rt.client();
    let (reply, _) =
        block(py, async move { c.rpc(fg_model::wire::Rpc::CacheSummary { pricing_json }, vec![]).await })
            .py()?;
    match reply {
        fg_model::wire::Reply::Json(s) => Ok(s),
        other => Err(errors::FieldgraphError::new_err(format!("cache_summary: unexpected reply {other:?}"))),
    }
}

#[pyfunction]
fn cache_simulate(py: Python<'_>, rt: PyRef<runtime::Runtime>, spec_json: String) -> PyResult<String> {
    let c = rt.client();
    let (reply, _) =
        block(py, async move { c.rpc(fg_model::wire::Rpc::CacheSimulate { spec_json }, vec![]).await })
            .py()?;
    match reply {
        fg_model::wire::Reply::Json(s) => Ok(s),
        other => Err(errors::FieldgraphError::new_err(format!("cache_simulate: unexpected reply {other:?}"))),
    }
}

#[pyfunction]
fn cache_dollar_gc(py: Python<'_>, rt: PyRef<runtime::Runtime>, spec_json: String) -> PyResult<String> {
    let c = rt.client();
    let (reply, _) =
        block(py, async move { c.rpc(fg_model::wire::Rpc::CacheDollarGc { spec_json }, vec![]).await })
            .py()?;
    match reply {
        fg_model::wire::Reply::Json(s) => Ok(s),
        other => {
            Err(errors::FieldgraphError::new_err(format!("cache_dollar_gc: unexpected reply {other:?}")))
        }
    }
}

#[pyfunction]
#[pyo3(signature = (text, uri, method, line = 0, col = 0))]
fn lsp_query(text: &str, uri: &str, method: &str, line: u32, col: u32) -> String {
    fg_lane::lsp::lsp_one_shot(uri, text, method, line, col)
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    fg_embed::warm_ctx();
    m.add("PlanningError", m.py().get_type::<errors::PlanningError>())?;
    m.add("FieldgraphError", m.py().get_type::<errors::FieldgraphError>())?;
    m.add_class::<runtime::Runtime>()?;
    m.add_class::<runtime::Client>()?;
    m.add_class::<Batches>()?;
    m.add_class::<Lines>()?;
    m.add_class::<actor::ActorReply>()?;
    m.add_class::<actor::ActorMethod>()?;
    m.add_class::<WorkerLink>()?;
    m.add_class::<CallStream>()?;
    m.add_function(wrap_pyfunction!(rows::call_rows, m)?)?;
    m.add_function(wrap_pyfunction!(rows::encode_dicts, m)?)?;
    m.add_function(wrap_pyfunction!(copied_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(requests, m)?)?;
    m.add_function(wrap_pyfunction!(value_keys, m)?)?;
    m.add_function(wrap_pyfunction!(link_seed, m)?)?;
    m.add_function(wrap_pyfunction!(worker_link, m)?)?;
    m.add_function(wrap_pyfunction!(close_all, m)?)?;
    m.add_function(wrap_pyfunction!(unpin_job, m)?)?;
    m.add_function(wrap_pyfunction!(pin_edge, m)?)?;
    m.add_function(wrap_pyfunction!(unpin_edge, m)?)?;
    m.add_function(wrap_pyfunction!(cache_drop, m)?)?;
    m.add_function(wrap_pyfunction!(inspect_lane, m)?)?;
    m.add_function(wrap_pyfunction!(cache_summary, m)?)?;
    m.add_function(wrap_pyfunction!(cache_simulate, m)?)?;
    m.add_function(wrap_pyfunction!(cache_dollar_gc, m)?)?;
    m.add_function(wrap_pyfunction!(lsp_query, m)?)?;
    m.py().import("atexit")?.call_method1("register", (m.getattr("close_all")?,))?;
    Ok(())
}
