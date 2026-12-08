//! Blobs between the client and the store: the `{hash: path}` files a request uploads, as rows
//! marked `rpc::BLOBS`, and ranged reads of a stored blob over one `blob/<n>` stream of the client's
//! link (contracts.md `GetBlob`: the coordinator answers as a node answers its peers).

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, cast::AsArray,
};
use fg_embed::Client;
use fg_model::wire::{BlobGet, Mark, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyString, PyTuple};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock};

#[derive(Clone)]
pub(crate) enum ReplyVal {
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
    Null,
    Batch(RecordBatch),
    Err(String, String, String),
}

pub(crate) type ReplyRes = std::result::Result<ReplyVal, String>;

impl ReplyVal {
    pub(crate) fn from_row(b: &RecordBatch, i: usize) -> Self {
        if let (Some(t), Some(m), Some(tb)) = (
            b.column_by_name("type_name").and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            b.column_by_name("message").and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            b.column_by_name("traceback").and_then(|c| c.as_any().downcast_ref::<StringArray>()),
        ) && t.is_valid(i)
        {
            return Self::Err(t.value(i).to_owned(), m.value(i).to_owned(), tb.value(i).to_owned());
        }
        if let Ok(idx) = b.schema().index_of("value")
            && b.schema().field(idx).metadata().is_empty()
            && (b.num_columns() == 1 || b.column_by_name("type_name").is_some())
        {
            let c = b.column(idx);
            if c.is_null(i) {
                return Self::Null;
            }
            if let Some(a) = c.as_any().downcast_ref::<Int64Array>() {
                return Self::Int(a.value(i));
            }
            if let Some(a) = c.as_any().downcast_ref::<Float64Array>() {
                return Self::Float(a.value(i));
            }
            if let Some(a) = c.as_any().downcast_ref::<BooleanArray>() {
                return Self::Bool(a.value(i));
            }
            if let Some(a) = c.as_any().downcast_ref::<StringArray>() {
                return Self::Str(a.value(i).to_owned());
            }
        }
        Self::Batch(b.slice(i, 1))
    }

    pub(crate) fn from_msg(msg: Msg) -> ReplyRes {
        match msg {
            Msg::Return(r) if r.body.num_rows() == 1 => Ok(Self::from_row(&r.body, 0)),
            Msg::Return(r) => Ok(Self::Batch(r.body)),
            Msg::Error { type_name, message, traceback } => Ok(Self::Err(type_name, message, traceback)),
            other => Err(format!("actor reply: unexpected {other:?}")),
        }
    }
}

pub(crate) enum BatchOut {
    Ints(Int64Array),
    Rows(Vec<ReplyVal>),
}

pub(crate) struct BatchSlot {
    pub(crate) vals: OnceLock<std::result::Result<BatchOut, String>>,
    waiting: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

impl BatchSlot {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            vals: OnceLock::new(),
            waiting: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        })
    }
    pub(crate) fn set(&self, v: std::result::Result<BatchOut, String>) {
        let _ = self.vals.set(v);
        if self.waiting.load(std::sync::atomic::Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }
    pub(crate) async fn wait(&self) {
        loop {
            self.waiting.store(true, std::sync::atomic::Ordering::SeqCst);
            let n = self.notify.notified();
            if self.vals.get().is_some() {
                return;
            }
            n.await;
        }
    }
}

pub(crate) struct BatchTx(pub(crate) Option<Arc<BatchSlot>>);
impl BatchTx {
    pub(crate) fn send(mut self, v: std::result::Result<BatchOut, String>) {
        if let Some(s) = self.0.take() {
            s.set(v);
        }
    }
}
impl Drop for BatchTx {
    fn drop(&mut self) {
        if let Some(s) = self.0.take() {
            s.set(Err("the actor session ended".into()));
        }
    }
}

pub(crate) struct ReplySlot {
    pub(crate) val: OnceLock<ReplyRes>,
    waiting: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}
impl ReplySlot {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            val: OnceLock::new(),
            waiting: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        })
    }
    pub(crate) fn set(&self, v: ReplyRes) {
        let _ = self.val.set(v);
        if self.waiting.load(std::sync::atomic::Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }
    pub(crate) async fn wait(&self) -> ReplyRes {
        loop {
            self.waiting.store(true, std::sync::atomic::Ordering::SeqCst);
            let n = self.notify.notified();
            if let Some(v) = self.val.get() {
                return v.clone();
            }
            n.await;
        }
    }
}
pub(crate) struct SlotTx(pub(crate) Option<Arc<ReplySlot>>);
impl SlotTx {
    pub(crate) fn send(mut self, v: ReplyRes) {
        if let Some(s) = self.0.take() {
            s.set(v);
        }
    }
}
impl Drop for SlotTx {
    fn drop(&mut self) {
        if let Some(s) = self.0.take() {
            s.set(Err("the actor session ended".into()));
        }
    }
}

pub(crate) enum OwedTx {
    Batch(BatchTx, usize),
    One(SlotTx),
}

pub(crate) fn deliver_reply(got: std::result::Result<Msg, String>, owed: OwedTx) {
    match owed {
        OwedTx::One(tx) => tx.send(got.and_then(ReplyVal::from_msg)),
        OwedTx::Batch(tx, n) => match got {
            Ok(Msg::Return(r)) if r.body.num_rows() == n => {
                if r.body.num_columns() == 1
                    && r.body.schema().field(0).name() == "value"
                    && r.body.schema().field(0).metadata().is_empty()
                    && let Some(a) = r.body.column(0).as_any().downcast_ref::<Int64Array>()
                    && a.null_count() == 0
                {
                    tx.send(Ok(BatchOut::Ints(a.clone())));
                } else {
                    tx.send(Ok(BatchOut::Rows((0..n).map(|i| ReplyVal::from_row(&r.body, i)).collect())));
                }
            }
            Ok(Msg::Error { type_name, message, traceback }) => {
                tx.send(Ok(BatchOut::Rows(vec![ReplyVal::Err(type_name, message, traceback); n])));
            }
            Ok(other) => tx.send(Err(format!("actor reply: unexpected {other:?}"))),
            Err(e) => tx.send(Err(e)),
        },
    }
}

pub(crate) fn reply_to_py(py: Python<'_>, conn: &Py<PyAny>, val: &ReplyVal) -> PyResult<Py<PyAny>> {
    use arrow_pyarrow::PyArrowType;
    use pyo3::IntoPyObjectExt;
    match val {
        ReplyVal::Int(v) => (*v).into_py_any(py),
        ReplyVal::Float(v) => (*v).into_py_any(py),
        ReplyVal::Bool(v) => (*v).into_py_any(py),
        ReplyVal::Str(v) => v.as_str().into_py_any(py),
        ReplyVal::Null => Ok(py.None()),
        ReplyVal::Err(t, m, tb) => {
            let err = py.import("fieldgraph.worker")?.call_method1("remote_error", (t, m, tb))?;
            Err(PyErr::from_value(err))
        }
        ReplyVal::Batch(b) => {
            let rows = conn.bind(py).call_method1("_decode", (PyArrowType(b.clone()),))?;
            let row = rows.get_item(0)?;
            if let Ok(tn) = row.get_item("type_name")
                && !tn.is_none()
            {
                let err = py.import("fieldgraph.worker")?.call_method1(
                    "remote_error",
                    (tn, row.get_item("message")?, row.get_item("traceback")?),
                )?;
                return Err(PyErr::from_value(err));
            }
            Ok(row.get_item("value")?.unbind())
        }
    }
}

/// Builds a 1-row `RecordBatch` for plain positional scalar args, or `None` to fall back to PyArrow.
pub(crate) fn plain_args(args: &Bound<'_, PyTuple>) -> Option<RecordBatch> {
    if args.is_empty() {
        return None;
    }
    let mut cols: Vec<(String, ArrayRef)> = Vec::with_capacity(args.len());
    for (i, v) in args.iter().enumerate() {
        let arr: ArrayRef = if v.is_none() {
            Arc::new(arrow_array::NullArray::new(1))
        } else if v.is_instance_of::<PyBool>() {
            Arc::new(BooleanArray::from(vec![v.extract::<bool>().ok()?]))
        } else if v.is_instance_of::<PyInt>() {
            Arc::new(Int64Array::from(vec![v.extract::<i64>().ok()?]))
        } else if v.is_instance_of::<PyFloat>() {
            Arc::new(Float64Array::from(vec![v.extract::<f64>().ok()?]))
        } else if v.is_instance_of::<PyString>() {
            Arc::new(StringArray::from(vec![v.extract::<String>().ok()?]))
        } else {
            return None;
        };
        cols.push((format!("_{i}"), arr));
    }
    RecordBatch::try_from_iter(cols).ok()
}

/// `{hash: path}` as `(hash, path)` pairs to stream into an RPC.
pub(crate) fn blob_paths(blobs: Option<&Bound<pyo3::types::PyDict>>) -> PyResult<Vec<(String, PathBuf)>> {
    let Some(blobs) = blobs.filter(|b| !b.is_empty()) else { return Ok(vec![]) };
    let mut out = Vec::with_capacity(blobs.len());
    for (hash, path) in blobs.iter() {
        out.push((hash.extract::<String>()?, PathBuf::from(path.str()?.to_str()?)));
    }
    Ok(out)
}

/// Where blob `hash` is stored (its pack location) and its length.
pub(crate) async fn locate(client: &Client, hash: String) -> Result<([u8; 16], u64)> {
    match client.rpc(Rpc::GetBlob { hash }, vec![]).await?.0 {
        Reply::Blob(b) => Ok((b.at, b.len)),
        other => Err(fg_embed::unexpected(&other)),
    }
}

/// Bytes `range` of blob `hash` stored at `at` (`None`: the coordinator locates it), and its length.
pub(crate) async fn read(
    client: &Client,
    hash: String,
    at: Option<[u8; 16]>,
    range: Range<u64>,
) -> Result<(Vec<u8>, u64)> {
    let n = client.next.fetch_add(1, Relaxed);
    let stream = client.link().open(&format!("blob/{n}")).await?;
    let mut data = Vec::with_capacity(range.end.saturating_sub(range.start).min(64 << 20) as usize);
    stream.send(Msg::BlobGet(BlobGet { hash: hash.clone(), at, range })).await?;
    stream.close().await;
    let mut len = None;
    loop {
        match stream.recv().await? {
            Some(Msg::BlobInfo(info)) => len = Some(info.len),
            Some(Msg::Batch(b)) => {
                let pieces = b.column(0).as_binary_opt::<i32>();
                let pieces =
                    pieces.ok_or_else(|| Error::Invalid(format!("blob {hash}: a piece is not binary")))?;
                pieces.iter().flatten().for_each(|p| data.extend_from_slice(p));
            }
            Some(Msg::Mark(Mark::End)) => break,
            Some(Msg::Failed(f)) => return Err(f.into()),
            _ => return Err(Error::Failed(format!("blob {hash}: the answer ended early"))),
        }
    }
    let len = len.ok_or_else(|| Error::Failed(format!("blob {hash}: no BlobInfo")))?;
    Ok((data, len))
}
