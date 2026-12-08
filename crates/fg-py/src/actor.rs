//! Actor handles (contract/actors.md): `ActorOpen` answers where each of the actor's ranks
//! serves it, and the handle's `actor/<name>/<n>/<ticket>` stream to each rank's node (rank r
//! above 0 hosts it as `<name>@<r>`) carries every call in order; rank 0's replies come back in
//! the same order. At most 64 calls are unanswered and 64 MiB of arguments retained (an
//! oversized call waits until it is alone). Closing the streams ends the session after the calls
//! sent: `actor_stop` then waits until the actor's log is committed.

use crate::block;
use crate::errors::{FieldgraphError, Raise};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_pyarrow::PyArrowType;
use fg_embed::Client as Rpcs;
use fg_link::{Link, Stream};
use fg_model::rpc::ActorRoute;
use fg_model::wire::{ActorCall, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyTimeoutError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyString, PyTuple};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

const CALLS: usize = 64;
const BYTES: usize = 64 << 20;

#[derive(Clone)]
enum ReplyVal {
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
    Null,
    Batch(RecordBatch),
    Err(String, String, String),
}

impl ReplyVal {
    fn from_msg(msg: Msg) -> std::result::Result<Self, String> {
        match msg {
            Msg::Return(r) => {
                let b = r.body;
                if b.num_rows() == 1
                    && b.num_columns() == 1
                    && b.schema().field(0).name() == "value"
                    && b.schema().field(0).metadata().is_empty()
                {
                    let c = b.column(0);
                    if c.is_null(0) {
                        return Ok(Self::Null);
                    }
                    if let Some(a) = c.as_any().downcast_ref::<Int64Array>() {
                        return Ok(Self::Int(a.value(0)));
                    }
                    if let Some(a) = c.as_any().downcast_ref::<Float64Array>() {
                        return Ok(Self::Float(a.value(0)));
                    }
                    if let Some(a) = c.as_any().downcast_ref::<BooleanArray>() {
                        return Ok(Self::Bool(a.value(0)));
                    }
                    if let Some(a) = c.as_any().downcast_ref::<StringArray>() {
                        return Ok(Self::Str(a.value(0).to_owned()));
                    }
                }
                Ok(Self::Batch(b))
            }
            Msg::Error { type_name, message, traceback } => Ok(Self::Err(type_name, message, traceback)),
            other => Err(format!("actor reply: unexpected {other:?}")),
        }
    }
}

type ReplyRes = std::result::Result<ReplyVal, String>;
type OwedReply = (oneshot::Sender<ReplyRes>, [OwnedSemaphorePermit; 2]);

/// An open session: a stream to each rank, the order rank 0's replies are owed in, and the call
/// limits.
struct Session {
    _links: Vec<Link>,
    streams: Vec<Arc<Stream>>,
    owed: mpsc::UnboundedSender<OwedReply>,
    seq: AtomicU64,
    limits: [Arc<Semaphore>; 2],
}

impl Session {
    /// Dials each rank's node and opens its stream; the other ranks' replies are drained.
    async fn open(name: &str, routes: Vec<ActorRoute>) -> Result<Session> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let (mut links, mut streams) = (vec![], vec![]);
        for (r, route) in routes.into_iter().enumerate() {
            let link = match route.addr.strip_prefix("unix:").unwrap_or(&route.addr) {
                path if path.starts_with('/') => Link::dial(path.as_ref()).await?,
                addr => Link::dial_trusted(addr).await?,
            };
            let n = NEXT.fetch_add(1, Relaxed);
            let named = if r == 0 { name.to_owned() } else { format!("{name}@{r}") }; // as the rank hosts it
            streams.push(Arc::new(link.open(&format!("actor/{named}/{n}/{}", route.ticket)).await?));
            links.push(link);
        }
        let Some(reader) = streams.first().cloned() else {
            return Err(Error::Failed(format!("actor {name} has no ranks")));
        };
        for other in &streams[1..] {
            let other = other.clone();
            tokio::spawn(async move { while let Ok(Some(_)) = other.recv().await {} });
        }
        let (owed, mut replies) = mpsc::unbounded_channel::<OwedReply>();
        tokio::spawn(async move {
            while let Some((tx, permits)) = replies.recv().await {
                let reply = reader
                    .recv()
                    .await
                    .and_then(|m| m.ok_or_else(|| Error::Failed("the actor's node ended its stream".into())))
                    .map_err(|e| e.to_string())
                    .and_then(ReplyVal::from_msg);
                drop(permits);
                drop(tx.send(reply));
            }
        });
        let limits = [Arc::new(Semaphore::new(CALLS)), Arc::new(Semaphore::new(BYTES))];
        Ok(Session { _links: links, streams, owed, seq: AtomicU64::new(0), limits })
    }

    /// Sends one call once the limits allow it; its reply arrives on the receiver.
    async fn call(&self, method: String, body: RecordBatch) -> Result<ActorReply> {
        let closed = |_| Error::Failed("the actor session is closed".into());
        let bytes = body.get_array_memory_size().clamp(1, BYTES) as u32;
        let one = self.limits[0].clone().acquire_owned().await.map_err(closed)?;
        let size = self.limits[1].clone().acquire_many_owned(bytes).await.map_err(closed)?;
        let (tx, rx) = oneshot::channel();
        self.owed.send((tx, [one, size])).map_err(|_| Error::Failed("the actor session is closed".into()))?;
        let seq = self.seq.fetch_add(1, Relaxed);
        let call = Msg::ActorCall(ActorCall { seq, method, body });
        for stream in &self.streams {
            stream.send(call.clone()).await?;
        }
        let gone = |_| "the actor session ended".to_string();
        let reply = async move { rx.await.map_err(gone)? };
        Ok(ActorReply { reply: reply.boxed().shared(), _hold: crate::Hold::new() })
    }

    /// Ends the session's streams: the actor answers what it was sent, then stops.
    async fn close(&self) {
        for stream in &self.streams {
            stream.close().await;
        }
    }
}

/// A handle's open actor sessions, by actor name.
#[derive(Default)]
pub(crate) struct Sessions(Mutex<HashMap<String, Arc<Session>>>);

impl Sessions {
    /// Sends one call, opening the actor's session first (`ActorOpen`, with the bundle in `blobs`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn call(
        &self,
        py: Python<'_>,
        client: &Rpcs,
        (name, ir, idle_s, workers): (&str, Vec<u8>, Option<u64>, Vec<fg_model::rpc::WorkerDef>),
        method: String,
        args: RecordBatch,
        blobs: Option<&Bound<PyDict>>,
    ) -> PyResult<ActorReply> {
        let open = self.0.lock().unwrap().get(name).cloned();
        let session = match open {
            Some(session) => session,
            None => {
                let bundle = blobs.and_then(|b| b.keys().iter().next()).map(|k| k.extract()).transpose()?;
                let (rpc, blobs) = (
                    Rpc::ActorOpen { name: name.into(), ir, idle_s, bundle, workers },
                    crate::blobs::blob_paths(blobs)?,
                );
                let session = block(py, async {
                    match client.rpc_blobs(rpc, &blobs, vec![]).await?.0 {
                        Reply::Actor(routes) => Session::open(name, routes).await,
                        other => Err(fg_embed::unexpected(&other)),
                    }
                });
                let session = Arc::new(session.py()?);
                self.0.lock().unwrap().insert(name.into(), session.clone());
                session
            }
        };
        let sent = block(py, session.call(method, args));
        if sent.is_err() {
            self.0.lock().unwrap().retain(|_, s| !Arc::ptr_eq(s, &session)); // the next call reopens
        }
        sent.py()
    }

    /// `Actor.stop`: ends the session's stream, then waits until the actor stopped.
    pub(crate) fn stop(&self, py: Python<'_>, client: &Rpcs, name: String) -> PyResult<()> {
        let session = self.0.lock().unwrap().remove(&name);
        block(py, async {
            if let Some(session) = session {
                session.close().await;
            }
            client.rpc(Rpc::ActorStop { name }, vec![]).await.map(drop)
        })
        .py()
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

/// The reply of one actor call (`Future`); several threads may wait for it.
#[pyclass(frozen)]
pub(crate) struct ActorReply {
    reply: Shared<BoxFuture<'static, std::result::Result<ReplyVal, String>>>,
    _hold: crate::Hold,
}

#[pymethods]
impl ActorReply {
    /// Returns `(True, scalar)` for plain scalar replies, or `(False, RecordBatch)` otherwise.
    #[pyo3(signature = (timeout=None))]
    fn result_fast(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<(bool, Py<PyAny>)> {
        let val = if let Some(got) = self.reply.peek() {
            got.clone().map_err(FieldgraphError::new_err)?
        } else {
            let wait = Duration::from_secs_f64(timeout.unwrap_or(f64::MAX / 4.0).clamp(0.0, 1e9));
            let reply = self.reply.clone();
            match block(py, async move { tokio::time::timeout(wait, reply).await }) {
                Err(_) => return Err(PyTimeoutError::new_err("the actor call is still running")),
                Ok(got) => got.map_err(FieldgraphError::new_err)?,
            }
        };
        let obj = match val {
            ReplyVal::Int(v) => return Ok((true, v.into_py_any(py)?)),
            ReplyVal::Float(v) => return Ok((true, v.into_py_any(py)?)),
            ReplyVal::Bool(v) => return Ok((true, v.into_py_any(py)?)),
            ReplyVal::Str(v) => return Ok((true, v.into_py_any(py)?)),
            ReplyVal::Null => return Ok((true, py.None())),
            ReplyVal::Batch(b) => PyArrowType(b).into_py_any(py)?,
            ReplyVal::Err(t, m, tb) => {
                let text = |s: String| Arc::new(StringArray::from(vec![s])) as ArrayRef;
                let b = RecordBatch::try_from_iter([
                    ("type_name", text(t)),
                    ("message", text(m)),
                    ("traceback", text(tb)),
                ])
                .map_err(|e| FieldgraphError::new_err(e.to_string()))?;
                PyArrowType(b).into_py_any(py)?
            }
        };
        Ok((false, obj))
    }

    /// The reply as one row: `value`, or the raised `type_name`, `message` and `traceback`.
    #[pyo3(signature = (timeout=None))]
    fn result(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<PyArrowType<RecordBatch>> {
        let (fast, obj) = self.result_fast(py, timeout)?;
        if !fast {
            return obj.extract(py);
        }
        let b = RecordBatch::try_from_iter([(
            "value",
            Arc::new(StringArray::from(vec![obj.to_string()])) as ArrayRef,
        )])
        .map_err(|e| FieldgraphError::new_err(e.to_string()))?;
        Ok(PyArrowType(b))
    }
}
