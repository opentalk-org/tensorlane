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
use fg_link::Link;
use fg_model::rpc::ActorRoute;
use fg_model::wire::{ActorCall, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyTimeoutError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

const CALLS: usize = 64;
const BYTES: usize = 64 << 20;
const QUEUE: usize = 512;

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
    fn from_row(b: &RecordBatch, i: usize) -> Self {
        if let (Some(t), Some(m), Some(tb)) = (
            b.column_by_name("type_name").and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            b.column_by_name("message").and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            b.column_by_name("traceback").and_then(|c| c.as_any().downcast_ref::<StringArray>()),
        ) && t.is_valid(i)
        {
            return Self::Err(t.value(i).to_owned(), m.value(i).to_owned(), tb.value(i).to_owned());
        }
        if let Some(idx) = b.schema().index_of("value").ok()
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

    fn from_msg(msg: Msg) -> std::result::Result<Self, String> {
        match msg {
            Msg::Return(r) if r.body.num_rows() == 1 => Ok(Self::from_row(&r.body, 0)),
            Msg::Return(r) => Ok(Self::Batch(r.body)),
            Msg::Error { type_name, message, traceback } => Ok(Self::Err(type_name, message, traceback)),
            other => Err(format!("actor reply: unexpected {other:?}")),
        }
    }
}

pub(crate) enum CallArgs {
    Int1(i64),
    Batch(RecordBatch),
}

enum Queued {
    Call(String, CallArgs, oneshot::Sender<ReplyRes>),
    Close(oneshot::Sender<()>),
}

type ReplyRes = std::result::Result<ReplyVal, String>;
type OwedReply = (Vec<oneshot::Sender<ReplyRes>>, [OwnedSemaphorePermit; 2]);

struct Session {
    _links: Vec<Link>,
    send_tx: mpsc::Sender<Queued>,
    hold: Arc<crate::Hold>,
}

fn int1_schema() -> Arc<arrow_schema::Schema> {
    static S: std::sync::OnceLock<Arc<arrow_schema::Schema>> = std::sync::OnceLock::new();
    S.get_or_init(|| {
        Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "_0",
            arrow_schema::DataType::Int64,
            false,
        )]))
    })
    .clone()
}

fn fanout_reply(got: std::result::Result<Msg, String>, txs: Vec<oneshot::Sender<ReplyRes>>) {
    if txs.len() == 1 {
        let tx = txs.into_iter().next().unwrap();
        drop(tx.send(got.and_then(ReplyVal::from_msg)));
        return;
    }
    match got {
        Ok(Msg::Return(r)) if r.body.num_rows() == txs.len() => {
            txs.into_iter().enumerate().for_each(|(i, tx)| drop(tx.send(Ok(ReplyVal::from_row(&r.body, i)))));
        }
        Ok(Msg::Error { type_name, message, traceback }) => {
            txs.into_iter().for_each(|tx| {
                drop(tx.send(Ok(ReplyVal::Err(type_name.clone(), message.clone(), traceback.clone()))))
            });
        }
        Ok(other) => {
            let e = format!("actor reply: unexpected {other:?}");
            txs.into_iter().for_each(|tx| drop(tx.send(Err(e.clone()))));
        }
        Err(e) => txs.into_iter().for_each(|tx| drop(tx.send(Err(e.clone())))),
    }
}

impl Session {
    async fn open(name: &str, routes: Vec<ActorRoute>) -> Result<Session> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let (mut links, mut streams) = (vec![], vec![]);
        for (r, route) in routes.into_iter().enumerate() {
            let link = match route.addr.strip_prefix("unix:").unwrap_or(&route.addr) {
                path if path.starts_with('/') => Link::dial(path.as_ref()).await?,
                addr => Link::dial_trusted(addr).await?,
            };
            let n = NEXT.fetch_add(1, Relaxed);
            let named = if r == 0 { name.to_owned() } else { format!("{name}@{r}") };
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
            while let Some((txs, permits)) = replies.recv().await {
                let got = reader
                    .recv()
                    .await
                    .and_then(|m| m.ok_or_else(|| Error::Failed("the actor's node ended its stream".into())))
                    .map_err(|e| e.to_string());
                drop(permits);
                fanout_reply(got, txs);
            }
        });
        let (send_tx, mut send_rx) = mpsc::channel::<Queued>(QUEUE);
        let limits = [Arc::new(Semaphore::new(CALLS)), Arc::new(Semaphore::new(BYTES))];
        tokio::spawn(async move {
            let (mut seq, mut buf) = (0u64, VecDeque::new());
            loop {
                if buf.is_empty() {
                    let Some(first) = send_rx.recv().await else { break };
                    buf.push_back(first);
                }
                while buf.len() < QUEUE {
                    let Ok(item) = send_rx.try_recv() else { break };
                    buf.push_back(item);
                }
                match buf.pop_front().unwrap() {
                    Queued::Close(done) => {
                        for s in &streams {
                            s.close().await;
                        }
                        let _ = done.send(());
                        break;
                    }
                    Queued::Call(method, first, tx0) => {
                        let (body, txs) = match first {
                            CallArgs::Int1(v0) => {
                                let (mut ints, mut txs) = (vec![v0], vec![tx0]);
                                while ints.len() < QUEUE
                                    && matches!(buf.front(), Some(Queued::Call(m, CallArgs::Int1(_), _)) if m == &method)
                                {
                                    if let Some(Queued::Call(_, CallArgs::Int1(v), tx)) = buf.pop_front() {
                                        (ints.push(v), txs.push(tx));
                                    }
                                }
                                let arr: ArrayRef = Arc::new(Int64Array::from(ints));
                                (RecordBatch::try_new(int1_schema(), vec![arr]).unwrap(), txs)
                            }
                            CallArgs::Batch(b0) => (b0, vec![tx0]),
                        };
                        let bytes = body.get_array_memory_size().clamp(1, BYTES) as u32;
                        let Ok(one) = limits[0].clone().acquire_owned().await else { break };
                        let Ok(size) = limits[1].clone().acquire_many_owned(bytes).await else { break };
                        if owed.send((txs, [one, size])).is_err() {
                            break;
                        }
                        let call = Msg::ActorCall(ActorCall { seq, method, body });
                        seq += 1;
                        let mut ok = true;
                        for s in &streams {
                            if s.send(call.clone()).await.is_err() {
                                ok = false;
                                break;
                            }
                        }
                        if !ok {
                            break;
                        }
                    }
                }
            }
        });
        Ok(Session { _links: links, send_tx, hold: Arc::new(crate::Hold::new()) })
    }

    fn submit(&self, py: Python<'_>, method: String, args: CallArgs) -> Result<ActorReply> {
        let (tx, rx) = oneshot::channel();
        match self.send_tx.try_send(Queued::Call(method, args, tx)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(item)) => {
                block(py, self.send_tx.send(item))
                    .map_err(|_| Error::Failed("the actor session is closed".into()))?;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(Error::Failed("the actor session is closed".into()));
            }
        }
        let gone = |_| "the actor session ended".to_string();
        let reply = async move { rx.await.map_err(gone)? };
        Ok(ActorReply { reply: reply.boxed().shared(), _hold: self.hold.clone() })
    }

    async fn close(&self) {
        let (tx, rx) = oneshot::channel();
        if self.send_tx.send(Queued::Close(tx)).await.is_ok() {
            let _ = rx.await;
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
        let sent = session.submit(py, method, CallArgs::Batch(args));
        if sent.is_err() {
            self.0.lock().unwrap().retain(|_, s| !Arc::ptr_eq(s, &session));
        }
        sent.py()
    }

    pub(crate) fn call_open_int(
        &self,
        py: Python<'_>,
        name: &str,
        method: String,
        arg: i64,
    ) -> PyResult<Option<ActorReply>> {
        let Some(session) = self.0.lock().unwrap().get(name).cloned() else { return Ok(None) };
        let sent = session.submit(py, method, CallArgs::Int1(arg));
        if sent.is_err() {
            self.0.lock().unwrap().retain(|_, s| !Arc::ptr_eq(s, &session));
            return Ok(None);
        }
        sent.py().map(Some)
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

pub(crate) use crate::blobs::plain_args;

/// The reply of one actor call (`Future`); several threads may wait for it.
#[pyclass(frozen)]
pub(crate) struct ActorReply {
    reply: Shared<BoxFuture<'static, std::result::Result<ReplyVal, String>>>,
    _hold: Arc<crate::Hold>,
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
