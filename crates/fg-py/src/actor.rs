//! Actor handles (contract/actors.md): `ActorOpen` answers where each of the actor's ranks
//! serves it, and the handle's `actor/<name>/<n>/<ticket>` stream to each rank's node (rank r
//! above 0 hosts it as `<name>@<r>`) carries every call in order; rank 0's replies come back in
//! the same order. At most 64 calls are unanswered and 64 MiB of arguments retained (an
//! oversized call waits until it is alone). Closing the streams ends the session after the calls
//! sent: `actor_stop` then waits until the actor's log is committed.

use crate::blobs::{ReplyRes, ReplySlot, ReplyVal, SlotTx};
use crate::block;
use crate::errors::{FieldgraphError, Raise};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_pyarrow::PyArrowType;
use fg_embed::Client as Rpcs;
use fg_link::Link;
use fg_model::rpc::ActorRoute;
use fg_model::wire::{ActorCall, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyTimeoutError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyTuple};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

const CALLS: usize = 64;
const BYTES: usize = 64 << 20;
const QUEUE: usize = 8192;

pub(crate) enum CallArgs {
    Int1(i64),
    Batch(RecordBatch),
}

enum Queued {
    Call(Arc<str>, CallArgs, SlotTx),
    Close(oneshot::Sender<()>),
}

type OwedReply = (Vec<SlotTx>, [OwnedSemaphorePermit; 2]);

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

fn fanout_reply(got: std::result::Result<Msg, String>, txs: Vec<SlotTx>) {
    if txs.len() == 1 {
        txs.into_iter().next().unwrap().send(got.and_then(ReplyVal::from_msg));
        return;
    }
    match got {
        Ok(Msg::Return(r)) if r.body.num_rows() == txs.len() => {
            txs.into_iter().enumerate().for_each(|(i, tx)| tx.send(Ok(ReplyVal::from_row(&r.body, i))));
        }
        Ok(Msg::Error { type_name, message, traceback }) => {
            txs.into_iter().for_each(|tx| {
                tx.send(Ok(ReplyVal::Err(type_name.clone(), message.clone(), traceback.clone())))
            });
        }
        Ok(other) => {
            let e = format!("actor reply: unexpected {other:?}");
            txs.into_iter().for_each(|tx| tx.send(Err(e.clone())));
        }
        Err(e) => txs.into_iter().for_each(|tx| tx.send(Err(e.clone()))),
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
                        let call = Msg::ActorCall(ActorCall { seq, method: method.to_string(), body });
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

    fn submit(
        &self,
        py: Python<'_>,
        method: Arc<str>,
        args: CallArgs,
        conn: Py<PyAny>,
    ) -> Result<ActorReply> {
        let slot = ReplySlot::new();
        match self.send_tx.try_send(Queued::Call(method, args, SlotTx(Some(slot.clone())))) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(item)) => {
                block(py, self.send_tx.send(item))
                    .map_err(|_| Error::Failed("the actor session is closed".into()))?;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(Error::Failed("the actor session is closed".into()));
            }
        }
        Ok(ActorReply { slot, conn, _hold: self.hold.clone() })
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
        conn: Py<PyAny>,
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
        let sent = session.submit(py, Arc::from(method), CallArgs::Batch(args), conn);
        if sent.is_err() {
            self.0.lock().unwrap().retain(|_, s| !Arc::ptr_eq(s, &session));
        }
        sent.py()
    }

    pub(crate) fn bind_method(
        &self,
        name: &str,
        method: String,
        conn: Py<PyAny>,
        fallback: Py<PyAny>,
    ) -> Option<ActorMethod> {
        let session = self.0.lock().unwrap().get(name).cloned()?;
        Some(ActorMethod { session, method: Arc::from(method), conn, fallback })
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

#[pyclass(frozen)]
pub(crate) struct ActorMethod {
    session: Arc<Session>,
    method: Arc<str>,
    conn: Py<PyAny>,
    fallback: Py<PyAny>,
}

#[pymethods]
impl ActorMethod {
    #[pyo3(signature = (*args, **kwargs))]
    fn __call__(
        &self,
        py: Python<'_>,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        if kwargs.is_none_or(|k| k.is_empty()) && args.len() == 1 {
            let v = args.get_item(0)?;
            if !v.is_instance_of::<PyBool>()
                && let Ok(n) = v.extract::<i64>()
                && let Ok(r) =
                    self.session.submit(py, self.method.clone(), CallArgs::Int1(n), self.conn.clone_ref(py))
            {
                return r.into_py_any(py);
            }
        }
        if kwargs.is_none_or(|k| k.is_empty())
            && let Some(b) = plain_args(args)
            && let Ok(r) =
                self.session.submit(py, self.method.clone(), CallArgs::Batch(b), self.conn.clone_ref(py))
        {
            return r.into_py_any(py);
        }
        self.fallback.call(py, args, kwargs)
    }
}

/// The reply of one actor call (`Future`); several threads may wait for it.
#[pyclass(name = "Future", frozen)]
pub(crate) struct ActorReply {
    slot: Arc<ReplySlot>,
    conn: Py<PyAny>,
    _hold: Arc<crate::Hold>,
}

fn reply_to_py(py: Python<'_>, conn: &Py<PyAny>, val: &ReplyVal) -> PyResult<Py<PyAny>> {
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

#[pymethods]
impl ActorReply {
    #[pyo3(signature = (timeout=None))]
    fn result(&self, py: Python<'_>, timeout: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        let secs = match timeout {
            None => None,
            Some(t) if t.is_none() => None,
            Some(t) if t.is_instance_of::<PyBool>() => {
                return Err(PyTypeError::new_err("timeout is float | None, not bool"));
            }
            Some(t) => Some(t.extract::<f64>().map_err(|_| {
                let tn = t.get_type().name().ok().and_then(|s| s.to_str().ok().map(str::to_owned));
                PyTypeError::new_err(format!("timeout is float | None, not {}", tn.as_deref().unwrap_or("?")))
            })?),
        };
        if let Some(got) = self.slot.val.get() {
            return match got {
                Ok(v) => reply_to_py(py, &self.conn, v),
                Err(e) => Err(FieldgraphError::new_err(e.clone())),
            };
        }
        let wait = Duration::from_secs_f64(secs.unwrap_or(f64::MAX / 4.0).clamp(0.0, 1e9));
        let slot = self.slot.clone();
        let val = match block(py, async move { tokio::time::timeout(wait, slot.wait()).await }) {
            Err(_) => return Err(PyTimeoutError::new_err("the actor call is still running")),
            Ok(got) => got.map_err(FieldgraphError::new_err)?,
        };
        reply_to_py(py, &self.conn, &val)
    }
}
