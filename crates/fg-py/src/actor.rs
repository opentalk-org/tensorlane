//! Actor handles (contract/actors.md): `ActorOpen` answers where each of the actor's ranks
//! serves it, and the handle's `actor/<name>/<n>/<ticket>` stream to each rank's node (rank r
//! above 0 hosts it as `<name>@<r>`) carries every call in order; rank 0's replies come back in
//! the same order. At most 64 calls are unanswered and 64 MiB of arguments retained (an
//! oversized call waits until it is alone). Closing the streams ends the session after the calls
//! sent: `actor_stop` then waits until the actor's log is committed.

use crate::blobs::{BatchOut, BatchSlot, BatchTx, OwedTx, ReplySlot, SlotTx, deliver_reply, reply_to_py};
use crate::block;
use crate::errors::{FieldgraphError, Raise};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use fg_embed::Client as Rpcs;
use fg_link::Link;
use fg_model::rpc::ActorRoute;
use fg_model::wire::{ActorCall, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyTimeoutError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyTuple};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

const CALLS: usize = 64;
const BYTES: usize = 64 << 20;
const BATCH_MAX: usize = 2048;

enum Queued {
    Ints(Arc<str>, Vec<i64>, BatchTx),
    Batch(Arc<str>, RecordBatch, SlotTx),
    Close(oneshot::Sender<()>),
}

type OwedReply = (OwedTx, [OwnedSemaphorePermit; 2]);

struct PendingInt {
    method: Arc<str>,
    ints: Vec<i64>,
    slot: Arc<BatchSlot>,
}

struct Session {
    _links: Vec<Link>,
    send_tx: mpsc::Sender<Queued>,
    pending: Mutex<Option<PendingInt>>,
    conn: Py<PyAny>,
    _hold: Arc<crate::Hold>,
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

impl Session {
    async fn open(name: &str, routes: Vec<ActorRoute>, conn: Py<PyAny>) -> Result<Session> {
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
            while let Some((tx, permits)) = replies.recv().await {
                let got = reader
                    .recv()
                    .await
                    .and_then(|m| m.ok_or_else(|| Error::Failed("the actor's node ended its stream".into())))
                    .map_err(|e| e.to_string());
                drop(permits);
                deliver_reply(got, tx);
            }
        });
        let (send_tx, mut send_rx) = mpsc::channel::<Queued>(CALLS);
        let limits = [Arc::new(Semaphore::new(CALLS)), Arc::new(Semaphore::new(BYTES))];
        tokio::spawn(async move {
            let mut seq = 0u64;
            while let Some(item) = send_rx.recv().await {
                match item {
                    Queued::Close(done) => {
                        for s in &streams {
                            s.close().await;
                        }
                        let _ = done.send(());
                        break;
                    }
                    Queued::Ints(method, ints, tx) => {
                        let n = ints.len();
                        let arr: ArrayRef = Arc::new(Int64Array::from(ints));
                        let body = RecordBatch::try_new(int1_schema(), vec![arr]).unwrap();
                        let bytes = body.get_array_memory_size().clamp(1, BYTES) as u32;
                        let Ok(one) = limits[0].clone().acquire_owned().await else { break };
                        let Ok(size) = limits[1].clone().acquire_many_owned(bytes).await else { break };
                        if owed.send((OwedTx::Batch(tx, n), [one, size])).is_err() {
                            break;
                        }
                        let call = Msg::ActorCall(ActorCall { seq, method: method.to_string(), body });
                        seq += 1;
                        if futures::future::try_join_all(streams.iter().map(|s| s.send(call.clone())))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Queued::Batch(method, body, tx) => {
                        let bytes = body.get_array_memory_size().clamp(1, BYTES) as u32;
                        let Ok(one) = limits[0].clone().acquire_owned().await else { break };
                        let Ok(size) = limits[1].clone().acquire_many_owned(bytes).await else { break };
                        if owed.send((OwedTx::One(tx), [one, size])).is_err() {
                            break;
                        }
                        let call = Msg::ActorCall(ActorCall { seq, method: method.to_string(), body });
                        seq += 1;
                        if futures::future::try_join_all(streams.iter().map(|s| s.send(call.clone())))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
        });
        Ok(Session {
            _links: links,
            send_tx,
            pending: Mutex::new(None),
            conn,
            _hold: Arc::new(crate::Hold::new()),
        })
    }

    fn send_queued(&self, py: Python<'_>, item: Queued) -> Result<()> {
        match self.send_tx.try_send(item) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(item)) => block(py, self.send_tx.send(item))
                .map_err(|_| Error::Failed("the actor session is closed".into())),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(Error::Failed("the actor session is closed".into()))
            }
        }
    }

    fn flush_pending(&self, py: Python<'_>) -> Result<()> {
        let taken = self.pending.lock().unwrap().take();
        if let Some(p) = taken {
            self.send_queued(py, Queued::Ints(p.method, p.ints, BatchTx(Some(p.slot))))?;
        }
        Ok(())
    }

    fn submit_int(self: &Arc<Self>, py: Python<'_>, method: &Arc<str>, v: i64) -> Result<ActorReply> {
        let mut flush = None;
        let (slot, idx) = {
            let mut g = self.pending.lock().unwrap();
            if let Some(p) = g.as_mut()
                && p.method.as_ref() == method.as_ref()
                && p.ints.len() < BATCH_MAX
            {
                let idx = p.ints.len() as u32;
                p.ints.push(v);
                let slot = p.slot.clone();
                if p.ints.len() >= BATCH_MAX {
                    flush = g.take();
                }
                (slot, idx)
            } else {
                flush = g.take();
                let slot = BatchSlot::new();
                let mut ints = Vec::with_capacity(64);
                ints.push(v);
                *g = Some(PendingInt { method: method.clone(), ints, slot: slot.clone() });
                (slot, 0)
            }
        };
        if let Some(p) = flush {
            self.send_queued(py, Queued::Ints(p.method, p.ints, BatchTx(Some(p.slot))))?;
        }
        Ok(ActorReply { kind: ReplyKind::Batched(slot, idx), session: self.clone() })
    }

    fn submit_batch(
        self: &Arc<Self>,
        py: Python<'_>,
        method: Arc<str>,
        body: RecordBatch,
    ) -> Result<ActorReply> {
        self.flush_pending(py)?;
        let slot = ReplySlot::new();
        self.send_queued(py, Queued::Batch(method, body, SlotTx(Some(slot.clone()))))?;
        Ok(ActorReply { kind: ReplyKind::One(slot), session: self.clone() })
    }

    async fn close(&self) {
        let taken = self.pending.lock().unwrap().take();
        if let Some(p) = taken {
            let _ = self.send_tx.send(Queued::Ints(p.method, p.ints, BatchTx(Some(p.slot)))).await;
        }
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
                        Reply::Actor(routes) => Session::open(name, routes, conn).await,
                        other => Err(fg_embed::unexpected(&other)),
                    }
                });
                let session = Arc::new(session.py()?);
                self.0.lock().unwrap().insert(name.into(), session.clone());
                session
            }
        };
        let sent = session.submit_batch(py, Arc::from(method), args);
        if sent.is_err() {
            self.0.lock().unwrap().retain(|_, s| !Arc::ptr_eq(s, &session));
        }
        sent.py()
    }

    pub(crate) fn bind_method(
        &self,
        name: &str,
        method: String,
        _conn: Py<PyAny>,
        fallback: Py<PyAny>,
    ) -> Option<ActorMethod> {
        let session = self.0.lock().unwrap().get(name).cloned()?;
        Some(ActorMethod { session, method: Arc::from(method), fallback })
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
                && let Ok(r) = self.session.submit_int(py, &self.method, n)
            {
                return r.into_py_any(py);
            }
        }
        if kwargs.is_none_or(|k| k.is_empty())
            && let Some(b) = plain_args(args)
            && let Ok(r) = self.session.submit_batch(py, self.method.clone(), b)
        {
            return r.into_py_any(py);
        }
        self.fallback.call(py, args, kwargs)
    }
}

enum ReplyKind {
    One(Arc<ReplySlot>),
    Batched(Arc<BatchSlot>, u32),
}

/// The reply of one actor call (`Future`); several threads may wait for it.
#[pyclass(name = "Future", frozen)]
pub(crate) struct ActorReply {
    kind: ReplyKind,
    session: Arc<Session>,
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
        match &self.kind {
            ReplyKind::Batched(slot, idx) => {
                if slot.vals.get().is_none() {
                    self.session.flush_pending(py).py()?;
                    if slot.vals.get().is_none() {
                        let wait = Duration::from_secs_f64(secs.unwrap_or(f64::MAX / 4.0).clamp(0.0, 1e9));
                        let s = slot.clone();
                        if block(py, async move { tokio::time::timeout(wait, s.wait()).await }).is_err() {
                            return Err(PyTimeoutError::new_err("the actor call is still running"));
                        }
                    }
                }
                match slot.vals.get().unwrap() {
                    Ok(BatchOut::Ints(a)) => a.value(*idx as usize).into_py_any(py),
                    Ok(BatchOut::Rows(rs)) => reply_to_py(py, &self.session.conn, &rs[*idx as usize]),
                    Err(e) => Err(FieldgraphError::new_err(e.clone())),
                }
            }
            ReplyKind::One(slot) => {
                if let Some(got) = slot.val.get() {
                    return match got {
                        Ok(v) => reply_to_py(py, &self.session.conn, v),
                        Err(e) => Err(FieldgraphError::new_err(e.clone())),
                    };
                }
                let wait = Duration::from_secs_f64(secs.unwrap_or(f64::MAX / 4.0).clamp(0.0, 1e9));
                let s = slot.clone();
                let val = match block(py, async move { tokio::time::timeout(wait, s.wait()).await }) {
                    Err(_) => return Err(PyTimeoutError::new_err("the actor call is still running")),
                    Ok(got) => got.map_err(FieldgraphError::new_err)?,
                };
                reply_to_py(py, &self.session.conn, &val)
            }
        }
    }
}
