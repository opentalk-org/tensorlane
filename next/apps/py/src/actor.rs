//! The client side of an actor (design §3.11): calls kept until their log row commits, resent after a restart.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_node::execution::{Outcome, Reply, UNANSWERED};
use futures::future::BoxFuture;
use pyo3::prelude::*;
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};

use crate::{guarded, to_py};

const KEPT_BYTES: usize = 64 << 20;
/// Restarts in a row without an answer before unanswered calls fail.
const RESTARTS: u32 = 8;
const REOPEN: Duration = Duration::from_secs(180);

#[derive(Clone)]
pub(crate) struct Call {
    pub handle: String,
    pub client: String,
    pub index: u64,
    pub method: String,
    pub args: bytes::Bytes,
    pub hash: Key,
}

impl Call {
    pub fn args(&self) -> Result<RecordBatch> {
        let mut r =
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&self.args[..]), None)
                .map_err(Error::protocol)?;
        r.next()
            .ok_or_else(|| Error::Protocol("an actor call without arguments".into()))?
            .map_err(Error::protocol)
    }
}

/// `LocalRoute` (runtime.rs) or `ClusterRoute` (client.rs).
pub(crate) trait Route: Send + Sync + 'static {
    fn open(&self) -> BoxFuture<'_, Result<()>>;
    /// Sends in order; resolves once sent, to the reply.
    fn call(&self, c: Call) -> BoxFuture<'_, Result<BoxFuture<'static, Result<Reply>>>>;
    fn stop(&self, handle: &str) -> BoxFuture<'_, Result<()>>;
    /// The rows committed.
    fn flush(&self) -> BoxFuture<'_, Result<u64>>;
    fn detach(&self, handle: &str);
}

/// The `ActorCall` link of a cluster actor (spec 3.8) to its data node.
// plan gap: `Pipe::call` admits a request only when polled, so calls go on the peer with `env` keys.
#[derive(Clone)]
pub(crate) struct ActorCallLink {
    pub peer: Arc<fg_protocol::transport::Peer>,
    pipe: u64,
    next: Arc<AtomicU64>,
}

impl ActorCallLink {
    pub fn new(peer: Arc<fg_protocol::transport::Peer>) -> ActorCallLink {
        ActorCallLink {
            peer,
            pipe: crate::random_u64(),
            next: Arc::new(AtomicU64::new(1)),
        }
    }

    /// `actor_call` with the args bytes as the one body row; resolves once sent, to the reply.
    pub async fn call(
        &self,
        args: serde_json::Value,
        bytes: bytes::Bytes,
    ) -> Result<BoxFuture<'static, Result<Reply>>> {
        use fg_protocol::{Env, Frame, Message};
        let key = self.next.fetch_add(1, Ordering::SeqCst);
        let env = Some(Env {
            pipe: self.pipe,
            key,
            from: (*self.peer.acked(self.pipe).borrow() + 1).min(key),
        });
        let message = Message::Request {
            seq: self.peer.seq(),
            method: "actor_call".into(),
            args: fg_protocol::to_raw(&args)?,
            env,
        };
        let body = crate::client::one_row(bytes).into_batch();
        let mut replies = self
            .peer
            .request_stream(Frame::with_body(message, body))
            .await?;
        Ok(Box::pin(async move {
            match replies.next().await? {
                Frame {
                    message: Message::Reply { value, .. },
                    body,
                } => fg_node::execution::reply_from_wire(
                    &serde_json::from_str(value.get()).map_err(Error::protocol)?,
                    body,
                ),
                f => Err(Error::Protocol(format!(
                    "actor_call: unexpected {}",
                    f.message.name()
                ))),
            }
        }))
    }
}

/// The actor stopped, restarted or its connection dropped: the call is sent again.
fn gone(e: &Error) -> bool {
    matches!(e, Error::NotFound(_) | Error::Protocol(_) | Error::Io(_))
}

type Answer = std::result::Result<Outcome, fg_protocol::WireError>;

#[derive(Default)]
struct Slot {
    answer: Mutex<Option<Answer>>,
    ready: Condvar,
}

impl Slot {
    fn set(&self, a: Answer) {
        let mut g = self.answer.lock().unwrap_or_else(|p| p.into_inner());
        if g.is_none() {
            *g = Some(a);
            self.ready.notify_all();
        }
    }
}

struct Kept {
    sent: Call,
    bytes: usize,
    slot: Option<Arc<Slot>>,
    /// Held until answered (bounds `UNANSWERED`).
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Kept {
    fn settle(&mut self, a: Answer) {
        self.permit.take();
        if let Some(slot) = self.slot.take() {
            slot.set(a);
        }
    }
}

enum Wake {
    Call(u64),
    /// A call of this generation failed as gone: open again and resend.
    Resend(u64),
    Stop(oneshot::Sender<Result<()>>),
    Flush,
}

struct Shared {
    route: Arc<dyn Route>,
    handle: String,
    client: String,
    next_index: AtomicU64,
    kept: Mutex<BTreeMap<u64, Kept>>,
    bytes: AtomicU64,
    room: Notify,
    unanswered: Arc<Semaphore>,
    /// Call indexes below this have their log rows committed.
    committed: AtomicU64,
    /// Answers so far: a restart that answers nothing counts towards `RESTARTS`.
    answers: AtomicU64,
    wake: mpsc::UnboundedSender<Wake>,
}

fn wire(e: &Error) -> fg_protocol::WireError {
    fg_protocol::WireError::from(e)
}

impl Shared {
    fn kept(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Kept>> {
        self.kept.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn answer(&self, index: u64, r: Result<Reply>) {
        let mut kept = self.kept();
        let Some(k) = kept.get_mut(&index) else {
            return;
        };
        // Only a newly answered call (never a replayed already-answered call) resets `restarts`.
        if k.permit.is_some() && r.is_ok() {
            self.answers.fetch_add(1, Ordering::SeqCst);
        }
        k.settle(
            r.map(|reply| {
                self.committed.fetch_max(reply.committed, Ordering::SeqCst);
                reply.outcome
            })
            .map_err(|e| wire(&e)),
        );
        self.prune(&mut kept);
    }

    /// Forgets answered calls below `committed`.
    fn prune(&self, kept: &mut BTreeMap<u64, Kept>) {
        let committed = self.committed.load(Ordering::SeqCst);
        kept.retain(|i, k| {
            let keep = *i >= committed || k.permit.is_some();
            if !keep {
                self.bytes.fetch_sub(k.bytes as u64, Ordering::SeqCst);
            }
            keep
        });
        self.room.notify_waiters();
    }

    fn fail_unanswered(&self, e: &Error) {
        let mut kept = self.kept();
        for k in kept.values_mut().filter(|k| k.permit.is_some()) {
            k.settle(Err(wire(e)));
        }
        self.prune(&mut kept);
    }
}

/// Opens on the first call, sends in order, reopens and resends after a restart (spec 3.7).
async fn drive(me: Arc<Shared>, mut rx: mpsc::UnboundedReceiver<Wake>) {
    let reopen = fg_protocol::Retry {
        attempts: None,
        first: Duration::from_millis(50),
        max: Duration::from_secs(2),
        deadline: Some(REOPEN),
    };
    let (mut generation, mut open, mut restarts, mut answers) = (0u64, false, 0u32, 0u64);
    while let Some(w) = rx.recv().await {
        let resend = match w {
            Wake::Call(i) => {
                if !open {
                    if let Err(e) = me.route.open().await {
                        me.fail_unanswered(&e);
                        continue;
                    }
                    open = true;
                }
                send(&me, i, generation).await;
                false
            }
            Wake::Resend(g) => g == generation,
            Wake::Stop(done) => {
                let r = if open {
                    me.route.stop(&me.handle).await
                } else {
                    Ok(())
                };
                open = false;
                if r.is_ok() {
                    let mut kept = me.kept();
                    let n = kept.keys().last().map_or(0, |i| i + 1);
                    me.committed.fetch_max(n, Ordering::SeqCst);
                    me.prune(&mut kept);
                }
                let _ = done.send(r);
                false
            }
            Wake::Flush => {
                if open && let Ok(n) = me.route.flush().await {
                    me.committed.fetch_max(n, Ordering::SeqCst);
                }
                me.prune(&mut me.kept());
                false
            }
        };
        if !resend {
            continue;
        }
        generation += 1;
        let now = me.answers.load(Ordering::SeqCst);
        restarts = if now > answers { 1 } else { restarts + 1 };
        answers = now;
        open = false;
        if restarts > RESTARTS {
            me.fail_unanswered(&Error::Worker(format!(
                "the actor restarted {RESTARTS} times without answering a call"
            )));
            continue;
        }
        // A gone error is retried as transient until REOPEN (the coordinator restarts the actor).
        let opened = reopen
            .run(|| -> BoxFuture<'static, Result<()>> {
                let route = me.route.clone();
                Box::pin(async move {
                    match route.open().await {
                        Err(e) if gone(&e) => Err(Error::transient(None, e.to_string())),
                        r => r,
                    }
                })
            })
            .await;
        if let Err(e) = opened {
            me.fail_unanswered(&e);
            continue;
        }
        open = true;
        // Every kept call goes again in order: the logged ones are hits.
        let kept: Vec<u64> = me.kept().keys().copied().collect();
        for i in kept {
            send(&me, i, generation).await;
        }
    }
}

async fn send(me: &Arc<Shared>, index: u64, generation: u64) {
    let Some(sent) = me.kept().get(&index).map(|k| k.sent.clone()) else {
        return;
    };
    match me.route.call(sent).await {
        Ok(reply) => {
            let me = me.clone();
            tokio::spawn(async move { settle(&me, index, generation, reply.await) });
        }
        Err(e) => settle(me, index, generation, Err(e)),
    }
}

fn settle(me: &Shared, index: u64, generation: u64, r: Result<Reply>) {
    match r {
        Err(e) if gone(&e) => drop(me.wake.send(Wake::Resend(generation))),
        r => me.answer(index, r),
    }
}

#[pyclass(module = "fieldgraph._native")]
pub struct ActorLink {
    rt: Arc<tokio::runtime::Runtime>,
    shared: Arc<Shared>,
    detached: AtomicBool,
}

impl ActorLink {
    pub(crate) fn new(
        rt: Arc<tokio::runtime::Runtime>,
        route: Arc<dyn Route>,
        handle: String,
        client: String,
    ) -> ActorLink {
        let (wake, rx) = mpsc::unbounded_channel();
        let (next_index, bytes, committed, answers) = (
            AtomicU64::new(0),
            AtomicU64::new(0),
            AtomicU64::new(0),
            AtomicU64::new(0),
        );
        let (kept, room, unanswered) = (
            Mutex::default(),
            Notify::new(),
            Arc::new(Semaphore::new(UNANSWERED)),
        );
        let shared = Arc::new(Shared {
            route,
            handle,
            client,
            next_index,
            kept,
            bytes,
            room,
            unanswered,
            committed,
            answers,
            wake,
        });
        rt.spawn(drive(shared.clone(), rx));
        ActorLink {
            rt,
            shared,
            detached: AtomicBool::new(false),
        }
    }
}

#[pymethods]
impl ActorLink {
    /// Waits while `UNANSWERED` calls have no reply or the kept calls are full.
    fn call(
        &self,
        py: Python<'_>,
        method: String,
        args: &[u8],
        hash: String,
    ) -> PyResult<ActorReply> {
        let hash = Key::from_hex(&hash)
            .ok_or_else(|| to_py(Error::Protocol(format!("bad call hash {hash:?}"))))?;
        let args = bytes::Bytes::copy_from_slice(args);
        let bytes = args.len();
        let me = self.shared.clone();
        let permit = guarded(py, &self.rt, async {
            let permit = me.unanswered.clone().acquire_owned().await.ok();
            loop {
                let room = me.room.notified();
                tokio::pin!(room);
                room.as_mut().enable();
                let held = me.bytes.load(Ordering::SeqCst) as usize;
                if held == 0 || held + bytes <= KEPT_BYTES {
                    break;
                }
                let _ = me.wake.send(Wake::Flush);
                room.await;
            }
            Ok(permit)
        })?;
        let slot = Arc::new(Slot::default());
        {
            let mut kept = me.kept();
            let index = me.next_index.fetch_add(1, Ordering::SeqCst);
            me.bytes.fetch_add(bytes as u64, Ordering::SeqCst);
            let sent = Call {
                handle: me.handle.clone(),
                client: me.client.clone(),
                index,
                method,
                args,
                hash,
            };
            kept.insert(
                index,
                Kept {
                    sent,
                    bytes,
                    slot: Some(slot.clone()),
                    permit,
                },
            );
            let _ = me.wake.send(Wake::Call(index));
        }
        Ok(ActorReply { slot })
    }

    /// After the calls sent before are answered; a later call starts it again.
    fn stop(&self, py: Python<'_>) -> PyResult<()> {
        let (tx, rx) = oneshot::channel();
        let me = self.shared.clone();
        guarded(py, &self.rt, async {
            let all = me.unanswered.acquire_many(UNANSWERED as u32).await;
            let _ = me.wake.send(Wake::Stop(tx));
            drop(all);
            rx.await
                .map_err(|_| Error::Protocol("the handle stopped".into()))?
        })
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        let me = self.shared.clone();
        guarded(py, &self.rt, async {
            match me.route.flush().await {
                Ok(n) => me.committed.fetch_max(n, Ordering::SeqCst),
                Err(e) if gone(&e) => 0,
                Err(e) => return Err(e),
            };
            me.prune(&mut me.kept());
            Ok(())
        })
    }

    fn detach(&self) {
        if !self.detached.swap(true, Ordering::SeqCst) {
            self.shared.route.detach(&self.shared.handle);
        }
    }
}

impl Drop for ActorLink {
    fn drop(&mut self) {
        self.detach();
    }
}

#[pyclass(module = "fieldgraph._native")]
pub struct ActorReply {
    slot: Arc<Slot>,
}

#[pymethods]
impl ActorReply {
    /// `("value" | "raised", reader)`, or raises the call's error or `TimeoutError`.
    #[pyo3(signature = (timeout=None))]
    fn result(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<(String, Py<PyAny>)> {
        let slot = self.slot.clone();
        let answer = py.detach(move || {
            let g = slot.answer.lock().unwrap_or_else(|p| p.into_inner());
            let g = match timeout {
                None => slot
                    .ready
                    .wait_while(g, |a| a.is_none())
                    .unwrap_or_else(|p| p.into_inner()),
                Some(t) if t.is_infinite() && t > 0.0 => slot
                    .ready
                    .wait_while(g, |a| a.is_none())
                    .unwrap_or_else(|p| p.into_inner()),
                Some(t) => {
                    let t = Duration::from_secs_f64(if t.is_finite() { t.max(0.0) } else { 0.0 });
                    slot.ready
                        .wait_timeout_while(g, t, |a| a.is_none())
                        .unwrap_or_else(|p| p.into_inner())
                        .0
                }
            };
            g.clone()
        });
        match answer {
            None => Err(pyo3::exceptions::PyTimeoutError::new_err(format!(
                "no reply within {}s; the call keeps running",
                timeout.unwrap_or_default()
            ))),
            Some(Ok(Outcome::Value(b))) => {
                Ok(("value".into(), crate::arrow_ffi::batch_to_reader(py, b)?))
            }
            Some(Ok(Outcome::Raised(b))) => {
                Ok(("raised".into(), crate::arrow_ffi::batch_to_reader(py, b)?))
            }
            Some(Ok(Outcome::Failed(m))) => Err(to_py(Error::Worker(m))),
            Some(Err(w)) => Err(to_py(w.to_error())),
        }
    }
}
