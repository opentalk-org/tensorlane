//! The client side of an actor (`p.actor`, design §3.11). A handle sends its calls in order
//! and has at most `UNANSWERED` without a reply. It keeps each call until its log row
//! commits (up to `KEPT_BYTES`), and sends the kept calls again when the actor restarts:
//! the logged ones come back as hits, the rest run.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_node::execution::{Outcome, Reply, UNANSWERED};
use futures::future::BoxFuture;
use pyo3::prelude::*;
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};

use crate::to_py;

/// Bytes of kept calls a handle holds before the next call waits for a commit (a commit's
/// size, design §7).
const KEPT_BYTES: usize = 64 << 20;

/// Restarts in a row without an answer before the handle gives up on its calls.
const RESTARTS: u32 = 8;

/// How long a handle tries to reach its actor again after losing it.
const REOPEN: Duration = Duration::from_secs(180);

/// One call as it travels to the actor.
#[derive(Clone)]
pub(crate) struct Sent {
    pub handle: String,
    pub client: String,
    pub index: u64,
    pub method: String,
    /// The arguments as Arrow IPC: owned and compact while the handle keeps the call.
    pub args: Arc<Vec<u8>>,
    pub hash: Key,
}

impl Sent {
    pub fn args(&self) -> Result<RecordBatch> {
        let mut r = arrow::ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(self.args.as_slice()),
            None,
        )
        .map_err(Error::protocol)?;
        r.next()
            .ok_or_else(|| Error::Protocol("an actor call without arguments".into()))?
            .map_err(Error::protocol)
    }
}

/// Where a handle's calls go: the actor in this process (test mode), or its node directly
/// or through the coordinator (a cluster).
pub(crate) trait Route: Send + Sync + 'static {
    /// Find the actor running, or start it.
    fn open(&self) -> BoxFuture<'_, Result<()>>;
    /// Send a call, in order with the route's other messages; resolves once it is sent, to
    /// its reply.
    fn call(&self, c: Sent) -> BoxFuture<'_, Result<BoxFuture<'static, Result<Reply>>>>;
    /// Stop the actor after the calls sent before.
    fn stop(&self, handle: &str) -> BoxFuture<'_, Result<()>>;
    /// Commit the actor's log now: the rows committed.
    fn flush(&self) -> BoxFuture<'_, Result<u64>>;
    /// The handle is gone: another may drive the actor.
    fn detach(&self, handle: &str);
}

/// Errors after which the call is sent again: the actor stopped, restarted or its
/// connection dropped.
fn gone(e: &Error) -> bool {
    matches!(e, Error::NotFound(_) | Error::Protocol(_) | Error::Io(_))
}

type Answer = std::result::Result<Outcome, (String, String)>;

/// Where one call's answer arrives.
#[derive(Default)]
struct Slot {
    answer: Mutex<Option<Answer>>,
    ready: Condvar,
}

impl Slot {
    fn set(&self, a: Answer) {
        let mut g = self.answer.lock().unwrap();
        if g.is_none() {
            *g = Some(a);
            self.ready.notify_all();
        }
    }
}

struct Kept {
    sent: Sent,
    bytes: usize,
    /// Where its answer goes; dropped once answered, so the reply lives only as long as
    /// its Future.
    slot: Option<Arc<Slot>>,
    /// Released when the call is answered.
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

enum Wake {
    Call(u64),
    /// Calls sent under this generation failed as gone: open again and resend.
    Resend(u64),
    Stop(oneshot::Sender<Result<()>>),
    Flush,
}

struct Shared {
    route: Arc<dyn Route>,
    handle: String,
    kept: Mutex<BTreeMap<u64, Kept>>,
    bytes: AtomicU64,
    room: Notify,
    unanswered: Arc<Semaphore>,
    committed: AtomicU64,
    /// Answers so far: a restart that answers nothing counts towards `RESTARTS`.
    answers: AtomicU64,
    wake: mpsc::UnboundedSender<Wake>,
}

impl Shared {
    fn answer(&self, index: u64, r: Result<Reply>) {
        let mut kept = self.kept.lock().unwrap();
        let Some(k) = kept.get_mut(&index) else {
            return;
        };
        k.permit.take();
        self.answers.fetch_add(1, Ordering::SeqCst);
        match r {
            Ok(reply) => {
                if let Some(slot) = k.slot.take() {
                    slot.set(Ok(reply.outcome));
                }
                self.committed.fetch_max(reply.committed, Ordering::SeqCst);
            }
            Err(e) => {
                if let Some(slot) = k.slot.take() {
                    slot.set(Err((e.kind().to_string(), e.text())));
                }
            }
        }
        self.prune(&mut kept);
    }

    /// Forget the answered calls whose rows committed.
    fn prune(&self, kept: &mut BTreeMap<u64, Kept>) {
        let committed = self.committed.load(Ordering::SeqCst);
        let gone: Vec<u64> = kept
            .iter()
            .filter(|(i, k)| **i < committed && k.permit.is_none())
            .map(|(i, _)| *i)
            .collect();
        for i in gone {
            if let Some(k) = kept.remove(&i) {
                self.bytes.fetch_sub(k.bytes as u64, Ordering::SeqCst);
            }
        }
        self.room.notify_waiters();
    }

    fn fail_unanswered(&self, e: &Error) {
        let mut kept = self.kept.lock().unwrap();
        for k in kept.values_mut().filter(|k| k.permit.is_some()) {
            k.permit.take();
            if let Some(slot) = k.slot.take() {
                slot.set(Err((e.kind().to_string(), e.text())));
            }
        }
        self.prune(&mut kept);
    }
}

/// The calls a handle sends, in order, and their resends.
async fn drive(me: Arc<Shared>, mut rx: mpsc::UnboundedReceiver<Wake>) {
    let mut generation = 0u64;
    let mut open = false;
    let mut restarts = 0u32;
    let mut answers = 0u64;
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
                let r = match open {
                    true => me.route.stop(&me.handle).await,
                    false => Ok(()),
                };
                open = false;
                if r.is_ok() {
                    let n = me.kept.lock().unwrap().keys().last().map_or(0, |i| i + 1);
                    me.committed.fetch_max(n, Ordering::SeqCst);
                    me.prune(&mut me.kept.lock().unwrap());
                }
                let _ = done.send(r);
                false
            }
            Wake::Flush => {
                if open && let Ok(n) = me.route.flush().await {
                    me.committed.fetch_max(n, Ordering::SeqCst);
                }
                me.prune(&mut me.kept.lock().unwrap());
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
        let mut delay = Duration::from_millis(50);
        let until = tokio::time::Instant::now() + REOPEN;
        let opened = loop {
            match me.route.open().await {
                Ok(()) if restarts <= RESTARTS => break Ok(()),
                Ok(()) => {
                    break Err(Error::Worker(format!(
                        "the actor restarted {RESTARTS} times without answering a call"
                    )));
                }
                // Its node is gone: the coordinator starts the actor again elsewhere.
                Err(e) if gone(&e) && tokio::time::Instant::now() < until => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
                Err(e) => break Err(e),
            }
        };
        if let Err(e) = opened {
            me.fail_unanswered(&e);
            continue;
        }
        open = true;
        // Every kept call goes again in order: the logged ones are hits.
        let indexes: Vec<u64> = me.kept.lock().unwrap().keys().copied().collect();
        for i in indexes {
            send(&me, i, generation).await;
        }
    }
}

async fn send(me: &Arc<Shared>, index: u64, generation: u64) {
    let sent = match me.kept.lock().unwrap().get(&index) {
        Some(k) => k.sent.clone(),
        None => return,
    };
    match me.route.call(sent).await {
        Ok(reply) => {
            let me = me.clone();
            tokio::spawn(async move {
                match reply.await {
                    Err(e) if gone(&e) => {
                        let _ = me.wake.send(Wake::Resend(generation));
                    }
                    r => me.answer(index, r),
                }
            });
        }
        Err(e) if gone(&e) => {
            let _ = me.wake.send(Wake::Resend(generation));
        }
        Err(e) => me.answer(index, Err(e)),
    }
}

/// A handle's connection to its actor (`fieldgraph.streaming.Actor` holds one).
#[pyclass(module = "fieldgraph._native")]
pub struct ActorLink {
    rt: Arc<tokio::runtime::Runtime>,
    shared: Arc<Shared>,
    client: String,
}

impl ActorLink {
    pub(crate) fn new(
        rt: Arc<tokio::runtime::Runtime>,
        route: Arc<dyn Route>,
        handle: String,
        client: String,
    ) -> ActorLink {
        let (wake, rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            route,
            handle,
            kept: Mutex::default(),
            bytes: AtomicU64::new(0),
            room: Notify::new(),
            unanswered: Arc::new(Semaphore::new(UNANSWERED)),
            committed: AtomicU64::new(0),
            answers: AtomicU64::new(0),
            wake,
        });
        rt.spawn(drive(shared.clone(), rx));
        ActorLink { rt, shared, client }
    }
}

#[pymethods]
impl ActorLink {
    /// Send call `index`; waits while `UNANSWERED` calls have no reply or the kept calls
    /// are full.
    fn call(
        &self,
        py: Python<'_>,
        index: u64,
        method: String,
        args: &Bound<'_, PyAny>,
        hash: String,
    ) -> PyResult<ActorReply> {
        let args = crate::arrow_ffi::batch_from_py(py, args)?;
        let args = Arc::new(fg_node::execution::ipc_bytes(&args).map_err(to_py)?);
        let hash = Key::from_hex(&hash)
            .ok_or_else(|| to_py(Error::Protocol(format!("bad call hash {hash:?}"))))?;
        let bytes = args.len();
        let me = self.shared.clone();
        let permit = py.detach(|| {
            self.rt.block_on(async {
                let permit = me.unanswered.clone().acquire_owned().await.ok();
                loop {
                    let room = me.room.notified();
                    let held = me.bytes.load(Ordering::SeqCst) as usize;
                    if held == 0 || held + bytes <= KEPT_BYTES {
                        break;
                    }
                    let _ = me.wake.send(Wake::Flush);
                    room.await;
                }
                permit
            })
        });
        let slot = Arc::new(Slot::default());
        me.bytes.fetch_add(bytes as u64, Ordering::SeqCst);
        me.kept.lock().unwrap().insert(
            index,
            Kept {
                sent: Sent {
                    handle: me.handle.clone(),
                    client: self.client.clone(),
                    index,
                    method,
                    args,
                    hash,
                },
                bytes,
                slot: Some(slot.clone()),
                permit,
            },
        );
        let _ = me.wake.send(Wake::Call(index));
        Ok(ActorReply { slot })
    }

    /// Stop the actor after the calls sent before (once they are answered, also when
    /// they had to be sent again); a later call starts it again.
    fn stop(&self, py: Python<'_>) -> PyResult<()> {
        let (tx, rx) = oneshot::channel();
        let me = self.shared.clone();
        py.detach(|| {
            self.rt.block_on(async {
                let all = me.unanswered.acquire_many(UNANSWERED as u32).await;
                let _ = me.wake.send(Wake::Stop(tx));
                drop(all);
                rx.await
                    .map_err(|_| Error::Protocol("the handle stopped".into()))?
            })
        })
        .map_err(to_py)
    }
}

impl Drop for ActorLink {
    fn drop(&mut self) {
        self.shared.route.detach(&self.shared.handle);
    }
}

/// The reply of one call (`fieldgraph.streaming.Future` holds one).
#[pyclass(module = "fieldgraph._native")]
pub struct ActorReply {
    slot: Arc<Slot>,
}

#[pymethods]
impl ActorReply {
    /// `("value" | "raised", record)`; raises the call's error, or `TimeoutError` after
    /// `timeout` seconds.
    #[pyo3(signature = (timeout=None))]
    fn result(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<(String, Py<PyAny>)> {
        let slot = self.slot.clone();
        let answer = py.detach(move || {
            let mut g = slot.answer.lock().unwrap();
            let until =
                timeout.map(|t| std::time::Instant::now() + Duration::from_secs_f64(t.max(0.0)));
            while g.is_none() {
                match until {
                    None => g = slot.ready.wait(g).unwrap(),
                    Some(u) => {
                        let left = u.saturating_duration_since(std::time::Instant::now());
                        if left.is_zero() {
                            return None;
                        }
                        g = slot.ready.wait_timeout(g, left).unwrap().0;
                    }
                }
            }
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
            Some(Err((kind, text))) => Err(to_py(Error::from_wire(&kind, &text))),
        }
    }
}
