//! The one `Pipe` every link uses (spec 3.1-3.21): a window of requests in flight, one retry
//! layer, striping over connections, results in push order; and its receiving half
//! `PipeRecv`, which turns messages that arrive out of order back into key order.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use fg_core::{Budget, Error, Holder, Result};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot};

use crate::Chunk;
use crate::transport::DEAD_PEER;

/// One kind of request to one peer; one impl per link (spec 3 links table).
pub trait PipeSend: Send + Sync + 'static {
    /// Clone: `unacked` hands back copies (bodies are Bytes).
    type Req: Clone + Send + Sync + 'static;
    type Resp: Send + 'static;
    /// Bytes the request puts in flight; counted against Window::Bytes.
    fn bytes(&self, req: &Self::Req) -> u64;
    /// Sends req; a resend after an error or reconnect passes the same key, and the receiver
    /// drops duplicates.
    fn send<'a>(&'a self, key: u64, req: &'a Self::Req) -> BoxFuture<'a, Result<Self::Resp>>;
    fn retryable(&self, err: &Error) -> bool {
        err.is_transient()
    }
}

/// What frees the window (spec 3.1-3.3).
#[derive(Clone, Copy, Debug)]
pub enum Window {
    Count(usize),
    Bytes { floor: u64, cap: u64 },
}

/// Floor of node control, publish, uplink, actor-call and upload streams (spec 3.4).
pub const CONTROL_FLOOR: u64 = 16 << 20;
/// Message bytes per path Chunk (spec 3.9).
pub const CHUNK_PAYLOAD: usize = 14_336;
/// m, path connections per peer pair (spec 3.9).
pub const PATH_CONNS: usize = 19;
/// Largest path message (spec 3.12).
pub const PATH_MAX: usize = 256 << 10;
/// Largest whole bulk frame, and bulk Chunk payload (spec 3.12).
pub const BULK_CHUNK: usize = 16 << 20;
/// spec 3.8.
pub const EDGE_GRACE: Duration = Duration::from_secs(60);
/// Node-control window cap per node: Bytes{CONTROL_FLOOR, NODE_CONTROL_CAP} (spec 3 links).
pub const NODE_CONTROL_CAP: u64 = 64 << 20;

/// Retry of one link (spec 3.7, 3.8).
#[derive(Clone, Copy, Debug)]
pub struct Retry {
    pub attempts: Option<u32>,
    pub first: Duration,
    pub max: Duration,
    pub deadline: Option<Duration>,
}

impl Retry {
    /// StoreRead, StorePut, BlobFetch, store LIST/DELETE and multipart calls.
    pub const STORE: Retry = Retry::of(None, 30, Some(Duration::from_secs(600)));
    pub const EDGE: Retry = Retry::of(
        None,
        5,
        Some(Duration::from_secs(
            DEAD_PEER.as_secs() + EDGE_GRACE.as_secs(),
        )),
    );
    /// PublishLink and every redial.
    pub const PUBLISH: Retry = Retry::of(None, 5, None);
    /// WorkerBatch, SqlStream, Upload.
    pub const ONCE: Retry = Retry::of(Some(1), 5, None);

    /// Every link's retry starts at 100 ms.
    const fn of(attempts: Option<u32>, max_secs: u64, deadline: Option<Duration>) -> Retry {
        Retry {
            attempts,
            first: Duration::from_millis(100),
            max: Duration::from_secs(max_secs),
            deadline,
        }
    }

    /// Backoff before attempt n + 1 after attempt n (1-based): first × 2^(n−1), capped at max.
    pub fn delay(&self, attempt: u32) -> Duration {
        let factor = 1u32
            .checked_shl(attempt.saturating_sub(1))
            .unwrap_or(u32::MAX);
        self.first.saturating_mul(factor).min(self.max)
    }

    /// The wait before another attempt after `attempt` attempts since `first`, or None when
    /// the attempts or the deadline are used up.
    fn again(&self, attempt: u32, first: Instant) -> Option<Duration> {
        if self.attempts.is_some_and(|n| attempt >= n) {
            return None;
        }
        let d = self.delay(attempt);
        if self.deadline.is_some_and(|dl| first.elapsed() + d > dl) {
            return None;
        }
        Some(d)
    }

    /// The one retry loop for work outside a Pipe (redial, rejoin, actor restart, store LIST
    /// and DELETE): calls f until Ok, a non-transient error, the attempts or the deadline;
    /// returns the last error.
    pub async fn run<'a, T>(&self, mut f: impl FnMut() -> BoxFuture<'a, Result<T>>) -> Result<T> {
        let first = Instant::now();
        let mut attempt = 0;
        loop {
            attempt += 1;
            match f().await {
                Err(e) if e.is_transient() => match self.again(attempt, first) {
                    Some(d) => tokio::time::sleep(d).await,
                    None => return Err(e),
                },
                r => return r,
            }
        }
    }
}

/// How one pipe runs (spec 3.6, 3.9-3.12). start: the last `limit()` to the same (peer, link
/// kind); None starts at the floor. link: the link's name in the spec 3 links table
/// (`"EdgePush"`, `"PublishLink"`, ...): the key of the 3.6 `start` memory
/// (`PipeBudget::last_limit`) and the prefix `<link>: ` of every error the pipe returns past
/// its retries (spec 3.7 "its last error and link name").
#[derive(Clone, Debug)]
pub struct PipeOpts {
    pub window: Window,
    pub retry: Retry,
    pub start: Option<u64>,
    pub stripe: bool,
    pub link: &'static str,
}

/// One per process: BW, k and k_open per peer, edge bytes ≤ 2 × BW × L (spec 3.10-3.13).
pub struct PipeBudget {
    bw: AtomicU64,
    peers: Mutex<BTreeMap<String, PeerShare>>,
    edge: Budget,
    publish: Budget,
}

#[derive(Default)]
struct PeerShare {
    rtt: Duration,
    streaming: bool,
    last_limit: BTreeMap<&'static str, u64>,
}

/// Bytes a bulk connection carries per round trip (spec 3.10).
const BULK_PER_CONN: f64 = (3 << 20) as f64;
/// Restart window of one idle connection, × 16 (spec 3.11).
const RAMP_PER_CONN: f64 = (14_480 * 16) as f64;

impl PipeBudget {
    /// BW in bytes/s; callers pass `fg_core::link_speed()` (spec 3.13).
    pub fn new(bw: u64) -> Arc<PipeBudget> {
        let b = PipeBudget {
            bw: AtomicU64::new(bw),
            peers: Mutex::new(BTreeMap::new()),
            edge: Budget::new(fg_core::STORED_WINDOW),
            publish: Budget::new(CONTROL_FLOOR as usize),
        };
        b.reset_edge();
        Arc::new(b)
    }

    /// Raises BW to the highest rate any pipe measured (spec 3.13); resets the edge limit.
    pub fn observe(&self, rate: u64) {
        if self.bw.fetch_max(rate, Ordering::Relaxed) < rate {
            self.reset_edge();
        }
    }

    pub fn bw(&self) -> u64 {
        self.bw.load(Ordering::Relaxed)
    }

    /// Marks `peer` as streamed to (or not); BW_p = BW / peers streamed to.
    pub fn streaming(&self, peer: &str, on: bool, rtt: Duration) {
        let mut peers = self.peers.lock();
        let p = peers.entry(peer.to_string()).or_default();
        p.rtt = rtt;
        p.streaming = on;
        drop(peers);
        self.reset_edge();
    }

    /// (rtt of peer, peers streamed to, at least 1).
    fn share(&self, peer: &str) -> (Duration, u64) {
        let peers = self.peers.lock();
        let n = peers.values().filter(|p| p.streaming).count().max(1) as u64;
        (peers.get(peer).map_or(Duration::ZERO, |p| p.rtt), n)
    }

    /// k = ⌈BW_p × rtt / 3 MiB⌉ ≥ 1 (spec 3.10).
    pub fn k(&self, peer: &str) -> usize {
        let (rtt, n) = self.share(peer);
        let bw_p = self.bw() as f64 / n as f64;
        ((bw_p * rtt.as_secs_f64() / BULK_PER_CONN).ceil() as usize).max(1)
    }

    /// This peer's share of k_open = max(k, ⌈BW × rtt / (14,480 × 16)⌉) (spec 3.11), split
    /// evenly over the peers streamed to.
    pub fn k_open(&self, peer: &str) -> usize {
        let (rtt, n) = self.share(peer);
        let total = (self.bw() as f64 * rtt.as_secs_f64() / RAMP_PER_CONN).ceil() as usize;
        self.k(peer).max(total.div_ceil(n as usize)).max(1)
    }

    /// The edge cap for this peer: its share of 2 × BW × rtt. u64::MAX while its rtt is
    /// unknown (accepting side, spec 3.1).
    pub fn edge_cap(&self, peer: &str) -> u64 {
        let (rtt, n) = self.share(peer);
        if rtt.is_zero() {
            return u64::MAX;
        }
        (2.0 * self.bw() as f64 * rtt.as_secs_f64() / n as f64) as u64
    }

    /// A holder on the process edge budget, one per edge pipe.
    pub fn edge_holder(&self) -> Holder {
        self.edge.holder()
    }

    /// A holder on the node's one 16 MiB publish counter, one per publish pipe (spec 3.4).
    pub fn publish_holder(&self) -> Holder {
        self.publish.holder()
    }

    /// PipeOpts.start memory: last limit() per (peer, link kind) (spec 3.6).
    pub fn last_limit(&self, peer: &str, link: &'static str) -> Option<u64> {
        self.peers.lock().get(peer)?.last_limit.get(link).copied()
    }

    pub fn set_last_limit(&self, peer: &str, link: &'static str, limit: u64) {
        self.peers
            .lock()
            .entry(peer.to_string())
            .or_default()
            .last_limit
            .insert(link, limit);
    }

    /// Edge budget = 2 × BW × the largest rtt of a streamed peer, at least STORED_WINDOW;
    /// STORED_WINDOW with no peer streamed to (spec 3.1).
    fn reset_edge(&self) {
        let rtt = self
            .peers
            .lock()
            .values()
            .filter(|p| p.streaming)
            .map(|p| p.rtt)
            .max()
            .unwrap_or_default();
        let want = (2.0 * self.bw() as f64 * rtt.as_secs_f64()) as usize;
        self.edge.set_limit(want.max(fg_core::STORED_WINDOW));
    }
}

type Connect<S> = Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<S>>> + Send + Sync>;

/// A shared window of requests to one peer. State sits behind one internal lock, so every
/// method takes &self and a Pipe is shared by Arc; no caller wraps it in a task or a Mutex.
/// Drop aborts every request in flight.
pub struct Pipe<S: PipeSend> {
    inner: Arc<Inner<S>>,
}

/// Maximum concurrent dials per `Pipe` when ramping striped connections.
const MAX_CONCURRENT_DIALS: usize = 16;
/// Maximum out-of-order entries buffered in `PipeRecv::held`.
const MAX_HELD_ENTRIES: usize = 65_536;
/// Maximum chunks allowed for a single reassembled frame.
const MAX_CHUNKS: u16 = 4096;
/// Maximum concurrent incomplete frames in `Reassembly`.
const MAX_PENDING_REASSEMBLY: usize = 4096;
/// Maximum total buffered bytes across incomplete frames in `Reassembly`.
const MAX_PENDING_BYTES: usize = 512 << 20;
/// Stale incomplete reassembly entries older than this are evicted under pressure.
const REASSEMBLY_TTL: Duration = Duration::from_secs(60);

/// What the request tasks share with the Pipe.
struct Inner<S: PipeSend> {
    connect: Connect<S>,
    opts: PipeOpts,
    state: Mutex<PipeState<S>>,
    /// A result arrived, a request was admitted, or the feeder of `run` ended.
    ready: Notify,
    /// A pending connection dial finished.
    dial_done: Notify,
    shared: Option<Holder>,
    budget: Option<(Arc<PipeBudget>, String)>,
}

struct PipeState<S: PipeSend> {
    conns: Vec<Arc<S>>,
    dialing: usize,
    next_key: u64,
    waiting: VecDeque<Waiting<S>>,
    in_flight: VecDeque<InFlight<S>>,
    win: WindowState,
    closed: bool,
}

/// A request pushed while the window was full.
struct Waiting<S: PipeSend> {
    req: S::Req,
    bytes: u64,
    taken: bool,
    admitted: oneshot::Sender<Result<u64>>,
}

/// A request sent and not yet taken by `next` or `call`. `taken`: `call` awaits it itself.
struct InFlight<S: PipeSend> {
    key: u64,
    bytes: u64,
    req: Arc<S::Req>,
    task: Option<tokio::task::JoinHandle<()>>,
    taken: bool,
    result: Option<Result<S::Resp>>,
}

struct WindowState {
    limit: u64,
    in_flight: u64,
    count: usize,
    rtt: Duration,
    done_in_rtt: u64,
    rtt_started: Instant,
    /// One request's bytes were added in this rtt (spec 3.1).
    grown: bool,
    /// After 429/503 overload backoff, hold the halved limit until this deadline.
    overload_until: Option<Instant>,
}

/// The first request of a pipe not taken by `call`.
enum Front<R> {
    Ready(Result<R>),
    Pending,
    Empty,
}

impl<S: PipeSend> Pipe<S> {
    /// connect dials one more connection when the peer's k grows.
    pub fn new(
        connect: Arc<dyn Fn() -> BoxFuture<'static, Result<Arc<S>>> + Send + Sync>,
        opts: PipeOpts,
    ) -> Self {
        let limit = match opts.window {
            Window::Count(_) => u64::MAX,
            Window::Bytes { floor, cap } => opts.start.unwrap_or(floor).max(floor).min(cap),
        };
        let state = PipeState {
            conns: Vec::new(),
            dialing: 0,
            next_key: 1,
            waiting: VecDeque::new(),
            in_flight: VecDeque::new(),
            win: WindowState {
                limit,
                in_flight: 0,
                count: 0,
                rtt: Duration::ZERO,
                done_in_rtt: 0,
                rtt_started: Instant::now(),
                grown: false,
                overload_until: None,
            },
            closed: false,
        };
        let inner = Inner {
            connect,
            opts,
            state: Mutex::new(state),
            ready: Notify::new(),
            dial_done: Notify::new(),
            shared: None,
            budget: None,
        };
        Pipe {
            inner: Arc::new(inner),
        }
    }

    /// Counts this pipe's bytes also on a shared holder (publish streams:
    /// PipeBudget::publish_holder). Call before the first push.
    pub fn with_shared(mut self, holder: Holder) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("with_shared before the first push")
            .shared = Some(holder);
        self
    }

    /// Caps an edge pipe by `budget.edge_cap(peer)` and the process edge budget; stripes over
    /// `budget.k(peer)` connections. Call before the first push.
    pub fn with_budget(mut self, budget: Arc<PipeBudget>, peer: String) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("with_budget before the first push");
        inner.shared = Some(budget.edge_holder());
        inner.budget = Some((budget, peer));
        let cap = inner.cap();
        let st = inner.state.get_mut();
        st.win.limit = st.win.limit.min(cap);
        self
    }

    /// Admits req once the window has room (never waits for a reply); key 1, 2, 3, ...
    /// E: Error::Cancelled when the pipe is
    /// dropped; a dial error.
    pub async fn push(&self, req: S::Req) -> Result<u64> {
        self.admit(req, false).await
    }

    /// Next result in push order not taken by `call`; None when nothing is pushed and not
    /// taken. E: the request's last error.
    pub async fn next(&self) -> Option<Result<S::Resp>> {
        self.next_or(|| true).await
    }

    /// Next ready result in push order without waiting; None when none is ready.
    pub fn try_next(&self) -> Option<Result<S::Resp>> {
        match self.inner.take_front() {
            Front::Ready(r) => Some(r),
            Front::Pending | Front::Empty => None,
        }
    }

    /// As `next`; with nothing pushed, None only once `ended()`, else it waits for a push.
    async fn next_or(&self, ended: impl Fn() -> bool) -> Option<Result<S::Resp>> {
        loop {
            let notified = self.inner.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.inner.take_front() {
                Front::Ready(r) => return Some(r),
                Front::Empty if ended() => return None,
                _ => notified.await,
            }
        }
    }

    /// push + await this request's own result (the window is taken inside); for request/reply
    /// links (`Control`, `WorkerBatch`, `ActorCall`): a long call never blocks the others.
    pub async fn call(&self, req: S::Req) -> Result<S::Resp> {
        struct CallGuard<'a, S: PipeSend> {
            inner: &'a Arc<Inner<S>>,
            key: u64,
            done: bool,
        }
        impl<S: PipeSend> Drop for CallGuard<'_, S> {
            fn drop(&mut self) {
                if self.done {
                    return;
                }
                let mut st = self.inner.state.lock();
                if let Some(i) = st.in_flight.iter().position(|f| f.key == self.key) {
                    let mut f = st.in_flight.remove(i).unwrap();
                    if let Some(task) = f.task.take() {
                        task.abort();
                        st.win.in_flight = st.win.in_flight.saturating_sub(f.bytes);
                        st.win.count = st.win.count.saturating_sub(1);
                        if let Some(h) = &self.inner.shared {
                            h.release(f.bytes as usize);
                        }
                        Inner::admit_waiting(self.inner, &mut st);
                    }
                }
            }
        }
        let key = self.admit(req, true).await?;
        let mut guard = CallGuard {
            inner: &self.inner,
            key,
            done: false,
        };
        loop {
            let notified = self.inner.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut st = self.inner.state.lock();
                let i = st
                    .in_flight
                    .iter()
                    .position(|f| f.key == key)
                    .ok_or(Error::Cancelled)?;
                if st.in_flight[i].result.is_some() {
                    guard.done = true;
                    return take(&mut st, i);
                }
            }
            notified.await;
        }
    }

    /// Pushes every request of reqs and yields results in order; a push error is the last item.
    pub fn run(
        self,
        reqs: impl Stream<Item = S::Req> + Send + 'static,
    ) -> impl Stream<Item = Result<S::Resp>> + Send {
        let pipe = Arc::new(self);
        // None while the feeder pushes; then Some(its push error, if any).
        let end: Arc<Mutex<Option<Option<Error>>>> = Arc::default();
        let p = pipe.clone();
        let e = end.clone();
        let feeder = tokio::spawn(async move {
            let mut reqs = Box::pin(reqs);
            let pushed = async {
                while let Some(r) = reqs.next().await {
                    p.push(r).await?;
                }
                Ok::<(), Error>(())
            };
            *e.lock() = Some(pushed.await.err());
            p.inner.ready.notify_waiters();
        });
        futures::stream::unfold((pipe, end, AbortOnDrop(feeder)), |s| async move {
            let r = match s.0.next_or(|| s.1.lock().is_some()).await {
                Some(r) => r,
                None => Err(s.1.lock().replace(None).flatten()?),
            };
            Some((r, s))
        })
    }

    /// Waits for every pushed request; results in order; the first error ends it.
    pub async fn drain(&self) -> Result<Vec<S::Resp>> {
        let mut out = Vec::new();
        while let Some(r) = self.next().await {
            out.push(r?);
        }
        Ok(out)
    }

    /// Requests pushed and not freed, in key order: what a new pipe pushes after a
    /// coordinator restart (spec 3.20). Clones.
    pub fn unacked(&self) -> Vec<S::Req> {
        let st = self.inner.state.lock();
        let sent = st
            .in_flight
            .iter()
            .filter(|f| f.result.as_ref().is_none_or(|r| r.is_err()));
        let sent = sent.map(|f| (*f.req).clone());
        sent.chain(st.waiting.iter().map(|w| w.req.clone()))
            .collect()
    }

    /// Stops the pipe immediately, aborting all in-flight tasks and failing pending waiters.
    /// Safe to call through `Arc<Pipe<S>>` when other handles still exist.
    pub fn close(&self) {
        let mut st = self.inner.state.lock();
        st.closed = true;
        let (mut released_bytes, mut released_count) = (0u64, 0usize);
        for f in st.in_flight.iter_mut() {
            if let Some(t) = f.task.take() {
                t.abort();
                released_bytes = released_bytes.saturating_add(f.bytes);
                released_count += 1;
                if let Some(h) = &self.inner.shared {
                    h.release(f.bytes as usize);
                }
            }
        }
        st.win.in_flight = st.win.in_flight.saturating_sub(released_bytes);
        st.win.count = st.win.count.saturating_sub(released_count);
        st.waiting.clear();
        drop(st);
        self.inner.ready.notify_waiters();
        self.inner.dial_done.notify_waiters();
    }

    /// The current window in bytes (u64::MAX for a Count window).
    pub fn limit(&self) -> u64 {
        self.inner.state.lock().win.limit
    }

    /// The smoothed request time (spec 3.1); read by Store::save_rtt.
    pub fn rtt(&self) -> Duration {
        self.inner.state.lock().win.rtt
    }

    async fn admit(&self, req: S::Req, taken: bool) -> Result<u64> {
        // The first dial retries like every request of the pipe (spec 3.7).
        let conn = self
            .inner
            .opts
            .retry
            .run(|| Box::pin(self.inner.conn_for(0)))
            .await?;
        let bytes = conn.bytes(&req);
        let mut rx = {
            let mut st = self.inner.state.lock();
            if st.closed {
                return Err(Error::Cancelled);
            }
            if st.waiting.is_empty() && self.inner.has_room(&st, bytes) {
                return Ok(Inner::start(&self.inner, &mut st, req, bytes, taken));
            }
            let (tx, rx) = oneshot::channel();
            st.waiting.push_back(Waiting {
                req,
                bytes,
                taken,
                admitted: tx,
            });
            rx
        };
        Inner::admit_waiting(&self.inner, &mut self.inner.state.lock());
        let Some(h) = &self.inner.shared else {
            return rx.await.unwrap_or(Err(Error::Cancelled));
        };
        loop {
            // Room may also come from another pipe on the same shared holder.
            let room = h.room();
            tokio::pin!(room);
            room.as_mut().enable();
            Inner::admit_waiting(&self.inner, &mut self.inner.state.lock());
            tokio::select! {
                got = &mut rx => return got.unwrap_or(Err(Error::Cancelled)),
                _ = room => {}
            }
        }
    }
}

impl<S: PipeSend> Drop for Pipe<S> {
    fn drop(&mut self) {
        self.close();
    }
}

impl<S: PipeSend> Inner<S> {
    /// The window cap: Window::Bytes.cap, and the edge cap of the budget's peer.
    fn cap(&self) -> u64 {
        let cap = match self.opts.window {
            Window::Bytes { cap, .. } => cap,
            Window::Count(_) => u64::MAX,
        };
        self.budget
            .as_ref()
            .map_or(cap, |(b, peer)| cap.min(b.edge_cap(peer)))
    }

    /// Admission: Count(n) ≤ n in flight; Bytes: in_flight + bytes ≤ limit or nothing in
    /// flight; and the shared holder grants it (take_floor when nothing is in flight). Takes
    /// the bytes on the holder when it answers true.
    fn has_room(&self, st: &PipeState<S>, bytes: u64) -> bool {
        let nothing = st.win.count == 0;
        let fits = match self.opts.window {
            Window::Count(n) => st.win.count < n,
            Window::Bytes { .. } => nothing || st.win.in_flight + bytes <= st.win.limit,
        };
        fits && match &self.shared {
            Some(h) if nothing => {
                h.take_floor(bytes as usize);
                true
            }
            Some(h) => h.try_take(bytes as usize),
            None => true,
        }
    }

    /// Gives the next key to req and spawns its task.
    fn start(this: &Arc<Self>, st: &mut PipeState<S>, req: S::Req, bytes: u64, taken: bool) -> u64 {
        if st.win.count == 0 {
            let idle_gap = (st.win.rtt * 2).max(Duration::from_secs(1));
            if st.win.rtt_started.elapsed() > idle_gap {
                st.win.rtt_started = Instant::now();
                st.win.done_in_rtt = 0;
                st.win.grown = false;
            }
        }
        let key = st.next_key;
        st.next_key += 1;
        st.win.in_flight += bytes;
        st.win.count += 1;
        let req = Arc::new(req);
        let task = tokio::spawn(Inner::attempts(this.clone(), key, req.clone(), bytes));
        st.in_flight.push_back(InFlight {
            key,
            bytes,
            req,
            task: Some(task),
            taken,
            result: None,
        });
        this.ready.notify_waiters();
        key
    }

    /// Admits waiting requests in push order while there is room.
    fn admit_waiting(this: &Arc<Self>, st: &mut PipeState<S>) {
        while let Some(w) = st.waiting.front() {
            if w.admitted.is_closed() {
                // Its push was dropped: the request goes with it.
                st.waiting.pop_front();
                continue;
            }
            if !this.has_room(st, w.bytes) {
                break;
            }
            let w = st.waiting.pop_front().expect("front exists");
            let key = Inner::start(this, st, w.req, w.bytes, w.taken);
            let _ = w.admitted.send(Ok(key));
        }
    }

    /// One request with its retries: the same key every attempt; retryable() decides; the
    /// deadline runs from the first send. A retryable error drops the connection it used, so
    /// the next attempt dials again. The error that ends it carries the link name (spec 3.7).
    async fn attempts(this: Arc<Self>, key: u64, req: Arc<S::Req>, bytes: u64) {
        let first = Instant::now();
        let mut attempt = 0;
        let result = loop {
            attempt += 1;
            let began = Instant::now();
            let (conn, e) = match this.conn_for(key).await {
                Ok(c) => match c.send(key, &req).await {
                    Ok(resp) => break Ok((resp, began.elapsed())),
                    Err(e) => (Some(c), e),
                },
                Err(e) => (None, e),
            };
            let retryable = conn
                .as_ref()
                .map_or_else(|| e.is_transient(), |c| c.retryable(&e));
            if e.is_overload() {
                this.on_overload(&mut this.state.lock(), bytes);
            }
            if retryable && !e.is_overload() && let Some(c) = &conn {
                this.state.lock().conns.retain(|x| !Arc::ptr_eq(x, c));
            }
            match retryable
                .then(|| this.opts.retry.again(attempt, first))
                .flatten()
            {
                Some(d) => tokio::time::sleep(d).await,
                None => break Err(with_link(this.opts.link, e)),
            }
        };
        let mut st = this.state.lock();
        let Some(pos) = st.in_flight.iter().position(|f| f.key == key) else {
            // Already cancelled and accounted for by `CallGuard::drop` or `Pipe::drop`.
            return;
        };
        st.win.in_flight = st.win.in_flight.saturating_sub(bytes);
        st.win.count = st.win.count.saturating_sub(1);
        if let Some(h) = &this.shared {
            h.release(bytes as usize);
        }
        let result = result.map(|(resp, took)| {
            this.on_reply(&mut st, bytes, took);
            resp
        });
        st.in_flight[pos].result = Some(result);
        st.in_flight[pos].task = None;
        Inner::admit_waiting(&this, &mut st);
        drop(st);
        this.ready.notify_waiters();
    }

    /// rtt ← 7/8 rtt + 1/8 took; rate per rtt; limit = min(max(2 × rate × rtt, floor), cap);
    /// + one request's bytes per rtt on success (spec 3.1).
    fn on_reply(&self, st: &mut PipeState<S>, bytes: u64, took: Duration) {
        let now = Instant::now();
        let w = &mut st.win;
        w.rtt = if w.rtt.is_zero() {
            took
        } else {
            (w.rtt * 7 + took) / 8
        };
        let Window::Bytes { floor, .. } = self.opts.window else {
            return;
        };
        let cap = self.cap();
        let since = now.saturating_duration_since(w.rtt_started);
        let idle_gap = (w.rtt * 2).max(Duration::from_secs(1));
        if since > idle_gap {
            // Post-idle gap: reset measurement window without dividing idle time into rate.
            w.done_in_rtt = 0;
            w.rtt_started = now;
            w.grown = false;
            return;
        }
        let in_cooldown = match w.overload_until {
            Some(until) if now < until => true,
            Some(_) => {
                w.overload_until = None;
                false
            }
            None => false,
        };
        w.done_in_rtt += bytes;
        if !in_cooldown && !w.grown {
            w.limit = w.limit.saturating_add(bytes).min(cap);
            w.grown = true;
        }
        if since >= w.rtt {
            // done_in_rtt bytes in `since`: 2 × rate × rtt.
            let rate = w.done_in_rtt as f64 / since.as_secs_f64().max(1e-6);
            if !in_cooldown {
                let want = (2.0 * rate * w.rtt.as_secs_f64()) as u64;
                w.limit = want.max(floor).min(cap);
            }
            if let Some((b, _)) = &self.budget {
                b.observe(rate as u64);
            }
            w.done_in_rtt = 0;
            w.rtt_started = now;
            w.grown = false;
        }
    }

    /// 429/503 (Error::is_overload): halve the limit, not below one request, and hold it
    /// for a cooldown window (spec 3.1).
    fn on_overload(&self, st: &mut PipeState<S>, bytes: u64) {
        if let Window::Bytes { .. } = self.opts.window {
            let now = Instant::now();
            st.win.limit = (st.win.limit / 2).max(bytes).max(1);
            st.win.grown = true;
            st.win.done_in_rtt = 0;
            st.win.rtt_started = now;
            let cooldown = (st.win.rtt * 4).max(Duration::from_secs(1));
            st.win.overload_until = Some(now + cooldown);
        }
    }

    /// Connection for key: key mod conns; dials up to `want` with bounded concurrency so
    /// concurrent callers never trigger a thundering-herd dial storm.
    async fn conn_for(&self, key: u64) -> Result<Arc<S>> {
        let want = self
            .budget
            .as_ref()
            .filter(|_| self.opts.stripe)
            .map_or(1, |(b, peer)| b.k(peer));
        loop {
            let notified = self.dial_done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let should_dial = {
                let mut st = self.state.lock();
                if st.conns.len() >= want {
                    return Ok(st.conns[(key % st.conns.len() as u64) as usize].clone());
                }
                if st.conns.len() + st.dialing < want && st.dialing < MAX_CONCURRENT_DIALS {
                    st.dialing += 1;
                    true
                } else if !st.conns.is_empty() {
                    return Ok(st.conns[(key % st.conns.len() as u64) as usize].clone());
                } else {
                    false
                }
            };
            if !should_dial {
                notified.await;
                continue;
            }
            struct DialGuard<'a, S: PipeSend>(&'a Inner<S>);
            impl<S: PipeSend> Drop for DialGuard<'_, S> {
                fn drop(&mut self) {
                    let mut st = self.0.state.lock();
                    st.dialing = st.dialing.saturating_sub(1);
                    drop(st);
                    self.0.dial_done.notify_waiters();
                }
            }
            let _guard = DialGuard(self);
            let c = (self.connect)().await?;
            let mut st = self.state.lock();
            if st.conns.len() < want {
                st.conns.push(c);
            }
            return Ok(st.conns[(key % st.conns.len() as u64) as usize].clone());
        }
    }

    fn take_front(&self) -> Front<S::Resp> {
        let mut st = self.state.lock();
        match st.in_flight.iter().position(|f| !f.taken) {
            Some(i) if st.in_flight[i].result.is_some() => Front::Ready(take(&mut st, i)),
            Some(_) => Front::Pending,
            None if st.waiting.iter().any(|w| !w.taken) => Front::Pending,
            None => Front::Empty,
        }
    }
}

/// Removes in-flight entry i, whose result is in.
fn take<S: PipeSend>(st: &mut PipeState<S>, i: usize) -> Result<S::Resp> {
    st.in_flight
        .remove(i)
        .and_then(|f| f.result)
        .expect("the result is in")
}

/// Aborts the feeder task of `Pipe::run` when its result stream is dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Receiving half of every framed pipe (spec 3.18-3.20). next 0: no message seen yet.
pub struct PipeRecv<M> {
    next: u64,
    held: BTreeMap<u64, (M, u64)>,
    held_bytes: u64,
    since_ack: u64,
    last_ack: Instant,
}

impl<M> Default for PipeRecv<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M> PipeRecv<M> {
    /// Empty; next is set from the first message's `from`.
    pub fn new() -> Self {
        PipeRecv {
            next: 0,
            held: BTreeMap::new(),
            held_bytes: 0,
            since_ack: 0,
            last_ack: Instant::now(),
        }
    }

    /// `from` is the message's `env.from`: next = max(next, from) first, and for an unseen
    /// pipe next = from (spec 3.18, 3.20); then a key < next or already held is dropped;
    /// returns the messages now contiguous from next, in key order.
    pub fn accept(&mut self, key: u64, from: u64, msg: M, bytes: u64) -> Vec<M> {
        self.next = self.next.max(from).max(1);
        while let Some(e) = self.held.first_entry().filter(|e| *e.key() < self.next) {
            self.held_bytes = self.held_bytes.saturating_sub(e.remove().1);
        }
        if key < self.next {
            // Sender resent an already-released key whose previous Ack was lost: trigger a re-ack
            // on the next ack tick without delivering a duplicate.
            self.since_ack = self.since_ack.max(1);
        } else if !self.held.contains_key(&key)
            && (key == self.next || self.held.len() < MAX_HELD_ENTRIES)
        {
            self.held.insert(key, (msg, bytes));
            self.held_bytes = self.held_bytes.saturating_add(bytes);
        }
        let mut out = Vec::new();
        while let Some((m, b)) = self.held.remove(&self.next) {
            self.held_bytes = self.held_bytes.saturating_sub(b);
            // A message of 0 bytes still counts as something released (spec 3.19).
            self.since_ack = self.since_ack.saturating_add(b.max(1));
            out.push(m);
            let Some(next) = self.next.checked_add(1) else {
                break;
            };
            self.next = next;
        }
        out
    }

    /// Highest key k with every key ≤ k released (the only Ack value).
    pub fn released(&self) -> u64 {
        self.next.saturating_sub(1)
    }

    /// For the coordinator Budget report (3.4).
    pub fn held_bytes(&self) -> u64 {
        self.held_bytes
    }

    /// Some(released()) when an Ack is due (spec 3.19): PerMiB after ≥ 1 MiB released since
    /// the last ack or on `end`; Every100ms when ≥ 100 ms passed and something was released,
    /// or on `end`.
    pub fn ack_due(&mut self, credit: AckCredit, end: bool, now: Instant) -> Option<u64> {
        let due = match credit {
            AckCredit::PerMiB => end || self.since_ack >= 1 << 20,
            AckCredit::Every100ms => {
                self.since_ack > 0
                    && (end || now.duration_since(self.last_ack) >= Duration::from_millis(100))
            }
        };
        if !due {
            return None;
        }
        self.since_ack = 0;
        self.last_ack = now;
        Some(self.released())
    }
}

/// When a receiver acks (spec 3.19): PerMiB on edge and SQL streams, Every100ms on the others.
#[derive(Clone, Copy, Debug)]
pub enum AckCredit {
    PerMiB,
    Every100ms,
}

/// Splits an encoded frame into Chunk payloads of ≤ max (CHUNK_PAYLOAD on path, BULK_CHUNK
/// on bulk) as `Bytes::slice`s, no copy (spec 3.12). E: Protocol past u16::MAX pieces.
pub fn split_chunks(pipe: u64, key: u64, frame: Bytes, max: usize) -> Result<Vec<(Chunk, Bytes)>> {
    let max = max.max(1);
    let count = frame.len().div_ceil(max).max(1);
    let count = u16::try_from(count).map_err(|_| {
        Error::Protocol(format!(
            "a {}-byte frame needs {count} chunks of {max} bytes",
            frame.len()
        ))
    })?;
    Ok((0..count)
        .map(|i| {
            let lo = i as usize * max;
            let hi = (lo + max).min(frame.len());
            (
                Chunk {
                    pipe,
                    key,
                    index: i,
                    count,
                },
                frame.slice(lo..hi),
            )
        })
        .collect())
}

struct PendingReassembly {
    count: u16,
    pieces: Vec<Option<Bytes>>,
    bytes: usize,
    updated: Instant,
}

/// Reassembles Chunk payloads by (pipe, key, index) into whole encoded frames.
#[derive(Default)]
pub struct Reassembly {
    parts: HashMap<(u64, u64), PendingReassembly>,
    total_bytes: usize,
}

impl Reassembly {
    pub fn new() -> Self {
        Self::default()
    }

    /// Drops all buffered incomplete frames and resets the byte counter.
    pub fn clear(&mut self) {
        self.parts.clear();
        self.total_bytes = 0;
    }

    fn evict_stale(&mut self, now: Instant) {
        let mut removed = 0usize;
        self.parts.retain(|_, p| {
            if now.saturating_duration_since(p.updated) > REASSEMBLY_TTL {
                removed += p.bytes;
                false
            } else {
                true
            }
        });
        self.total_bytes = self.total_bytes.saturating_sub(removed);
    }

    /// Some(whole frame bytes) when the last piece arrived. E: Protocol on index ≥ count,
    /// count == 0 or > MAX_CHUNKS, a count change, or buffer limit exceeded.
    pub fn add(&mut self, c: Chunk, payload: Bytes) -> Result<Option<Bytes>> {
        if c.count == 0 || c.count > MAX_CHUNKS || c.index >= c.count {
            return Err(Error::Protocol(format!("chunk {} of {}", c.index, c.count)));
        }
        let now = Instant::now();
        let id = (c.pipe, c.key);
        let is_new = !self.parts.contains_key(&id);
        let add_len = payload.len();
        if (is_new && self.parts.len() >= MAX_PENDING_REASSEMBLY)
            || self.total_bytes.saturating_add(add_len) > MAX_PENDING_BYTES
        {
            self.evict_stale(now);
            if (is_new && self.parts.len() >= MAX_PENDING_REASSEMBLY)
                || self.total_bytes.saturating_add(add_len) > MAX_PENDING_BYTES
            {
                return Err(Error::Protocol(format!(
                    "reassembly buffer limit exceeded (buffered={} bytes across {} frames, incoming={} bytes for pipe={} key={} count={})",
                    self.total_bytes,
                    self.parts.len(),
                    add_len,
                    c.pipe,
                    c.key,
                    c.count
                )));
            }
        }
        let entry = self.parts.entry(id).or_insert_with(|| PendingReassembly {
            count: c.count,
            pieces: vec![None; c.count as usize],
            bytes: 0,
            updated: now,
        });
        if entry.count != c.count {
            let text = format!(
                "chunks of ({}, {}) say {} and {} pieces",
                c.pipe, c.key, entry.count, c.count
            );
            return Err(Error::Protocol(text));
        }
        entry.updated = now;
        if let Some(prev) = entry.pieces[c.index as usize].replace(payload) {
            entry.bytes = entry.bytes.saturating_sub(prev.len());
            self.total_bytes = self.total_bytes.saturating_sub(prev.len());
        }
        entry.bytes = entry.bytes.saturating_add(add_len);
        self.total_bytes = self.total_bytes.saturating_add(add_len);
        if entry.pieces.iter().any(Option::is_none) {
            return Ok(None);
        }
        let removed = self.parts.remove(&id).unwrap();
        self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
        let pieces: Vec<Bytes> = removed.pieces.into_iter().flatten().collect();
        Ok(Some(pieces.concat().into()))
    }
}

/// `e` with `"<link>: "` before its text, kind kept (spec 3.7). Errors whose fields callers
/// read (ids, hashes) or that carry no text stay as they are.
fn with_link(link: &str, e: Error) -> Error {
    let p = |m: String| format!("{link}: {m}");
    match e {
        Error::RecipeConflict(m) => Error::RecipeConflict(p(m)),
        Error::VersionGone(m) => Error::VersionGone(p(m)),
        Error::PermissionDenied(m) => Error::PermissionDenied(p(m)),
        Error::Definition(m) => Error::Definition(p(m)),
        Error::Planning(m) => Error::Planning(p(m)),
        Error::NotFound(m) => Error::NotFound(p(m)),
        Error::Storage(m) => Error::Storage(p(m)),
        Error::Catalog(m) => Error::Catalog(p(m)),
        Error::Sql(m) => Error::Sql(p(m)),
        Error::Worker(m) => Error::Worker(p(m)),
        Error::Protocol(m) => Error::Protocol(p(m)),
        Error::SecretRevoked(m) => Error::SecretRevoked(p(m)),
        Error::Io(io) => Error::Io(std::io::Error::new(io.kind(), p(io.to_string()))),
        Error::Transient { status, message } => Error::Transient {
            status,
            message: p(message),
        },
        Error::TypeConflict {
            table,
            column,
            detail,
        } => Error::TypeConflict {
            table,
            column,
            detail: p(detail),
        },
        other => other,
    }
}

/// 64 random bits: pipe ids (spec 3.18) and `process_start` (spec 3.34).
pub(crate) fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    h.write_u128(now);
    h.write_u32(std::process::id());
    h.finish()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    /// A link of bandwidth `bw` bytes/s (one request on the wire at a time) and one-way
    /// delay `latency`, each request `size` bytes.
    struct Link {
        bw: f64,
        latency: Duration,
        next_free: Mutex<Instant>,
    }

    struct Mock {
        id: usize,
        size: u64,
        link: Arc<Link>,
        seen: Arc<Mutex<Vec<(usize, u64)>>>,
    }

    impl PipeSend for Mock {
        type Req = u64;
        type Resp = u64;
        fn bytes(&self, _req: &u64) -> u64 {
            self.size
        }
        fn send<'a>(&'a self, key: u64, req: &'a u64) -> BoxFuture<'a, Result<u64>> {
            Box::pin(async move {
                self.seen.lock().push((self.id, key));
                let done = {
                    let mut free = self.link.next_free.lock();
                    let start = (*free).max(Instant::now());
                    *free = start + Duration::from_secs_f64(self.size as f64 / self.link.bw);
                    *free
                };
                tokio::time::sleep_until((done + self.link.latency * 2).into()).await;
                Ok(*req)
            })
        }
    }

    type Seen = Arc<Mutex<Vec<(usize, u64)>>>;

    fn pipe(
        size: u64,
        bw: f64,
        latency: Duration,
        opts: PipeOpts,
    ) -> (Pipe<Mock>, Seen) {
        let link = Arc::new(Link {
            bw,
            latency,
            next_free: Mutex::new(Instant::now()),
        });
        let seen: Arc<Mutex<Vec<(usize, u64)>>> = Arc::default();
        let ids = Arc::new(AtomicUsize::new(0));
        let s = seen.clone();
        let connect: Connect<Mock> = Arc::new(move || {
            let m = Mock {
                id: ids.fetch_add(1, Ordering::Relaxed),
                size,
                link: link.clone(),
                seen: s.clone(),
            };
            Box::pin(async move { Ok(Arc::new(m)) })
        });
        (Pipe::new(connect, opts), seen)
    }

    fn bytes_opts(floor: u64, stripe: bool) -> PipeOpts {
        PipeOpts {
            window: Window::Bytes {
                floor,
                cap: u64::MAX,
            },
            retry: Retry::EDGE,
            start: None,
            stripe,
            link: "EdgePush",
        }
    }

    #[test]
    fn test_two_edit_notices_sent_reversed_reach_the_follower_in_commit_order() {
        let mut recv = PipeRecv::new();
        assert!(recv.accept(2, 1, "version 2", 10).is_empty());
        assert_eq!(recv.held_bytes(), 10);
        assert_eq!(
            recv.accept(1, 1, "version 1", 10),
            vec!["version 1", "version 2"]
        );
        assert_eq!(recv.released(), 2);
        assert!(
            recv.accept(1, 1, "version 1 again", 10).is_empty(),
            "a resend is dropped"
        );
        assert_eq!(recv.held_bytes(), 0);
    }

    #[test]
    fn test_a_striped_edge_whose_end_arrives_first_loses_no_rows() {
        // The end message (a body over one path chunk) arrives last piece first, before the
        // rows it follows.
        let rows: Vec<i64> = (0..5_000).collect();
        let body = arrow_array::RecordBatch::try_from_iter([(
            "x",
            Arc::new(arrow_array::Int64Array::from(rows.clone())) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let env = crate::Env {
            pipe: 9,
            key: 3,
            from: 1,
        };
        let end = crate::Message::SqlRows {
            seq: 1,
            env,
            end: true,
        };
        let bytes = crate::encode_frame(&crate::Frame::with_body(end, body.clone())).unwrap();
        let mut chunks = split_chunks(9, 3, bytes, CHUNK_PAYLOAD).unwrap();
        assert!(chunks.len() > 1);
        chunks.reverse();
        let mut re = Reassembly::new();
        let mut whole = None;
        for (c, p) in chunks {
            whole = re.add(c, p).unwrap().or(whole);
        }
        let raw = crate::frame::decode_whole(whole.unwrap()).unwrap();
        assert_eq!(raw.message.name(), "SqlRows");
        assert_eq!(crate::ipc_decode(raw.payload).unwrap(), body);
        let mut recv = PipeRecv::new();
        assert!(recv.accept(3, 1, "end", 1).is_empty());
        assert!(recv.accept(2, 1, "rows 2", 1).is_empty());
        assert_eq!(
            recv.accept(1, 1, "rows 1", 1),
            vec!["rows 1", "rows 2", "end"]
        );
        assert_eq!(
            recv.ack_due(AckCredit::PerMiB, true, Instant::now()),
            Some(3)
        );
    }

    #[tokio::test]
    async fn test_a_bounded_edge_across_nodes_is_striped() {
        let budget = PipeBudget::new(1_250_000_000);
        budget.streaming("peer", true, Duration::from_millis(150));
        let k = budget.k("peer");
        assert_eq!(k, 60, "10 Gbit/s at 150 ms (spec 3.10)");
        let (p, seen) = pipe(
            64 << 10,
            100e6,
            Duration::from_millis(1),
            bytes_opts(256 << 10, true),
        );
        let p = p.with_budget(budget, "peer".into());
        for i in 0..(2 * k as u64) {
            assert_eq!(p.push(i).await.unwrap(), i + 1);
        }
        let got = p.drain().await.unwrap();
        assert_eq!(
            got,
            (0..2 * k as u64).collect::<Vec<_>>(),
            "results in push order"
        );
        let conns: std::collections::BTreeSet<usize> =
            seen.lock().iter().map(|(c, _)| *c).collect();
        assert!(
            conns.len() > 1 && conns.len() <= k,
            "striped over {} connections",
            conns.len()
        );
    }

    /// Bytes per second through a pipe of 1 MiB requests on a 100 MB/s link.
    async fn rate(latency: Duration) -> f64 {
        let (p, _) = pipe(1 << 20, 100e6, latency, bytes_opts(4 << 20, false));
        let n = 300u64;
        let t = Instant::now();
        for i in 0..n {
            p.push(i).await.unwrap();
        }
        assert_eq!(p.drain().await.unwrap().len(), n as usize);
        (n << 20) as f64 / t.elapsed().as_secs_f64()
    }

    #[tokio::test]
    async fn the_rate_at_150_ms_is_at_least_75_percent_of_the_rate_at_0_2_ms() {
        let near = rate(Duration::from_micros(100)).await;
        let far = rate(Duration::from_millis(75)).await;
        assert!(
            far >= 0.75 * near,
            "{far:.0} B/s at 150 ms, {near:.0} B/s at 0.2 ms"
        );
    }

    #[tokio::test]
    async fn call_takes_its_own_result_and_next_the_others_in_push_order() {
        let opts = PipeOpts {
            window: Window::Count(1),
            retry: Retry::ONCE,
            start: None,
            stripe: false,
            link: "Control",
        };
        let (p, _) = pipe(10, 1e9, Duration::from_millis(20), opts);
        let p = Arc::new(p);
        assert_eq!(p.push(1).await.unwrap(), 1);
        let waiting = {
            let p = p.clone();
            tokio::spawn(async move { p.push(2).await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(p.call(3).await.unwrap(), 3);
        assert_eq!(
            waiting.await.unwrap().unwrap(),
            2,
            "admitted before the later call"
        );
        assert_eq!(p.next().await.unwrap().unwrap(), 1);
        assert_eq!(p.next().await.unwrap().unwrap(), 2);
        assert!(p.next().await.is_none());
    }

    #[test]
    fn reassembly_clear_releases_pending_bytes() {
        let mut r = Reassembly::new();
        let c = Chunk {
            pipe: 7,
            key: 1,
            index: 0,
            count: 2,
        };
        assert!(r.add(c, Bytes::from(vec![0u8; 1024])).unwrap().is_none());
        assert_eq!(r.total_bytes, 1024);
        assert_eq!(r.parts.len(), 1);
        r.clear();
        assert_eq!(r.total_bytes, 0);
        assert!(r.parts.is_empty());
    }

    #[tokio::test]
    async fn pipe_close_aborts_in_flight_and_wakes_waiters() {
        let opts = PipeOpts {
            window: Window::Count(1),
            retry: Retry::PUBLISH,
            start: None,
            stripe: false,
            link: "PublishLink",
        };
        let (p, _) = pipe(10, 1e9, Duration::from_secs(30), opts);
        let p = Arc::new(p);
        assert_eq!(p.push(1).await.unwrap(), 1);
        let waiter = {
            let p = p.clone();
            tokio::spawn(async move { p.push(2).await })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        p.close();
        assert!(matches!(waiter.await.unwrap(), Err(Error::Cancelled)));
        assert!(matches!(p.push(3).await, Err(Error::Cancelled)));
    }

    #[test]
    fn pipe_recv_reacks_resent_delivered_keys_without_duplicating() {
        let mut r = PipeRecv::new();
        let t0 = Instant::now();
        assert_eq!(r.accept(1, 1, "a", 1), vec!["a"]);
        assert_eq!(r.accept(2, 1, "b", 1), vec!["b"]);
        assert_eq!(r.ack_due(AckCredit::Every100ms, true, t0), Some(2));
        assert_eq!(r.ack_due(AckCredit::Every100ms, true, t0), None);
        // Sender resends an already-delivered key after a dropped Ack: no duplicate delivery,
        // and the next ack tick re-acks the released watermark so the sender stops retrying.
        assert!(r.accept(1, 1, "a", 1).is_empty());
        assert_eq!(r.ack_due(AckCredit::Every100ms, true, t0), Some(2));
    }

    #[tokio::test]
    async fn pipe_drop_releases_shared_holder_bytes() {
        let budget = PipeBudget::new(100_000_000);
        let opts = || PipeOpts {
            window: Window::Bytes {
                floor: CONTROL_FLOOR,
                cap: u64::MAX,
            },
            retry: Retry::PUBLISH,
            start: None,
            stripe: false,
            link: "PublishLink",
        };
        let (p1, _) = pipe(CONTROL_FLOOR, 1e9, Duration::from_secs(30), opts());
        let p1 = p1.with_shared(budget.publish_holder());
        assert_eq!(p1.push(1).await.unwrap(), 1);
        // Drop `p1` while its full-budget request is in flight without calling `close()`.
        drop(p1);
        let (p2, _) = pipe(CONTROL_FLOOR / 2, 1e9, Duration::from_millis(1), opts());
        let p2 = p2.with_shared(budget.publish_holder());
        // First request takes floor; second requires shared budget freed by `p1`'s Drop.
        assert_eq!(p2.push(1).await.unwrap(), 1);
        let second = tokio::time::timeout(Duration::from_secs(1), p2.push(2))
            .await
            .expect("dropping p1 must release shared holder bytes");
        assert_eq!(second.unwrap(), 2);
    }
}
