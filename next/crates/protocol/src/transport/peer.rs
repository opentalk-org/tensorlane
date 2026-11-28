//! Requests and replies with one fg peer over its path connections (up to PATH_CONNS) and its
//! bulk connections (spec 3.9-3.12). One reader task per connection reassembles `Chunk`
//! frames, applies `Ack`s, routes each reply to the request with the same `seq`, and puts
//! everything else (requests from the peer, pushes) on the incoming queue. Frames of one
//! stream may arrive out of order across connections: their `env.key` and a `PipeRecv`
//! restore the order (spec 3.17-3.18). When a connection drops, or `abort` declares the peer
//! dead, every waiting request fails.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use bytes::Bytes;
use fg_core::{Error, Result};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{mpsc, watch};

use crate::pipe::{AckCredit, PipeRecv, Reassembly, split_chunks};
use crate::transport::conn::{Conn, Rx, TransportKind, Tx};
use crate::{
    BULK_CHUNK, BodyKind, CHUNK_PAYLOAD, Chunk, Env, Frame, Message, PATH_MAX, encode_frame,
    encode_raw, to_raw,
};

/// Incoming frames that are not replies; bounded, so a slow handler slows the peer.
const INCOMING: usize = 256;
/// Replies one request may have queued before its reader takes them.
const REPLIES: usize = 64;

/// Maximum connections allowed in one session (enough for 10–25 Gbit/s @ 150 ms BDP
/// while bounding FD abuse).
const MAX_SESSION_CONNS: usize = 2048;
/// Idle age after which an unsubscribed `acks` entry may be pruned.
const ACK_IDLE_TTL: Duration = Duration::from_secs(60);

/// Which connection set a message uses.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Lane {
    Path,
    Bulk,
}

type Waiters = Arc<Mutex<HashMap<u64, mpsc::Sender<Frame>>>>;

/// Sees every frame a peer receives, in order, before it is routed (protocol taps, and
/// log lines that must be collected before the reply they precede is delivered).
pub type Tap = Arc<dyn Fn(&Frame) + Send + Sync>;

/// What every reader task of one peer shares.
struct Router {
    /// Path connections open now: `(conn_id, tx)`.
    path: RwLock<Vec<(u64, Tx)>>,
    /// Bulk connections open now: `(conn_id, tx)`.
    bulk: RwLock<Vec<(u64, Tx)>>,
    next_conn: AtomicU64,
    waiting: Waiters,
    /// Per pipe the highest acked key and last activity time (spec 3.19).
    acks: Mutex<HashMap<u64, (watch::Sender<u64>, Instant)>>,
    incoming: Mutex<Option<mpsc::Sender<Frame>>>,
    chunks: Mutex<Reassembly>,
    tap: Option<Tap>,
    closed_tx: Arc<watch::Sender<bool>>,
    closed: watch::Receiver<bool>,
    /// Incremented whenever one path or bulk socket drops while the peer stays open so
    /// ordered `PipeSend` streams resend any frame/chunk that may have been lost on it.
    socket_drops: watch::Sender<u64>,
}

/// One fg peer: reply routing by seq over m path connections plus bulk connections.
pub struct Peer {
    /// The dialer's Hello round trip (`Conn.rtt`), then pipe samples (spec 3.1).
    rtt: Mutex<Option<Duration>>,
    /// Peer TLS certificate DER from the first connection (verified by `Sessions::join`).
    cert: Option<Vec<u8>>,
    router: Arc<Router>,
    next: AtomicU64,
    stripe: AtomicU64,
    pub kind: TransportKind,
    /// The `Hello` the peer introduced itself with.
    pub hello: Message,
}

/// Unregisters a `seq` waiter on drop (used by `Upload::send` to receive server errors on
/// non-final chunks without deadlocking).
pub(crate) struct SeqGuard {
    seq: u64,
    waiting: Waiters,
}

impl Drop for SeqGuard {
    fn drop(&mut self) {
        self.waiting.lock().remove(&self.seq);
    }
}

/// Replies to one request that streams several (`SqlRows` until `end`), in stream order.
pub struct Replies {
    rx: mpsc::Receiver<Frame>,
    seq: u64,
    tx: Tx,
    /// True once a streaming request was sent and its final frame has not arrived yet:
    /// dropping early sends the cancel `SqlRows { end: true }`.
    open: bool,
    order: PipeRecv<Frame>,
    ready: VecDeque<Frame>,
    waiting: Waiters,
    /// Where the drop of an unfinished query sends its end (readers drop off the runtime).
    rt: tokio::runtime::Handle,
}

impl Replies {
    /// The next reply in stream order. E: the Error message's error; Transient when the peer
    /// closed.
    pub async fn next(&mut self) -> Result<Frame> {
        loop {
            if let Some(f) = self.ready.pop_front() {
                self.open = !is_last(&f.message);
                return f.message.as_error().map_or(Ok(f), Err);
            }
            let Some(f) = self.rx.recv().await else {
                self.open = false;
                return Err(Error::transient(None, "peer closed"));
            };
            if !matches!(f.message, Message::SqlRows { .. }) {
                self.ready.push_back(f);
                continue;
            }
            let env = f.message.env().expect("SqlRows has an env");
            let bytes = f
                .body
                .as_ref()
                .map_or(0, |b| b.get_array_memory_size() as u64);
            let released = self.order.accept(env.key, env.from, f, bytes);
            let end = released.iter().any(|f| is_last(&f.message));
            self.ready.extend(released);
            if let Some(key) = self.order.ack_due(AckCredit::PerMiB, end, Instant::now()) {
                self.tx
                    .send_message(Message::Ack {
                        pipe: env.pipe,
                        key,
                    })
                    .await?;
            }
        }
    }
}

impl Drop for Replies {
    fn drop(&mut self) {
        self.waiting.lock().remove(&self.seq);
        if self.open {
            let (tx, seq) = (self.tx.clone(), self.seq);
            let end = Message::SqlRows {
                seq,
                env: Env {
                    pipe: 0,
                    key: 0,
                    from: 0,
                },
                end: true,
            };
            self.rt.spawn(async move { tx.send_message(end).await });
        }
    }
}

fn is_last(m: &Message) -> bool {
    !matches!(m, Message::SqlRows { end: false, .. })
}

/// A `Chunk` payload as `Bytes`, sharing the received buffer.
struct Owned(arrow_buffer::Buffer);

impl AsRef<[u8]> for Owned {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl Router {
    fn prune_acks(acks: &mut HashMap<u64, (watch::Sender<u64>, Instant)>, now: Instant) {
        if acks.len() <= 256 {
            return;
        }
        acks.retain(|_, (tx, last)| {
            tx.receiver_count() > 0 || now.duration_since(*last) <= ACK_IDLE_TTL
        });
    }

    /// Applies an Ack, routes a reply, queues the rest; false once the incoming queue is gone.
    async fn route(&self, frame: Frame) -> bool {
        self.tap.iter().for_each(|tap| tap(&frame));
        if let Message::Ack { pipe, key } = frame.message {
            let now = Instant::now();
            let mut acks = self.acks.lock();
            if *self.closed.borrow() {
                return false;
            }
            Self::prune_acks(&mut acks, now);
            let (w, last) = acks
                .entry(pipe)
                .or_insert_with(|| (watch::channel(0).0, now));
            *last = now;
            // Only route writes, under the acks lock: the check and the raise are one step.
            if key > *w.borrow() {
                w.send_replace(key);
            }
            return true;
        }
        if let Some(seq) = frame.message.reply_seq() {
            // A stream's replies may arrive in any order: its waiter stays until `Replies`
            // drops it.
            let stream = matches!(frame.message, Message::SqlRows { .. });
            let w = {
                let mut w = self.waiting.lock();
                if stream {
                    w.get(&seq).cloned()
                } else {
                    w.remove(&seq)
                }
            };
            if let Some(w) = w {
                let _ = w.send(frame).await;
                return true;
            }
            // Orphaned reply (waiter dropped or cancelled): deliver if an incoming consumer
            // exists, otherwise drop without tearing down a client-only Peer.
            let tx = self.incoming.lock().clone();
            if tx.as_ref().is_none_or(|t| t.is_closed())
                || tx.unwrap().send(frame).await.is_err()
            {
                tracing::debug!(seq, "dropping orphaned reply");
            }
            return true;
        }
        let Some(tx) = self.incoming.lock().clone() else {
            return false;
        };
        tx.send(frame).await.is_ok()
    }

    /// The next whole frame of one connection; Chunk frames are reassembled first.
    async fn read(&self, rx: &mut Rx, kind: TransportKind) -> Result<Option<Frame>> {
        if kind == TransportKind::Direct {
            return rx.recv().await;
        }
        loop {
            let Some(raw) = rx.recv_raw().await? else {
                return Ok(None);
            };
            let Message::Chunk { chunk } = raw.message else {
                return rx.decode(raw).map(Some);
            };
            let added = self
                .chunks
                .lock()
                .add(chunk, Bytes::from_owner(Owned(raw.payload)))?;
            if let Some(whole) = added {
                return rx.decode(crate::frame::decode_whole(whole)?).map(Some);
            }
        }
    }

    fn close(&self) {
        // Set `closed` before clearing `acks` so `Peer::acked` checking `closed` under the
        // `acks` lock can never insert an entry after `close()` clears it.
        self.closed_tx.send_replace(true);
        self.incoming.lock().take();
        self.waiting.lock().clear();
        self.acks.lock().clear();
        self.chunks.lock().clear();
        let path: Vec<Tx> = self
            .path
            .write()
            .drain(..)
            .map(|(_, tx)| tx)
            .collect();
        let bulk: Vec<Tx> = self
            .bulk
            .write()
            .drain(..)
            .map(|(_, tx)| tx)
            .collect();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                for tx in path.into_iter().chain(bulk) {
                    tx.close().await;
                }
            });
        }
    }

    /// One reader task per connection. A single secondary/bulk socket drop removes only
    /// that socket; the peer closes only when all path connections are gone or `abort()` is
    /// called.
    fn spawn_reader(this: Arc<Router>, conn_id: u64, is_bulk: bool, mut rx: Rx, kind: TransportKind) {
        let mut aborted = this.closed.clone();
        tokio::spawn(async move {
            let mut incoming_closed = false;
            let mut protocol_error = false;
            let reading = async {
                while let Some(f) = match this.read(&mut rx, kind).await {
                    Ok(frame) => frame,
                    Err(e @ Error::Protocol(_)) => {
                        tracing::warn!("connection read failed: {e}");
                        protocol_error = true;
                        None
                    }
                    Err(e) => {
                        tracing::debug!("connection read failed: {e}");
                        None
                    }
                } {
                    if !this.route(f).await {
                        incoming_closed = true;
                        break;
                    }
                }
            };
            tokio::select! {
                _ = reading => {}
                _ = aborted.wait_for(|c| *c) => { return; }
            }
            if incoming_closed || protocol_error {
                this.close();
                return;
            }
            let removed = if is_bulk {
                let mut bulk = this.bulk.write();
                bulk.iter()
                    .position(|(id, _)| *id == conn_id)
                    .map(|i| bulk.swap_remove(i).1)
            } else {
                let mut path = this.path.write();
                path.iter()
                    .position(|(id, _)| *id == conn_id)
                    .map(|i| path.swap_remove(i).1)
            };
            if let Some(tx) = removed {
                tx.close().await;
            }
            let remaining_path = this.path.read().len();
            if remaining_path == 0 {
                this.close();
            } else {
                let remaining_bulk = this.bulk.read().len();
                tracing::warn!(
                    conn_id,
                    is_bulk,
                    remaining_path,
                    remaining_bulk,
                    "peer socket closed; notifying in-flight streams to resend"
                );
                this.socket_drops.send_modify(|n| *n = n.wrapping_add(1));
            }
        });
    }
}

impl Peer {
    /// `conns[0]` carried the Hello; the rest are the other path connections (up to
    /// PATH_CONNS). Returns the peer and the stream of frames that are not replies.
    pub fn start(conns: Vec<Conn>, hello: Message) -> (Arc<Peer>, mpsc::Receiver<Frame>) {
        Self::start_inner(conns, hello, None)
    }

    pub fn start_with_tap(
        conns: Vec<Conn>,
        hello: Message,
        tap: Tap,
    ) -> (Arc<Peer>, mpsc::Receiver<Frame>) {
        Self::start_inner(conns, hello, Some(tap))
    }

    fn start_inner(
        conns: Vec<Conn>,
        hello: Message,
        tap: Option<Tap>,
    ) -> (Arc<Peer>, mpsc::Receiver<Frame>) {
        let kind = conns.first().map_or(TransportKind::Direct, |c| c.kind);
        let cert = conns.first().and_then(|c| c.remote.cert.clone());
        let (in_tx, in_rx) = mpsc::channel(INCOMING);
        let (closed_tx, closed) = watch::channel(conns.is_empty());
        let router = Arc::new(Router {
            path: RwLock::default(),
            bulk: RwLock::default(),
            next_conn: AtomicU64::new(1),
            waiting: Arc::default(),
            acks: Mutex::default(),
            incoming: Mutex::new(Some(in_tx)),
            chunks: Mutex::new(Reassembly::new()),
            tap,
            closed_tx: Arc::new(closed_tx),
            closed,
            socket_drops: watch::channel(0).0,
        });
        let peer = Peer {
            rtt: Mutex::default(),
            cert,
            router,
            next: AtomicU64::new(1),
            stripe: AtomicU64::new(0),
            kind,
            hello,
        };
        conns.into_iter().for_each(|c| peer.add(false, c));
        (Arc::new(peer), in_rx)
    }

    /// Adds a bulk connection (k grows, PipeBudget::k). Until the first, bulk frames use the
    /// path connections with the bulk rule (spec 3.12).
    pub fn add_bulk(&self, conn: Conn) {
        self.add(true, conn);
    }

    /// Adds a further path connection of the session (spec 3.9).
    pub fn add_path(&self, conn: Conn) {
        self.add(false, conn);
    }

    /// Adds conn to the path or bulk set with its reader; keeps the first rtt sample.
    fn add(&self, is_bulk: bool, conn: Conn) {
        if self.is_closed() {
            return;
        }
        let mut rtt = self.rtt.lock();
        *rtt = rtt.or(conn.rtt);
        drop(rtt);
        let id = self.router.next_conn.fetch_add(1, Ordering::Relaxed);
        if is_bulk {
            self.router.bulk.write().push((id, conn.tx));
        } else {
            self.router.path.write().push((id, conn.tx));
        }
        Router::spawn_reader(self.router.clone(), id, is_bulk, conn.rx, conn.kind);
    }

    /// Total open path and bulk connections on this peer.
    fn conn_count(&self) -> usize {
        self.router.path.read().len() + self.router.bulk.read().len()
    }

    /// The peer's rtt: the dialer's Hello round trip, then each pipe's samples (spec 3.1);
    /// None on the accepting side until a sample.
    pub fn rtt(&self) -> Option<Duration> {
        *self.rtt.lock()
    }

    /// The path connections open now (a clone: no lock across an await).
    fn path(&self) -> Vec<Tx> {
        self.router
            .path
            .read()
            .iter()
            .map(|(_, tx)| tx.clone())
            .collect()
    }

    fn bulk(&self) -> Vec<Tx> {
        self.router
            .bulk
            .read()
            .iter()
            .map(|(_, tx)| tx.clone())
            .collect()
    }

    /// The first open path connection.
    fn first(&self) -> Result<Tx> {
        self.router
            .path
            .read()
            .first()
            .map(|(_, tx)| tx.clone())
            .ok_or_else(|| Error::transient(None, "peer closed"))
    }

    pub fn bulk_len(&self) -> usize {
        self.router.bulk.read().len()
    }

    /// A fresh `seq` for a request.
    pub fn seq(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Registers a temporary waiter for `seq` so non-final stream requests (like `Upload`
    /// chunks) can observe an asynchronous `Message::Error { seq }` from the server.
    pub(crate) fn watch_seq(&self, seq: u64) -> (mpsc::Receiver<Frame>, SeqGuard) {
        let (tx, rx) = mpsc::channel(1);
        let waiting = self.router.waiting.clone();
        if !self.is_closed() {
            waiting.lock().insert(seq, tx);
        }
        (rx, SeqGuard { seq, waiting })
    }

    /// Send a request (its `seq` from `self.seq()`) and wait for its reply.
    pub async fn request(&self, frame: Frame) -> Result<Frame> {
        self.request_on_inner(frame, Lane::Path, false)
            .await?
            .next()
            .await
    }

    /// Send a request whose replies stream.
    pub async fn request_stream(&self, frame: Frame) -> Result<Replies> {
        self.request_on_inner(frame, Lane::Path, true).await
    }

    /// Sends a request on `lane` (with its own `env`, if any) and registers its replies.
    pub(crate) async fn request_on(&self, frame: Frame, lane: Lane) -> Result<Replies> {
        let stream = matches!(&frame.message, Message::Request { method, .. } if method == "sql");
        self.request_on_inner(frame, lane, stream).await
    }

    async fn request_on_inner(&self, frame: Frame, lane: Lane, stream: bool) -> Result<Replies> {
        let not_request = || Error::Protocol(format!("{} is not a request", frame.message.name()));
        let seq = frame.message.request_seq().ok_or_else(not_request)?;
        let env = frame.message.env();
        let first = self.first()?;
        let (tx, rx) = mpsc::channel(REPLIES);
        let waiting = self.router.waiting.clone();
        waiting.lock().insert(seq, tx);
        let mut replies = Replies {
            rx,
            seq,
            tx: first,
            open: false,
            order: PipeRecv::new(),
            ready: VecDeque::new(),
            waiting,
            rt: tokio::runtime::Handle::current(),
        };
        let mut closed = self.router.closed.clone();
        // biased: a peer already closed fails before anything is sent.
        tokio::select! {
            biased;
            _ = closed.wait_for(|c| *c) => return Err(Error::transient(None, "peer closed")),
            r = self.send(frame, lane, env) => r?,
        }
        if stream {
            replies.open = true;
        }
        Ok(replies)
    }

    /// A control call: `Request{method, args}` → the `Reply` value. E: the peer's Error;
    /// Protocol on a bad reply.
    pub async fn call<A: serde::Serialize, R: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        args: &A,
    ) -> Result<R> {
        let f = self.call_frame(method, args, None).await?;
        match f.message {
            Message::Reply { value, .. } => serde_json::from_str(value.get())
                .map_err(|e| Error::Protocol(format!("{method}: bad reply: {e}"))),
            other => Err(Error::Protocol(format!(
                "{method}: unexpected {}",
                other.name()
            ))),
        }
    }

    /// As call, with a control body both ways.
    pub async fn call_frame<A: serde::Serialize>(
        &self,
        method: &str,
        args: &A,
        body: Option<RecordBatch>,
    ) -> Result<Frame> {
        let message = Message::Request {
            seq: self.seq(),
            method: method.to_string(),
            args: to_raw(args)?,
            env: None,
        };
        self.request(Frame { message, body }).await
    }

    /// Sends one frame. On TCP: path lane, a frame ≤ CHUNK_PAYLOAD goes whole on one path
    /// connection, larger ones (≤ PATH_MAX) as Chunk frames over all path connections; bulk
    /// lane (Lane::Bulk or > PATH_MAX), a frame ≤ BULK_CHUNK goes whole on one bulk
    /// connection, key mod k, a larger one as Chunk frames ≤ BULK_CHUNK (spec 3.12). Local
    /// transports send the frame whole on the first connection (shm bodies stay in the arena).
    pub async fn send(&self, frame: Frame, lane: Lane, env: Option<Env>) -> Result<()> {
        if self.kind != TransportKind::Tcp {
            return self.first()?.send(frame).await;
        }
        let bytes = encode_frame(&frame)?;
        let (pipe, key) = env.map_or_else(|| (0, self.seq()), |e| (e.pipe, e.key));
        // Until the first bulk connection opens, bulk frames go on the path ones (spec 3.12).
        let (conns, max) = match lane == Lane::Path && bytes.len() <= PATH_MAX {
            true => (self.path(), CHUNK_PAYLOAD),
            false if self.bulk_len() == 0 => (self.path(), BULK_CHUNK),
            false => (self.bulk(), BULK_CHUNK),
        };
        if conns.is_empty() {
            return Err(Error::transient(None, "peer closed"));
        }
        if bytes.len() <= max {
            let idx = (self.stripe.fetch_add(1, Ordering::Relaxed) as usize) % conns.len();
            return conns[idx].send_raw(&[], bytes).await;
        }
        let chunks = split_chunks(pipe, key, bytes, max)?;
        let start = self
            .stripe
            .fetch_add(chunks.len() as u64, Ordering::Relaxed) as usize;
        send_chunks(&conns, start, chunks).await
    }

    /// Path lane, whole.
    pub async fn send_message(&self, m: Message) -> Result<()> {
        self.first()?.send_message(m).await
    }

    /// The acked key of `pipe`, raised by each Ack{pipe, key} (spec 3.19); a sender waits on
    /// it with `wait_for(|k| *k >= key)`. The sender side is dropped when the peer closes,
    /// so a waiter then sees an error (map it to Transient).
    pub fn acked(&self, pipe: u64) -> watch::Receiver<u64> {
        let now = Instant::now();
        let mut acks = self.router.acks.lock();
        if *self.router.closed.borrow() {
            return watch::channel(0).1;
        }
        Router::prune_acks(&mut acks, now);
        let (tx, last) = acks
            .entry(pipe)
            .or_insert_with(|| (watch::channel(0).0, now));
        *last = now;
        tx.subscribe()
    }

    /// Reply to the peer's request `seq` with a value or an error.
    pub async fn reply<T: serde::Serialize>(&self, seq: u64, r: Result<T>) -> Result<()> {
        self.reply_frame(seq, r.map(|v| (v, None))).await
    }

    pub async fn reply_frame<T: serde::Serialize>(
        &self,
        seq: u64,
        r: Result<(T, Option<RecordBatch>)>,
    ) -> Result<()> {
        let frame = match r {
            Ok((value, body)) => Frame {
                message: Message::Reply {
                    seq,
                    value: to_raw(&value)?,
                },
                body,
            },
            Err(e) => Frame::new(Message::error(seq, &e)),
        };
        self.send(frame, Lane::Path, None).await
    }

    /// Treat the peer as dead although its connections are still open (its process exited,
    /// a child it forked holds the socket): every waiting request fails and routing stops.
    pub fn abort(&self) {
        self.router.close();
    }

    pub fn is_closed(&self) -> bool {
        *self.router.closed.borrow()
    }

    /// Resolves when the connection is gone.
    pub async fn wait_closed(&self) {
        let mut c = self.router.closed.clone();
        let _ = c.wait_for(|c| *c).await;
    }

    /// Fires whenever a path or bulk socket drops while the peer stays open on other sockets.
    pub fn socket_drops(&self) -> watch::Receiver<u64> {
        self.router.socket_drops.subscribe()
    }

    /// Close our sending sides.
    pub async fn close(&self) {
        for tx in self.path().into_iter().chain(self.bulk()) {
            tx.close().await;
        }
    }
}

enum SessionState {
    Pending(Vec<(bool, Conn)>),
    Open(std::sync::Weak<Peer>),
}

struct SessionEntry {
    state: SessionState,
    cert: Option<Vec<u8>>,
}

/// The acceptor's open sessions (spec 3.9): session → its peer while open. One per listener
/// (node data port, coordinator).
#[derive(Default)]
pub struct Sessions {
    open: Mutex<HashMap<String, SessionEntry>>,
}

fn random_session_id() -> String {
    let mut bytes = [0u8; 12];
    let mut f = std::fs::File::open("/dev/urandom")
        .expect("Sessions::open: failed to open /dev/urandom");
    std::io::Read::read_exact(&mut f, &mut bytes)
        .expect("Sessions::open: failed to read session id from /dev/urandom");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl Sessions {
    /// Reserves a new 24-hex session id BEFORE accepting the primary connection so secondary
    /// sockets arriving immediately on loopback queue cleanly instead of racing `open_id`.
    pub fn reserve(&self, cert: Option<Vec<u8>>) -> String {
        let id = random_session_id();
        let mut open = self.open.lock();
        open.retain(|_, e| match &e.state {
            SessionState::Pending(_) => true,
            SessionState::Open(w) => w.upgrade().is_some_and(|p| !p.is_closed()),
        });
        open.insert(
            id.clone(),
            SessionEntry {
                state: SessionState::Pending(Vec::new()),
                cert,
            },
        );
        id
    }

    /// Drops a reserved session whose primary `accept()` failed.
    pub fn cancel(&self, id: &str) {
        self.open.lock().remove(id);
    }

    /// Validates a secondary connection's session and certificate BEFORE calling `accept()`.
    pub fn check(&self, session: &str, cert: Option<&[u8]>) -> Result<()> {
        let open = self.open.lock();
        let entry = open
            .get(session)
            .ok_or_else(|| Error::PermissionDenied("unknown or closed session".into()))?;
        let count = match &entry.state {
            SessionState::Pending(q) => q.len() + 1,
            SessionState::Open(w) => w
                .upgrade()
                .filter(|p| !p.is_closed())
                .ok_or_else(|| Error::PermissionDenied("unknown or closed session".into()))?
                .conn_count(),
        };
        if cert != entry.cert.as_deref() {
            return Err(Error::PermissionDenied(
                "session certificate mismatch".into(),
            ));
        }
        if count >= MAX_SESSION_CONNS {
            return Err(Error::PermissionDenied(
                "session connection limit reached".into(),
            ));
        }
        Ok(())
    }

    /// Registers `peer` under a reserved session `id` and attaches any queued secondary sockets.
    pub fn open_id(&self, id: String, peer: &Arc<Peer>) {
        let queued = {
            let mut open = self.open.lock();
            open.retain(|_, e| match &e.state {
                SessionState::Pending(_) => true,
                SessionState::Open(w) => w.upgrade().is_some_and(|p| !p.is_closed()),
            });
            let prev = open.insert(
                id,
                SessionEntry {
                    state: SessionState::Open(Arc::downgrade(peer)),
                    cert: peer.cert.clone(),
                },
            );
            match prev.map(|e| e.state) {
                Some(SessionState::Pending(q)) => q,
                _ => Vec::new(),
            }
        };
        for (bulk, conn) in queued {
            peer.add(bulk, conn);
        }
    }

    /// A new session for a peer started on a first connection: 24 random hex from
    /// `/dev/urandom`, put in the answering Hello. Closed peers' sessions are dropped here.
    pub fn open(&self, peer: &Arc<Peer>) -> String {
        let id = random_session_id();
        self.open_id(id.clone(), peer);
        id
    }

    /// Adds `conn` to the session's peer (`add_path`, or `add_bulk` when `bulk`).
    /// E: PermissionDenied on unknown/closed session, certificate mismatch, or connection cap.
    pub fn join(&self, session: &str, conn: Conn, bulk: bool) -> Result<()> {
        let peer = {
            let mut open = self.open.lock();
            let entry = open
                .get_mut(session)
                .ok_or_else(|| Error::PermissionDenied("unknown or closed session".into()))?;
            if conn.remote.cert != entry.cert {
                return Err(Error::PermissionDenied(
                    "session certificate mismatch".into(),
                ));
            }
            match &mut entry.state {
                SessionState::Pending(q) => {
                    if q.len() + 1 >= MAX_SESSION_CONNS {
                        return Err(Error::PermissionDenied(
                            "session connection limit reached".into(),
                        ));
                    }
                    q.push((bulk, conn));
                    return Ok(());
                }
                SessionState::Open(w) => {
                    let peer = w
                        .upgrade()
                        .filter(|p| !p.is_closed())
                        .ok_or_else(|| {
                            Error::PermissionDenied("unknown or closed session".into())
                        })?;
                    if peer.conn_count() >= MAX_SESSION_CONNS {
                        return Err(Error::PermissionDenied(
                            "session connection limit reached".into(),
                        ));
                    }
                    peer
                }
            }
        };
        peer.add(bulk, conn);
        Ok(())
    }
}

/// Sends the pieces of one frame at once, piece i on connection (start + i) mod n, each a
/// Chunk header and its slice in one write.
async fn send_chunks(conns: &[Tx], start: usize, chunks: Vec<(Chunk, Bytes)>) -> Result<()> {
    if conns.is_empty() {
        return Err(Error::transient(None, "peer closed"));
    }
    let sends = chunks.into_iter().enumerate().map(|(i, (chunk, part))| {
        let tx = conns[start.wrapping_add(i) % conns.len()].clone();
        async move {
            let header = encode_raw(&Message::Chunk { chunk }, BodyKind::Inline, part.len())?;
            tx.send_raw(&header, part).await
        }
    });
    futures::future::try_join_all(sends).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> Message {
        Message::Hello {
            process: "test".into(),
            role: "test".into(),
            project: String::new(),
            worker: None,
            ops: vec![],
            language: "rust".into(),
            resources: crate::Resources::default(),
            transports: vec![],
            host: String::new(),
            labels: vec![],
            listen: None,
            token: None,
            code: Default::default(),
            graphs: vec![],
            protocol: crate::PROTOCOL,
            process_start: 1,
            leases: vec![],
            session: None,
            bulk: false,
        }
    }

    #[tokio::test]
    async fn secondary_socket_drop_notifies_socket_drops_without_closing_peer() {
        let (c1, s1) = tokio::io::duplex(64 << 10);
        let (c2, s2) = tokio::io::duplex(64 << 10);
        let (client, _client_in) = Peer::start(
            vec![
                Conn::over_stream(c1, TransportKind::Tcp),
                Conn::over_stream(c2, TransportKind::Tcp),
            ],
            hello(),
        );
        let (server, mut server_in) = Peer::start(
            vec![Conn::over_stream(s1, TransportKind::Tcp)],
            hello(),
        );
        // Dropping `s2` closes the second client path socket while `s1` stays alive.
        let mut drops = client.socket_drops();
        drop(s2);
        tokio::time::timeout(Duration::from_secs(2), drops.changed())
            .await
            .expect("client must observe secondary socket drop")
            .expect("socket_drops sender stays alive");
        assert!(!client.is_closed(), "peer must stay open on surviving path socket");
        // Frames still flow cleanly over the remaining socket.
        client
            .send_message(Message::Ack { pipe: 42, key: 7 })
            .await
            .unwrap();
        let mut acked = server.acked(42);
        tokio::time::timeout(Duration::from_secs(2), acked.wait_for(|k| *k == 7))
            .await
            .expect("ack must arrive on surviving socket")
            .unwrap();
        let _ = server_in.try_recv();
    }
}
