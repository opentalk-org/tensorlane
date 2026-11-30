//! Transport (docs/core-model.md §1): a `Link` carries credit-controlled, ordered, exactly-once
//! streams over one carrier.
//!
//! - In memory, messages pass by value, so a batch is never encoded or copied. This carrier can
//!   hold, cut or delay streams by name (`Faults`) for tests.
//! - Over a unix socket, FGP frames (`fg_model::wire`) carry each body inline, or as a `Ref` into
//!   the sender's memfd arena, which the peer maps read-only and decodes in place. A message is
//!   encoded straight into the arena or the socket from its segments, so its batch is not copied
//!   on the way.
//!
//! TCP+TLS (MVP 2) is one more socket carrier under the same streams.

mod carrier_tcp;
mod carrier_unix;
mod relay;
mod stream;

pub use carrier_tcp::{Peer, Tls};
pub use relay::relay;
pub use stream::Stream;

use arrow_buffer::{Buffer, MutableBuffer};
use carrier_unix::{Arena, Mode};
use fg_model::wire::{Body, Encoded, Frame, HEAD, Msg};
use fg_model::{Error, Result};
use std::sync::{Arc, Mutex, MutexGuard, atomic::AtomicU64, atomic::Ordering::Relaxed};
use std::{path::Path, time::Duration};
use stream::{Core, Event, Inlet};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, mpsc};

/// Bytes one stream may have sent and not yet read by the peer.
pub const STREAM_CREDIT: u64 = 64 << 20;
/// Bytes one link may have sent and not yet read, over all its streams.
const LINK_CREDIT: u64 = 256 << 20;
/// The socket path a launched worker dials.
pub const WORKER_ENV: &str = "FG_WORKER_LINK";
/// Unaccepted streams per link, and unaccepted links per listener.
const ACCEPTS: usize = 64;
/// In-memory messages in flight per direction; credit bounds their bytes.
const QUEUE: usize = 1024;
/// Read padding before a frame head, so its payload starts 64-byte aligned.
const PAD: usize = 64 - HEAD;

#[derive(Clone, Debug)]
pub enum Carrier {
    /// Both ends in this process.
    Mem(Faults),
    /// A unix socket with bodies inline.
    Unix,
    /// A unix socket with bodies in memfd arenas.
    Memfd,
    /// TCP with TLS, striped over several connections.
    Tcp(Tls),
}

/// Two connected ends.
pub async fn pair(carrier: Carrier) -> Result<(Link, Link)> {
    let mode = match carrier {
        Carrier::Mem(faults) => return Ok(mem_pair(faults)),
        socket => Mode::of(&socket)?,
    };
    let (a, b) = UnixStream::pair().map_err(lost)?;
    tokio::try_join!(carrier_unix::accept(a, mode), carrier_unix::dial(b))
}

/// One end of a link.
pub struct Link {
    core: Arc<Core>,
    accepts: tokio::sync::Mutex<mpsc::Receiver<Stream>>,
    peer: Peer,
}

impl Link {
    pub(crate) fn new(out: Out, side: u64, faults: Faults) -> (Link, Inlet) {
        let (tx, accepts) = mpsc::channel(ACCEPTS);
        let (core, inlet) = Core::new(out, side, faults, tx);
        let accepts = tokio::sync::Mutex::new(accepts);
        (Link { core, accepts, peer: Peer::default() }, inlet)
    }

    /// Connects to a `Listener`; the listener's carrier applies.
    pub async fn dial(path: &Path) -> Result<Link> {
        carrier_unix::dial(UnixStream::connect(path).await.map_err(lost)?).await
    }

    pub async fn open(&self, name: &str) -> Result<Stream> {
        Stream::open(&self.core, name).await
    }

    /// The next stream the peer opened, or `None` once the peer is gone.
    pub async fn accept(&self) -> Option<Stream> {
        self.accepts.lock().await.recv().await
    }
}

/// Accepts links on a unix socket, or on a TCP port (`bind_tcp`).
pub struct Listener(Accept);

enum Accept {
    Unix(UnixListener, Mode),
    Tcp(carrier_tcp::Gather),
}

impl Listener {
    pub async fn bind(path: &Path, carrier: Carrier) -> Result<Listener> {
        let mode = Mode::of(&carrier)?;
        let socket = UnixListener::bind(path).map_err(lost)?;
        Ok(Listener(Accept::Unix(socket, mode)))
    }

    pub async fn accept(&self) -> Result<Link> {
        match &self.0 {
            Accept::Unix(socket, mode) => {
                let (socket, _) = socket.accept().await.map_err(lost)?;
                carrier_unix::accept(socket, *mode).await
            }
            Accept::Tcp(gather) => gather.links.lock().await.recv().await.ok_or_else(|| lost("closed")),
        }
    }

    /// The bound TCP address (`host:port`), or the socket path.
    pub fn addr(&self) -> String {
        match &self.0 {
            Accept::Unix(socket, _) => {
                socket.local_addr().ok().and_then(|a| a.as_pathname().map(|p| p.display().to_string()))
            }
            Accept::Tcp(gather) => Some(gather.addr.clone()),
        }
        .unwrap_or_default()
    }
}

static COPIED: AtomicU64 = AtomicU64::new(0);

/// Message-body bytes this process copied in fg-link beyond the one write of an encoded message
/// into an arena or a socket: inline bodies read from a socket. Reading an arena `Ref` copies
/// nothing.
pub fn copied_bytes() -> u64 {
    COPIED.load(Relaxed)
}

fn copied(n: usize) {
    COPIED.fetch_add(n as u64, Relaxed);
}

fn lost(e: impl std::fmt::Display) -> Error {
    Error::Transient(format!("link: {e}"))
}

/// A carrier's sending half.
pub(crate) enum Out {
    Mem(mpsc::Sender<Event>),
    Socket(Writer),
}

/// A message ready for its carrier, and its credit cost.
pub(crate) enum Packed {
    Value(Msg, u64),
    Encoded(Encoded),
}

impl Packed {
    pub(crate) fn cost(&self) -> u64 {
        match self {
            Packed::Value(_, cost) => *cost,
            Packed::Encoded(e) => e.len() as u64,
        }
    }
}

/// The credit a message of `cost` bytes takes: a message over `STREAM_CREDIT` takes all of it.
pub(crate) fn permits(cost: u64) -> u32 {
    cost.min(STREAM_CREDIT) as u32
}

impl Out {
    pub(crate) fn pack(&self, msg: Msg) -> Result<Packed> {
        Ok(match self {
            Out::Mem(_) => {
                let cost = 64 + batch_bytes(&msg);
                Packed::Value(msg, cost)
            }
            Out::Socket(_) => Packed::Encoded(msg.encoded()?),
        })
    }

    pub(crate) async fn data(&self, stream: u64, seq: u64, packed: Packed) -> Result<()> {
        match (self, packed) {
            (Out::Mem(tx), Packed::Value(msg, cost)) => {
                let event = Event::Msg(stream, seq, msg, cost);
                tx.send(event).await.map_err(|_| lost("closed"))
            }
            (Out::Socket(w), Packed::Encoded(e)) => w.data(stream, seq, e).await,
            _ => unreachable!("packed by this carrier"),
        }
    }

    pub(crate) async fn frame(&self, frame: Frame) -> Result<()> {
        match self {
            Out::Mem(tx) => tx.send(Event::Frame(frame)).await.map_err(|_| lost("closed")),
            Out::Socket(w) => w.frame(&frame).await,
        }
    }
}

/// The memory of a message's batch.
fn batch_bytes(msg: &Msg) -> u64 {
    msg.batch().map_or(0, |b| b.get_array_memory_size() as u64)
}

type Sink = tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>;

/// Writes frames to byte streams (stripes); holding a stripe's lock across a write keeps each
/// frame whole. Frames other than data go to stripe 0, so a stream's `Open` precedes the frames
/// that follow it there; data goes to the first idle stripe.
pub(crate) struct Writer {
    stripes: Vec<Sink>,
    next: std::sync::atomic::AtomicUsize,
    arena: Option<Arc<Arena>>,
}

impl Writer {
    fn new(stripes: Vec<Box<dyn AsyncWrite + Send + Unpin>>, arena: Option<Arc<Arena>>) -> Writer {
        let stripes = stripes.into_iter().map(tokio::sync::Mutex::new).collect();
        Writer { stripes, next: Default::default(), arena }
    }

    async fn frame(&self, frame: &Frame) -> Result<()> {
        let bytes = frame.encode();
        let mut w = self.stripes[0].lock().await;
        w.write_all(&bytes).await.map_err(lost)?;
        w.flush().await.map_err(lost)
    }

    /// An idle stripe, else the next in turn once it is free.
    async fn stripe(&self) -> tokio::sync::MutexGuard<'_, Box<dyn AsyncWrite + Send + Unpin>> {
        let n = self.stripes.len();
        let first = self.next.fetch_add(1, Relaxed) % n;
        let idle = (0..n).find_map(|i| self.stripes[(first + i) % n].try_lock().ok());
        match idle {
            Some(w) => w,
            None => self.stripes[first].lock().await,
        }
    }

    /// Sends an encoded message as a `Ref` into the arena when it fits there, else inline after
    /// its frame head.
    async fn data(&self, stream: u64, seq: u64, e: Encoded) -> Result<()> {
        if let Some(arena) = self.arena.as_ref().filter(|a| a.fits(e.len())) {
            let body = Body::Ref { offset: arena.put(&e).await?, len: e.len() as u64 };
            return self.frame(&Frame::Data { stream, seq, body }).await;
        }
        let mut w = self.stripe().await;
        w.write_all(&Frame::data_head(stream, seq, e.len())).await.map_err(lost)?;
        for part in e.parts() {
            w.write_all(part).await.map_err(lost)?;
        }
        w.flush().await.map_err(lost)
    }
}

/// Reads a frame into a buffer that puts its payload at a 64-byte boundary.
pub(crate) async fn read_frame(r: &mut (impl AsyncRead + Unpin)) -> Result<Frame> {
    let mut head = [0; HEAD];
    r.read_exact(&mut head).await.map_err(lost)?;
    let mut buf = MutableBuffer::from_len_zeroed(PAD + HEAD + Frame::payload_len(&head));
    buf.as_slice_mut()[PAD..PAD + HEAD].copy_from_slice(&head);
    r.read_exact(&mut buf.as_slice_mut()[PAD + HEAD..]).await.map_err(lost)?;
    Frame::decode(Buffer::from(buf).slice(PAD))
}

/// A fault on in-memory streams.
#[derive(Clone, PartialEq, Debug)]
pub enum Fault {
    /// Sends wait until the fault is cleared.
    Hold,
    /// Sends fail, and so does the peer's reader.
    Cut,
    /// Each send waits this long first.
    Delay(Duration),
}

/// The faults of in-memory links, by stream-name prefix; clones share them.
#[derive(Clone, Default, Debug)]
pub struct Faults(Arc<(Mutex<Rules>, Notify)>);

#[derive(Default, Debug)]
struct Rules {
    faults: Vec<(String, Fault)>,
    /// The streams of sends now held, once per send.
    held: Vec<String>,
    /// Messages sent, by variant name (the kinds `count` names; the rest are `Other`).
    sent: std::collections::BTreeMap<String, u64>,
}

impl Faults {
    pub fn inject(&self, prefix: &str, fault: Fault) {
        self.rules().faults.push((prefix.to_owned(), fault));
    }

    pub fn clear(&self, prefix: &str) {
        self.rules().faults.retain(|(p, _)| p != prefix);
        self.0.1.notify_waiters();
    }

    /// Sends now held on streams named with `prefix`.
    pub fn held(&self, prefix: &str) -> usize {
        self.held_on(prefix).len()
    }

    /// The streams named with `prefix` whose sends are held now, once per held send.
    pub fn held_on(&self, prefix: &str) -> Vec<String> {
        let rules = self.rules();
        rules.held.iter().filter(|n| n.starts_with(prefix)).cloned().collect()
    }

    /// Messages of variant `kind` (as `"Lease"`) sent on links with these faults so far.
    pub fn sent(&self, kind: &str) -> u64 {
        self.rules().sent.get(kind).copied().unwrap_or(0)
    }

    pub(crate) fn count(&self, msg: &Msg) {
        let kind = match msg {
            Msg::Lease(_) => "Lease",
            Msg::Part(_) => "Part",
            Msg::Ids(_) => "Ids",
            Msg::Ack { .. } => "Ack",
            Msg::Notice(_) => "Notice",
            Msg::Fence(_) => "Fence",
            Msg::Ended(_) => "Ended",
            Msg::Rows { .. } => "Rows",
            Msg::Rpc(_) => "Rpc",
            Msg::Reply(_) => "Reply",
            Msg::Batch(_) => "Batch",
            _ => "Other",
        };
        *self.rules().sent.entry(kind.to_owned()).or_default() += 1;
    }

    fn rules(&self) -> MutexGuard<'_, Rules> {
        self.0.0.lock().unwrap()
    }

    /// Applies the first fault whose prefix names this stream.
    pub(crate) async fn gate(&self, name: &str) -> Result<()> {
        loop {
            let cleared = self.0.1.notified();
            let fault = {
                let mut rules = self.rules();
                let fault = rules.faults.iter().find(|(p, _)| name.starts_with(p));
                let fault = fault.map(|(_, f)| f.clone());
                if fault == Some(Fault::Hold) {
                    rules.held.push(name.to_owned());
                }
                fault
            };
            match fault {
                None => break,
                Some(Fault::Delay(d)) => break tokio::time::sleep(d).await,
                Some(Fault::Cut) => return Err(Error::Transient(format!("stream {name} cut"))),
                Some(Fault::Hold) => {
                    let _held = Held(self, name);
                    cleared.await;
                }
            }
        }
        Ok(())
    }
}

/// A held send, counted until it resumes or is dropped.
struct Held<'a>(&'a Faults, &'a str);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let mut rules = self.0.rules();
        let at = rules.held.iter().position(|n| n == self.1).expect("held");
        rules.held.swap_remove(at);
    }
}

fn mem_pair(faults: Faults) -> (Link, Link) {
    let (to_b, from_a) = mpsc::channel(QUEUE);
    let (to_a, from_b) = mpsc::channel(QUEUE);
    let (a, a_in) = Link::new(Out::Mem(to_b), 0, faults.clone());
    let (b, b_in) = Link::new(Out::Mem(to_a), 1, faults);
    tokio::spawn(mem_reader(from_b, a_in));
    tokio::spawn(mem_reader(from_a, b_in));
    (a, b)
}

async fn mem_reader(mut rx: mpsc::Receiver<Event>, inlet: Inlet) {
    while let Some(event) = rx.recv().await {
        inlet.deliver(event).await;
    }
    inlet.lost("link closed");
}
