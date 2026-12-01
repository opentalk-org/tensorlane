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

mod carrier_mem;
mod carrier_tcp;
mod carrier_unix;
mod relay;
mod stream;

pub use carrier_mem::{Fault, Faults};
pub use carrier_tcp::{Peer, Tls};
pub use carrier_unix::socket_dir;
pub use relay::relay;
pub use stream::Stream;

use arrow_buffer::{Buffer, MutableBuffer};
use carrier_unix::{Arena, Mode};
use fg_model::wire::{Body, Encoded, Frame, HEAD, Msg};
use fg_model::{Error, Result};
use std::path::Path;
use std::sync::{Arc, atomic::AtomicU64, atomic::Ordering::Relaxed};
use stream::{Core, Event, Inlet};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;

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
        Carrier::Mem(faults) => return Ok(carrier_mem::pair(faults)),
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

    /// Whether the carrier is gone (the peer closed or failed): no stream sends again.
    pub fn is_lost(&self) -> bool {
        self.core.credit.is_closed()
    }

    /// The next stream the peer opened, or `None` once the peer is gone.
    pub async fn accept(&self) -> Option<Stream> {
        self.accepts.lock().await.recv().await
    }

    /// The next stream the peer opened, if one is waiting.
    pub fn try_accept(&self) -> Option<Stream> {
        self.accepts.try_lock().ok()?.try_recv().ok()
    }

    /// A view of this link that does not keep it open.
    pub fn watch(&self) -> Watch {
        Watch(Arc::downgrade(&self.core))
    }
}

/// A link seen by others than its owner: whether it is gone or has streams open, and a way to
/// signal its peer.
#[derive(Clone)]
pub struct Watch(std::sync::Weak<Core>);

impl Watch {
    /// Whether the owner dropped the link or its carrier is lost.
    pub fn gone(&self) -> bool {
        self.0.upgrade().is_none_or(|core| core.credit.is_closed())
    }

    /// Whether a stream is open on the link.
    pub fn busy(&self) -> bool {
        self.0.upgrade().is_some_and(|core| !core.halves.lock().unwrap().is_empty())
    }

    /// Opens stream `name` to the peer, as a signal: the peer sees it in `accept`.
    pub async fn signal(&self, name: &str) -> Result<()> {
        let core = self.0.upgrade().ok_or_else(|| lost("the link is gone"))?;
        Stream::open(&core, name).await.map(drop)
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

/// The credit of stream `name`, the same at both ends: a worker call (`call/`) one yield batch, a
/// live edge (`edge/`) two, so a chain's whole lead, with the batches in hand along it, stays
/// within `STREAM_CREDIT` (contracts #34); a bigger message takes all of it.
pub(crate) fn credit_of(name: &str) -> u64 {
    match name.split_once('/').map(|s| s.0) {
        Some("call") => 4 << 20,
        Some("edge") => 8 << 20,
        _ => STREAM_CREDIT,
    }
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

/// Writes frames to one byte stream; holding its lock across a write keeps each frame whole, and
/// a stream's `Open` precedes its data. (Striping a link over several TCP connections held a
/// stream's in-order data behind the slowest connection's window: ~180 RTT for 16 MiB at 150 ms.)
pub(crate) struct Writer {
    sink: tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    arena: Option<Arc<Arena>>,
}

impl Writer {
    fn new(sink: Box<dyn AsyncWrite + Send + Unpin>, arena: Option<Arc<Arena>>) -> Writer {
        Writer { sink: tokio::sync::Mutex::new(sink), arena }
    }

    async fn frame(&self, frame: &Frame) -> Result<()> {
        let bytes = frame.encode();
        let mut w = self.sink.lock().await;
        w.write_all(&bytes).await.map_err(lost)?;
        w.flush().await.map_err(lost)
    }

    /// Sends an encoded message as a `Ref` into the arena when it fits there, else inline after
    /// its frame head.
    async fn data(&self, stream: u64, seq: u64, e: Encoded) -> Result<()> {
        if let Some(arena) = self.arena.as_ref().filter(|a| a.fits(e.len())) {
            let body = Body::Ref { offset: arena.put(&e).await?, len: e.len() as u64 };
            return self.frame(&Frame::Data { stream, seq, body }).await;
        }
        let mut w = self.sink.lock().await;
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

/// A received message's credit (`Stream::recv_owed`), granted back to its sender on drop.
pub struct Owed(Arc<stream::Core>, u64, u64);

impl Drop for Owed {
    fn drop(&mut self) {
        self.0.grant(self.1, self.2);
    }
}

impl Stream {
    /// The next message; `None` once the peer closed its side.
    pub async fn recv(&self) -> fg_model::Result<Option<fg_model::wire::Msg>> {
        Ok(self.recv_owed().await?.map(|(msg, _)| msg))
    }
}
