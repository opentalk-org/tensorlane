//! A connection carries `Frame`s. The same messages and semantics travel on every
//! transport; only how the bytes move differs (design §6).

use std::path::PathBuf;
use std::sync::Arc;

use crate::{
    BodyKind, Frame, FrameSplitter, Message, RawFrame, decode_raw, encode_frame, encode_raw,
    ipc_bytes, ipc_decode,
};
use fg_core::{Error, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex, mpsc};

use crate::transport::arena::{Arena, Back, Mapped};
use crate::transport::buffers::Ref;
use crate::transport::shm;

/// How a connection moves bytes, fastest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TransportKind {
    /// Same process: frames are handed over as values.
    Direct,
    /// Same machine: bodies in a shared-memory arena, handles over a Unix socket.
    Shm,
    /// Same machine without shared memory.
    Unix,
    /// Different machines: TCP with TLS.
    Tcp,
}

impl TransportKind {
    pub const ALL: [TransportKind; 4] = [
        TransportKind::Direct,
        TransportKind::Shm,
        TransportKind::Unix,
        TransportKind::Tcp,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            TransportKind::Direct => "direct",
            TransportKind::Shm => "shm",
            TransportKind::Unix => "unix",
            TransportKind::Tcp => "tcp",
        }
    }

    pub fn parse(s: &str) -> Option<TransportKind> {
        TransportKind::ALL.into_iter().find(|k| k.as_str() == s)
    }
}

/// The transports this process offers. `FG_TRANSPORTS` (comma-separated names) narrows
/// the set, which tests use to force a transport; shared memory is offered only when
/// segments can be created.
pub fn supported() -> Vec<TransportKind> {
    let allowed: Option<Vec<TransportKind>> = std::env::var("FG_TRANSPORTS").ok().map(|v| {
        v.split(',')
            .filter_map(|s| TransportKind::parse(s.trim()))
            .collect()
    });
    TransportKind::ALL
        .into_iter()
        .filter(|k| allowed.as_ref().is_none_or(|a| a.contains(k)))
        .filter(|k| *k != TransportKind::Shm || shm::available(&shm::shm_dir()))
        .collect()
}

type Writer = Box<dyn AsyncWrite + Send + Unpin>;
type Reader = Box<dyn AsyncRead + Send + Unpin>;

/// The sending half of a connection. Cheap to clone; frames from several tasks are
/// written whole, never interleaved.
#[derive(Clone)]
pub struct Tx {
    inner: TxInner,
    /// Names the connection in the trace.
    conn: u64,
}

/// This side's arena, created on the first large body; shared by both halves (the
/// receiving half applies the peer's `Release`s).
type ArenaSlot = Arc<std::sync::Mutex<Option<Arc<Arena>>>>;

/// Buffers this side sent as `Ref`s, held until the peer's `Unref`; shared by both halves.
#[derive(Default)]
struct Lending {
    next: std::sync::atomic::AtomicU64,
    held: std::sync::Mutex<std::collections::HashMap<u64, arrow_buffer::Buffer>>,
}

impl Lending {
    /// A `Ref` for `b` when it already lives in shared memory another process can map.
    fn lend(&self, b: &arrow_buffer::Buffer) -> Option<Ref> {
        if b.len() < crate::transport::shareable::REF_MIN_BYTES {
            return None;
        }
        let (file, offset) = crate::transport::shareable::lookup(b)?;
        let lend = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.held.lock().unwrap().insert(lend, b.clone());
        Some(Ref {
            file,
            offset,
            len: b.len() as u64,
            lend,
        })
    }

    fn take_back(&self, lend: u64) {
        self.held.lock().unwrap().remove(&lend);
    }
}

#[derive(Clone)]
enum TxInner {
    Direct(mpsc::Sender<Frame>),
    Stream {
        w: Arc<Mutex<Writer>>,
        shm: Option<Arc<PathBuf>>,
        arena: ArenaSlot,
        lending: Arc<Lending>,
    },
}

/// The receiving half of a connection.
pub struct Rx {
    inner: RxInner,
    conn: u64,
}

enum RxInner {
    Direct(mpsc::Receiver<Frame>),
    Stream {
        r: Reader,
        split: FrameSplitter,
        shm: Option<Arc<PathBuf>>,
        arena: ArenaSlot,
        mapped: Mapped,
        lending: Arc<Lending>,
        /// What this side is done with, to send back as `Release` / `Unref`.
        release: Option<mpsc::UnboundedSender<Back>>,
    },
}

impl Tx {
    pub async fn send(&self, frame: Frame) -> Result<()> {
        match &self.inner {
            TxInner::Direct(tx) => {
                trace(
                    self.conn,
                    "send",
                    TransportKind::Direct,
                    &frame.message,
                    0,
                    direct_body(&frame),
                );
                tx.send(frame)
                    .await
                    .map_err(|_| Error::Protocol("peer closed".into()))
            }
            TxInner::Stream {
                w,
                shm,
                arena,
                lending,
            } => {
                let (bytes, body) = match (&frame.body, shm) {
                    (None, _) => (
                        encode_raw(&frame.message, BodyKind::None, &[])?,
                        ("none", 0),
                    ),
                    (Some(b), Some(dir)) if b.get_array_memory_size() >= shm::SHM_MIN_BYTES => {
                        let a = {
                            let mut slot = arena.lock().unwrap();
                            match &*slot {
                                Some(a) => Some(a.clone()),
                                None => Arena::create(dir).ok().map(|a| {
                                    let a = Arc::new(a);
                                    *slot = Some(a.clone());
                                    a
                                }),
                            }
                        };
                        let lent = std::cell::RefCell::new(Vec::new());
                        let can_ref = |buf: &arrow_buffer::Buffer| {
                            let r = lending.lend(buf)?;
                            lent.borrow_mut().push(r.lend);
                            Some(r)
                        };
                        let written = a.map(|a| a.write(b, &can_ref)).transpose()?;
                        if !matches!(written, Some(Some(_))) {
                            // Copied after all (no room in the arena): nothing stays lent.
                            for id in lent.take() {
                                lending.take_back(id);
                            }
                        }
                        match written {
                            Some(Some(h)) => {
                                let handle = format!("{}\n{}\n{}", h.arena, h.offset, h.len);
                                (
                                    encode_raw(
                                        &frame.message,
                                        BodyKind::Buffers,
                                        handle.as_bytes(),
                                    )?,
                                    ("buffers", h.len as usize),
                                )
                            }
                            _ => {
                                let ipc = ipc_bytes(b)?;
                                let name = shm::write_segment(dir, &ipc)?;
                                let handle = format!("{name}\n{}", ipc.len());
                                (
                                    encode_raw(&frame.message, BodyKind::Shm, handle.as_bytes())?,
                                    ("shm", ipc.len()),
                                )
                            }
                        }
                    }
                    (Some(_), _) => {
                        let bytes = encode_frame(&frame)?;
                        let n = bytes.len();
                        (bytes, ("inline", n))
                    }
                };
                let kind = if shm.is_some() {
                    TransportKind::Shm
                } else {
                    TransportKind::Unix
                };
                trace(self.conn, "send", kind, &frame.message, bytes.len(), body);
                let mut w = w.lock().await;
                w.write_all(&bytes).await?;
                w.flush().await?;
                Ok(())
            }
        }
    }

    pub async fn send_message(&self, message: Message) -> Result<()> {
        self.send(Frame::new(message)).await
    }

    /// Close the sending side (the peer's `recv` returns `None`).
    pub async fn close(&self) {
        if let TxInner::Stream { w, .. } = &self.inner {
            let _ = w.lock().await.shutdown().await;
        }
    }
}

impl Rx {
    /// The next frame, `None` once the peer closed.
    pub async fn recv(&mut self) -> Result<Option<Frame>> {
        match &mut self.inner {
            RxInner::Direct(rx) => {
                let frame = rx.recv().await;
                if let Some(f) = &frame {
                    trace(
                        self.conn,
                        "recv",
                        TransportKind::Direct,
                        &f.message,
                        0,
                        direct_body(f),
                    );
                }
                Ok(frame)
            }
            RxInner::Stream {
                r,
                split,
                shm,
                arena,
                mapped,
                lending,
                release,
            } => loop {
                if let Some(bytes) = split.next_frame() {
                    let frame_len = bytes.len();
                    let raw = decode_raw(bytes)?;
                    let kind = if shm.is_some() {
                        TransportKind::Shm
                    } else {
                        TransportKind::Unix
                    };
                    trace(
                        self.conn,
                        "recv",
                        kind,
                        &raw.message,
                        frame_len,
                        raw_body(&raw),
                    );
                    match raw.message {
                        Message::Release { offset } => {
                            if let Some(a) = arena.lock().unwrap().as_ref() {
                                a.release(offset as usize);
                            }
                            continue;
                        }
                        Message::Unref { lend } => {
                            lending.take_back(lend);
                            continue;
                        }
                        _ => {}
                    }
                    return decode(raw, shm.as_deref(), mapped, release.as_ref()).map(Some);
                }
                let n = r.read_buf(split.buffer()).await?;
                if n == 0 {
                    // The peer is gone: nothing it was lent will come back.
                    lending.held.lock().unwrap().clear();
                    return Ok(None);
                }
            },
        }
    }
}

/// One line per FGP message at `FG_LOG=fgp=trace` (docs/features/transport.md).
fn trace(
    conn: u64,
    dir: &str,
    kind: TransportKind,
    m: &Message,
    frame: usize,
    body: (&str, usize),
) {
    if !tracing::enabled!(target: "fgp", tracing::Level::TRACE) {
        return;
    }
    tracing::trace!(
        target: "fgp",
        "conn={conn} {dir} {} transport={} seq={} frame={frame} body={} body_bytes={}{}",
        match m {
            Message::Request { method, .. } => format!("{}({method})", m.name()),
            _ => m.name().to_string(),
        },
        kind.as_str(),
        m.request_seq()
            .or(m.reply_seq())
            .map_or("-".to_string(), |s| s.to_string()),
        body.0,
        body.1,
        fields(m),
    );
}

/// The fields of `Hello` and `Assign` (a token only as set or not); other messages carry
/// values (secrets, rows) a log must not hold.
fn fields(m: &Message) -> String {
    match m {
        Message::Hello {
            process,
            role,
            project,
            worker,
            ops,
            language,
            resources,
            transports,
            host,
            labels,
            listen,
            token,
            code,
        } => format!(
            " process={process} role={role} project={project} worker={worker:?} ops={ops:?} \
             language={language} cpu={} gpu={} memory={} transports={transports:?} host={host} \
             labels={labels:?} listen={listen:?} token={} code={code:?}",
            resources.cpu,
            resources.gpu,
            resources.memory_bytes,
            if token.is_some() { "set" } else { "unset" },
        ),
        Message::Assign {
            job,
            op,
            op_key,
            bundle,
            entry,
            init,
            batch,
            workdir,
        } => format!(
            " job={job} op={op} op_key={op_key} bundle={bundle:?} entry={entry} \
             init_bytes={} batch={batch:?} workdir={workdir:?}",
            init.len()
        ),
        _ => String::new(),
    }
}

fn direct_body(f: &Frame) -> (&'static str, usize) {
    match &f.body {
        Some(b) => ("direct", b.get_array_memory_size()),
        None => ("none", 0),
    }
}

fn raw_body(raw: &RawFrame) -> (&'static str, usize) {
    let handle_len = || {
        std::str::from_utf8(raw.payload.as_slice())
            .ok()
            .and_then(|h| h.rsplit('\n').next()?.parse().ok())
            .unwrap_or(0)
    };
    match raw.kind {
        BodyKind::None => ("none", 0),
        BodyKind::Inline => ("inline", raw.payload.len()),
        BodyKind::Shm => ("shm", handle_len()),
        BodyKind::Buffers => ("buffers", handle_len()),
    }
}

fn decode(
    raw: RawFrame,
    shm_dir: Option<&PathBuf>,
    mapped: &mut Mapped,
    release: Option<&mpsc::UnboundedSender<Back>>,
) -> Result<Frame> {
    let body = match raw.kind {
        BodyKind::None => None,
        BodyKind::Inline => Some(ipc_decode(raw.payload)?),
        BodyKind::Shm => {
            let dir = shm_dir.ok_or_else(|| {
                Error::Protocol("shared-memory body on a connection without shared memory".into())
            })?;
            let handle = std::str::from_utf8(raw.payload.as_slice()).map_err(Error::protocol)?;
            let (name, len) = handle
                .split_once('\n')
                .ok_or_else(|| Error::Protocol("bad segment handle".into()))?;
            let len: usize = len.parse().map_err(Error::protocol)?;
            Some(ipc_decode(shm::read_segment(dir, name, len)?)?)
        }
        BodyKind::Buffers => {
            let (dir, release) = shm_dir.zip(release).ok_or_else(|| {
                Error::Protocol("arena body on a connection without shared memory".into())
            })?;
            let handle = std::str::from_utf8(raw.payload.as_slice()).map_err(Error::protocol)?;
            let mut parts = handle.split('\n');
            let (Some(name), Some(off), Some(len)) = (parts.next(), parts.next(), parts.next())
            else {
                return Err(Error::Protocol("bad arena handle".into()));
            };
            let off: usize = off.parse().map_err(Error::protocol)?;
            let len: usize = len.parse().map_err(Error::protocol)?;
            let region = mapped.view(dir, name, off, len, release)?;
            let mapped = std::cell::RefCell::new(mapped);
            let resolve = |r: &Ref| mapped.borrow_mut().lent(dir, r, release);
            Some(crate::transport::buffers::decode(region, &resolve)?)
        }
    };
    Ok(Frame {
        message: raw.message,
        body,
    })
}

/// A connection: both halves and the transport it settled on.
pub struct Conn {
    pub tx: Tx,
    pub rx: Rx,
    pub kind: TransportKind,
    /// The dialing peer of an accepted TCP connection.
    pub remote: Remote,
}

/// Who dialed in over TCP: its address and the certificate it presented (mutual TLS).
#[derive(Clone, Debug, Default)]
pub struct Remote {
    pub addr: Option<std::net::SocketAddr>,
    pub cert: Option<Vec<u8>>,
}

impl Conn {
    /// A connection over a byte stream (Unix socket or TLS stream).
    pub fn over_stream<S>(stream: S, kind: TransportKind) -> Conn
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (r, w) = tokio::io::split(stream);
        let arena: ArenaSlot = Arc::default();
        let lending: Arc<Lending> = Arc::default();
        let id = next_conn();
        let mut c = Conn {
            tx: Tx {
                conn: id,
                inner: TxInner::Stream {
                    w: Arc::new(Mutex::new(Box::new(w))),
                    shm: None,
                    arena: arena.clone(),
                    lending: lending.clone(),
                },
            },
            rx: Rx {
                conn: id,
                inner: RxInner::Stream {
                    r: Box::new(r),
                    split: FrameSplitter::default(),
                    shm: None,
                    arena,
                    mapped: Mapped::default(),
                    lending,
                    release: None,
                },
            },
            kind,
            remote: Remote::default(),
        };
        c.settle(kind);
        c
    }

    /// Trace a `Hello` exchanged on the stream before this connection was made of it.
    pub(crate) fn trace_hello(&self, dir: &str, hello: &Message) {
        trace(self.tx.conn, dir, self.kind, hello, 0, ("none", 0));
    }

    /// Switch a stream connection to the transport settled at `Hello` (shared memory is
    /// a Unix socket plus the arena).
    pub(crate) fn settle(&mut self, kind: TransportKind) {
        self.kind = kind;
        let shm = (kind == TransportKind::Shm).then(|| Arc::new(shm::shm_dir()));
        if let TxInner::Stream { shm: s, .. } = &mut self.tx.inner {
            *s = shm.clone();
        }
        let tx = self.tx.clone();
        if let RxInner::Stream {
            shm: s, release, ..
        } = &mut self.rx.inner
        {
            if shm.is_some() && release.is_none() {
                // Regions and lent buffers this side is done with go back to the peer. `Held`
                // sends from `Drop`, so the channel cannot block; it holds at most one entry
                // per region of the peer's arena still unreused and per buffer it still lends.
                let (rel_tx, mut rel_rx) = mpsc::unbounded_channel::<Back>();
                tokio::spawn(async move {
                    while let Some(back) = rel_rx.recv().await {
                        let m = match back {
                            Back::Release(offset) => Message::Release { offset },
                            Back::Unref(lend) => Message::Unref { lend },
                        };
                        if tx.send_message(m).await.is_err() {
                            break;
                        }
                    }
                });
                *release = Some(rel_tx);
            }
            *s = shm;
        }
    }
}

/// Two connected ends in one process (the direct-call transport).
pub fn direct_pair(capacity: usize) -> (Conn, Conn) {
    let (a_tx, b_rx) = mpsc::channel(capacity);
    let (b_tx, a_rx) = mpsc::channel(capacity);
    let end = |tx, rx| {
        let conn = next_conn();
        Conn {
            tx: Tx {
                conn,
                inner: TxInner::Direct(tx),
            },
            rx: Rx {
                conn,
                inner: RxInner::Direct(rx),
            },
            kind: TransportKind::Direct,
            remote: Remote::default(),
        }
    };
    (end(a_tx, a_rx), end(b_tx, b_rx))
}

fn next_conn() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
