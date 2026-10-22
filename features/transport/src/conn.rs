//! A connection carries `Frame`s. The same messages and semantics travel on every
//! transport; only how the bytes move differs (design §6).

use std::path::PathBuf;
use std::sync::Arc;

use fg_core::{Error, Result};
use fg_protocol::{
    BodyKind, Frame, FrameSplitter, Message, RawFrame, decode_raw, encode_raw, ipc_bytes,
    ipc_decode,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex, mpsc};

use crate::arena::{Arena, Mapped};
use crate::shm;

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
}

/// This side's arena, created on the first large body; shared by both halves (the
/// receiving half applies the peer's `Release`s).
type ArenaSlot = Arc<std::sync::Mutex<Option<Arc<Arena>>>>;

#[derive(Clone)]
enum TxInner {
    Direct(mpsc::Sender<Frame>),
    Stream {
        w: Arc<Mutex<Writer>>,
        shm: Option<Arc<PathBuf>>,
        arena: ArenaSlot,
    },
}

/// The receiving half of a connection.
pub struct Rx {
    inner: RxInner,
}

enum RxInner {
    Direct(mpsc::Receiver<Frame>),
    Stream {
        r: Reader,
        split: FrameSplitter,
        buf: Vec<u8>,
        shm: Option<Arc<PathBuf>>,
        arena: ArenaSlot,
        mapped: Mapped,
        /// Regions of the peer's arena this side is done with, to send back as `Release`.
        release: Option<mpsc::UnboundedSender<u64>>,
    },
}

impl Tx {
    pub async fn send(&self, frame: Frame) -> Result<()> {
        match &self.inner {
            TxInner::Direct(tx) => tx
                .send(frame)
                .await
                .map_err(|_| Error::Protocol("peer closed".into())),
            TxInner::Stream { w, shm, arena } => {
                let bytes = match (&frame.body, shm) {
                    (None, _) => encode_raw(&frame.message, BodyKind::None, &[])?,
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
                        match a.map(|a| a.write(b, &|_| None)).transpose()? {
                            Some(Some(h)) => {
                                let handle = format!("{}\n{}\n{}", h.arena, h.offset, h.len);
                                encode_raw(&frame.message, BodyKind::Buffers, handle.as_bytes())?
                            }
                            _ => {
                                let ipc = ipc_bytes(b)?;
                                let name = shm::write_segment(dir, &ipc)?;
                                let handle = format!("{name}\n{}", ipc.len());
                                encode_raw(&frame.message, BodyKind::Shm, handle.as_bytes())?
                            }
                        }
                    }
                    (Some(b), _) => encode_raw(&frame.message, BodyKind::Inline, &ipc_bytes(b)?)?,
                };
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
            RxInner::Direct(rx) => Ok(rx.recv().await),
            RxInner::Stream {
                r,
                split,
                buf,
                shm,
                arena,
                mapped,
                release,
            } => loop {
                if let Some(bytes) = split.next_frame() {
                    let raw = decode_raw(bytes)?;
                    if let Message::Release { offset } = raw.message {
                        if let Some(a) = arena.lock().unwrap().as_ref() {
                            a.release(offset as usize);
                        }
                        continue;
                    }
                    return decode(raw, shm.as_deref(), mapped, release.as_ref()).map(Some);
                }
                let n = r.read(buf).await?;
                if n == 0 {
                    return Ok(None);
                }
                split.push(&buf[..n]);
            },
        }
    }
}

fn decode(
    raw: RawFrame,
    shm_dir: Option<&PathBuf>,
    mapped: &mut Mapped,
    release: Option<&mpsc::UnboundedSender<u64>>,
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
            Some(crate::buffers::decode(region, &crate::buffers::no_refs)?)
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
        let mut c = Conn {
            tx: Tx {
                inner: TxInner::Stream {
                    w: Arc::new(Mutex::new(Box::new(w))),
                    shm: None,
                    arena: arena.clone(),
                },
            },
            rx: Rx {
                inner: RxInner::Stream {
                    r: Box::new(r),
                    split: FrameSplitter::default(),
                    buf: vec![0; 256 << 10],
                    shm: None,
                    arena,
                    mapped: Mapped::default(),
                    release: None,
                },
            },
            kind,
            remote: Remote::default(),
        };
        c.settle(kind);
        c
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
                // Regions this side is done with go back to the peer's arena.
                let (rel_tx, mut rel_rx) = mpsc::unbounded_channel::<u64>();
                tokio::spawn(async move {
                    while let Some(offset) = rel_rx.recv().await {
                        if tx.send_message(Message::Release { offset }).await.is_err() {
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
    let end = |tx, rx| Conn {
        tx: Tx {
            inner: TxInner::Direct(tx),
        },
        rx: Rx {
            inner: RxInner::Direct(rx),
        },
        kind: TransportKind::Direct,
        remote: Remote::default(),
    };
    (end(a_tx, a_rx), end(b_tx, b_rx))
}
