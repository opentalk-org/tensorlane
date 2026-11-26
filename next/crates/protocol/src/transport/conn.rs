//! A connection carries `Frame`s. The same messages and semantics travel on every
//! transport; only how the bytes move differs (design §6).

use std::path::PathBuf;
use std::sync::{Arc, Weak};

use bytes::Buf;
use fg_core::{Error, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex, mpsc, watch};

use crate::transport::arena::{Arena, Back, Mapped};
use crate::transport::buffers::Ref;
use crate::transport::shm;
use crate::{
    BodyKind, Frame, FrameSplitter, Message, RawFrame, decode_raw, encode_frame, encode_raw,
    ipc_bytes, ipc_decode,
};

/// How a connection moves bytes, fastest first. `Direct` (shown "direct" in traces and
/// `fg.workers.transport`) is the in-process link of test mode: `Frame` values over an mpsc
/// channel, no bytes (spec 3.36).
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

/// Writer wrapped so mid-write cancellation or error poisons and shuts down the socket,
/// preventing a subsequent frame from being appended to a half-written frame.
struct StreamWriter {
    writer: Option<Writer>,
}

/// Shared state of a stream connection's sending half. Held strongly by `Tx` and weakly
/// by the `Release`/`Unref` background task so a closed connection never pins its arena
/// or socket.
struct StreamTx {
    w: Mutex<StreamWriter>,
    shm: parking_lot::RwLock<Option<Arc<PathBuf>>>,
    arena: ArenaSlot,
    lending: Arc<Lending>,
    closed: watch::Sender<bool>,
}

/// This side's arena, created on the first large body; shared by both halves (the
/// receiving half applies the peer's `Release`s).
type ArenaSlot = Arc<std::sync::Mutex<Option<Arc<Arena>>>>;

/// Buffers this side sent as `Ref`s, held until the peer's `Unref`; shared by both halves.
#[derive(Default)]
struct Lending {
    next: std::sync::atomic::AtomicU64,
    held: parking_lot::Mutex<std::collections::HashMap<u64, arrow_buffer::Buffer>>,
}

impl Lending {
    /// A `Ref` for `b` when it already lives in shared memory another process can map.
    fn lend(&self, b: &arrow_buffer::Buffer) -> Option<Ref> {
        if b.len() < crate::transport::shareable::REF_MIN_BYTES {
            return None;
        }
        let (file, offset) = crate::transport::shareable::lookup(b)?;
        let lend = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.held.lock().insert(lend, b.clone());
        Some(Ref {
            file,
            offset,
            len: b.len() as u64,
            lend,
        })
    }

    fn take_back(&self, lend: u64) {
        self.held.lock().remove(&lend);
    }
}

/// Releases an arena allocation, lent buffer ids, or one-off shm segment if encoding or
/// writing fails or is cancelled before the frame completes.
struct TxCleanup {
    arena: Option<(Arc<Arena>, usize)>,
    lending: Arc<Lending>,
    lent: Vec<u64>,
    shm_segment: Option<PathBuf>,
    disarmed: bool,
}

impl TxCleanup {
    fn new(lending: Arc<Lending>) -> Self {
        Self {
            arena: None,
            lending,
            lent: Vec::new(),
            shm_segment: None,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }

    /// Once bytes of the frame have been written onto the stream, keep the arena region
    /// reserved so a peer still reading it cannot see reused bytes.
    fn disarm_arena(&mut self) {
        self.arena = None;
    }
}

impl Drop for TxCleanup {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        if let Some((a, off)) = self.arena.take() {
            a.release(off);
        }
        for id in self.lent.drain(..) {
            self.lending.take_back(id);
        }
        if let Some(path) = self.shm_segment.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// The sending half of a connection. Cheap to clone; frames from several tasks are
/// written whole, never interleaved.
#[derive(Clone)]
pub struct Tx {
    inner: TxInner,
    kind: TransportKind,
    /// Names the connection in the trace.
    conn: u64,
}

#[derive(Clone)]
enum TxInner {
    Local(mpsc::UnboundedSender<Frame>),
    Stream(Arc<StreamTx>),
}

/// The receiving half of a connection.
pub struct Rx {
    inner: RxInner,
    kind: TransportKind,
    conn: u64,
}

enum RxInner {
    Local(mpsc::UnboundedReceiver<Frame>),
    Stream {
        r: Reader,
        split: FrameSplitter,
        shm: Option<Arc<PathBuf>>,
        arena: ArenaSlot,
        mapped: Mapped,
        lending: Arc<Lending>,
        /// What this side is done with, to send back as `Release` / `Unref`.
        release: Option<mpsc::UnboundedSender<Back>>,
        /// Signalled on EOF or drop so the `Release`/`Unref` task stops immediately.
        closed: watch::Sender<bool>,
    },
}

impl Drop for Rx {
    fn drop(&mut self) {
        if let RxInner::Stream {
            closed, lending, ..
        } = &mut self.inner
        {
            closed.send_replace(true);
            lending.held.lock().clear();
        }
    }
}

impl Tx {
    /// Encodes and writes one frame; bodies ≥ SHM_MIN_BYTES go to the arena on Shm (spec
    /// 3.24); Local sends the Frame as it is.
    pub async fn send(&self, frame: Frame) -> Result<()> {
        let st = match &self.inner {
            TxInner::Local(tx) => {
                trace(
                    self.conn,
                    "send",
                    self.kind,
                    &frame.message,
                    0,
                    local_body(&frame),
                );
                return tx
                    .send(frame)
                    .map_err(|_| Error::transient(None, "peer closed"));
            }
            TxInner::Stream(st) => st,
        };
        let shm = st.shm.read().clone();
        let mut cleanup = TxCleanup::new(st.lending.clone());
        let (header, payload, body) = match (&frame.body, shm.as_ref()) {
            (None, _) => (
                encode_raw(&frame.message, BodyKind::None, 0)?,
                bytes::Bytes::new(),
                ("none", 0),
            ),
            (Some(b), Some(dir)) if b.get_array_memory_size() >= shm::SHM_MIN_BYTES => {
                let a = {
                    let mut slot = st.arena.lock().unwrap_or_else(|e| e.into_inner());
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
                    let r = st.lending.lend(buf)?;
                    lent.borrow_mut().push(r.lend);
                    Some(r)
                };
                let written = a
                    .as_ref()
                    .map(|a| a.write(b, &can_ref))
                    .transpose()?;
                cleanup.lent = lent.take();
                if !matches!(written, Some(Some(_))) {
                    // Copied after all (no room in the arena): nothing stays lent.
                    for id in cleanup.lent.drain(..) {
                        st.lending.take_back(id);
                    }
                }
                match (a, written) {
                    (Some(a), Some(Some(h))) => {
                        cleanup.arena = Some((a, h.offset as usize));
                        let handle = format!("{}\n{}\n{}", h.arena, h.offset, h.len);
                        let header = encode_raw(&frame.message, BodyKind::Buffers, handle.len())?;
                        (
                            header,
                            bytes::Bytes::from(handle),
                            ("buffers", h.len as usize),
                        )
                    }
                    _ => {
                        let ipc = ipc_bytes(b)?;
                        match shm::write_segment(dir, &ipc) {
                            Ok(name) => {
                                cleanup.shm_segment = Some(dir.join(&name));
                                let handle = format!("{name}\n{}", ipc.len());
                                let header =
                                    encode_raw(&frame.message, BodyKind::Shm, handle.len())?;
                                (header, bytes::Bytes::from(handle), ("shm", ipc.len()))
                            }
                            Err(_) => {
                                // Fallback to inline when `/dev/shm` is full (e.g. Docker 64 MiB).
                                let bytes = encode_frame(&frame)?;
                                let n = bytes.len();
                                (Vec::new(), bytes, ("inline", n))
                            }
                        }
                    }
                }
            }
            (Some(_), _) => {
                let bytes = encode_frame(&frame)?;
                let n = bytes.len();
                (Vec::new(), bytes, ("inline", n))
            }
        };
        trace(
            self.conn,
            "send",
            self.kind,
            &frame.message,
            header.len() + payload.len(),
            body,
        );
        write_with_cleanup(&st.w, &header, payload, Some(&mut cleanup)).await
    }

    /// Writes a frame header and its payload (a whole encoded frame's `Bytes`, or a Chunk's
    /// slice) in one vectored write, no copy (spec 3.12). E: Protocol on Local.
    pub async fn send_raw(&self, header: &[u8], payload: bytes::Bytes) -> Result<()> {
        match &self.inner {
            TxInner::Stream(st) => write_with_cleanup(&st.w, header, payload, None).await,
            TxInner::Local(_) => Err(Error::Protocol(
                "raw bytes on an in-process connection".into(),
            )),
        }
    }

    pub async fn send_message(&self, message: Message) -> Result<()> {
        self.send(Frame::new(message)).await
    }

    /// Close the sending side (the peer's `recv` returns `None`).
    pub async fn close(&self) {
        if let TxInner::Stream(st) = &self.inner {
            st.closed.send_replace(true);
            if let Some(mut w) = st.w.lock().await.writer.take() {
                let _ = w.shutdown().await;
            }
        }
    }
}

/// One write of header ‖ payload under the writer's lock. A write error or mid-write
/// cancellation poisons and shuts down the writer so stream framing is never corrupted.
async fn write_with_cleanup(
    w: &Mutex<StreamWriter>,
    header: &[u8],
    payload: bytes::Bytes,
    cleanup: Option<&mut TxCleanup>,
) -> Result<()> {
    let mut buf = Buf::chain(header, payload);
    let total = buf.remaining();
    let mut guard = w.lock().await;
    if guard.writer.is_none() {
        return Err(Error::transient(None, "connection closed"));
    }
    struct PoisonOnDrop<'a> {
        guard: &'a mut StreamWriter,
        finished: bool,
    }
    impl Drop for PoisonOnDrop<'_> {
        fn drop(&mut self) {
            if !self.finished
                && let Some(mut w) = self.guard.writer.take()
                && let Ok(rt) = tokio::runtime::Handle::try_current()
            {
                rt.spawn(async move {
                    let _ = w.shutdown().await;
                });
            }
        }
    }
    let mut pod = PoisonOnDrop {
        guard: &mut guard,
        finished: false,
    };
    let res = {
        let writer = pod.guard.writer.as_mut().expect("checked Some above");
        async {
            writer
                .write_all_buf(&mut buf)
                .await
                .map_err(|e| Error::transient(None, e))?;
            writer.flush().await.map_err(|e| Error::transient(None, e))
        }
        .await
    };
    match res {
        Ok(()) => {
            pod.finished = true;
            if let Some(c) = cleanup {
                c.disarm();
            }
            Ok(())
        }
        Err(e) => {
            let wrote_any = buf.remaining() < total;
            if wrote_any && let Some(c) = cleanup {
                c.disarm_arena();
            }
            pod.finished = true;
            if let Some(mut w) = pod.guard.writer.take() {
                let _ = w.shutdown().await;
            }
            Err(e)
        }
    }
}

impl Rx {
    /// The next decoded frame, `None` once the peer closed.
    pub async fn recv(&mut self) -> Result<Option<Frame>> {
        if let RxInner::Local(rx) = &mut self.inner {
            let frame = rx.recv().await;
            if let Some(f) = &frame {
                trace(self.conn, "recv", self.kind, &f.message, 0, local_body(f));
            }
            return Ok(frame);
        }
        match self.recv_raw().await? {
            Some(raw) => self.decode(raw).map(Some),
            None => Ok(None),
        }
    }

    /// The next frame undecoded (Chunk frames are never IPC-decoded). `Release` and `Unref`
    /// are applied here and never returned. E: Protocol on an in-process connection, whose
    /// frames come decoded through `recv` (no Chunk on Direct).
    pub async fn recv_raw(&mut self) -> Result<Option<RawFrame>> {
        let RxInner::Stream {
            r,
            split,
            arena,
            lending,
            closed,
            ..
        } = &mut self.inner
        else {
            return Err(Error::Protocol(
                "recv_raw on an in-process connection".into(),
            ));
        };
        loop {
            split.check_len()?;
            if let Some(bytes) = split.next_frame() {
                let frame_len = bytes.len();
                let raw = decode_raw(bytes)?;
                trace(
                    self.conn,
                    "recv",
                    self.kind,
                    &raw.message,
                    frame_len,
                    raw_body(&raw),
                );
                match raw.message {
                    Message::Release { offset } => {
                        if let Some(a) = arena.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
                            a.release(offset as usize);
                        }
                        continue;
                    }
                    Message::Unref { lend } => {
                        lending.take_back(lend);
                        continue;
                    }
                    _ => return Ok(Some(raw)),
                }
            }
            let n = r
                .read_buf(split.buffer())
                .await
                .map_err(|e| Error::transient(None, e))?;
            if n == 0 {
                // The peer is gone: nothing it was lent will come back.
                closed.send_replace(true);
                lending.held.lock().clear();
                return Ok(None);
            }
        }
    }

    /// Decodes a RawFrame that recv_raw returned (body via shm, arena or IPC).
    pub fn decode(&mut self, raw: RawFrame) -> Result<Frame> {
        match &mut self.inner {
            RxInner::Stream {
                shm,
                mapped,
                release,
                ..
            } => decode(raw, shm.as_deref(), mapped, release.as_ref()),
            RxInner::Local(_) => decode(raw, None, &mut Mapped::default(), None),
        }
    }
}

/// One line per FGP message at `FG_LOG=fgp=trace` (docs/features/transport.md); the
/// transport label is the connection's own kind.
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
        m.request_seq().or(m.reply_seq()).map_or("-".to_string(), |s| s.to_string()),
        body.0,
        body.1,
        fields(m),
    );
}

/// The fields of `Hello` and `Assign` (a token only as set or not, `init` as its byte
/// count); other messages carry values (secrets, rows) a log must not hold.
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
            protocol,
            ..
        } => format!(
            " process={process} role={role} project={project} worker={worker:?} ops={ops:?} \
             language={language} cpu={} gpu={} memory={} transports={transports:?} host={host} \
             labels={labels:?} listen={listen:?} token={} code={code:?} protocol={protocol}",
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

fn local_body(f: &Frame) -> (&'static str, usize) {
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
    /// The `Hello` round trip `dial` measured; None on accepted connections (spec 3.1).
    pub rtt: Option<std::time::Duration>,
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
        let (closed, _) = watch::channel(false);
        let id = next_conn();
        let stream_tx = Arc::new(StreamTx {
            w: Mutex::new(StreamWriter {
                writer: Some(Box::new(w)),
            }),
            shm: parking_lot::RwLock::new(None),
            arena: arena.clone(),
            lending: lending.clone(),
            closed: closed.clone(),
        });
        let mut c = Conn {
            tx: Tx {
                conn: id,
                kind,
                inner: TxInner::Stream(stream_tx),
            },
            rx: Rx {
                conn: id,
                kind,
                inner: RxInner::Stream {
                    r: Box::new(r),
                    split: FrameSplitter::default(),
                    shm: None,
                    arena,
                    mapped: Mapped::default(),
                    lending,
                    release: None,
                    closed,
                },
            },
            kind,
            remote: Remote::default(),
            rtt: None,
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
        self.tx.kind = kind;
        self.rx.kind = kind;
        let shm = (kind == TransportKind::Shm).then(|| Arc::new(shm::shm_dir()));
        let weak_tx: Option<(Weak<StreamTx>, watch::Receiver<bool>)> = match &self.tx.inner {
            TxInner::Stream(st) => {
                *st.shm.write() = shm.clone();
                Some((Arc::downgrade(st), st.closed.subscribe()))
            }
            TxInner::Local(_) => None,
        };
        if let RxInner::Stream {
            shm: s, release, ..
        } = &mut self.rx.inner
        {
            if shm.is_some()
                && release.is_none()
                && let Some((weak, mut closed)) = weak_tx
            {
                // Regions and lent buffers this side is done with go back to the peer. `Held`
                // sends from `Drop`, so the channel cannot block. Holding only `Weak<StreamTx>`
                // and watching `closed` ensures a closed connection never pins its arena or socket.
                let (rel_tx, mut rel_rx) = mpsc::unbounded_channel::<Back>();
                tokio::spawn(async move {
                    loop {
                        let back = tokio::select! {
                            biased;
                            _ = closed.wait_for(|c| *c) => break,
                            b = rel_rx.recv() => match b {
                                Some(b) => b,
                                None => break,
                            }
                        };
                        let Some(st) = weak.upgrade() else {
                            break;
                        };
                        let m = match back {
                            Back::Release(offset) => Message::Release { offset },
                            Back::Unref(lend) => Message::Unref { lend },
                        };
                        let Ok(header) = encode_raw(&m, BodyKind::None, 0) else {
                            break;
                        };
                        if write_with_cleanup(&st.w, &header, bytes::Bytes::new(), None)
                            .await
                            .is_err()
                        {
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

/// Two connected Conns of kind Direct (test-mode worker pool, spec 3.36).
pub fn in_process_pair() -> (Conn, Conn) {
    let (a_tx, b_rx) = mpsc::unbounded_channel();
    let (b_tx, a_rx) = mpsc::unbounded_channel();
    let end = |tx, rx| {
        let conn = next_conn();
        let kind = TransportKind::Direct;
        Conn {
            tx: Tx {
                conn,
                kind,
                inner: TxInner::Local(tx),
            },
            rx: Rx {
                conn,
                kind,
                inner: RxInner::Local(rx),
            },
            kind,
            remote: Remote::default(),
            rtt: None,
        }
    };
    (end(a_tx, a_rx), end(b_tx, b_rx))
}

fn next_conn() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
