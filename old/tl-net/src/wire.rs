//! Fixed, pre-authorized stream table per connection. The reader never waits
//! for application code. Only a frame already covered by credit can arrive.
use super::{
    Carrier, Channel, Credit, Payload,
    flow::{Link, State, Writer},
};
use bytes::BytesMut;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use tl_core::{Digest, Result, invalid, runtime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

mod outbound;
mod small;
pub(crate) use outbound::Ready;

static SENT: AtomicU64 = AtomicU64::new(0);
static RECEIVED: AtomicU64 = AtomicU64::new(0);

/// Completed transport frame bytes over network streams in this process,
/// excluding encryption and handshake overhead.
pub fn traffic() -> (u64, u64) {
    (RECEIVED.load(Relaxed), SENT.load(Relaxed))
}

const MAX_FRAME: u64 = 256 << 20;
// Only multiplexed connections need fragment boundaries. Never wait for a
// 256 MiB write before serving control traffic or a different ready stream.
const FRAGMENT: usize = 256 << 10;
const CONTINUE: u8 = 7;
const PACKET: u8 = 6;
const DATA: u8 = 1;
const SHARED: u8 = 2;
const GRANT: u8 = 3;
const FIN: u8 = 4;
const RESET: u8 = 5;

pub(crate) trait Socket {
    #[cfg(target_os = "linux")]
    fn unix(&self) -> Option<&tokio::net::UnixStream> {
        None
    }
}

impl<T> Socket for tokio::io::ReadHalf<T> {}
impl<T> Socket for tokio::io::WriteHalf<T> {}
#[cfg(unix)]
impl Socket for tokio::net::unix::OwnedReadHalf {
    #[cfg(target_os = "linux")]
    fn unix(&self) -> Option<&tokio::net::UnixStream> {
        Some(self.as_ref())
    }
}
#[cfg(unix)]
impl Socket for tokio::net::unix::OwnedWriteHalf {
    #[cfg(target_os = "linux")]
    fn unix(&self) -> Option<&tokio::net::UnixStream> {
        Some(self.as_ref())
    }
}

type Lane = Arc<Link<Payload>>;

fn recycle(frame: Payload) -> Option<BytesMut> {
    match frame {
        Payload::Bytes(data) if !data.is_empty() => data.try_into_mut().ok(),
        _ => None,
    }
}

impl State<Payload> {
    // All cached capacity comes from released frames. Evict on size changes
    // before allocating so a changing workload cannot grow the receive pool.
    fn trim(&mut self) {
        let free = self.sides[1].free;
        while self.pooled > free.bytes + self.released.bytes
            || self.pool.len() > (free.frames + self.released.frames) as usize
        {
            self.pooled -= self.pool.pop().unwrap().capacity() as u64;
        }
    }

    fn buffer(&mut self, size: u64) -> BytesMut {
        let mut buffer = if self.pool.last().is_some_and(|b| b.capacity() as u64 == size) {
            self.pooled -= size;
            self.pool.pop().unwrap()
        } else {
            BytesMut::new()
        };
        self.trim();
        buffer.clear();
        if buffer.capacity() == 0 && size != 0 { BytesMut::with_capacity(size as usize) } else { buffer }
    }
}

fn measure(payload: &Payload) -> Result<u64> {
    if matches!(payload, Payload::Bytes(_)) && payload.size() > MAX_FRAME {
        return Err(invalid("peer frame too large"));
    }
    Ok(payload.size())
}
fn remote(payload: &Payload) -> Result<u64> {
    match payload {
        Payload::Bytes(_) => measure(payload),
        #[cfg(target_os = "linux")]
        Payload::Shared(_) => Err(invalid("file descriptors require Unix transport")),
    }
}

pub(crate) fn protocol(windows: &[Credit]) -> Result<String> {
    if windows.is_empty() || windows.len() > u16::MAX as usize {
        return Err(invalid("invalid number of peer streams"));
    }
    let mut protocol = Digest::new("tl-net/1");
    for window in windows {
        protocol.add(&window.frames.to_be_bytes());
        protocol.add(&window.bytes.to_be_bytes());
        if window.frames == 0 || window.bytes == 0 {
            return Err(invalid("transport window requires frame and byte credit"));
        }
    }
    Ok(protocol.finish())
}

pub(crate) fn start(
    reader: impl AsyncRead + Socket + Unpin + Send + 'static,
    writer: impl AsyncWrite + Socket + Unpin + Send + 'static,
    carrier: Carrier,
    windows: &[Credit],
) -> Result<Vec<Channel<Payload>>> {
    // TLS already negotiated the layout with its ticket. Unix exchanges
    // the same preface concurrently with the first application send.
    let network = matches!(carrier, Carrier::Tls | Carrier::Relay);
    let protocol = if carrier == Carrier::Unix { protocol(windows)? } else { String::new() };
    let wake = Arc::new(Ready::new(windows.len()));
    let mut lanes = Vec::with_capacity(windows.len());
    let mut endpoints = Vec::with_capacity(windows.len());
    for &window in windows {
        let link = Link::new(window, Some(Writer { wake: wake.clone(), index: lanes.len(), recycle }))?;
        lanes.push(link.clone());
        let measure = if carrier == Carrier::Unix { measure } else { remote };
        endpoints.push(Channel { link, side: 0, carrier, measure });
    }
    tokio::spawn(async move {
        let result = tokio::select! {
            result = read(reader,&lanes,protocol.as_bytes(),network) => result,
            result = outbound::write(writer,&lanes,&wake,protocol.as_bytes(),network) => result,
            // Even a peer that stops reading in the middle of a socket write
            // cannot keep an entirely cancelled session alive.
            () = wake.cancelled_session(&lanes) => return,
        };
        if let Err(error) = result {
            for link in &lanes {
                link.interrupt(error.clone());
            }
        }
    });
    Ok(endpoints)
}

async fn read(
    mut reader: impl AsyncRead + Socket + Unpin,
    lanes: &[Lane],
    protocol: &[u8],
    network: bool,
) -> Result<()> {
    let mut packet = Vec::new();
    let mut partial: Vec<Option<(u64, BytesMut)>> = (0..lanes.len()).map(|_| None).collect();
    let limit = if lanes.len() > 1 { FRAGMENT } else { MAX_FRAME as usize };
    let mut version = [0; 64];
    let version = &mut version[..protocol.len()];
    reader.read_exact(version).await.map_err(runtime)?;
    if version != protocol {
        return Err(runtime("transport version or window mismatch"));
    }
    // Big endian: stream u16, kind u8, reserved u8, count u32, length
    // u64. Continuation lengths count the bytes left, including this chunk.
    loop {
        let mut header = [0; 16];
        reader.read_exact(&mut header).await.map_err(runtime)?;
        let id = u16::from_be_bytes([header[0], header[1]]);
        let link = lanes.get(id as usize).ok_or_else(|| runtime("unknown stream"))?;
        let kind = header[2];
        let count = u32::from_be_bytes(header[4..8].try_into().unwrap());
        let size = u64::from_be_bytes(header[8..].try_into().unwrap());
        if header[3] != 0
            || (!matches!(kind, GRANT | PACKET) && count != 0)
            || (matches!(kind, FIN | RESET) && size != 0)
        {
            return Err(runtime("invalid peer frame header"));
        }
        let current = &mut partial[id as usize];
        if current.is_some() && !matches!(kind, CONTINUE | RESET | GRANT) {
            return Err(runtime("incomplete peer frame"));
        }
        let mut bytes = 16;
        match kind {
            PACKET => {
                let len = small::length(link, count, size)?;
                packet.resize(len, 0);
                reader.read_exact(&mut packet).await.map_err(runtime)?;
                small::deliver(link, count, &packet)?;
                bytes += len as u64;
            }
            DATA | SHARED | CONTINUE => {
                let (total, mut buffer) = if kind == CONTINUE {
                    let (total, buffer) = current.take().ok_or_else(|| runtime("unexpected continuation"))?;
                    if size != total - buffer.len() as u64 {
                        return Err(runtime("invalid continuation offset"));
                    }
                    (total, buffer)
                } else {
                    if kind == DATA && size > MAX_FRAME {
                        return Err(invalid("peer frame too large"));
                    }
                    let mut state = link.state.lock().unwrap();
                    let rx = &mut state.sides[1];
                    if rx.finished || !rx.free.reserve(size) {
                        return Err(runtime("data after finish or beyond credit"));
                    }
                    if kind == DATA {
                        (size, state.buffer(size))
                    } else {
                        state.trim();
                        (size, BytesMut::new())
                    }
                };
                let payload = if kind != SHARED {
                    let mut chunk = (&mut reader).take(size.min(limit as u64));
                    while chunk.limit() > 0 {
                        if chunk.read_buf(&mut buffer).await.map_err(runtime)? == 0 {
                            return Err(runtime("truncated peer frame"));
                        }
                    }
                    bytes += size.min(limit as u64);
                    if buffer.len() < total as usize {
                        if network {
                            RECEIVED.fetch_add(bytes, Relaxed);
                        }
                        *current = Some((total, buffer));
                        continue;
                    }
                    Payload::Bytes(buffer.freeze())
                } else {
                    #[cfg(target_os = "linux")]
                    {
                        let socket =
                            reader.unix().ok_or_else(|| runtime("descriptor outside Unix socket"))?;
                        Payload::Shared(super::Sealed::receive(socket, size).await?)
                    }
                    #[cfg(not(target_os = "linux"))]
                    return Err(runtime("unsupported shared frame"));
                };
                let mut state = link.state.lock().unwrap();
                if state.error.is_none() && !state.detached {
                    let rx = &mut state.sides[1];
                    rx.queue.push_back((payload, total));
                    if std::mem::take(&mut rx.waiting_read) {
                        drop(state);
                        link.ready[1].notify_waiters();
                    }
                }
            }
            GRANT => {
                let mut state = link.state.lock().unwrap();
                if count == 0 || count > state.sent.frames || size > state.sent.bytes {
                    return Err(runtime("peer returned excess credit"));
                }
                state.sent.frames -= count;
                state.sent.bytes -= size;
                let tx = &mut state.sides[0];
                tx.free.frames += count;
                tx.free.bytes += size;
                if std::mem::take(&mut tx.waiting_send) {
                    drop(state);
                    link.space[0].notify_waiters();
                }
            }
            FIN => {
                let mut state = link.state.lock().unwrap();
                if state.sides[1].finished {
                    return Err(runtime("repeated stream finish"));
                }
                state.sides[1].finished = true;
                drop(state);
                link.ready[1].notify_waiters();
                link.wake_writer();
            }
            RESET => {
                *current = None;
                link.interrupt(runtime("peer cancelled stream"));
            }
            _ => return Err(runtime("unknown peer frame")),
        }
        if network {
            RECEIVED.fetch_add(bytes, Relaxed);
        }
    }
}
