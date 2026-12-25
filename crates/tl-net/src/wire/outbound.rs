use super::{CONTINUE, DATA, FIN, FRAGMENT, GRANT, Lane, PACKET, RESET, SHARED, Socket, small};
use crate::{Credit, Payload};
use bytes::Bytes;
use std::collections::VecDeque;
use std::io::{self, IoSlice};
use std::sync::Mutex;
use tl_core::{Result, runtime};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Notify;

// No scanning thousands of idle channels for a single ready stream. At most
// one entry per stream. After one write, move it behind other ready streams.
pub(crate) struct Ready {
    pending: Mutex<Pending>,
    wake: Notify,
    pub cancelled: Notify,
}

struct Pending {
    queue: VecDeque<usize>,
    queued: Vec<bool>,
}

impl Ready {
    pub fn new(count: usize) -> Self {
        Self {
            pending: Mutex::new(Pending {
                queue: VecDeque::with_capacity(count),
                queued: vec![false; count],
            }),
            wake: Notify::new(),
            cancelled: Notify::new(),
        }
    }

    pub fn push(&self, index: usize) {
        let mut pending = self.pending.lock().unwrap();
        if !pending.queued[index] {
            pending.queued[index] = true;
            pending.queue.push_back(index);
            if pending.queue.len() == 1 {
                drop(pending);
                self.wake.notify_one();
            }
        }
    }
    fn pop(&self) -> Option<usize> {
        let mut pending = self.pending.lock().unwrap();
        let index = pending.queue.pop_front()?;
        pending.queued[index] = false;
        Some(index)
    }
    pub async fn cancelled_session(&self, lanes: &[Lane]) {
        loop {
            self.cancelled.notified().await;
            if lanes.iter().all(|l| l.state.lock().unwrap().error.is_some()) {
                return;
            }
        }
    }
}

struct Outbound {
    tail: Bytes,
    multiplex: bool,
    link: Lane,
    fin: bool,
    done: bool,
}

impl Outbound {
    fn next(&mut self, packet: &mut small::Packet) -> Option<(u8, Credit, Option<Payload>)> {
        let mut state = self.link.state.lock().unwrap();
        let empty = Credit::default();
        if state.error.is_some() || (self.fin && state.detached && !state.sides[1].finished) {
            drop(state);
            self.tail = Bytes::new();
            self.done = true;
            return Some((RESET, empty, None));
        }
        if !state.sides[1].finished && state.released.frames > 0 {
            let grant = std::mem::take(&mut state.released);
            state.sides[1].free.frames += grant.frames;
            state.sides[1].free.bytes += grant.bytes;
            return Some((GRANT, grant, None));
        }
        if !self.tail.is_empty() {
            let bytes = self.tail.len();
            let part = self.tail.split_to(bytes.min(FRAGMENT));
            return Some((CONTINUE, Credit { frames: 0, bytes: bytes as u64 }, Some(Payload::Bytes(part))));
        }
        if let Some(credit) = small::gather(&mut state, packet) {
            return Some((PACKET, credit, None));
        }
        if let Some((mut payload, bytes)) = state.sides[0].queue.pop_front() {
            state.sent.frames += 1;
            state.sent.bytes += bytes;
            let kind = match &mut payload {
                Payload::Bytes(buf) => {
                    if self.multiplex && buf.len() > FRAGMENT {
                        self.tail = buf.split_off(FRAGMENT);
                    }
                    DATA
                }
                #[cfg(target_os = "linux")]
                Payload::Shared(_) => SHARED,
            };
            return Some((kind, Credit { frames: 0, bytes }, Some(payload)));
        }
        if !self.fin && state.sides[0].finished {
            self.fin = true;
            return Some((FIN, empty, None));
        }
        self.done = self.fin && state.sides[1].finished;
        None
    }
}

pub(super) async fn write(
    mut writer: impl AsyncWrite + Socket + Unpin,
    lanes: &[Lane],
    wake: &Ready,
    protocol: &[u8],
    network: bool,
) -> Result<()> {
    writer.write_all(protocol).await.map_err(runtime)?;
    let mut packet = small::Packet::default();
    let mut streams: Vec<_> = lanes
        .iter()
        .map(|link| Outbound {
            link: link.clone(),
            fin: false,
            done: false,
            tail: Bytes::new(),
            multiplex: lanes.len() > 1,
        })
        .collect();
    let mut active = streams.len();
    while active > 0 {
        while let Some(index) = wake.pop() {
            let stream = &mut streams[index];
            if stream.done {
                continue;
            }
            let item = stream.next(&mut packet);
            if stream.done {
                active -= 1;
            }
            let Some((kind, credit, payload)) = item else { continue };
            let mut header = [0; 16];
            header[..2].copy_from_slice(&(index as u16).to_be_bytes());
            header[2] = kind;
            header[4..8].copy_from_slice(&credit.frames.to_be_bytes());
            header[8..].copy_from_slice(&credit.bytes.to_be_bytes());
            let mut size = 16;
            match payload {
                Some(Payload::Bytes(bytes)) => {
                    size += bytes.len() as u64;
                    send_bytes(&mut writer, &header, &bytes).await.map_err(runtime)?
                }
                #[cfg(target_os = "linux")]
                Some(Payload::Shared(file)) => {
                    writer.write_all(&header).await.map_err(runtime)?;
                    let socket = writer.unix().ok_or_else(|| runtime("descriptor outside Unix socket"))?;
                    file.send(socket).await.map_err(runtime)?;
                }
                None if kind == PACKET => {
                    let bytes = packet.encode();
                    size += bytes.len() as u64;
                    send_bytes(&mut writer, &header, bytes).await.map_err(runtime)?
                }
                None => writer.write_all(&header).await.map_err(runtime)?,
            }
            if network {
                super::SENT.fetch_add(size, super::Relaxed);
            }
            if !stream.done {
                wake.push(index);
            }
        }
        writer.flush().await.map_err(runtime)?;
        if active > 0 {
            wake.wake.notified().await;
        }
    }
    Ok(())
}

async fn send_bytes(writer: &mut (impl AsyncWrite + Unpin), header: &[u8], data: &[u8]) -> io::Result<()> {
    let mut parts = &mut [IoSlice::new(header), IoSlice::new(data)][..];
    while !parts.is_empty() {
        let n = writer.write_vectored(parts).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut parts, n);
    }
    Ok(())
}
