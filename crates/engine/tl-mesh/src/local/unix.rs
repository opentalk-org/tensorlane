//! Shared memory and CUDA handles between two processes of one user. Every message is one packet of a
//! Unix socket, and the bytes of a batch travel as a sealed `memfd` attached to it. Systems without these send
//! both over a stream.
use std::collections::{HashMap, VecDeque};
use std::os::fd::OwnedFd;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use tl_core::{Error, Result, invalid, runtime};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::SealedMemfd;
#[cfg(target_os = "linux")]
use super::packets::Carrier;
#[cfg(not(target_os = "linux"))]
use super::stream::Carrier;
use crate::LocalTransport;
use crate::credit::{Credit, CreditWindow, SharedWindow, until};
use crate::payload::{CUDA_HANDLE_BYTES, Form, MAX_PAYLOAD, PayloadRef, cuda_handle};

#[cfg(test)]
mod tests;

pub(super) const MAX_PACKET: usize = 16 << 10;
const CREDIT: u8 = 0;
const HEADER: usize = 20;
/// Larger payloads are copied into shared memory on a blocking thread.
const INLINE_COPY: u64 = 1 << 20;

/// Named channels over one socket. Each has its own window per direction, so a consumer that stalls holds
/// up only its own channel.
pub struct UnixTransport {
    shared: Arc<Shared>,
    reader: JoinHandle<()>,
}

struct Shared {
    carrier: Carrier,
    window: Credit,
    state: Mutex<State>,
}

/// One lock for both, so that no channel appears after `close` woke the waiting ones.
#[derive(Default)]
struct State {
    channels: HashMap<String, Arc<Channel>>,
    closed: Option<Error>,
    /// Nothing can be sent any more, while the other process may still have sent something.
    unsendable: Option<Error>,
}

struct Channel {
    sending: Arc<SharedWindow>,
    received: Mutex<Received>,
    arrived: Notify,
    /// Held by the one task that receives. A second one would release a payload that the first still uses.
    reading: tokio::sync::Mutex<()>,
}

struct Received {
    window: CreditWindow,
    queue: VecDeque<(Packet, Credit)>,
    held: Option<Credit>,
    /// Released here, but not yet announced to the sender.
    owed: Option<Credit>,
}

struct Packet {
    form: Form,
    memfd: Option<SealedMemfd>,
    inline: Bytes,
}

/// A payload that took its credit, before the shared memory that belongs to it is here.
struct Arrival {
    channel: Arc<Channel>,
    form: Form,
    inline: Bytes,
    credit: Credit,
}

impl Packet {
    fn new(payload: &PayloadRef) -> Result<Self> {
        let form = match payload {
            PayloadRef::Batch(_) => Form::Batch,
            PayloadRef::Bytes(_) => Form::Bytes,
            PayloadRef::Cuda(_) | PayloadRef::Stored(_) | PayloadRef::StoredBatch(_) => {
                let (form, inline) = payload.encode()?;
                return Ok(Self { form, memfd: None, inline });
            }
        };
        Ok(Self { form, memfd: Some(SealedMemfd::from_payload(payload)?), inline: Bytes::new() })
    }

    /// Bytes that this packet keeps in memory. Both ends charge the window with them.
    fn size(&self) -> u64 {
        self.memfd.as_ref().map_or(self.inline.len() as u64, SealedMemfd::len)
    }
}

impl UnixTransport {
    /// Two connected ends, one to be inherited by a worker process.
    pub fn pair() -> Result<(OwnedFd, OwnedFd)> {
        Carrier::pair()
    }

    /// Use one end of `pair`. Both processes must belong to the same user and use the same `window`.
    pub fn new(socket: OwnedFd, window: Credit) -> Result<Self> {
        CreditWindow::new(window)?;
        let shared = Arc::new(Shared { carrier: Carrier::new(socket)?, window, state: Mutex::default() });
        let reader = tokio::spawn({
            let shared = shared.clone();
            async move {
                let sending = async {
                    shared.stop_sending(shared.carrier.broken().await);
                    std::future::pending().await
                };
                let error = tokio::select! {
                    Err(error) = shared.read_all() => error,
                    error = sending => error,
                };
                shared.close(error);
            }
        });
        Ok(Self { shared, reader })
    }

    /// Send any payload. Waits while the window of `channel` is in flight.
    pub async fn send(&self, channel: &str, payload: PayloadRef) -> Result<()> {
        let entry = self.shared.channel(channel)?;
        // Shared memory holds the encoded batch, whose size is known only once it is written.
        let sealed = if payload.size() > INLINE_COPY {
            tokio::task::spawn_blocking(move || Packet::new(&payload)).await.map_err(runtime)??
        } else {
            Packet::new(&payload)?
        };
        if sealed.size() > MAX_PAYLOAD {
            return Err(invalid(format!("a payload of {} bytes must be stored, not sent", sealed.size())));
        }
        let lease = entry.sending.take(sealed.size()).await;
        self.shared.check_sending()?;
        let packet = packet(sealed.form as u8, channel, lease.credit(), &sealed.inline)?;
        self.shared.carrier.send(packet, sealed.memfd.as_ref(), || lease.commit()).await
    }

    /// The next payload of `channel`. Asking for it releases the previous one. A channel has one reader at a
    /// time.
    pub async fn recv(&self, channel: &str) -> Result<PayloadRef> {
        let entry = self.shared.channel(channel)?;
        let reading = entry.reading.try_lock();
        let _reading = reading.map_err(|_| invalid(format!("channel {channel:?} is already being read")))?;
        let owed = entry.received().release()?;
        if let Some(credit) = owed {
            // A sender that finished and left does not need it. What it sent is still here.
            let packet = packet(CREDIT, channel, credit, &[])?;
            let _ = self.shared.carrier.send(packet, None, || entry.received().owed = None).await;
        }
        let Packet { form, memfd, inline } = until(&entry.arrived, || {
            let mut received = entry.received();
            if let Some((packet, credit)) = received.queue.pop_front() {
                received.held = Some(credit);
                return Some(Ok(packet));
            }
            drop(received);
            self.shared.check().err().map(Err)
        })
        .await?;
        PayloadRef::decode(form, memfd.map_or(Ok(inline), |memfd| memfd.map())?)
    }

    pub async fn recv_cuda_ipc(&self, channel: &str) -> Result<[u8; CUDA_HANDLE_BYTES]> {
        match self.recv(channel).await? {
            PayloadRef::Cuda(handle) => Ok(handle),
            _ => Err(invalid(format!("channel {channel:?} did not carry a CUDA IPC handle"))),
        }
    }
}

impl Drop for UnixTransport {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

#[async_trait]
impl LocalTransport for UnixTransport {
    async fn send_memfd(&self, channel: &str, bytes: Bytes) -> Result<()> {
        self.send(channel, PayloadRef::Bytes(bytes)).await
    }

    async fn recv_memfd(&self, channel: &str) -> Result<Bytes> {
        match self.recv(channel).await? {
            PayloadRef::Bytes(data) => Ok(data),
            _ => Err(invalid(format!("channel {channel:?} did not carry plain bytes"))),
        }
    }

    async fn send_cuda_ipc(&self, channel: &str, handle: &[u8]) -> Result<()> {
        self.send(channel, PayloadRef::Cuda(cuda_handle(handle)?)).await
    }
}

impl Channel {
    fn received(&self) -> MutexGuard<'_, Received> {
        self.received.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Received {
    /// Make room for what the last payload took, and return the credit that the sender has yet to hear of. It
    /// stays owed if the reader gives up before that message is sent.
    fn release(&mut self) -> Result<Option<Credit>> {
        if let Some(credit) = self.held.take() {
            self.window.give(credit)?;
            self.owed = Some(credit);
        }
        Ok(self.owed)
    }
}

fn packet(tag: u8, channel: &str, credit: Credit, inline: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(HEADER + channel.len() + inline.len());
    out.put_u8(tag);
    out.put_u8(0);
    out.put_u16_le(u16::try_from(channel.len()).map_err(runtime)?);
    out.put_u64_le(credit.frames);
    out.put_u64_le(credit.bytes);
    out.extend_from_slice(channel.as_bytes());
    out.extend_from_slice(inline);
    if out.len() > MAX_PACKET {
        return Err(invalid("channel name or storage key is too long"));
    }
    Ok(out)
}

impl Shared {
    fn channel(&self, name: &str) -> Result<Arc<Channel>> {
        let mut state = self.state();
        if let Some(channel) = state.channels.get(name) {
            return Ok(channel.clone());
        }
        if let Some(error) = &state.closed {
            return Err(error.clone());
        }
        let (sending, window) = (SharedWindow::new(self.window)?, CreditWindow::new(self.window)?);
        let received = Received { window, queue: VecDeque::new(), held: None, owed: None };
        let channel = Arc::new(Channel {
            sending: Arc::new(sending),
            received: Mutex::new(received),
            arrived: Notify::new(),
            reading: tokio::sync::Mutex::default(),
        });
        state.channels.insert(name.to_owned(), channel.clone());
        Ok(channel)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn check(&self) -> Result<()> {
        self.state().closed.clone().map_or(Ok(()), Err)
    }

    fn check_sending(&self) -> Result<()> {
        let state = self.state();
        state.closed.clone().or_else(|| state.unsendable.clone()).map_or(Ok(()), Err)
    }

    /// Fail everybody who sends, now and later. Nobody would return the credit that they wait for.
    fn stop_sending(&self, error: Error) {
        let mut state = self.state();
        state.unsendable = Some(error);
        state.channels.values().for_each(|channel| channel.sending.open());
    }

    /// Fail everybody who waits, now and later.
    fn close(&self, error: Error) {
        let mut state = self.state();
        state.closed = Some(error);
        for channel in state.channels.values() {
            channel.sending.open();
            channel.arrived.notify_waiters();
        }
    }

    async fn read_all(&self) -> Result<std::convert::Infallible> {
        let mut buffer = vec![0; MAX_PACKET];
        loop {
            let received = self.carrier.recv(&mut buffer, |packet, shared| self.admit(packet, shared));
            let (Some(Arrival { channel, form, inline, credit }), memfd) = received.await? else { continue };
            channel.received().queue.push_back((Packet { form, memfd, inline }, credit));
            channel.arrived.notify_waiters();
        }
    }

    /// Check `packet`, which comes with `shared` bytes, and take its credit. Returned credit brings no payload.
    fn admit(&self, packet: &[u8], shared: Option<u64>) -> Result<Option<Arrival>> {
        let malformed = || runtime("malformed local transport packet");
        let (head, rest) = packet.split_at_checked(HEADER).ok_or_else(malformed)?;
        let word = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| head[at + i]));
        let credit = Credit { frames: word(4), bytes: word(12) };
        let name = usize::from(u16::from_le_bytes([head[2], head[3]]));
        let (name, inline) = rest.split_at_checked(name).ok_or_else(malformed)?;
        let form = if head[0] == CREDIT { None } else { Some(Form::from_tag(head[0])?) };
        // Bytes come in one place, and returned credit has none at all.
        let sound = match form {
            None => shared.is_none() && inline.is_empty(),
            Some(Form::Batch | Form::Bytes) => shared.is_some() && inline.is_empty(),
            Some(_) => shared.is_none(),
        };
        if head[1] != 0 || !sound {
            return Err(malformed());
        }
        let channel = self.channel(std::str::from_utf8(name).map_err(runtime)?)?;
        let Some(form) = form else { return channel.sending.give(credit).map(|()| None) };
        // Trust the size of the memory itself, not what the packet says about it.
        let size = shared.unwrap_or(inline.len() as u64);
        let mut received = channel.received();
        let cost = received.window.cost(size);
        if size > MAX_PAYLOAD || credit != cost || !received.window.take(cost) {
            return Err(runtime("the other process sent more than the window allows"));
        }
        drop(received);
        Ok(Some(Arrival { channel, form, inline: Bytes::copy_from_slice(inline), credit: cost }))
    }
}
