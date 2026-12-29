//! Shared memory and CUDA handles between two processes of one user. Every message is one packet of a
//! Unix socket, and the bytes of a batch travel as a sealed `memfd` attached to it.
use std::collections::{HashMap, VecDeque};
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use rustix::net::{
    AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, SocketFlags, SocketType, recvmsg, sendmsg, socketpair, sockopt,
};
use tl_core::{Error, Result, invalid, runtime};
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::memfd::SealedMemfd;
use crate::LocalTransport;
use crate::credit::{Credit, CreditWindow, SharedWindow, until};
use crate::payload::{CUDA_HANDLE_BYTES, Form, MAX_PAYLOAD, PayloadRef, cuda_handle};

const MAX_PACKET: usize = 16 << 10;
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
    socket: AsyncFd<OwnedFd>,
    window: Credit,
    state: Mutex<State>,
}

/// One lock for both, so that no channel appears after `close` woke the waiting ones.
#[derive(Default)]
struct State {
    channels: HashMap<String, Arc<Channel>>,
    closed: Option<Error>,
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
        socketpair(AddressFamily::UNIX, SocketType::SEQPACKET, SocketFlags::CLOEXEC, None).map_err(runtime)
    }

    /// Use one end of `pair`. Both processes must belong to the same user and use the same `window`.
    pub fn new(socket: OwnedFd, window: Credit) -> Result<Self> {
        CreditWindow::new(window)?;
        let peer = sockopt::socket_peercred(&socket).map_err(runtime)?;
        if peer.uid != rustix::process::getuid() {
            return Err(Error::PermissionDenied("the other process belongs to another user".into()));
        }
        rustix::io::ioctl_fionbio(&socket, true).map_err(runtime)?;
        #[expect(deprecated, reason = "sound for an `OwnedFd`, and its replacement is unsafe to call")]
        let socket = AsyncFd::new(socket).map_err(runtime)?;
        let shared = Arc::new(Shared { socket, window, state: Mutex::default() });
        let reader = tokio::spawn({
            let shared = shared.clone();
            async move {
                let Err(error) = shared.read_all().await;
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
        self.shared.check()?;
        let packet = packet(sealed.form as u8, channel, lease.credit(), &sealed.inline)?;
        self.shared.send(&packet, sealed.memfd.as_ref()).await?;
        lease.commit();
        Ok(())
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
            let _ = self.shared.send(&packet(CREDIT, channel, credit, &[])?, None).await;
            entry.received().owed = None;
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

    /// Fail everybody who waits, now and later.
    fn close(&self, error: Error) {
        let mut state = self.state();
        state.closed = Some(error);
        for channel in state.channels.values() {
            channel.sending.open();
            channel.arrived.notify_waiters();
        }
    }

    async fn send(&self, packet: &[u8], memfd: Option<&SealedMemfd>) -> Result<()> {
        let send = |socket: &OwnedFd| {
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
            let fds = memfd.map(|memfd| [memfd.as_fd()]);
            let mut control = SendAncillaryBuffer::new(&mut space);
            if let Some(fds) = &fds
                && !control.push(SendAncillaryMessage::ScmRights(fds))
            {
                return Err(io::Error::other("descriptor does not fit"));
            }
            Ok(sendmsg(socket, &[IoSlice::new(packet)], &mut control, SendFlags::NOSIGNAL)?)
        };
        loop {
            let mut ready = self.socket.writable().await.map_err(runtime)?;
            // A packet is sent whole or not at all.
            if let Ok(sent) = ready.try_io(|socket| send(socket.get_ref())) {
                return sent.map(drop).map_err(runtime);
            }
        }
    }

    async fn read_all(&self) -> Result<std::convert::Infallible> {
        let mut buffer = vec![0; MAX_PACKET];
        loop {
            let mut ready = self.socket.readable().await.map_err(runtime)?;
            let Ok(received) = ready.try_io(|socket| receive(socket.get_ref(), &mut buffer)) else {
                continue;
            };
            let (len, memfd) = received.map_err(runtime)?;
            if len == 0 {
                return Err(runtime("the other process closed the local transport"));
            }
            self.accept(&buffer[..len], memfd)?;
        }
    }

    fn accept(&self, packet: &[u8], memfd: Option<OwnedFd>) -> Result<()> {
        let malformed = || runtime("malformed local transport packet");
        let (head, rest) = packet.split_at_checked(HEADER).ok_or_else(malformed)?;
        let word = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| head[at + i]));
        let credit = Credit { frames: word(4), bytes: word(12) };
        let name = usize::from(u16::from_le_bytes([head[2], head[3]]));
        let (name, inline) = rest.split_at_checked(name).ok_or_else(malformed)?;
        let channel = self.channel(std::str::from_utf8(name).map_err(runtime)?)?;
        if head[0] == CREDIT {
            return channel.sending.give(credit);
        }
        let form = Form::from_tag(head[0])?;
        let memfd = memfd.map(SealedMemfd::from_fd).transpose()?;
        if memfd.is_some() != matches!(form, Form::Batch | Form::Bytes) {
            return Err(malformed());
        }
        let packet = Packet { form, memfd, inline: Bytes::copy_from_slice(inline) };
        let mut received = channel.received();
        // Trust the size of the memory itself, not what the packet says about it.
        let cost = received.window.cost(packet.size());
        if packet.size() > MAX_PAYLOAD || credit != cost || !received.window.take(cost) {
            return Err(runtime("the other process sent more than the window allows"));
        }
        received.queue.push_back((packet, cost));
        drop(received);
        channel.arrived.notify_waiters();
        Ok(())
    }
}

fn receive(socket: &OwnedFd, buffer: &mut [u8]) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let message = recvmsg(socket, &mut [IoSliceMut::new(buffer)], &mut control, RecvFlags::CMSG_CLOEXEC)?;
    if message.flags.intersects(ReturnFlags::CTRUNC | ReturnFlags::TRUNC) {
        return Err(io::Error::other("local transport packet is too large"));
    }
    // Alignment leaves space for a second descriptor, so the kernel does not report one as truncated.
    let mut fds = Vec::new();
    for part in control.drain() {
        if let RecvAncillaryMessage::ScmRights(received) = part {
            fds.extend(received);
        }
    }
    if fds.len() > 1 {
        return Err(io::Error::other("a local transport packet carries at most one descriptor"));
    }
    Ok((message.bytes, fds.pop()))
}
