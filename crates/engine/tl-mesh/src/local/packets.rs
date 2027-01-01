//! Packets of a Unix socket, each sent whole or not at all, with sealed shared memory attached.
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};

use rustix::net::{
    AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, SocketFlags, SocketType, recvmsg, sendmsg, socketpair, sockopt,
};
use tl_core::{Error, Result, runtime};
use tokio::io::unix::AsyncFd;
use tokio::sync::watch;

use super::SealedMemfd;

pub struct Carrier {
    socket: AsyncFd<OwnedFd>,
    broken: watch::Sender<Option<Error>>,
}

impl Carrier {
    pub fn pair() -> Result<(OwnedFd, OwnedFd)> {
        socketpair(AddressFamily::UNIX, SocketType::SEQPACKET, SocketFlags::CLOEXEC, None).map_err(runtime)
    }

    /// Fails if the other end belongs to another user.
    pub fn new(socket: OwnedFd) -> Result<Self> {
        let peer = sockopt::socket_peercred(&socket).map_err(runtime)?;
        if peer.uid != rustix::process::geteuid() {
            return Err(Error::PermissionDenied("the other process belongs to another user".into()));
        }
        rustix::io::ioctl_fionbio(&socket, true).map_err(runtime)?;
        #[expect(deprecated, reason = "sound for an `OwnedFd`, and its replacement is unsafe to call")]
        let socket = AsyncFd::new(socket).map_err(runtime)?;
        Ok(Self { socket, broken: watch::Sender::new(None) })
    }

    /// Wait until nothing can be sent any more, and return why. What the other process sent may still arrive.
    pub async fn broken(&self) -> Error {
        let mut broken = self.broken.subscribe();
        let error = broken.wait_for(Option::is_some).await.ok().and_then(|error| error.clone());
        error.unwrap_or_else(|| runtime("the other process closed the local transport"))
    }

    /// Calls `taken` once the packet is sure to arrive, even if the caller stops waiting.
    pub async fn send(
        &self,
        packet: Vec<u8>,
        memfd: Option<&SealedMemfd>,
        taken: impl FnOnce() + Send,
    ) -> Result<()> {
        let send = |socket: &OwnedFd| {
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
            let fds = memfd.map(|memfd| [memfd.as_fd()]);
            let mut control = SendAncillaryBuffer::new(&mut space);
            if let Some(fds) = &fds
                && !control.push(SendAncillaryMessage::ScmRights(fds))
            {
                return Err(io::Error::other("descriptor does not fit"));
            }
            Ok(sendmsg(socket, &[IoSlice::new(&packet)], &mut control, SendFlags::NOSIGNAL)?)
        };
        loop {
            let mut ready = self.socket.writable().await.map_err(runtime)?;
            // A packet is sent whole or not at all.
            if let Ok(sent) = ready.try_io(|socket| send(socket.get_ref())) {
                if let Err(error) = sent {
                    // Other failures may pass. Nobody reads here again.
                    if error.kind() == io::ErrorKind::BrokenPipe {
                        self.broken.send_replace(Some(runtime(&error)));
                    }
                    return Err(runtime(error));
                }
                taken();
                return Ok(());
            }
        }
    }

    /// Put the next packet into `buffer`. `admit` checks it and the length of its shared memory. Fails at the end
    /// of the stream.
    pub async fn recv<T>(
        &self,
        buffer: &mut [u8],
        admit: impl FnOnce(&[u8], Option<u64>) -> Result<T>,
    ) -> Result<(T, Option<SealedMemfd>)> {
        loop {
            let mut ready = self.socket.readable().await.map_err(runtime)?;
            let Ok(received) = ready.try_io(|socket| receive(socket.get_ref(), buffer)) else { continue };
            let (len, memfd) = received.map_err(runtime)?;
            if len == 0 {
                return Err(runtime("the other process closed the local transport"));
            }
            let memfd = memfd.map(SealedMemfd::from_fd).transpose()?;
            let admitted = admit(&buffer[..len], memfd.as_ref().map(SealedMemfd::len))?;
            return Ok((admitted, memfd));
        }
    }
}

fn receive(socket: &OwnedFd, buffer: &mut [u8]) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let message = recvmsg(socket, &mut [IoSliceMut::new(buffer)], &mut control, RecvFlags::CMSG_CLOEXEC)?;
    // Take ownership first, so that rejected descriptors are closed.
    let mut fds = Vec::new();
    for part in control.drain() {
        if let RecvAncillaryMessage::ScmRights(received) = part {
            fds.extend(received);
        }
    }
    if message.flags.intersects(ReturnFlags::CTRUNC | ReturnFlags::TRUNC) {
        return Err(io::Error::other("local transport packet is too large"));
    }
    // Alignment leaves space for a second descriptor, so the kernel does not report one as truncated.
    if fds.len() > 1 {
        return Err(io::Error::other("a local transport packet carries at most one descriptor"));
    }
    Ok((message.bytes, fds.pop()))
}
