//! Sealed Linux files cross a Unix socket without copying the payload. Pass a
//! separate byte for SCM_RIGHTS so a partial header never loses the descriptor.
use rustix::fs::{SealFlags, fcntl_get_seals};
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use std::fs::File;
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::AsFd;
use tl_core::{Result, invalid, runtime};
use tokio::io::Interest;
use tokio::net::UnixStream;

pub struct Sealed {
    file: File,
    len: u64,
}

impl Sealed {
    pub fn new(file: File) -> Result<Self> {
        let seals = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
        if !fcntl_get_seals(&file).is_ok_and(|flags| flags.contains(seals)) {
            return Err(invalid("expected a sealed shared file"));
        }
        let len = file.metadata().map_err(runtime)?.len();
        Ok(Self { file, len })
    }

    /// The open file description is shared. Use positional reads or a read-only mapping.
    pub fn file(&self) -> &File {
        &self.file
    }

    pub fn size(&self) -> u64 {
        self.len
    }

    pub async fn send(&self, socket: &UnixStream) -> io::Result<()> {
        transfer(socket, b'F', self.file.as_fd()).await
    }

    /// Read one tag, requiring precisely one descriptor on F and none otherwise.
    pub async fn receive_tag(socket: &UnixStream) -> Result<(u8, Option<Self>)> {
        let (tag, file) = socket
            .async_io(Interest::READABLE, || {
                let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
                let mut control = RecvAncillaryBuffer::new(&mut space);
                let mut tag = [0];
                let msg =
                    recvmsg(socket, &mut [IoSliceMut::new(&mut tag)], &mut control, RecvFlags::CMSG_CLOEXEC)?;
                let invalid = || io::Error::other("expected exactly one file descriptor");
                if msg.bytes != 1 || msg.flags.contains(ReturnFlags::CTRUNC) {
                    return Err(invalid());
                }
                let mut messages = control.drain();
                if tag[0] != b'F' {
                    if messages.next().is_some() {
                        return Err(invalid());
                    }
                    return Ok((tag[0], None));
                }
                let Some(RecvAncillaryMessage::ScmRights(mut fds)) = messages.next() else {
                    return Err(invalid());
                };
                let fd = fds.next().ok_or_else(invalid)?;
                if fds.next().is_some() || messages.next().is_some() {
                    return Err(invalid());
                }
                Ok((tag[0], Some(File::from(fd))))
            })
            .await
            .map_err(runtime)?;
        Ok((tag, file.map(Self::new).transpose()?))
    }

    pub(crate) async fn receive(socket: &UnixStream, expected: u64) -> Result<Self> {
        let (_, sealed) = Self::receive_tag(socket).await?;
        let sealed = sealed.ok_or_else(|| runtime("expected exactly one file descriptor"))?;
        if sealed.size() != expected {
            return Err(runtime("shared frame size mismatch"));
        }
        Ok(sealed)
    }
}

/// Transfer a fresh Unix stream endpoint for a single invocation.
pub async fn send_socket(socket: &UnixStream, endpoint: &std::os::unix::net::UnixStream) -> io::Result<()> {
    transfer(socket, b'T', endpoint.as_fd()).await
}

async fn transfer(socket: &UnixStream, tag: u8, fd: std::os::fd::BorrowedFd<'_>) -> io::Result<()> {
    socket
        .async_io(Interest::WRITABLE, || {
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
            let fds = [fd];
            let mut control = SendAncillaryBuffer::new(&mut space);
            if !control.push(SendAncillaryMessage::ScmRights(&fds)) {
                return Err(io::Error::other("descriptor does not fit"));
            }
            let n = sendmsg(socket, &[IoSlice::new(&[tag])], &mut control, SendFlags::NOSIGNAL)?;
            if n != 1 {
                return Err(io::Error::other("descriptor transfer failed"));
            }
            Ok(())
        })
        .await
}
