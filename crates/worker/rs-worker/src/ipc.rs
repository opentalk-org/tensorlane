//! The operator executable has no engine dependency. Each frame carries one
//! complete Arrow batch, either in a sealed anonymous file or on the socket.
//! Only Linux has such files. Elsewhere every batch is on the socket.
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, recvmsg};
use std::io::{self, Error, IoSliceMut, Read, Result, Write};
use std::mem::MaybeUninit;
use std::os::{fd::OwnedFd, unix::net::UnixStream};

#[cfg(target_os = "linux")]
mod sealed;

pub(super) const FRAME: usize = 256 << 20;
const CONTROL: usize = 16 << 20;
const EOS: &[u8] = &[255, 255, 255, 255, 0, 0, 0, 0];

/// Received descriptors stay out of other processes. Elsewhere `message` sees to that itself.
#[cfg(target_os = "linux")]
const RECEIVE: RecvFlags = RecvFlags::CMSG_CLOEXEC;
#[cfg(not(target_os = "linux"))]
const RECEIVE: RecvFlags = RecvFlags::empty();

/// Batches that need what only Linux has.
#[cfg(not(target_os = "linux"))]
mod sealed {
    use super::*;

    fn unsupported() -> Error {
        Error::new(io::ErrorKind::Unsupported, "batches in sealed shared memory need Linux")
    }

    pub fn open(_: OwnedFd) -> Result<Buffer> {
        Err(unsupported())
    }

    pub fn send(_: &UnixStream, _: &RecordBatch) -> Result<()> {
        Err(unsupported())
    }
}

fn read(socket: &mut UnixStream, first: u8, limit: usize) -> Result<Vec<u8>> {
    let mut size = [first; 4];
    socket.read_exact(&mut size[1..])?;
    let n = u32::from_be_bytes(size) as usize;
    if n == 0 || n > limit {
        return Err(Error::other("incoming frame too large"));
    }
    let mut bytes = vec![0; n];
    socket.read_exact(&mut bytes)?;
    Ok(bytes)
}

pub fn reply(socket: &mut UnixStream, tag: u8, bytes: &[u8]) -> Result<()> {
    socket.write_all(&[tag])?;
    socket.write_all(&(bytes.len() as u32).to_be_bytes())?;
    socket.write_all(bytes)
}

pub fn control(socket: &mut UnixStream) -> Result<Option<serde_json::Value>> {
    let mut first = [0];
    if socket.read(&mut first)? == 0 {
        return Ok(None);
    }
    serde_json::from_slice(&read(socket, first[0], CONTROL)?).map(Some).map_err(Error::other)
}

fn message(socket: &UnixStream) -> Result<Option<(u8, Option<OwnedFd>)>> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ctl = RecvAncillaryBuffer::new(&mut space);
    let mut tag = [0];
    let msg = recvmsg(socket, &mut [IoSliceMut::new(&mut tag)], &mut ctl, RECEIVE)?;
    let invalid = || Error::other("invalid worker descriptor");
    // Take ownership first, so that rejected descriptors are closed.
    let (mut fds, mut other) = (Vec::new(), false);
    for item in ctl.drain() {
        match item {
            RecvAncillaryMessage::ScmRights(received) => fds.extend(received),
            _ => other = true,
        }
    }
    #[cfg(not(target_os = "linux"))]
    for fd in &fds {
        rustix::io::fcntl_setfd(fd, rustix::io::FdFlags::CLOEXEC)?;
    }
    if msg.flags.contains(ReturnFlags::CTRUNC) || other || fds.len() > 1 {
        return Err(invalid());
    }
    match (msg.bytes, fds.pop()) {
        (0, None) => Ok(None),
        (1, fd) => Ok(Some((tag[0], fd))),
        _ => Err(invalid()),
    }
}

pub fn turn(socket: &UnixStream) -> Result<Option<UnixStream>> {
    use rustix::net::{AddressFamily, SocketType, getpeername, sockopt};
    match message(socket)? {
        None => Ok(None),
        Some((b'T', Some(fd)))
            if sockopt::socket_type(&fd)? == SocketType::STREAM
                && getpeername(&fd)?.is_some_and(|peer| peer.address_family() == AddressFamily::UNIX) =>
        {
            Ok(Some(UnixStream::from(fd)))
        }
        _ => Err(Error::other("expected one worker socket")),
    }
}

pub fn eof(socket: &mut UnixStream) -> Result<()> {
    if socket.read(&mut [0])? != 0 {
        return Err(Error::other("trailing worker input"));
    }
    Ok(())
}

fn receive(socket: &mut UnixStream) -> Result<(Buffer, bool)> {
    match message(socket)? {
        Some((b'B', None)) => {
            let mut first = [0];
            socket.read_exact(&mut first)?;
            Ok((Buffer::from_vec(read(socket, first[0], FRAME)?), false))
        }
        Some((b'F', Some(fd))) => Ok((sealed::open(fd)?, true)),
        _ => Err(Error::other("expected bounded sealed descriptor")),
    }
}

pub fn batch(socket: &mut UnixStream) -> Result<(RecordBatch, bool)> {
    let (mut bytes, shared) = receive(socket)?;
    let mut decoder = StreamDecoder::new();
    let input =
        decoder.decode(&mut bytes).map_err(Error::other)?.ok_or_else(|| Error::other("empty input"))?;
    if bytes.as_slice() != EOS || decoder.decode(&mut bytes).map_err(Error::other)?.is_some() {
        return Err(Error::other("expected one complete input batch"));
    }
    decoder.finish().map_err(Error::other)?;
    Ok((input, shared))
}

struct Bounded<W>(W, usize);
impl<W: Write> Write for Bounded<W> {
    fn write(&mut self, data: &[u8]) -> Result<usize> {
        if data.len() > self.1 {
            return Err(Error::other("output frame too large"));
        }
        let n = self.0.write(data)?;
        self.1 -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn encode(out: impl Write, batch: &RecordBatch) -> Result<()> {
    let mut writer = StreamWriter::try_new(Bounded(out, FRAME), batch.schema_ref()).map_err(Error::other)?;
    writer.write(batch).map_err(Error::other)?;
    writer.finish().map_err(Error::other)
}

pub fn send(socket: &mut UnixStream, shared: bool, batch: &RecordBatch) -> Result<()> {
    if shared {
        return sealed::send(socket, batch);
    }
    let mut bytes = Vec::new();
    encode(&mut bytes, batch)?;
    reply(socket, b'B', &bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};
    use std::sync::Arc;

    #[test]
    fn a_batch_travels_on_the_socket_and_shared_memory_needs_linux() {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..5));
        let sent = RecordBatch::try_from_iter([("value", column)]).unwrap();
        let (mut near, mut far) = UnixStream::pair().unwrap();
        send(&mut near, false, &sent).unwrap();
        assert_eq!(batch(&mut far).unwrap(), (sent.clone(), false));
        assert_eq!(send(&mut near, true, &sent).is_ok(), cfg!(target_os = "linux"));
        // A tag that promises a descriptor, without one.
        let (mut near, mut far) = UnixStream::pair().unwrap();
        near.write_all(b"F").unwrap();
        assert!(batch(&mut far).is_err());
    }
}
