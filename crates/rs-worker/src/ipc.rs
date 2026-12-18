//! The operator executable has no engine dependency. Each frame carries one
//! complete Arrow batch, either in a sealed anonymous file or on the socket.
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use bytes::Bytes;
use memmap2::Mmap;
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, fcntl_get_seals, memfd_create};
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use std::fs::File;
use std::io::{self, Error, IoSlice, IoSliceMut, Read, Result, Write};
use std::mem::MaybeUninit;
use std::os::{fd::AsFd, unix::net::UnixStream};

const FRAME: usize = 256 << 20;
const CONTROL: usize = 16 << 20;
const EOS: &[u8] = &[255, 255, 255, 255, 0, 0, 0, 0];

fn seals() -> SealFlags {
    SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL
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

fn receive(socket: &mut UnixStream) -> Result<(Buffer, bool)> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ctl = RecvAncillaryBuffer::new(&mut space);
    let mut tag = [0];
    let msg = recvmsg(&*socket, &mut [IoSliceMut::new(&mut tag)], &mut ctl, RecvFlags::CMSG_CLOEXEC)?;
    let invalid = || Error::other("expected bounded sealed descriptor");
    if msg.bytes != 1 || msg.flags.contains(ReturnFlags::CTRUNC) {
        return Err(invalid());
    }
    let mut messages = ctl.drain();
    if tag[0] == b'B' && messages.next().is_none() {
        socket.read_exact(&mut tag)?;
        return Ok((Buffer::from_vec(read(socket, tag[0], FRAME)?), false));
    }
    let Some(RecvAncillaryMessage::ScmRights(mut fds)) = messages.next() else { return Err(invalid()) };
    let fd = fds.next().ok_or_else(invalid)?;
    if tag[0] != b'F'
        || fds.next().is_some()
        || messages.next().is_some()
        || !fcntl_get_seals(&fd)?.contains(seals())
    {
        return Err(invalid());
    }
    let file = File::from(fd);
    if !(1..=FRAME as u64).contains(&file.metadata()?.len()) {
        return Err(invalid());
    }
    Ok((Buffer::from(Bytes::from_owner(Mmap::map_if_safe(&file)?)), true))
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
    if !shared {
        let mut bytes = Vec::new();
        encode(&mut bytes, batch)?;
        return reply(socket, b'B', &bytes);
    }
    let file = File::from(memfd_create("tl-output", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING)?);
    encode(&file, batch)?;
    fcntl_add_seals(&file, seals())?;
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut ctl = SendAncillaryBuffer::new(&mut space);
    let fds = [file.as_fd()];
    if !ctl.push(SendAncillaryMessage::ScmRights(&fds))
        || sendmsg(socket, &[IoSlice::new(b"F")], &mut ctl, SendFlags::NOSIGNAL)? != 1
    {
        return Err(Error::other("descriptor transfer failed"));
    }
    Ok(())
}
