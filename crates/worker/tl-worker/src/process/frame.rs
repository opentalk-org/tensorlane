//! Frames between the host and a leaf worker. Every batch is one Arrow stream, in a sealed `memfd` or on the
//! socket itself.
use std::io::{self, IoSlice, IoSliceMut, Write};
use std::mem::MaybeUninit;
#[cfg(target_os = "linux")]
use std::os::fd::AsFd;
use std::os::fd::{BorrowedFd, OwnedFd};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::root_as_message;
use arrow_ipc::writer::StreamWriter;
use bytes::Bytes;
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use tl_core::{Result, invalid, runtime};
use tl_mesh::Bounded;
#[cfg(target_os = "linux")]
use tl_mesh::SealedMemfd;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::UnixStream;

/// Largest batch in either direction.
const FRAME: usize = 256 << 20;
/// Largest control record or terminal.
pub(super) const CONTROL: usize = 16 << 20;
/// Largest error text.
pub(super) const TEXT: usize = 32 << 10;
/// Rows that a worker may put into one frame.
const FRAME_ROWS: i64 = 1024;
const EOS: &[u8] = &[255, 255, 255, 255, 0, 0, 0, 0];

/// How batches reach the worker. It answers in the same way.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FrameMode {
    /// In sealed shared memory, which only Linux has.
    #[cfg_attr(target_os = "linux", default)]
    Memfd,
    /// On the socket, where the worker cannot map shared memory.
    #[cfg_attr(not(target_os = "linux"), default)]
    Inline,
}

/// Stands in for shared memory where there is none. It has no values, so no frame is ever `Shared` there.
#[cfg(not(target_os = "linux"))]
pub(crate) enum SealedMemfd {}

#[cfg(not(target_os = "linux"))]
impl SealedMemfd {
    fn write(_: u64, _: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<Self> {
        Err(unsupported())
    }

    fn from_fd(_: OwnedFd) -> Result<Self> {
        Err(unsupported())
    }

    pub(crate) fn map(&self) -> Result<Bytes> {
        match *self {}
    }

    fn len(&self) -> u64 {
        match *self {}
    }

    fn is_empty(&self) -> bool {
        match *self {}
    }

    fn as_fd(&self) -> BorrowedFd<'_> {
        match *self {}
    }
}

#[cfg(not(target_os = "linux"))]
fn unsupported() -> tl_core::Error {
    invalid("frames in sealed shared memory need Linux, use FrameMode::Inline")
}

pub(crate) enum Frame {
    Shared(SealedMemfd),
    Inline(Bytes),
}

fn write(out: impl Write, batch: &RecordBatch) -> Result<()> {
    let mut writer = StreamWriter::try_new(out, batch.schema_ref()).map_err(runtime)?;
    writer.write(batch).map_err(runtime)?;
    writer.finish().map_err(runtime)
}

impl Frame {
    pub fn encode(batch: &RecordBatch, mode: FrameMode) -> Result<Self> {
        if mode == FrameMode::Inline {
            let mut data = Vec::new();
            write(Bounded::new(&mut data, FRAME as u64), batch)?;
            return Ok(Self::Inline(data.into()));
        }
        SealedMemfd::write(FRAME as u64, |out| write(out, batch)).map(Self::Shared)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Shared(file) => usize::try_from(file.len()).unwrap_or(usize::MAX),
            Self::Inline(data) => data.len(),
        }
    }

    pub async fn send(&self, socket: &mut UnixStream) -> Result<()> {
        match self {
            Self::Shared(file) => send_fd(socket, b'F', file.as_fd()).await,
            Self::Inline(data) => {
                socket.write_u8(b'B').await.map_err(runtime)?;
                send_record(socket, data).await
            }
        }
    }

    pub fn decode(&self) -> Result<RecordBatch> {
        match self {
            Self::Shared(file) => decode(file.map()?),
            Self::Inline(data) => decode(data.clone()),
        }
    }
}

/// Check both length prefixes before the decoder reserves buffers of sizes that the worker chose.
fn check(mut data: &[u8]) -> Result<()> {
    let malformed = || runtime("malformed Arrow frame from the worker");
    for is_schema in [true, false] {
        let size =
            data.strip_prefix(&EOS[..4]).and_then(|rest| rest.first_chunk::<4>()).ok_or_else(malformed)?;
        let size = u32::from_le_bytes(*size) as usize;
        let (header, rest) = data[8..].split_at_checked(size).ok_or_else(malformed)?;
        let message = root_as_message(header).map_err(runtime)?;
        let valid = if is_schema {
            message.header_as_schema().is_some() && message.bodyLength() == 0
        } else {
            let batch = message.header_as_record_batch().ok_or_else(malformed)?;
            batch.compression().is_none() && (0..=FRAME_ROWS).contains(&batch.length())
        };
        let body = usize::try_from(message.bodyLength()).ok().filter(|_| valid).ok_or_else(malformed)?;
        data = rest.get(body..).ok_or_else(malformed)?;
    }
    if data == EOS { Ok(()) } else { Err(runtime("expected exactly one Arrow batch from the worker")) }
}

fn decode(data: Bytes) -> Result<RecordBatch> {
    check(&data)?;
    let mut data = Buffer::from(data);
    let mut decoder = StreamDecoder::new();
    let batch = decoder.decode(&mut data).map_err(runtime)?;
    batch.ok_or_else(|| runtime("empty Arrow frame from the worker"))
}

/// A write to a closed socket is an error and no signal. Elsewhere tokio sets that on the socket itself.
#[cfg(target_os = "linux")]
const SEND: SendFlags = SendFlags::NOSIGNAL;
#[cfg(not(target_os = "linux"))]
const SEND: SendFlags = SendFlags::empty();
/// Received descriptors stay out of other processes. Elsewhere `receive_tag` sees to that itself.
#[cfg(target_os = "linux")]
const RECEIVE: RecvFlags = RecvFlags::CMSG_CLOEXEC;
#[cfg(not(target_os = "linux"))]
const RECEIVE: RecvFlags = RecvFlags::empty();

/// Send one tag byte together with a descriptor.
pub(super) async fn send_fd(socket: &UnixStream, tag: u8, fd: BorrowedFd<'_>) -> Result<()> {
    let send = || {
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = SendAncillaryBuffer::new(&mut space);
        let fds = [fd];
        if !control.push(SendAncillaryMessage::ScmRights(&fds)) {
            return Err(io::Error::other("no room for a descriptor"));
        }
        Ok(sendmsg(socket, &[IoSlice::new(&[tag])], &mut control, SEND)?)
    };
    let sent = socket.async_io(Interest::WRITABLE, send).await.map_err(runtime)?;
    if sent == 1 { Ok(()) } else { Err(runtime("the worker did not take a descriptor")) }
}

/// One tag byte, with a descriptor if one came along. `None` at the end of the stream.
async fn receive_tag(socket: &UnixStream) -> Result<Option<(u8, Option<OwnedFd>)>> {
    let receive = || {
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let mut tag = [0];
        let message = recvmsg(socket, &mut [IoSliceMut::new(&mut tag)], &mut control, RECEIVE)?;
        // Take ownership first, so that rejected descriptors are closed.
        let mut fds = Vec::new();
        for item in control.drain() {
            if let RecvAncillaryMessage::ScmRights(received) = item {
                fds.extend(received);
            }
        }
        #[cfg(not(target_os = "linux"))]
        for fd in &fds {
            rustix::io::fcntl_setfd(fd, rustix::io::FdFlags::CLOEXEC)?;
        }
        if message.flags.contains(ReturnFlags::CTRUNC) || fds.len() > 1 {
            return Err(io::Error::other("the worker sent too many descriptors"));
        }
        Ok((message.bytes == 1).then(|| (tag[0], fds.pop())))
    };
    socket.async_io(Interest::READABLE, receive).await.map_err(runtime)
}

/// What a worker sent: a batch, or the tag of a record that follows.
pub(super) enum Received {
    Batch(Frame),
    Tag(u8),
    End,
}

pub(super) async fn receive(socket: &mut UnixStream) -> Result<Received> {
    Ok(match receive_tag(socket).await? {
        None => Received::End,
        Some((b'F', Some(fd))) => {
            let file = SealedMemfd::from_fd(fd)?;
            if file.is_empty() || file.len() > FRAME as u64 {
                return Err(runtime("invalid size of a worker frame"));
            }
            Received::Batch(Frame::Shared(file))
        }
        Some((b'B', None)) => Received::Batch(Frame::Inline(receive_record(socket, FRAME).await?.into())),
        Some((b'F', None) | (_, Some(_))) => return Err(runtime("unexpected descriptor from the worker")),
        Some((tag, None)) => Received::Tag(tag),
    })
}

/// Send `data` behind its length.
pub(super) async fn send_record(socket: &mut (impl AsyncWrite + Unpin), data: &[u8]) -> Result<()> {
    let len = u32::try_from(data.len()).map_err(runtime)?;
    socket.write_u32(len).await.map_err(runtime)?;
    socket.write_all(data).await.map_err(runtime)
}

/// Receive a length and that many bytes, at most `limit` and at least one.
pub(super) async fn receive_record(socket: &mut (impl AsyncRead + Unpin), limit: usize) -> Result<Vec<u8>> {
    let data = receive_data(socket, limit).await?;
    if data.is_empty() { Err(invalid("a worker record is empty")) } else { Ok(data) }
}

/// `receive_record` for content that may be empty.
pub(super) async fn receive_data(socket: &mut (impl AsyncRead + Unpin), limit: usize) -> Result<Vec<u8>> {
    let len = socket.read_u32().await.map_err(runtime)? as usize;
    if len > limit {
        return Err(invalid(format!("a worker record has {len} bytes, and {limit} are allowed")));
    }
    let mut data = vec![0; len];
    socket.read_exact(&mut data).await.map_err(runtime)?;
    Ok(data)
}

/// The worker must close its side after a terminal, or a late frame could count for the next call.
pub(super) async fn expect_end(socket: &mut UnixStream) -> Result<()> {
    if socket.read(&mut [0]).await.map_err(runtime)? != 0 {
        return Err(runtime("the worker sent data after its last record"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    #[cfg(target_os = "linux")]
    use std::{fs::File, io::Seek};

    use arrow_array::{ArrayRef, Int64Array};
    #[cfg(target_os = "linux")]
    use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};

    use super::*;

    fn batch(rows: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        RecordBatch::try_from_iter([("value", column)]).unwrap()
    }

    #[test]
    fn the_default_mode_works_on_this_system() {
        assert_eq!(FrameMode::default() == FrameMode::Memfd, cfg!(target_os = "linux"));
        assert!(Frame::encode(&batch(1), FrameMode::default()).is_ok());
        assert_eq!(Frame::encode(&batch(1), FrameMode::Memfd).is_ok(), cfg!(target_os = "linux"));
    }

    #[tokio::test]
    async fn both_modes_carry_one_batch() {
        for mode in [FrameMode::default(), FrameMode::Inline] {
            let (mut host, mut worker) = UnixStream::pair().unwrap();
            Frame::encode(&batch(5), mode).unwrap().send(&mut host).await.unwrap();
            drop(host);
            let Received::Batch(frame) = receive(&mut worker).await.unwrap() else { panic!("no batch") };
            assert_eq!(matches!(frame, Frame::Shared(_)), mode == FrameMode::Memfd);
            assert_eq!(frame.decode().unwrap(), batch(5));
            assert!(matches!(receive(&mut worker).await.unwrap(), Received::End));
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn descriptors_need_every_seal() {
        let every = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
        for missing in every.iter() {
            let flags = MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING;
            let mut file = File::from(memfd_create("tl-test", flags).unwrap());
            write(&file, &batch(1)).unwrap();
            file.rewind().unwrap();
            fcntl_add_seals(&file, every - missing).unwrap();
            let (host, mut worker) = UnixStream::pair().unwrap();
            send_fd(&host, b'F', file.as_fd()).await.unwrap();
            assert!(receive(&mut worker).await.is_err(), "accepted a file without {missing:?}");
        }
        // Not a memfd at all.
        let (host, mut worker) = UnixStream::pair().unwrap();
        send_fd(&host, b'F', tempfile::tempfile().unwrap().as_fd()).await.unwrap();
        assert!(receive(&mut worker).await.is_err());
    }

    #[test]
    fn a_frame_holds_exactly_one_bounded_batch() {
        let encoded = |batches: &[RecordBatch]| {
            let mut writer = StreamWriter::try_new(Vec::new(), &batches[0].schema()).unwrap();
            batches.iter().for_each(|batch| writer.write(batch).unwrap());
            writer.finish().unwrap();
            Bytes::from(writer.into_inner().unwrap())
        };
        let good = encoded(&[batch(1024)]);
        assert_eq!(decode(good.clone()).unwrap().num_rows(), 1024);
        assert!(decode(encoded(&[batch(1025)])).is_err());
        assert!(decode(encoded(&[batch(1), batch(1)])).is_err());
        assert!(decode(good.slice(..good.len() - 1)).is_err());
        assert!(decode([&good[..], b"x"].concat().into()).is_err());
        assert!(decode(Bytes::new()).is_err());
        // A header that claims four gigabytes.
        assert!(decode([&EOS[..4], &[255; 4], b"tail"].concat().into()).is_err());
    }
}
