//! Batches in anonymous files that nobody can change any more, so mapping them is safe.
use super::{FRAME, encode};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use bytes::Bytes;
use memmap2::Mmap;
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, fcntl_get_seals, memfd_create};
use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
use std::fs::File;
use std::io::{BufWriter, Error, IoSlice, Result};
use std::mem::MaybeUninit;
use std::os::{
    fd::{AsFd, OwnedFd},
    unix::net::UnixStream,
};

fn seals() -> SealFlags {
    SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW | SealFlags::SEAL
}

pub fn open(fd: OwnedFd) -> Result<Buffer> {
    if !fcntl_get_seals(&fd)?.contains(seals()) {
        return Err(Error::other("expected bounded sealed descriptor"));
    }
    let file = File::from(fd);
    if !(1..=FRAME as u64).contains(&file.metadata()?.len()) {
        return Err(Error::other("invalid worker input size"));
    }
    Ok(Buffer::from(Bytes::from_owner(Mmap::map_if_safe(&file)?)))
}

pub fn send(socket: &UnixStream, batch: &RecordBatch) -> Result<()> {
    let file = File::from(memfd_create("tl-output", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING)?);
    // Arrow writes each message piece separately: buffer them so a frame
    // reaches its descriptor in one write.
    encode(BufWriter::with_capacity(1 << 16, &file), batch)?;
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
