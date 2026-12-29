//! Sealed shared memory. The seals make a mapping immutable for both processes, so reading it is safe.
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use bytes::Bytes;
use memmap2::MmapOptions;
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, fcntl_get_seals, memfd_create};
use tl_core::{Result, invalid, runtime};

use crate::payload::{PayloadRef, write_batch};

const SEALS: SealFlags =
    SealFlags::WRITE.union(SealFlags::GROW).union(SealFlags::SHRINK).union(SealFlags::SEAL);

/// Fails the write that would pass its limit, before the bytes are stored anywhere.
pub struct Bounded<W> {
    out: W,
    left: u64,
}

impl<W: Write> Bounded<W> {
    pub fn new(out: W, limit: u64) -> Self {
        Self { out, left: limit }
    }
}

impl<W: Write> Write for Bounded<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() as u64 > self.left {
            return Err(io::Error::other("the data exceeds its size limit"));
        }
        let written = self.out.write(data)?;
        self.left -= written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

/// A `memfd` that nobody can write, resize or unseal any more.
#[derive(Debug)]
pub struct SealedMemfd {
    file: File,
    len: u64,
}

impl SealedMemfd {
    /// Copy `data` into shared memory.
    pub fn new(data: &[u8]) -> Result<Self> {
        Self::create(|file| file.write_all(data).map_err(runtime))
    }

    /// The bytes of a batch or of raw bytes. Handles and pointers have no bytes to share.
    pub(super) fn from_payload(payload: &PayloadRef) -> Result<Self> {
        match payload {
            PayloadRef::Bytes(data) => Self::new(data),
            PayloadRef::Batch(batch) => Self::write(u64::MAX, |out| write_batch(out, batch)),
            _ => Err(invalid("this payload has no bytes to share")),
        }
    }

    /// Fill shared memory in many small writes. Fails before it would hold more than `limit` bytes.
    pub fn write(limit: u64, fill: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<Self> {
        Self::create(|file| {
            let mut out = Bounded::new(BufWriter::with_capacity(64 << 10, file), limit);
            fill(&mut out)?;
            out.flush().map_err(runtime)
        })
    }

    fn create(fill: impl FnOnce(&mut File) -> Result<()>) -> Result<Self> {
        let flags = MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING;
        let mut file = File::from(memfd_create("tl-mesh", flags).map_err(runtime)?);
        fill(&mut file)?;
        fcntl_add_seals(&file, SEALS).map_err(runtime)?;
        Self::from_fd(file.into())
    }

    /// Accept a descriptor from another process. It must carry every seal, or its owner could change the
    /// contents after they were checked.
    pub fn from_fd(fd: OwnedFd) -> Result<Self> {
        if !fcntl_get_seals(&fd).is_ok_and(|seals| seals.contains(SEALS)) {
            return Err(invalid("expected a fully sealed memfd"));
        }
        let file = File::from(fd);
        let len = file.metadata().map_err(runtime)?.len();
        Ok(Self { file, len })
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Map the contents without copying them. The mapping outlives this descriptor.
    pub fn map(&self) -> Result<Bytes> {
        if self.is_empty() {
            return Ok(Bytes::new());
        }
        let options = MmapOptions::new();
        let map = options.map_if_safe(&self.file).map_err(|e| runtime(std::io::Error::from(e)))?;
        Ok(Bytes::from_owner(map))
    }
}

impl AsFd for SealedMemfd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bounded_writer_stops_at_its_limit() {
        let fill =
            |out: &mut dyn Write| out.write_all(b"abc").and_then(|()| out.write_all(b"def")).map_err(runtime);
        let file = SealedMemfd::write(6, fill).unwrap();
        assert_eq!((file.len(), &file.map().unwrap()[..]), (6, &b"abcdef"[..]));
        assert!(SealedMemfd::write(5, fill).is_err());
    }
}
