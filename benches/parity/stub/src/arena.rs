//! Object bodies in one unlinked, sparse temporary file mapped once. They
//! live in page cache the kernel writes back and reclaims, never in anonymous
//! memory. A point's trials store many GiB, and anonymous memory got the stub
//! killed by the host's OOM daemon (earlyoom sends SIGTERM below 15% free).
use bytes::Bytes;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

/// Address space reserved for the file; only written bytes use disk.
const RESERVE: u64 = 1 << 40;
const PAGE: u64 = 4096;

pub struct Arena {
    file: std::fs::File,
    map: Arc<memmap2::Mmap>,
    end: Mutex<u64>,
}

/// A body: a slice of the mapping, which stays alive while any body does.
struct Body {
    map: Arc<memmap2::Mmap>,
    start: usize,
    len: usize,
}

impl AsRef<[u8]> for Body {
    fn as_ref(&self) -> &[u8] {
        &self.map[self.start..self.start + self.len]
    }
}

impl Arena {
    pub fn new() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!("parity-stub-{}-{:x}", std::process::id(), rand_suffix()));
        let file = std::fs::File::options().read(true).write(true).create_new(true).open(&path)?;
        std::fs::remove_file(&path)?;
        file.set_len(RESERVE)?;
        // SAFETY: the file is private (unlinked), never truncated, and each
        // range is written once, before any body that maps it exists.
        let map = unsafe { memmap2::MmapOptions::new().len(RESERVE as usize).map(&file)? };
        Ok(Self { file, map: Arc::new(map), end: Mutex::new(0) })
    }

    /// Copies `pieces` (`len` bytes in all) into the file and maps them.
    pub fn keep<'a>(&self, pieces: impl Iterator<Item = &'a [u8]>, len: usize) -> io::Result<Bytes> {
        let start = {
            let mut end = self.end.lock().unwrap();
            let start = *end;
            if start + len as u64 > RESERVE {
                return Err(io::Error::other("stub arena full"));
            }
            *end = (start + len as u64).next_multiple_of(PAGE);
            start
        };
        let mut at = start;
        for piece in pieces {
            self.file.write_all_at(piece, at)?;
            at += piece.len() as u64;
        }
        if at != start + len as u64 {
            return Err(io::Error::other("body length changed"));
        }
        Ok(Bytes::from_owner(Body { map: self.map.clone(), start: start as usize, len }))
    }
}

fn rand_suffix() -> u128 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos())
}
