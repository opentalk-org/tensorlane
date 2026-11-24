//! One-off shared-memory segments: a frame body that finds no room in its connection's
//! arena is written into a segment under `/dev/shm`, and only its name crosses the socket.
//! The receiver reads the segment into its own memory and unlinks it.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_buffer::Buffer;
use fg_core::{Error, Result};
use memmap2::MmapMut;

/// Bodies at least this large go through shared memory; smaller ones stay inline.
pub const SHM_MIN_BYTES: usize = 64 << 10;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Where segments live. Test settings may point it elsewhere.
pub fn shm_dir() -> PathBuf {
    std::env::var_os("FG_SHM_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/dev/shm"))
}

/// Whether this process can create segments.
pub fn available(dir: &Path) -> bool {
    let probe = dir.join(format!("fg-probe-{}", std::process::id()));
    let ok = File::create(&probe).is_ok();
    let _ = std::fs::remove_file(&probe);
    ok
}

/// Write `bytes` into a new segment; returns its name (a file name under `shm_dir()`).
/// The receiver unlinks it once mapped.
pub fn write_segment(dir: &Path, bytes: &[u8]) -> Result<String> {
    let name = format!(
        "fg-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let path = dir.join(&name);
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    if bytes.len() < (1 << 20) {
        f.write_all(bytes)?;
        return Ok(name);
    }
    f.set_len(bytes.len() as u64)?;
    // SAFETY: the file was just created by this process with `create_new` and nobody else
    // knows its name yet, so no other mapping or writer can alias the region while it is
    // filled.
    let mut map = unsafe { MmapMut::map_mut(&f)? };
    map.copy_from_slice(bytes);
    map.flush_async()?;
    Ok(name)
}

/// Read a segment named by its writer and unlink it. The bytes are copied out: a segment
/// is the overflow of a full arena, and the pages it holds count against its writer's
/// memory limit for as long as they are mapped.
pub fn read_segment(dir: &Path, name: &str, len: usize) -> Result<Buffer> {
    if name.contains('/') || !name.starts_with("fg-") {
        return Err(Error::Protocol(format!("bad segment name {name:?}")));
    }
    let path = dir.join(name);
    let mut f = File::open(&path)?;
    let _ = std::fs::remove_file(&path);
    // Arrow reads its buffers in place: they must be 64-byte aligned, as a mapping is.
    let mut bytes = arrow_buffer::MutableBuffer::from_len_zeroed(len);
    std::io::Read::read_exact(&mut f, bytes.as_slice_mut()).map_err(|e| {
        Error::Protocol(format!("segment {name} holds fewer than {len} bytes: {e}"))
    })?;
    Ok(bytes.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_round_trip_and_unlink() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        assert!(available(d));
        for size in [10usize, 3_000_000] {
            let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let name = write_segment(d, &data).unwrap();
            assert!(d.join(&name).exists());
            let buf = read_segment(d, &name, data.len()).unwrap();
            assert!(!d.join(&name).exists(), "receiver unlinks");
            assert_eq!(buf.as_slice(), &data[..]);
        }
        assert!(read_segment(d, "../etc/passwd", 1).is_err());
        assert_eq!(std::fs::read_dir(d).unwrap().count(), 0);
    }
}
