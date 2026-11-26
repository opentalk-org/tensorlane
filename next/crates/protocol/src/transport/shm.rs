//! One-off shared-memory segments: a frame body that finds no room in its connection's
//! arena is written into a segment under `/dev/shm`, and only its name crosses the socket.
//! The receiver reads the segment into its own memory and unlinks it.

use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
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

/// Available bytes on the filesystem holding `dir`, via `statvfs`.
pub fn available_bytes(dir: &Path) -> Option<u64> {
    let cpath = CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is a valid NUL-terminated path and `st` is valid for writes.
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut st) } != 0 {
        return None;
    }
    Some((st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
}

/// Ensures backing storage exists for `[offset, offset + len)` so writing through an mmap
/// cannot raise `SIGBUS` when `/dev/shm` is full (e.g. Docker's 64 MiB default).
pub(crate) fn fallocate_range(f: &File, offset: u64, len: u64) -> std::io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    let off = libc::off_t::try_from(offset)
        .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
    let n = libc::off_t::try_from(len)
        .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
    // SAFETY: `f` is an open file descriptor; `posix_fallocate` returns 0 or an errno.
    let rc = unsafe { libc::posix_fallocate(f.as_raw_fd(), off, n) };
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc));
    }
    Ok(())
}

/// Whether this process can create segments.
pub fn available(dir: &Path) -> bool {
    let probe = dir.join(format!(
        "fg-probe-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let ok = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .is_ok();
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
    let write_res = (|| -> Result<()> {
        if bytes.len() < (1 << 20) {
            f.write_all(bytes)?;
            return Ok(());
        }
        fallocate_range(&f, 0, bytes.len() as u64)?;
        // SAFETY: the file was just created by this process with `create_new` and nobody else
        // knows its name yet, so no other mapping or writer can alias the region while it is
        // filled, and `fallocate_range` backed the bytes so writing cannot SIGBUS.
        let mut map = unsafe { MmapMut::map_mut(&f)? };
        map.copy_from_slice(bytes);
        map.flush_async()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        drop(f);
        let _ = std::fs::remove_file(&path);
        return Err(e);
    }
    Ok(name)
}

/// Read a segment named by its writer and unlink it. The bytes are copied out: a segment
/// is the overflow of a full arena, and the pages it holds count against its writer's
/// memory limit for as long as they are mapped.
pub fn read_segment(dir: &Path, name: &str, len: usize) -> Result<Buffer> {
    if name.contains('/') || name.contains('\0') || !name.starts_with("fg-") {
        return Err(Error::Protocol(format!("bad segment name {name:?}")));
    }
    let path = dir.join(name);
    let mut f = File::open(&path)?;
    let _ = std::fs::remove_file(&path);
    let actual = f.metadata()?.len();
    if (len as u64) > actual {
        return Err(Error::Protocol(format!(
            "segment {name} holds {actual} bytes, handle asked {len}"
        )));
    }
    // Arrow reads its buffers in place: they must be 64-byte aligned, as a mapping is.
    let mut bytes = arrow_buffer::MutableBuffer::from_len_zeroed(len);
    std::io::Read::read_exact(&mut f, bytes.as_slice_mut()).map_err(|e| {
        Error::Protocol(format!("segment {name} holds fewer than {len} bytes: {e}"))
    })?;
    Ok(bytes.into())
}
