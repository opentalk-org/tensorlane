//! The unix carrier: FGP frames over a unix socket, with message bodies inline or in memfd arenas.
//!
//! A connection starts with one hello each way, the acceptor's first. A hello is one byte naming
//! the body mode; in arena mode the sender's arena fd rides along (SCM_RIGHTS). The dialer takes
//! the acceptor's mode. Each side writes its outgoing bodies into its own arena and sends `Ref`s,
//! and the peer maps that arena read-only and decodes in place. Once the reader has dropped every
//! buffer of a `Ref`, it sends a `Release` frame for it, which frees the range. Ranges are 64-byte
//! aligned, freed in any order, and each takes the lowest gap that fits: a memfd page once written
//! stays resident in both processes, so the pages touched stay near the peak of live bytes rather
//! than the bytes passed through. A full arena makes the writer wait until a release, or until the
//! peer is gone.
//! Hand-written over libc: no crate in the workspace passes fds or maps a memfd.

use crate::stream::{Event, Inlet};
use crate::{Carrier, Faults, Link, Out, Writer, lost, read_frame};
use arrow_buffer::Buffer;
use fg_model::wire::{Body, Encoded, Frame, Msg};
use fg_model::{Error, Result};
use std::collections::BTreeMap;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::{convert::Infallible, io, panic::AssertUnwindSafe, ptr::NonNull};
use tokio::io::{AsyncRead, Interest};
use tokio::net::UnixStream;
use tokio::sync::{Notify, mpsc::UnboundedSender};

/// Arena bytes per side: the link credit, so credit, not the arena, bounds a reader that keeps up.
const ARENA: u64 = crate::LINK_CREDIT;
const ALIGN: u64 = 64;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Mode {
    Inline = 1,
    Arena = 2,
}

impl Mode {
    pub(crate) fn of(carrier: &Carrier) -> Result<Mode> {
        match carrier {
            Carrier::Unix => Ok(Mode::Inline),
            Carrier::Memfd => Ok(Mode::Arena),
            Carrier::Mem(_) | Carrier::Tcp(_) => {
                Err(Error::Invalid("a socket needs a socket carrier".into()))
            }
        }
    }
}

pub(crate) async fn accept(socket: UnixStream, mode: Mode) -> Result<Link> {
    let arena = send_hello(&socket, mode).await?;
    let (_, theirs) = recv_hello(&socket).await?;
    Ok(start(socket, arena, theirs, 0))
}

pub(crate) async fn dial(socket: UnixStream) -> Result<Link> {
    let (mode, theirs) = recv_hello(&socket).await?;
    let arena = send_hello(&socket, mode).await?;
    Ok(start(socket, arena, theirs, 1))
}

fn start(socket: UnixStream, arena: Option<Arena>, theirs: Option<Arc<Mapped>>, side: u64) -> Link {
    let (r, w) = socket.into_split();
    let arena = arena.map(Arc::new);
    let writer = Writer::new(Box::new(w), arena.clone());
    let (link, inlet) = Link::new(Out::Socket(writer), side, Faults::default());
    tokio::spawn(async move {
        let Err(e) = read(r, &inlet, arena.as_deref(), theirs).await;
        arena.inspect(|a| a.close());
        inlet.lost(&e.to_string());
    });
    link
}

/// Delivers frames until the socket ends or sends a bad frame.
pub(crate) async fn read(
    mut r: impl AsyncRead + Unpin,
    inlet: &Inlet,
    mine: Option<&Arena>,
    theirs: Option<Arc<Mapped>>,
) -> Result<Infallible> {
    loop {
        let frame = read_frame(&mut r).await?;
        if let Some(event) = event(frame, mine, theirs.as_ref(), inlet)? {
            inlet.deliver(event).await;
        }
    }
}

/// A frame as a link event; a release frees its range instead.
fn event(
    frame: Frame,
    mine: Option<&Arena>,
    theirs: Option<&Arc<Mapped>>,
    inlet: &Inlet,
) -> Result<Option<Event>> {
    let corrupt = || Error::Corrupt("arena ref without an arena".into());
    let (stream, seq, body) = match frame {
        Frame::Data { stream, seq, body } => (stream, seq, body),
        Frame::Release { offset } => {
            mine.ok_or_else(corrupt)?.free(offset);
            return Ok(None);
        }
        frame => return Ok(Some(Event::Frame(frame))),
    };
    let (cost, buf) = match body {
        Body::Ref { offset, len } => {
            let theirs = theirs.ok_or_else(corrupt)?;
            (len, theirs.lease(offset, len, inlet.ctl().clone())?)
        }
        Body::Inline(b) => {
            crate::copied(b.len());
            (b.len() as u64, b)
        }
    };
    Ok(Some(Event::Msg(stream, seq, Msg::decode(buf)?, cost)))
}

/// Sends this side's hello, with a new arena in arena mode.
/// Without shared memory (`memfd_create` refused, as in some sandboxes) this side sends its bodies
/// inline: each direction picks its own mode.
async fn send_hello(socket: &UnixStream, mode: Mode) -> Result<Option<Arena>> {
    let arena = (mode == Mode::Arena).then(|| Arena::new(ARENA).ok()).flatten();
    let (mode, fd) = match &arena {
        Some(a) => (Mode::Arena, Some(a.map.fd.as_raw_fd())),
        None => (Mode::Inline, None),
    };
    let send = || hello_out(socket.as_raw_fd(), mode as u8, fd);
    let sent = socket.async_io(Interest::WRITABLE, send).await;
    sent.map_err(lost)?;
    Ok(arena)
}

/// The peer's mode, and its arena in arena mode.
async fn recv_hello(socket: &UnixStream) -> Result<(Mode, Option<Arc<Mapped>>)> {
    let recv = || hello_in(socket.as_raw_fd());
    let hello = socket.async_io(Interest::READABLE, recv).await;
    match hello.map_err(lost)? {
        (1, None) => Ok((Mode::Inline, None)),
        (2, Some(fd)) => Ok((Mode::Arena, Some(Mapped::new(fd)?))),
        (mode, _) => Err(Error::Corrupt(format!("link hello {mode}"))),
    }
}

/// Room for one fd's control message, aligned for `cmsghdr`.
type Control = [u64; 3];

/// A header for one byte, with room for one fd's control message.
fn header(iov: &mut libc::iovec, control: &mut Control) -> libc::msghdr {
    // SAFETY: msghdr is plain data; the caller keeps every pointer in it alive while it is used.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    (msg.msg_iov, msg.msg_iovlen) = (iov, 1);
    (msg.msg_control, msg.msg_controllen) = (control.as_mut_ptr().cast(), size_of::<Control>());
    msg
}

fn hello_out(socket: RawFd, mode: u8, fd: Option<RawFd>) -> io::Result<()> {
    let (mut byte, mut control) = ([mode], Control::default());
    let mut iov = libc::iovec { iov_base: byte.as_mut_ptr().cast(), iov_len: 1 };
    let mut msg = header(&mut iov, &mut control);
    msg.msg_controllen = 0;
    if let Some(fd) = fd {
        msg.msg_controllen = size_of::<Control>();
        // SAFETY: the control buffer holds one cmsghdr with one fd.
        unsafe {
            let c = libc::CMSG_FIRSTHDR(&msg);
            ((*c).cmsg_level, (*c).cmsg_type) = (libc::SOL_SOCKET, libc::SCM_RIGHTS);
            (*c).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as usize;
            libc::CMSG_DATA(c).cast::<RawFd>().write_unaligned(fd);
        }
    }
    // SAFETY: `msg` points at buffers that live to the end.
    sys(unsafe { libc::sendmsg(socket, &msg, libc::MSG_NOSIGNAL) }).map(drop)
}

fn hello_in(socket: RawFd) -> io::Result<(u8, Option<OwnedFd>)> {
    let (mut byte, mut control) = ([0u8], Control::default());
    let mut iov = libc::iovec { iov_base: byte.as_mut_ptr().cast(), iov_len: 1 };
    let mut msg = header(&mut iov, &mut control);
    // SAFETY: the kernel fills at most the buffers in `msg`, which live to the end.
    if sys(unsafe { libc::recvmsg(socket, &mut msg, libc::MSG_CMSG_CLOEXEC) })? == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    // SAFETY: a non-null header is an SCM_RIGHTS message that recvmsg wrote, carrying one fd.
    let fd = unsafe {
        let c = libc::CMSG_FIRSTHDR(&msg);
        let fd = (!c.is_null() && (*c).cmsg_type == libc::SCM_RIGHTS)
            .then(|| libc::CMSG_DATA(c).cast::<RawFd>().read_unaligned());
        fd.map(|fd| OwnedFd::from_raw_fd(fd))
    };
    Ok((byte[0], fd))
}

/// A libc return value, or the OS error when it is negative.
fn sys<T: Default + PartialOrd>(ret: T) -> io::Result<T> {
    match ret < T::default() {
        true => Err(io::Error::last_os_error()),
        false => Ok(ret),
    }
}

/// A shared mapping of a memfd.
struct Map {
    ptr: NonNull<u8>,
    len: usize,
    fd: OwnedFd,
}

// SAFETY: the mapping lives until drop; writers and readers use disjoint ranges.
unsafe impl Send for Map {}
unsafe impl Sync for Map {}

impl Map {
    fn new(fd: OwnedFd, len: usize, prot: libc::c_int) -> Result<Map> {
        let (null, raw) = (std::ptr::null_mut(), fd.as_raw_fd());
        // SAFETY: a fresh shared mapping of `fd`, owned by the returned `Map`.
        let ptr = unsafe { libc::mmap(null, len, prot, libc::MAP_SHARED, raw, 0) };
        if ptr == libc::MAP_FAILED {
            return Err(lost(io::Error::last_os_error()));
        }
        let ptr = NonNull::new(ptr.cast()).expect("mmap");
        Ok(Map { ptr, len, fd })
    }
}

impl Drop for Map {
    fn drop(&mut self) {
        // SAFETY: unmaps what `new` mapped; every slice of it has been dropped.
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
    }
}

/// This side's arena for outgoing bodies.
pub(crate) struct Arena {
    map: Map,
    /// Live ranges, offset to length; `None` once the peer is gone.
    ranges: Mutex<Option<BTreeMap<u64, u64>>>,
    freed: Notify,
}

impl Arena {
    pub(crate) fn new(cap: u64) -> Result<Arena> {
        // SAFETY: memfd_create returns a new fd, which `OwnedFd` takes.
        let fd = unsafe { libc::memfd_create(c"fg-arena".as_ptr(), libc::MFD_CLOEXEC) };
        let fd = unsafe { OwnedFd::from_raw_fd(sys(fd).map_err(lost)?) };
        // SAFETY: sizes the fd we own.
        sys(unsafe { libc::ftruncate(fd.as_raw_fd(), cap as libc::off_t) }).map_err(lost)?;
        let map = Map::new(fd, cap as usize, libc::PROT_READ | libc::PROT_WRITE)?;
        let (ranges, freed) = (Mutex::new(Some(BTreeMap::new())), Notify::new());
        Ok(Arena { map, ranges, freed })
    }

    /// Whether a message of `len` bytes can go in the arena.
    pub(crate) fn fits(&self, len: usize) -> bool {
        len <= self.map.len
    }

    /// Writes the message into a free range, waiting for one, and returns its offset.
    pub(crate) async fn put(&self, e: &Encoded) -> Result<u64> {
        let len = e.len() as u64;
        loop {
            let freed = self.freed.notified();
            let at = match self.ranges.lock().unwrap().as_mut() {
                Some(live) => alloc(live, len, self.map.len as u64),
                None => return Err(lost("the peer is gone")),
            };
            if let Some(at) = at {
                // SAFETY: the range is in the mapping and no reader holds it until we send it.
                let to = unsafe { self.map.ptr.as_ptr().add(at as usize) };
                e.copy_to(unsafe { std::slice::from_raw_parts_mut(to, e.len()) });
                return Ok(at);
            }
            freed.await;
        }
    }

    /// Fails every waiting and later `put`.
    fn close(&self) {
        *self.ranges.lock().unwrap() = None;
        self.freed.notify_waiters();
    }

    pub(crate) fn free(&self, offset: u64) {
        let len = self.ranges.lock().unwrap().as_ref().and_then(|live| live.get(&offset).copied());
        if let Some(len) = len.filter(|&len| len >= (8 << 20)) {
            let (lo, hi) = (offset.next_multiple_of(4096), (offset + len) & !4095);
            #[cfg(target_os = "linux")]
            if hi > lo {
                // SAFETY: `[lo, hi)` stays reserved in `ranges` until removed below, and lies inside `map`.
                unsafe {
                    libc::fallocate(
                        self.map.fd.as_raw_fd(),
                        libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                        lo as libc::off_t,
                        (hi - lo) as libc::off_t,
                    );
                }
            }
        }
        if let Some(live) = self.ranges.lock().unwrap().as_mut() {
            live.remove(&offset);
        }
        self.freed.notify_waiters();
    }
}

/// The lowest gap of `cap` bytes outside `live` that holds `len` bytes, taken.
fn alloc(live: &mut BTreeMap<u64, u64>, len: u64, cap: u64) -> Option<u64> {
    let (len, mut at) = (len.next_multiple_of(ALIGN), 0);
    for (&start, &n) in live.iter() {
        if at + len <= start {
            break;
        }
        at = start + n;
    }
    if at + len > cap {
        return None;
    }
    live.insert(at, len);
    Some(at)
}

/// The peer's arena, mapped read-only.
pub(crate) struct Mapped(Map);

impl Mapped {
    pub(crate) fn new(fd: OwnedFd) -> Result<Arc<Mapped>> {
        // SAFETY: reads the size of an fd we own.
        let len = sys(unsafe { libc::lseek(fd.as_raw_fd(), 0, libc::SEEK_END) }).map_err(lost)?;
        Ok(Arc::new(Mapped(Map::new(fd, len as usize, libc::PROT_READ)?)))
    }

    /// The bytes of a `Ref`, without a copy; dropping the last slice of them sends the release.
    pub(crate) fn lease(
        self: &Arc<Self>,
        offset: u64,
        len: u64,
        ctl: UnboundedSender<Frame>,
    ) -> Result<Buffer> {
        if offset.saturating_add(len) > self.0.len as u64 {
            return Err(Error::Corrupt(format!("arena ref {offset}+{len}")));
        }
        // SAFETY: the range is inside the mapping, which the lease keeps alive.
        let ptr = unsafe { self.0.ptr.add(offset as usize) };
        let release = Frame::Release { offset };
        let (_map, ctl) = (self.clone(), AssertUnwindSafe(ctl));
        let lease = Lease { _map, release, ctl };
        // SAFETY: the writer leaves the range unchanged until the lease's release frees it.
        Ok(unsafe { Buffer::from_custom_allocation(ptr, len as usize, Arc::new(lease)) })
    }
}

/// Keeps a `Ref`'s range mapped, and sends its release frame on drop.
struct Lease {
    _map: Arc<Mapped>,
    release: Frame,
    ctl: AssertUnwindSafe<UnboundedSender<Frame>>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let _ = self.ctl.send(self.release.clone());
    }
}

/// The longest socket directory: a socket path holds 107 bytes (`SUN_LEN`), names under it up to 43.
pub(crate) const SHORT: usize = 64;

/// A directory for unix sockets whatever `TMPDIR`'s length: the temp dir when it is short, else
/// `/tmp/fg-<uid>`, private to this user.
pub fn socket_dir() -> Result<PathBuf> {
    socket_dir_in(&std::env::temp_dir())
}

pub(crate) fn socket_dir_in(tmp: &Path) -> Result<PathBuf> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};
    if tmp.as_os_str().len() <= SHORT {
        return Ok(tmp.to_owned());
    }
    let (uid, dir) = (unsafe { libc::getuid() }, PathBuf::from("/tmp"));
    let dir = dir.join(format!("fg-{uid}"));
    let fail = |e: &dyn std::fmt::Display| Error::Failed(format!("socket dir {}: {e}", dir.display()));
    match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(fail(&e)),
        _ => {}
    }
    let meta = std::fs::symlink_metadata(&dir).map_err(|e| fail(&e))?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(fail(&"not a directory private to this user"));
    }
    Ok(dir)
}

#[cfg(test)]
#[path = "tests/carrier_unix.rs"]
mod tests;
