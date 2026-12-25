//! Unix pathname sockets retain the same owner directory and on-disk name
//! even when the absolute pathname cannot fit in sockaddr_un.
use rustix::fs::{Mode, OFlags, open};
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use tl_core::{Result, runtime};

pub struct HostSocket {
    name: PathBuf,
    _directory: Option<OwnedFd>,
}

impl HostSocket {
    /// Keep a long store directory open for the entire socket operation.
    /// This also anchors shutdown cleanup if an ancestor directory moves.
    pub fn new(root: &Path) -> Result<Self> {
        Self::named(root, "host.sock")
    }

    /// Another socket of the same owner, such as its HTTP API.
    pub fn named(root: &Path, socket: &str) -> Result<Self> {
        let name = root.join(socket);
        // Linux sun_path includes the terminating NUL. Measure the
        // pathname in bytes. Short paths need no extra syscall.
        if name.as_os_str().len() < 108 {
            return Ok(Self { name, _directory: None });
        }
        let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let dir = open(root, flags, Mode::empty()).map_err(runtime)?;
        let name = PathBuf::from(format!("/proc/self/fd/{}/{socket}", dir.as_raw_fd()));
        Ok(Self { name, _directory: Some(dir) })
    }
}
impl AsRef<Path> for HostSocket {
    fn as_ref(&self) -> &Path {
        &self.name
    }
}
