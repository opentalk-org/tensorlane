//! The slab directory of one store, opened without following symbolic links, so a link planted in the
//! cache can never lead a read, write or trim out of it.
use std::fs::{self, File};
use std::io;
use std::os::fd::OwnedFd;
use std::path::Path;

use rustix::fs::{CWD, FlockOperation, Mode, OFlags, flock, mkdirat, openat};
use rustix::io::Errno;

pub(super) struct StoreDir(OwnedFd);

impl StoreDir {
    /// `root` itself may be or contain a symbolic link chosen by the user.
    pub fn open(root: &Path, store_id: &str) -> io::Result<Self> {
        fs::create_dir_all(root)?;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        let root = openat(CWD, root, flags, Mode::empty())?;
        let enter = || openat(&root, store_id, flags | OFlags::NOFOLLOW, Mode::empty());
        let dir = match enter() {
            Err(Errno::NOENT) => match mkdirat(&root, store_id, Mode::from_raw_mode(0o777)) {
                Ok(()) | Err(Errno::EXIST) => enter(),
                Err(e) => Err(e),
            },
            entered => entered,
        };
        Ok(Self(dir?))
    }

    /// The writer lock, or `None` if another process holds it or this one may not write here.
    pub fn lock(&self) -> io::Result<Option<File>> {
        let lock = match self.file("writer.lock", OFlags::RDWR | OFlags::CREATE) {
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem
                ) =>
            {
                return Ok(None);
            }
            opened => opened?,
        };
        match flock(&lock, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Some(lock)),
            Err(Errno::WOULDBLOCK) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Open a regular file. `NONBLOCK` keeps a planted pipe from hanging the open.
    pub fn file(&self, name: &str, flags: OFlags) -> io::Result<File> {
        let flags = flags | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        let file = File::from(openat(&self.0, name, flags, Mode::from_raw_mode(0o666))?);
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{name} is not a regular file")));
        }
        Ok(file)
    }
}
