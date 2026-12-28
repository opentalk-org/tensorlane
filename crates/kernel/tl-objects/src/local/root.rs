//! Paths below the store root, opened one component at a time without following symbolic links, so a
//! link planted inside the store can never lead an operation out of it.
use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustix::fs::{AtFlags, CWD, FileType, Mode, OFlags, Stat, mkdirat, openat, statat, unlinkat};

/// Open directory. The root is shared by every operation on it.
pub(super) type Dir = Arc<OwnedFd>;

pub(super) struct Root(Dir);

impl Root {
    /// `path` itself may be or contain a symbolic link chosen by the user.
    pub fn open(path: &Path) -> io::Result<Self> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        Ok(Self(Arc::new(openat(CWD, path, flags, Mode::empty())?)))
    }

    /// Open the directory `path`, which is empty for the root and may end in `/`.
    pub fn dir(&self, path: &str) -> io::Result<Dir> {
        names(path).try_fold(self.0.clone(), |dir, name| enter(&dir, name))
    }

    pub fn create_dir(&self, path: &str) -> io::Result<Dir> {
        names(path).try_fold(self.0.clone(), |dir, name| match enter(&dir, name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match mkdirat(&dir, name, Mode::from_raw_mode(0o777)) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => enter(&dir, name),
                    Err(e) => Err(e.into()),
                }
            }
            entered => entered,
        })
    }

    pub fn open_file(&self, key: &str) -> io::Result<File> {
        let (dir, name) = split(key);
        open_at(&self.dir(dir)?, name, OFlags::RDONLY)
    }

    /// Unlink the object `key`. Returns `false` if there is none.
    pub fn remove(&self, key: &str) -> io::Result<bool> {
        let (dir, name) = split(key);
        let removed = self.dir(dir).and_then(|dir| Ok(unlinkat(&dir, name, AtFlags::empty())?));
        match removed {
            Ok(()) => Ok(true),
            Err(e) if is_absent(&e) || e.kind() == io::ErrorKind::IsADirectory => Ok(false),
            Err(e) => Err(e),
        }
    }
}

fn names(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter(|name| !name.is_empty())
}

fn enter(dir: &Dir, name: &str) -> io::Result<Dir> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    Ok(Arc::new(openat(dir, name, flags, Mode::empty())?))
}

/// Open or, with `CREATE` in `flags`, create the file `name` in `dir`.
pub(super) fn open_at(dir: &Dir, name: &str, flags: OFlags) -> io::Result<File> {
    let flags = flags | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    Ok(openat(dir, name, flags, Mode::from_raw_mode(0o666))?.into())
}

/// Metadata of `name` itself, even if it is a symbolic link.
pub(super) fn stat(dir: &Dir, name: &str) -> io::Result<Option<Stat>> {
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(stat)),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn kind(stat: &Stat) -> FileType {
    FileType::from_raw_mode(stat.st_mode)
}

pub(super) fn modified_ms(stat: &Stat) -> u64 {
    u64::try_from(stat.st_mtime)
        .map_or(0, |sec| Duration::new(sec, stat.st_mtime_nsec as u32).as_millis() as u64)
}

/// Directory and file name of a key. The directory is empty for the root.
pub(super) fn split(key: &str) -> (&str, &str) {
    key.rsplit_once('/').unwrap_or(("", key))
}

/// Every directory that contains `key`, up to and including the root.
pub(super) fn parents(key: &str) -> impl Iterator<Item = &str> {
    let parent = |path: &str| (!path.is_empty()).then(|| split(path).0.len());
    std::iter::successors(parent(key), move |&len| parent(&key[..len])).map(|len| &key[..len])
}

/// Whether an open or unlink failed because no such object exists, including below another object.
pub(super) fn is_absent(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory)
}

/// Absolute form of a path that may not exist yet, with symbolic links in its existing part resolved.
pub(super) fn resolve(path: &Path) -> io::Result<PathBuf> {
    let path = std::path::absolute(path)?;
    for existing in path.ancestors() {
        let real = match existing.canonicalize() {
            Err(e) if is_absent(&e) => continue,
            real => real?,
        };
        let missing = path.strip_prefix(existing).map_err(io::Error::other)?;
        if missing.components().any(|part| part == Component::ParentDir) {
            break;
        }
        return Ok(real.join(missing));
    }
    Err(io::Error::new(io::ErrorKind::InvalidInput, "`..` below a directory that does not exist"))
}
