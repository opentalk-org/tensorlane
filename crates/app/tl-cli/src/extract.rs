//! New files below a directory that had none. Each step goes through an open directory and follows no link, so that
//! nobody can lead a file elsewhere, before or meanwhile.
use std::{
    ffi::OsStr,
    fs::File,
    os::fd::{AsFd, BorrowedFd, OwnedFd},
    path::{Component, Path},
};

use rustix::{
    fs::{CWD, Dir, Mode, OFlags, mkdirat, openat},
    io::Errno,
};
use tl_core::{Result, invalid, runtime};

const LIST: OFlags = OFlags::DIRECTORY.union(OFlags::NOFOLLOW).union(OFlags::CLOEXEC).union(OFlags::NONBLOCK);
/// A directory on the way may be one that this user cannot list, as `/home` sometimes is.
#[cfg(target_os = "linux")]
const PASS: OFlags = LIST.union(OFlags::PATH);
#[cfg(not(target_os = "linux"))]
const PASS: OFlags = LIST;

pub(crate) struct Destination(OwnedFd);

/// How messages call it. They end at the first absolute path.
pub(crate) fn name(path: &Path) -> String {
    match path.file_name() {
        _ if path.is_relative() => path.display().to_string(),
        Some(last) => last.to_string_lossy().into_owned(),
        None => "the directory".into(),
    }
}

/// The directory `name` in `at`, which `make` creates if it is missing.
fn enter(at: BorrowedFd<'_>, name: &OsStr, flags: OFlags, make: bool) -> rustix::io::Result<OwnedFd> {
    match openat(at, name, flags, Mode::empty()) {
        Err(Errno::NOENT) if make => match mkdirat(at, name, Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(Errno::EXIST) => openat(at, name, flags, Mode::empty()),
            Err(error) => Err(error),
        },
        found => found,
    }
}

impl Destination {
    /// The directory at `path`, which has to be empty. `None` if it is missing, unless `make` creates it.
    pub fn open(path: &Path, make: bool) -> Result<Option<Self>> {
        let name = name(path);
        let mut dir = None::<OwnedFd>;
        // Only the system can put a link right below `/`, as macOS does with `/tmp`. It may be on the way to somewhere
        // below it, but `..` would leave where it leads.
        let mut below = path.components().skip(2).peekable();
        let system = path.is_absolute()
            && below.peek().is_some()
            && below.all(|part| matches!(part, Component::Normal(_)));
        for (depth, part) in path.components().enumerate() {
            let flags = if system && depth == 1 { PASS.difference(OFlags::NOFOLLOW) } else { PASS };
            let at = dir.as_ref().map_or(CWD, AsFd::as_fd);
            dir = Some(match enter(at, part.as_os_str(), flags, make) {
                Ok(next) => next,
                Err(Errno::NOENT) if !make => return Ok(None),
                Err(Errno::NOTDIR | Errno::LOOP | Errno::MLINK) => {
                    return Err(invalid(format!("{name} is not a directory, or a link is on the way to it")));
                }
                Err(error) => return Err(invalid(format!("cannot open {name}: {error}"))),
            });
        }
        let dir = dir.ok_or_else(|| invalid("expected a directory"))?;
        let listed = openat(&dir, ".", LIST, Mode::empty()).and_then(Dir::new);
        for entry in listed.map_err(|error| invalid(format!("cannot list {name}: {error}")))? {
            if !matches!(entry.map_err(runtime)?.file_name().to_bytes(), b"." | b"..") {
                return Err(invalid(format!("{name} already exists and is not empty")));
            }
        }
        Ok(Some(Self(dir)))
    }

    /// A file that is not there yet. `path` has to be checked already.
    pub fn create(&self, path: &str, executable: bool) -> Result<File> {
        let failed = |error: Errno| runtime(format!("cannot write {path}: {error}"));
        let mut parts = path.split('/');
        let file = parts.next_back().unwrap_or_default();
        let mut inner = None::<OwnedFd>;
        for folder in parts {
            let at = inner.as_ref().unwrap_or(&self.0).as_fd();
            inner = Some(enter(at, folder.as_ref(), PASS, true).map_err(failed)?);
        }
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mode = Mode::from_raw_mode(if executable { 0o755 } else { 0o644 });
        openat(inner.as_ref().unwrap_or(&self.0), file, flags, mode).map(File::from).map_err(failed)
    }
}
