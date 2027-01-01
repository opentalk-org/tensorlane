//! Open files through `/proc/self/fd`, whose links name what is open and not what a path leads to now.
use std::{
    ffi::OsStr,
    fs::{self, File, Metadata},
    io::{self, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;
use tl_core::{Result, invalid, runtime};

use crate::git::git;

fn link(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// A path to the open `dir`, whatever happens to its name `_path` meanwhile.
pub fn anchored(dir: &File, _path: &Path) -> PathBuf {
    link(dir)
}

/// Whether `dir` is still at `relative` below `root`, with no link on the way.
pub fn is_at(dir: &File, root: &Path, relative: &Path) -> Result<bool> {
    Ok(link(dir).canonicalize().map_err(runtime)? == root.join(relative))
}

/// Create an empty repository in the empty `dir`.
pub fn create_repository(dir: &File, path: &Path, args: &[&str]) -> Result<()> {
    git(&anchored(dir, path), args).map(drop)
}

/// The directory `name` in `dir`, which is created if it is missing.
pub fn enter(dir: &File, name: &OsStr) -> Result<File> {
    let path = link(dir).join(name);
    if !path.try_exists().map_err(runtime)?
        && let Err(e) = fs::create_dir(&path)
        && e.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(runtime(e));
    }
    if !path.symlink_metadata().map_err(runtime)?.is_dir() {
        return Err(invalid("refusing linked or invalid output directory"));
    }
    File::open(path).map_err(runtime)
}

/// Open `relative` below `root`. Only `is_source` tells whether a link was on the way.
pub fn open_source(root: &Path, relative: &Path) -> io::Result<File> {
    File::open(root.join(relative))
}

pub fn is_source(file: &File, full: &Path) -> bool {
    fs::read_link(link(file)).is_ok_and(|path| path == full)
}

/// Paths under which another process finds the open `files`, for as long as they stay open.
pub fn lend(files: &[File]) -> Result<((), Vec<PathBuf>)> {
    let path = |file: &File| format!("/proc/{}/fd/{}", std::process::id(), file.as_raw_fd()).into();
    Ok(((), files.iter().map(path).collect()))
}

/// What `name` in `dir` is, without following it.
pub fn inspect(dir: &File, name: &OsStr) -> io::Result<Metadata> {
    link(dir).join(name).symlink_metadata()
}

/// A file in `dir` without its final name. Dropping it removes it.
pub struct Scratch(NamedTempFile);

impl Scratch {
    pub fn new(dir: &File) -> io::Result<Self> {
        NamedTempFile::new_in(link(dir)).map(Self)
    }

    pub fn file(&self) -> &File {
        self.0.as_file()
    }

    pub fn write(&mut self, data: &[u8]) -> io::Result<()> {
        self.0.write_all(data)
    }

    /// Take the place of `name` in `dir`, the directory of this file.
    pub fn replace(self, dir: &File, name: &OsStr) -> io::Result<()> {
        self.0.persist(link(dir).join(name)).map(drop).map_err(|e| e.error)
    }

    /// Become `name` in `dir`, which must not exist yet.
    pub fn create(self, dir: &File, name: &OsStr) -> io::Result<()> {
        self.0.persist_noclobber(link(dir).join(name)).map(drop).map_err(|e| e.error)
    }
}
