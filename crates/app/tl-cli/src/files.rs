//! Small files of this account: read with a bound, replaced whole.
use std::{
    env, fs,
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use rustix::fs::OFlags;
use serde::Serialize;
use tl_core::{Error, Result, invalid, runtime};

/// A regular file of at most `limit` bytes.
pub(crate) fn read(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    // Opening a pipe that nobody writes would wait for ever.
    bounded(path, limit, OFlags::NONBLOCK)
}

/// The same for what must be the file itself, such as a credential. A link is refused.
pub(crate) fn read_private(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    bounded(path, limit, OFlags::NONBLOCK | OFlags::NOFOLLOW)
}

fn bounded(path: &Path, limit: u64, flags: OFlags) -> io::Result<Vec<u8>> {
    let file = fs::OpenOptions::new().read(true).custom_flags(flags.bits() as i32).open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "expected a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1)).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(io::Error::new(io::ErrorKind::FileTooLarge, format!("larger than {limit} bytes")));
    }
    Ok(bytes)
}

/// `~/.config/tl/<name>`, which only this account may use.
pub(crate) fn private_folder(name: &str) -> Result<PathBuf> {
    let home = env::var_os("HOME").ok_or_else(|| invalid("HOME is not set"))?;
    let dir = PathBuf::from(home).join(".config/tl").join(name);
    fs::DirBuilder::new().mode(0o700).recursive(true).create(&dir).map_err(runtime)?;
    let meta = fs::symlink_metadata(&dir).map_err(runtime)?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 || meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(Error::PermissionDenied(format!("other accounts can use ~/.config/tl/{name}")));
    }
    Ok(dir)
}

/// Replace a small private file whole, so that nobody ever reads half of it.
pub(crate) fn save(path: &Path, value: &impl Serialize) -> Result<()> {
    let part = path.with_extension(format!("{}.part", uuid::Uuid::new_v4().simple()));
    let open = fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&part);
    let mut file = open.map_err(runtime)?;
    let written = serde_json::to_writer(&mut file, value).map_err(io::Error::from);
    let done = written.and_then(|()| file.sync_all()).and_then(|()| fs::rename(&part, path));
    if done.is_err() {
        // The first error is the one to report.
        let _ = fs::remove_file(&part);
    }
    done.map_err(runtime)
}

#[test]
fn a_private_file_is_regular_small_and_no_link() {
    let dir = tempfile::tempdir().unwrap();
    let (path, link) = (dir.path().join("a.json"), dir.path().join("b.json"));
    save(&path, &"secret").unwrap();
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert_eq!(read_private(&path, 8).unwrap(), b"\"secret\"");
    assert_eq!(read(&link, 8).unwrap(), b"\"secret\"");
    assert!(read_private(&link, 8).is_err() && read(&path, 7).is_err() && read(dir.path(), 8).is_err());
}

#[test]
fn a_failed_save_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.json");
    fs::create_dir(&path).unwrap();
    assert!(save(&path, &"secret").is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}
