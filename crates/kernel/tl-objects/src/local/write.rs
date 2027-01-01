//! Staged writes, per-key locks and the fsync order that publication relies on.
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use futures_util::StreamExt;
use rustix::fs::{AtFlags, FileType, FlockOperation, OFlags, flock, linkat, renameat, unlinkat};
use tl_core::{Result, raw_hash, runtime};
use tl_types::CasToken;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use super::list::names;
use super::root::{Dir, is_absent, modified_ms, open_at, parents, split, stat};
use super::{Disk, HASH_LIMIT, LocalObjects, content_token, hex, io_error, large_token, unix_ms};
use crate::ByteStream;
use crate::keys::check_key;

/// Changes allowed to await a sync, which bounds the sets and the pause at a commit.
const MAX_UNSYNCED: usize = 1024;
/// Age after which a staged file belongs to a crashed writer. Live writers keep touching theirs.
const ABANDONED: Duration = Duration::from_secs(24 * 3600);

/// Changes that a crash could still undo.
#[derive(Default)]
pub(super) struct Unsynced {
    /// Keys of payload files renamed into place.
    files: BTreeSet<String>,
    /// Directories that lost a file.
    dirs: BTreeSet<String>,
}

/// A file under `.staging/`, removed on drop unless it was renamed into place.
pub(super) struct Staged {
    dir: Dir,
    name: String,
    file: File,
    placed: bool,
}

impl Staged {
    /// Token of the placed file. Renaming changed the change time, so a large file is examined again.
    fn token(&self, data: Option<&[u8]>) -> io::Result<CasToken> {
        match data.filter(|data| data.len() as u64 <= HASH_LIMIT) {
            Some(data) => Ok(content_token(data)),
            None => Ok(large_token(&self.file.metadata()?)),
        }
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.placed {
            // The sweep at the next open collects it if this fails.
            let _ = unlinkat(&self.dir, &self.name, AtFlags::empty());
        }
    }
}

/// Exclusive advisory lock on one key. The file is unlinked before the lock is released.
struct KeyLock {
    path: PathBuf,
    _file: File,
}

impl Drop for KeyLock {
    fn drop(&mut self) {
        // A leftover file is an unlocked lock for the next writer.
        let _ = fs::remove_file(&self.path);
    }
}

/// Every critical section leaves its data valid, so a panic elsewhere cannot corrupt it.
fn guard<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What was deleted since leaves nothing to make durable.
fn unless_absent(result: io::Result<()>) -> io::Result<()> {
    result.or_else(|e| if is_absent(&e) { Ok(()) } else { Err(e) })
}

impl Disk {
    fn staging(&self) -> io::Result<&Dir> {
        self.staging
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "these files are read-only"))
    }

    fn stage(&self) -> io::Result<Staged> {
        let (dir, name) = (self.staging()?.clone(), Uuid::new_v4().to_string());
        let file = open_at(&dir, &name, OFlags::RDWR | OFlags::CREATE | OFlags::EXCL)?;
        Ok(Staged { dir, name, file, placed: false })
    }

    /// Atomically give the staged bytes their key.
    fn place(&self, staged: &mut Staged, key: &str) -> io::Result<()> {
        let (dir, name) = split(key);
        renameat(&staged.dir, &staged.name, &self.root.create_dir(dir)?, name)?;
        staged.placed = true;
        Ok(())
    }

    pub(super) fn put(&self, key: &str, data: &[u8]) -> Result<CasToken> {
        let staged = self.stage().and_then(|mut staged| {
            staged.file.write_all(data)?;
            Ok(staged)
        });
        self.finish(staged.map_err(|e| io_error(key, e))?, key, Some(data))
    }

    /// Place a payload and leave its fsync to the next commit. `data` is absent for a large stream.
    pub(super) fn finish(&self, mut staged: Staged, key: &str, data: Option<&[u8]>) -> Result<CasToken> {
        self.place(&mut staged, key).map_err(|e| io_error(key, e))?;
        self.defer(|unsynced| unsynced.files.insert(key.to_owned()))?;
        staged.token(data).map_err(|e| io_error(key, e))
    }

    /// Place a large payload like `finish`, unless there is an object already.
    pub(super) fn create(&self, mut staged: Staged, key: &str) -> Result<Option<CasToken>> {
        // A conditional write that found nothing here must not replace this, so it has to wait.
        let _lock = self.lock(key)?;
        let link = || {
            let (dir, name) = split(key);
            // Unlike a rename, a link never replaces a file, not even one that a plain `put` just placed.
            match linkat(&staged.dir, &staged.name, &self.root.create_dir(dir)?, name, AtFlags::empty()) {
                Err(rustix::io::Errno::EXIST) => return Ok(false),
                linked => linked?,
            }
            unlinkat(&staged.dir, &staged.name, AtFlags::empty())?;
            Ok(true)
        };
        staged.placed = link().map_err(|e| io_error(key, e))?;
        if !staged.placed {
            return Ok(None);
        }
        self.defer(|unsynced| unsynced.files.insert(key.to_owned()))?;
        staged.token(None).map(Some).map_err(|e| io_error(key, e))
    }

    fn defer(&self, change: impl FnOnce(&mut Unsynced) -> bool) -> Result<()> {
        let waiting = {
            let mut unsynced = guard(&self.unsynced);
            change(&mut unsynced);
            unsynced.files.len() + unsynced.dirs.len()
        };
        if waiting >= MAX_UNSYNCED { self.sync() } else { Ok(()) }
    }

    /// Conditional write: replace exactly the version `expected`, or create the key if `None`.
    pub(super) fn put_if(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        data: &[u8],
    ) -> Result<Option<CasToken>> {
        check_key(key)?;
        self.sync()?;
        let _lock = self.lock(key)?;
        let current = self.find(key)?.map(|mut object| object.token()).transpose();
        if current.map_err(|e| io_error(key, e))?.map(|(token, _)| token).as_ref() != expected {
            return Ok(None);
        }
        let write = || {
            let mut staged = self.stage()?;
            staged.file.write_all(data)?;
            staged.file.sync_all()?;
            self.place(&mut staged, key)?;
            self.fsync_dirs(parents(key))?;
            staged.token(Some(data))
        };
        write().map(Some).map_err(|e| io_error(key, e))
    }

    pub(super) fn sync(&self) -> Result<()> {
        let _turn = guard(&self.syncing);
        let Unsynced { files, dirs } = std::mem::take(&mut *guard(&self.unsynced));
        let fsync = |key: &String| unless_absent(self.root.open_file(key).and_then(|file| file.sync_all()));
        let changed: BTreeSet<&str> =
            files.iter().flat_map(|key| parents(key)).chain(dirs.iter().map(String::as_str)).collect();
        files.iter().try_for_each(fsync).and_then(|()| self.fsync_dirs(changed)).map_err(|e| {
            let mut unsynced = guard(&self.unsynced);
            unsynced.files.extend(files);
            unsynced.dirs.extend(dirs);
            io_error("sync payloads", e)
        })
    }

    fn fsync_dirs<'a>(&self, dirs: impl IntoIterator<Item = &'a str>) -> io::Result<()> {
        let fsync = |dir| self.root.dir(dir).and_then(|dir| Ok(rustix::fs::fsync(&dir)?));
        dirs.into_iter().try_for_each(|dir| unless_absent(fsync(dir)))
    }

    fn lock(&self, key: &str) -> Result<KeyLock> {
        self.staging().map_err(|e| io_error(key, e))?;
        let path = self.lock_dir.join(format!("{}.lock", hex(&raw_hash(key.as_bytes()))));
        let acquire = || loop {
            let file = OpenOptions::new().create(true).truncate(false).write(true).open(&path)?;
            while let Err(e) = flock(&file, FlockOperation::LockExclusive) {
                if e != rustix::io::Errno::INTR {
                    return Err(e.into());
                }
            }
            // The previous holder unlinked the file it locked. Only the file at `path` excludes others.
            let held = file.metadata()?;
            match fs::metadata(&path) {
                Ok(named) if (named.dev(), named.ino()) == (held.dev(), held.ino()) => return Ok(file),
                Ok(_) => {}
                Err(e) if is_absent(&e) => {}
                Err(e) => return Err(e),
            }
        };
        let file = acquire().map_err(|e: io::Error| io_error(&format!("lock {key}"), e))?;
        Ok(KeyLock { path, _file: file })
    }

    pub(super) fn delete(&self, keys: &[String]) -> Result<u64> {
        keys.iter().try_for_each(|key| check_key(key))?;
        for key in keys {
            // Order the delete against a conditional write that already compared its token.
            let _lock = self.lock(key)?;
            if self.root.remove(key).map_err(|e| io_error(key, e))? {
                self.defer(|unsynced| unsynced.dirs.insert(split(key).0.to_owned()))?;
            }
        }
        Ok(keys.len() as u64)
    }

    pub(super) fn sweep_staging(&self) -> io::Result<()> {
        let oldest = unix_ms(SystemTime::now()).saturating_sub(ABANDONED.as_millis() as u64);
        let staging = self.staging()?;
        for (name, kind) in names(staging)? {
            if kind == FileType::RegularFile
                && stat(staging, &name)?.is_some_and(|meta| modified_ms(&meta) < oldest)
            {
                unless_absent(unlinkat(staging, &name, AtFlags::empty()).map_err(Into::into))?;
            }
        }
        Ok(())
    }
}

impl LocalObjects {
    /// Stream more than `HASH_LIMIT` bytes to disk. Nobody sees them before they are placed.
    pub(super) async fn stage_stream(&self, key: &str, len: u64, mut stream: ByteStream) -> Result<Staged> {
        let staged = self.blocking(|disk| disk.stage().map_err(|e| io_error("staging", e))).await?;
        let clone = staged.file.try_clone().map_err(|e| io_error(key, e))?;
        let mut file = tokio::fs::File::from_std(clone);
        let mut written = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            written += chunk.len() as u64;
            if written > len {
                break;
            }
            file.write_all(&chunk).await.map_err(|e| io_error(key, e))?;
        }
        if written != len {
            return Err(runtime(format!("{key}: stream length differs from the declared {len} bytes")));
        }
        file.flush().await.map_err(|e| io_error(key, e))?;
        Ok(staged)
    }
}
