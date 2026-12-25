//! Keep binaries content addressed and replace the ABI-specific reference
//! only once a complete executable is available. The private root is never
//! readable by a worker. Concurrent builds of the same key share one lock.
use std::fs::{File, Permissions, create_dir_all, rename, set_permissions};
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;
use tl_core::{Digest, Hash, Result, invalid, runtime};
use tl_run::ArtifactId;

/// The node's private cache root, shared by Rust builds and Python environments.
pub(super) fn home() -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .ok_or_else(|| invalid("missing node build cache home"))?;
    Ok(home.join(".cache/tensorlane"))
}

fn location() -> Result<PathBuf> {
    Ok(home()?.join("builds"))
}

fn root() -> Result<PathBuf> {
    let dir = location()?;
    create_dir_all(&dir).map_err(runtime)?;
    dir.canonicalize().map_err(runtime)
}

fn binding(key: &Path, hash: &str) -> Hash {
    tl_core::digest("rust-build-reference", [key.file_name().unwrap().as_encoded_bytes(), hash.as_bytes()])
}

fn identity(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit())
}

pub(crate) fn audit() -> Result<tl_run::BuildCache> {
    inventory(&location()?)
}

// A diagnostic must neither populate the cache nor treat a partial scan
// as evidence that an executable has no references. Report counts only.
fn inventory(root: &Path) -> Result<tl_run::BuildCache> {
    use rustix::fs::OFlags;
    use std::os::unix::fs::OpenOptionsExt;
    let mut report = tl_run::BuildCache { complete: true, ..Default::default() };
    let entries = match std::fs::read_dir(root) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(report),
        Err(_) => return Err(runtime("cannot read build cache inventory")),
    };
    let mut files = tl_core::Map::new();
    let mut references = tl_core::Set::new();
    for (i, entry) in entries.enumerate() {
        if i >= 65536 {
            report.complete = false;
            return Ok(report);
        }
        let entry = entry.map_err(|_| runtime("cannot read build cache entry"))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !entry.file_type().map_err(runtime)?.is_file() {
            continue;
        }
        if identity(name) {
            let bytes = entry.metadata().map_err(runtime)?.len();
            files.insert(name.to_owned(), bytes);
            report.binaries += 1;
            report.bytes = report.bytes.saturating_add(bytes);
        } else if name.strip_suffix(".ref").is_some_and(identity) {
            let path = entry.path();
            let mut reference = String::new();
            let file = File::options()
                .read(true)
                .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
                .open(&path);
            if let Ok(file) = file
                && file.take(130).read_to_string(&mut reference).is_ok()
                && let Some((hash, stamp)) = reference.split_once(' ')
                && identity(hash)
                && binding(&path, hash) == stamp
            {
                references.insert(hash.to_owned());
            } else {
                report.invalid_references += 1;
            }
        }
    }
    for (hash, bytes) in files {
        if !references.remove(&hash) {
            report.orphaned += 1;
            report.orphaned_bytes = report.orphaned_bytes.saturating_add(bytes);
        }
    }
    report.missing_binaries = references.len() as u64;
    Ok(report)
}

pub(super) fn checksum(path: &Path, limit: u64, mut copy: impl Write) -> Result<Hash> {
    let mut file = File::open(path).map_err(runtime)?;
    let count = file.metadata().map_err(runtime)?.len();
    if count == 0 || count > limit {
        return Err(invalid("invalid Rust binary size"));
    }
    let mut remaining = count;
    let mut buf = [0; 65536];
    let mut state = Digest::new("rust-executable");
    while remaining > 0 {
        let n = remaining.min(buf.len() as u64) as usize;
        file.read_exact(&mut buf[..n]).map_err(runtime)?;
        state.add(&buf[..n]);
        copy.write_all(&buf[..n]).map_err(runtime)?;
        remaining -= n as u64;
    }
    if file.read(&mut buf[..1]).map_err(runtime)? != 0 {
        return Err(invalid("unstable Rust binary"));
    }
    Ok(state.finish())
}

pub(super) struct Cache {
    pub root: PathBuf,
    key: PathBuf,
    _lock: File,
}
impl Cache {
    pub fn lock(hash: Hash) -> Result<Self> {
        let root = root()?;
        let key = root.join(format!("{hash}.ref"));
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(key.with_extension("lock"))
            .map_err(runtime)?;
        lock.lock().map_err(runtime)?;
        Ok(Self { root, key, _lock: lock })
    }
    pub fn lookup(&self, limit: u64) -> Result<Option<ArtifactId>> {
        let file = match File::open(&self.key) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(runtime(e)),
        };
        let mut reference = String::new();
        file.take(130).read_to_string(&mut reference).map_err(runtime)?;
        let (hash, stamp) = reference.split_once(' ').ok_or_else(|| invalid("missing Rust build binding"))?;
        if binding(&self.key, hash) != stamp {
            return Err(invalid("Rust worker reference belongs to another build"));
        }
        if !identity(hash) {
            return Err(invalid("invalid cached binary identity"));
        }
        let path = self.root.join(hash);
        if !path.try_exists().map_err(runtime)? {
            return Ok(None);
        }
        if checksum(&path, limit, std::io::sink())? != hash {
            return Err(invalid("Rust worker binary checksum mismatch"));
        }
        Ok(Some(ArtifactId(hash.to_owned())))
    }
    pub fn install(&self, path: &Path, limit: u64) -> Result<ArtifactId> {
        let hash = checksum(path, limit, std::io::sink())?;
        let mut reference = NamedTempFile::new_in(&self.root).map_err(runtime)?;
        write!(reference, "{hash} {}", binding(&self.key, &hash)).map_err(runtime)?;
        set_permissions(path, Permissions::from_mode(0o500)).map_err(runtime)?;
        rename(path, self.root.join(&hash)).map_err(runtime)?;
        reference.persist(&self.key).map_err(runtime)?;
        Ok(ArtifactId(hash))
    }
}

pub(crate) fn executable(id: &ArtifactId, dir: &Path, limit: u64) -> Result<PathBuf> {
    let path = dir.join("operator");
    let file = File::create_new(&path).map_err(runtime)?;
    stage(&root()?, id, limit, &path, file)?;
    Ok(path)
}

fn stage(cache: &Path, id: &ArtifactId, limit: u64, path: &Path, writer: File) -> Result<()> {
    // A concurrent fork can inherit this writer until its first exec, even
    // with CLOEXEC. The lock follows the open file description, so reopening
    // read-only waits for the last writer before exec can hit ETXTBSY.
    writer.lock().map_err(runtime)?;
    let hash = checksum(&cache.join(&id.0), limit, writer)?;
    if hash != id.0 {
        return Err(invalid("Rust worker binary checksum mismatch"));
    }
    let image = File::open(path).map_err(runtime)?;
    image.lock_shared().map_err(runtime)?;
    image.set_permissions(Permissions::from_mode(0o500)).map_err(runtime)
}

#[test]
fn inherited_staging_writer_delays_execution() {
    use std::process::Command;
    use std::sync::mpsc::{RecvTimeoutError, channel};
    use std::time::Duration;

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("candidate");
    std::fs::write(&source, b"#!/bin/sh\nexit 0\n").unwrap();
    let id = ArtifactId(checksum(&source, 64, std::io::sink()).unwrap());
    rename(source, root.path().join(&id.0)).unwrap();
    let path = root.path().join("operator");
    let writer = File::create_new(&path).unwrap();
    // A dup shares the writer's file description exactly as a child of fork does.
    let inherited = writer.try_clone().unwrap();
    let (done, ready) = channel();
    std::thread::scope(|scope| {
        let copy = scope.spawn(|| {
            stage(root.path(), &id, 64, &path, writer).unwrap();
            done.send(()).unwrap();
        });
        let result = ready.recv_timeout(Duration::from_millis(100));
        drop(inherited);
        copy.join().unwrap();
        assert_eq!(result, Err(RecvTimeoutError::Timeout));
    });
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o500);
    assert!(Command::new(path).status().unwrap().success());
}

#[test]
fn replacing_a_cached_binary_fails_verification() {
    let root = tempfile::tempdir().unwrap();
    let cache = Cache {
        root: root.path().to_owned(),
        key: root.path().join("entry.ref"),
        _lock: File::create_new(root.path().join("entry.lock")).unwrap(),
    };
    let candidate = root.path().join("candidate");
    std::fs::write(&candidate, b"one").unwrap();
    let id = cache.install(&candidate, 3).unwrap();
    assert_eq!(cache.lookup(3).unwrap(), Some(id.clone()));
    std::fs::write(&candidate, b"two").unwrap();
    rename(candidate, root.path().join(id.0)).unwrap();
    let error = cache.lookup(3).expect_err("accepted substituted binary");
    assert!(error.to_string().contains("checksum mismatch"));
}

#[test]
fn replacing_a_cached_reference_fails_verification() {
    let root = tempfile::tempdir().unwrap();
    let mut cache = Cache {
        root: root.path().to_owned(),
        key: root.path().join("first.ref"),
        _lock: File::create_new(root.path().join("first.lock")).unwrap(),
    };
    let candidate = root.path().join("candidate");
    std::fs::write(&candidate, b"one").unwrap();
    let id = cache.install(&candidate, 3).unwrap();
    assert_eq!(cache.lookup(3).unwrap(), Some(id));
    let second = root.path().join("second.ref");
    std::fs::copy(&cache.key, &second).unwrap();
    cache.key = second;
    let err = cache.lookup(3).expect_err("accepted binary from another build");
    assert!(err.to_string().contains("another build"));
}

#[test]
fn build_diagnostics_count_only_unreferenced_binaries() {
    let root = tempfile::tempdir().unwrap();
    let save = |name: &str, hash: &str| {
        let path = root.path().join(format!("{name}.ref"));
        std::fs::write(&path, format!("{hash} {}", binding(&path, hash))).unwrap();
    };
    let live = "1".repeat(64);
    let stale = "2".repeat(64);
    let missing = "3".repeat(64);
    save(&live, &live);
    save(&missing, &missing);
    std::fs::write(root.path().join(&live), b"live").unwrap();
    std::fs::write(root.path().join(&stale), b"unused").unwrap();
    std::fs::write(root.path().join(format!("{stale}.ref")), b"broken").unwrap();
    let r = inventory(root.path()).unwrap();
    assert!(r.complete);
    assert_eq!((r.binaries, r.bytes, r.orphaned, r.orphaned_bytes), (2, 10, 1, 6));
    assert_eq!((r.invalid_references, r.missing_binaries), (1, 1));
    assert!(root.path().join(stale).exists());
}
