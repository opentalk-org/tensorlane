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

fn root() -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .ok_or_else(|| invalid("missing Rust build cache home"))?;
    let dir = home.join(".cache/tensorlane/builds");
    create_dir_all(&dir).map_err(runtime)?;
    dir.canonicalize().map_err(runtime)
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
    fn binding(&self, hash: &str) -> Hash {
        tl_core::digest(
            "rust-build-reference",
            [self.key.file_name().unwrap().as_encoded_bytes(), hash.as_bytes()],
        )
    }
    pub fn lookup(&self, limit: u64) -> Result<Option<ArtifactId>> {
        let file = match File::open(&self.key) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(runtime(e)),
        };
        let mut reference = String::new();
        file.take(130).read_to_string(&mut reference).map_err(runtime)?;
        let (hash, binding) =
            reference.split_once(' ').ok_or_else(|| invalid("missing Rust build binding"))?;
        if self.binding(hash) != binding {
            return Err(invalid("Rust worker reference belongs to another build"));
        }
        if hash.len() != 64 || !hash.bytes().all(|c| c.is_ascii_hexdigit()) {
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
        write!(reference, "{hash} {}", self.binding(&hash)).map_err(runtime)?;
        set_permissions(path, Permissions::from_mode(0o500)).map_err(runtime)?;
        rename(path, self.root.join(&hash)).map_err(runtime)?;
        reference.persist(&self.key).map_err(runtime)?;
        Ok(ArtifactId(hash))
    }
}

pub(crate) fn executable(id: &ArtifactId, dir: &Path, limit: u64) -> Result<PathBuf> {
    let path = dir.join("operator");
    let file = File::create_new(&path).map_err(runtime)?;
    let hash = checksum(&root()?.join(&id.0), limit, file)?;
    if hash != id.0 {
        return Err(invalid("Rust worker binary checksum mismatch"));
    }
    set_permissions(&path, Permissions::from_mode(0o500)).map_err(runtime)?;
    Ok(path)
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
