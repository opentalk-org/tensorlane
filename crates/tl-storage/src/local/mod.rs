use crate::{Condition, Delete, ObjectMeta, ObjectReader, ObjectWriter, Read};
use std::fs::{File, create_dir_all, read_dir, remove_file};
use std::io::{self, Read as _, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tempfile::NamedTempFile;
use tl_core::{Error, Map, Result, digest, invalid, repo_path};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;
use xattr::FileExt;
mod parts;
pub use parts::LocalUpload;

#[derive(Default, Debug, Clone, Copy)]
pub struct Traffic {
    pub requests: u64,
    pub gets: u64,
    pub heads: u64,
    pub lists: u64,
    pub puts: u64,
    pub deletes: u64,
    pub multipart: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

struct Inner {
    staging: tempfile::TempDir,
    _lease: File,
    path: PathBuf,
    slots: Arc<Semaphore>,
    traffic: Mutex<Traffic>,
    max_bytes: usize,
}

#[derive(Clone)]
pub struct Local(Arc<Inner>);

fn io(e: io::Error) -> Error {
    if e.kind() == io::ErrorKind::NotFound {
        return Error::NotFound("object unavailable".into());
    }
    Error::Runtime(format!("object storage {e}"))
}
async fn blocking<T: Send + 'static>(
    permit: OwnedSemaphorePermit,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|_| Error::Runtime("storage task failed".into()))?
}

impl Local {
    /// The directory is private to the provider. Untrusted keys never become path components.
    /// Each active request can hold at most max_bytes of transfer buffers.
    pub fn open(path: impl AsRef<Path>, concurrency: usize, max_bytes: usize) -> Result<(Self, Delete)> {
        if concurrency == 0 || concurrency > Semaphore::MAX_PERMITS || max_bytes == 0 {
            return Err(invalid("invalid storage budget"));
        }
        create_dir_all(&path).map_err(io)?;
        let path = path.as_ref().canonicalize().map_err(io)?;
        let (staging, lease) = stage(&path)?;
        let local = Self(Arc::new(Inner {
            staging,
            _lease: lease,
            path,
            slots: Arc::new(Semaphore::new(concurrency)),
            traffic: Mutex::default(),
            max_bytes,
        }));
        Ok((local.clone(), Delete(crate::Provider::Local(local))))
    }
    pub fn traffic(&self) -> Traffic {
        *self.0.traffic.lock().unwrap()
    }
    fn count(&self, add: impl FnOnce(&mut Traffic)) {
        let mut t = self.0.traffic.lock().unwrap();
        add(&mut t);
    }
    async fn reserve(&self, add: impl FnOnce(&mut Traffic)) -> OwnedSemaphorePermit {
        let slot = self.0.slots.clone().acquire_owned().await.unwrap();
        self.count(|t| {
            t.requests += 1;
            add(t)
        });
        slot
    }
    fn check(&self, len: u64) -> Result<()> {
        if len > self.0.max_bytes as u64 {
            return Err(invalid("request exceeds transfer budget"));
        }
        Ok(())
    }
    fn path(&self, key: &str) -> Result<PathBuf> {
        Self::object(&self.0.path, key)
    }
    fn object(root: &Path, key: &str) -> Result<PathBuf> {
        if key.len() > 1024 {
            return Err(invalid("object key too long"));
        }
        Ok(root.join(digest("object-name", [repo_path(key)?])))
    }
    fn lock(&self) -> Result<File> {
        let dir = File::open(&self.0.path).map_err(io)?;
        dir.lock().map_err(io)?;
        Ok(dir)
    }
    fn metadata(file: &File) -> Result<ObjectMeta> {
        let data = file.metadata().map_err(io)?;
        let attr = |name| {
            file.get_xattr(name)
                .map_err(io)?
                .and_then(|b| String::from_utf8(b).ok())
                // The key and generation live only in extended attributes;
                // a copy that drops them (`cp -r`) leaves objects whose
                // generation cannot be fenced, so reads refuse them.
                .ok_or_else(|| {
                    invalid(format!(
                        "store inconsistent: local object lacks its {name} attribute; \
                         the store was probably copied without extended attributes \
                         (copy it with `cp -a` or `rsync -X`)"
                    ))
                })
        };
        Ok(ObjectMeta {
            key: attr("user.tl_key")?,
            etag: attr("user.tl_version")?,
            generation: None,
            size: data.len(),
            modified_s: data
                .modified()
                .map_err(io)?
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        })
    }
    fn file(&self, key: &str) -> Result<(File, ObjectMeta)> {
        Self::open_object(&self.0.path, key)
    }
    fn open_object(root: &Path, key: &str) -> Result<(File, ObjectMeta)> {
        let file = File::open(Self::object(root, key)?).map_err(io)?;
        let meta = Self::metadata(&file).map_err(|e| invalid(format!("{e} (object {key})")))?;
        if meta.key != key {
            return Err(Error::PlanStale);
        }
        Ok((file, meta))
    }

    /// Read a generation-pinned extent without opening a second writer or
    /// touching the upstream owner's staging files. The caller supplies the
    /// trusted root. No serialized grant may select a filesystem path.
    pub async fn read_generation(
        root: PathBuf,
        key: String,
        tag: String,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>> {
        tokio::task::spawn_blocking(move || {
            Self::read_object(&root, Read { key: &key, range: Some(range), if_match: Some(&tag) }, 64 << 20)
        })
        .await
        .map_err(|_| tl_core::runtime("local dependency read failed"))?
    }

    fn read_object(root: &Path, request: Read<'_>, limit: usize) -> Result<Vec<u8>> {
        // The open descriptor pins both the version attribute and its bytes across rename.
        let (mut file, meta) = Self::open_object(root, request.key)?;
        let length = request.range.as_ref().map_or(meta.size, |r| r.end.saturating_sub(r.start));
        if !request.matches(&meta, length) {
            return Err(Error::PlanStale);
        }
        if length > limit as u64 {
            return Err(invalid("request exceeds transfer budget"));
        }
        if let Some(r) = request.range {
            file.seek(SeekFrom::Start(r.start)).map_err(io)?;
        }
        let mut data = vec![0; length as usize];
        file.read_exact(&mut data).map_err(io)?;
        Ok(data)
    }
    fn install(&self, key: String, temp: NamedTempFile, condition: Condition) -> Result<ObjectMeta> {
        let path = self.path(&key)?;
        temp.as_file().set_xattr("user.tl_key", key.as_bytes()).map_err(io)?;
        temp.as_file().set_xattr("user.tl_version", Uuid::new_v4().to_string().as_bytes()).map_err(io)?;
        temp.as_file().sync_all().map_err(io)?;
        let meta = Self::metadata(temp.as_file())?;
        // Serialize the condition with rename across independently opened handles.
        let dir = self.lock()?;
        match condition {
            Condition::Absent if path.try_exists().map_err(io)? => return Err(Error::PlanStale),
            Condition::Match(tag) if self.file(&key)?.1.etag != tag => return Err(Error::PlanStale),
            _ => (),
        }
        temp.persist(path).map_err(|e| io(e.error))?;
        dir.sync_all().map_err(io)?;
        Ok(meta)
    }
}
impl ObjectReader for Local {
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.path(key)?;
        let slot = self.reserve(|t| t.heads += 1).await;
        let (this, key) = (self.clone(), key.to_owned());
        blocking(slot, move || Ok(this.file(&key)?.1)).await
    }
    async fn get(&self, request: Read<'_>) -> Result<Vec<u8>> {
        self.path(request.key)?;
        if request.if_match.is_some_and(|s| s.len() > 128) {
            return Err(Error::PlanStale);
        }
        let slot = self.reserve(|t| t.gets += 1).await;
        let (this, key, tag) = (self.clone(), request.key.to_owned(), request.if_match.map(String::from));
        let range = request.range;
        blocking(slot, move || {
            let read = Read { key: &key, range, if_match: tag.as_deref() };
            let data = Self::read_object(&this.0.path, read, this.0.max_bytes)?;
            this.count(|t| t.bytes_read += data.len() as u64);
            Ok(data)
        })
        .await
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectMeta>> {
        if !(1..=1024).contains(&limit) || prefix.len() > 1024 || after.is_some_and(|a| a.len() > 1024) {
            return Err(invalid("invalid inventory page size"));
        }
        let slot = self.reserve(|t| t.lists += 1).await;
        let (this, prefix, after) = (self.clone(), prefix.to_owned(), after.unwrap_or_default().to_owned());
        blocking(slot, move || {
            let mut page = Map::new();
            for entry in read_dir(&this.0.path).map_err(io)? {
                let entry = entry.map_err(io)?;
                if entry.file_name().len() != 64 || !entry.file_type().map_err(io)?.is_file() {
                    continue;
                }
                let file = match File::open(entry.path()) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    result => result.map_err(io)?,
                };
                let meta = Self::metadata(&file)?;
                if meta.key.starts_with(&prefix) && meta.key > after {
                    page.insert(meta.key.clone(), meta);
                    if page.len() > limit {
                        page.pop_last();
                    }
                }
            }
            Ok(page.into_values().collect())
        })
        .await
    }
}
impl ObjectWriter for Local {
    async fn put(&self, key: &str, bytes: &[u8], condition: Condition) -> Result<ObjectMeta> {
        self.path(key)?;
        self.check(bytes.len() as u64)?;
        let slot = self.reserve(|t| t.puts += 1).await;
        let (this, key, bytes) = (self.clone(), key.to_owned(), bytes.to_vec());
        blocking(slot, move || {
            let mut temp = NamedTempFile::new_in(this.0.staging.path()).map_err(io)?;
            temp.write_all(&bytes).map_err(io)?;
            this.count(|t| t.bytes_written += bytes.len() as u64);
            this.install(key, temp, condition)
        })
        .await
    }
}
impl Local {
    pub(crate) async fn retire(&self, objects: &[ObjectMeta]) -> Result<u64> {
        if objects.len() > 1024 || objects.iter().any(|m| m.key.len() > 1024 || m.etag.len() > 128) {
            return Err(invalid("delete batch too large"));
        }
        let slot = self.reserve(|t| t.deletes += 1).await;
        let (this, objects) = (self.clone(), objects.to_vec());
        blocking(slot, move || {
            let dir = this.lock()?;
            let mut keys = Map::new();
            for m in objects {
                if let Some(tag) = keys.insert(m.key, m.etag.clone())
                    && tag != m.etag
                {
                    return Err(Error::PlanStale);
                }
            }
            let mut bytes = 0u64;
            for (key, etag) in &keys {
                match this.file(key) {
                    Ok((_, meta)) if meta.etag != *etag => return Err(Error::PlanStale),
                    Ok((_, meta)) => bytes = bytes.checked_add(meta.size).ok_or(Error::PlanStale)?,
                    Err(Error::NotFound(_)) => (),
                    Err(err) => return Err(err),
                }
            }
            let result = keys.keys().try_for_each(|k| match remove_file(this.path(k)?) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                other => other.map_err(io),
            });
            dir.sync_all().map_err(io)?;
            result.map(|()| bytes)
        })
        .await
    }
}

// Only stale upload directories are inspected. Keep them outside the
// object inventory so a restart never enumerates the payload namespace.
fn stage(path: &Path) -> Result<(tempfile::TempDir, File)> {
    let base = path.join(".staging");
    create_dir_all(&base).map_err(io)?;
    let owner = File::open(&base).map_err(io)?;
    owner.lock().map_err(io)?;
    for item in read_dir(&base).map_err(io)? {
        let item = item.map_err(io)?;
        if !item.file_type().map_err(io)?.is_dir()
            || !item.file_name().to_string_lossy().starts_with("writer-")
        {
            continue;
        }
        let Ok(dir) = File::open(item.path()) else { continue };
        if dir.try_lock().is_ok() {
            match std::fs::remove_dir_all(item.path()) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                other => other.map_err(io)?,
            }
        }
    }
    let dir = tempfile::Builder::new().prefix("writer-").tempdir_in(base).map_err(io)?;
    let lease = File::open(dir.path()).map_err(io)?;
    lease.lock().map_err(io)?;
    Ok((dir, lease))
}
