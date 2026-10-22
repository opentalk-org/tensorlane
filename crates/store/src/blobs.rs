use std::path::{Path, PathBuf};
use std::sync::Arc;

use fg_core::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::io::AsyncWriteExt;

/// Bytes of blobs being uploaded at once per process (design §7: "blobs waiting for upload
/// are bounded, so a slow object store blocks the producer").
pub const UPLOAD_BYTES: usize = 256 << 20;

/// Content-addressed files at `store/blobs/<blake3 hex>`. A blob is never written twice;
/// on a local store the blob file itself is the path handed to workers (no copy).
///
/// `put_file` and `put_bytes` return only once the blob is in the object store, so a
/// commit referencing its hash is never durable before the blob. `put_file_later` returns
/// once the blob is in this process's disk cache; its committer calls `settle` first. At most `UPLOAD_BYTES`
/// are in flight; a producer past that waits for the store.
#[derive(Clone)]
pub struct BlobStore {
    objects: Arc<dyn ObjectStore>,
    prefix: ObjectPath,
    local: Option<PathBuf>,
    cache: PathBuf,
    /// One permit per KiB in flight.
    uploads: Arc<tokio::sync::Semaphore>,
    upload_kib: u32,
    /// Uploads `put_file_later` started that no `settle` has waited for yet.
    pending: Arc<tokio::sync::Mutex<tokio::task::JoinSet<Result<()>>>>,
}

impl BlobStore {
    pub(crate) fn new(
        objects: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        local: Option<PathBuf>,
        cache: PathBuf,
    ) -> Self {
        let upload_kib = (UPLOAD_BYTES >> 10) as u32;
        BlobStore {
            objects,
            prefix,
            local,
            cache,
            uploads: Arc::new(tokio::sync::Semaphore::new(upload_kib as usize)),
            upload_kib,
            pending: Default::default(),
        }
    }

    /// Wait until `bytes` more may be in flight; a blob larger than the bound waits for
    /// all others and then goes alone.
    async fn upload_permit(&self, bytes: usize) -> Result<tokio::sync::SemaphorePermit<'_>> {
        let kib = (bytes.div_ceil(1024) as u32).clamp(1, self.upload_kib);
        self.uploads.acquire_many(kib).await.map_err(Error::storage)
    }

    /// Hash a file by content and store it. Returns the hex hash. The blob is durable when
    /// this returns, so a commit referencing it may proceed.
    pub async fn put_file(&self, path: &Path) -> Result<String> {
        let path = path.to_path_buf();
        let hash = tokio::task::spawn_blocking(move || -> Result<(String, PathBuf)> {
            let mut hasher = blake3::Hasher::new();
            hasher.update_mmap(&path)?;
            Ok((hasher.finalize().to_hex().to_string(), path))
        })
        .await
        .map_err(Error::storage)??;
        let (hash, path) = hash;
        if let Some(dir) = &self.local {
            let dest = dir.join(&hash);
            if !dest.exists() {
                std::fs::create_dir_all(dir)?;
                let tmp = temp_name(dir, &hash);
                if std::fs::hard_link(&path, &tmp).is_err() {
                    std::fs::copy(&path, &tmp)?;
                }
                std::fs::rename(&tmp, &dest)?;
            }
            return Ok(hash);
        }
        let key = self.prefix.clone().join(hash.as_str());
        if self.objects.head(&key).await.is_err() {
            let _permit = self
                .upload_permit(std::fs::metadata(&path)?.len() as usize)
                .await?;
            let bytes = tokio::fs::read(&path).await?;
            self.objects
                .put(&key, bytes.into())
                .await
                .map_err(Error::storage)?;
        }
        Ok(hash)
    }

    /// Hash a file and keep it in the disk cache, where peers can fetch it, and upload it in
    /// the background. A commit referencing it is durable only after `settle`. Uploads in
    /// flight are bounded as for `put_file`: past the bound this waits.
    pub async fn put_file_later(&self, path: &Path) -> Result<String> {
        if self.local.is_some() {
            return self.put_file(path).await;
        }
        let src = path.to_path_buf();
        let hash = tokio::task::spawn_blocking(move || -> Result<String> {
            let mut hasher = blake3::Hasher::new();
            hasher.update_mmap(&src)?;
            Ok(hasher.finalize().to_hex().to_string())
        })
        .await
        .map_err(Error::storage)??;
        let cached = self.cache.join(&hash);
        if !cached.exists() {
            std::fs::create_dir_all(&self.cache)?;
            let tmp = self.cache.join(format!(".{hash}.{}", std::process::id()));
            if std::fs::hard_link(path, &tmp).is_err() {
                std::fs::copy(path, &tmp)?;
            }
            std::fs::rename(&tmp, &cached)?;
        }
        let kib =
            (std::fs::metadata(&cached)?.len().div_ceil(1024) as u32).clamp(1, self.upload_kib);
        let permit = self
            .uploads
            .clone()
            .acquire_many_owned(kib)
            .await
            .map_err(Error::storage)?;
        let (objects, key) = (
            self.objects.clone(),
            self.prefix.clone().join(hash.as_str()),
        );
        self.pending.lock().await.spawn(async move {
            let _permit = permit;
            if objects.head(&key).await.is_err() {
                let bytes = tokio::fs::read(&cached).await?;
                objects
                    .put(&key, bytes.into())
                    .await
                    .map_err(Error::storage)?;
            }
            Ok(())
        });
        Ok(hash)
    }

    /// Wait until every blob `put_file_later` handed out is in the object store.
    pub async fn settle(&self) -> Result<()> {
        let mut uploads = self.pending.lock().await;
        while let Some(r) = uploads.join_next().await {
            r.map_err(Error::storage)??;
        }
        Ok(())
    }

    /// The blob's file when this process holds it, without fetching it.
    pub fn cached(&self, hash: &str) -> Option<PathBuf> {
        blake3::Hash::from_hex(hash).ok()?;
        let p = self.local.as_ref().unwrap_or(&self.cache).join(hash);
        p.exists().then_some(p)
    }

    /// Keep bytes fetched from a peer in the disk cache, checked against their hash.
    pub async fn cache_bytes(&self, hash: &str, bytes: &[u8]) -> Result<PathBuf> {
        if blake3::hash(bytes).to_hex().as_str() != hash {
            return Err(Error::Storage(format!(
                "bytes from a peer do not hash to {hash}"
            )));
        }
        std::fs::create_dir_all(&self.cache)?;
        let dest = self.cache.join(hash);
        let tmp = self.cache.join(format!(".{hash}.{}", std::process::id()));
        tokio::fs::write(&tmp, bytes).await?;
        tokio::fs::rename(&tmp, &dest).await?;
        Ok(dest)
    }

    /// Store bytes (e.g. an encoded return value). Returns the hex hash.
    pub async fn put_bytes(&self, bytes: Vec<u8>) -> Result<String> {
        let hash = blake3::hash(&bytes).to_hex().to_string();
        if let Some(dir) = &self.local {
            let dest = dir.join(&hash);
            if !dest.exists() {
                std::fs::create_dir_all(dir)?;
                let tmp = temp_name(dir, &hash);
                std::fs::write(&tmp, &bytes)?;
                std::fs::rename(&tmp, &dest)?;
            }
            return Ok(hash);
        }
        let key = self.prefix.clone().join(hash.as_str());
        let _permit = self.upload_permit(bytes.len()).await?;
        self.objects
            .put(&key, bytes.into())
            .await
            .map_err(Error::storage)?;
        Ok(hash)
    }

    /// A local path holding the blob: the store file itself when local, else the disk cache
    /// (fetched from the object store on a miss).
    pub async fn path(&self, hash: &str) -> Result<PathBuf> {
        if blake3::Hash::from_hex(hash).is_err() {
            return Err(Error::NotFound(format!("not a blob hash: {hash:?}")));
        }
        if let Some(dir) = &self.local {
            let p = dir.join(hash);
            return if p.exists() {
                Ok(p)
            } else {
                Err(Error::NotFound(format!("blob {hash}")))
            };
        }
        let dest = self.cache.join(hash);
        if dest.exists() {
            return Ok(dest);
        }
        std::fs::create_dir_all(&self.cache)?;
        let got = self
            .objects
            .get(&self.prefix.clone().join(hash))
            .await
            .map_err(|e| Error::NotFound(format!("blob {hash}: {e}")))?;
        let tmp = temp_name(&self.cache, hash);
        let mut file = tokio::fs::File::create(&tmp).await?;
        let mut stream = got.into_stream();
        while let Some(chunk) = stream.try_next().await.map_err(Error::storage)? {
            file.write_all(chunk.as_ref()).await?;
        }
        file.flush().await?;
        tokio::fs::rename(&tmp, &dest).await?;
        Ok(dest)
    }

    /// Every stored blob with its last-modified time (microseconds since the epoch), as
    /// the store lists them, without holding the listing in memory.
    pub fn list_stream(&self) -> BoxStream<'static, Result<(String, i64)>> {
        self.objects
            .list(Some(&self.prefix))
            .map_err(Error::storage)
            .try_filter_map(|m| async move {
                let Some(name) = m.location.filename().map(str::to_string) else {
                    return Ok(None);
                };
                Ok(blake3::Hash::from_hex(&name)
                    .is_ok()
                    .then(|| (name, m.last_modified.timestamp_micros())))
            })
            .boxed()
    }

    /// Erase a blob from the store and from this machine's disk cache.
    pub async fn remove(&self, hash: &str) -> Result<()> {
        match self.objects.delete(&self.prefix.clone().join(hash)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(Error::storage(e)),
        }
        let cached = self.cache.join(hash);
        if cached.exists() {
            std::fs::remove_file(cached)?;
        }
        Ok(())
    }

    /// Whether the store holds a blob (so a sender can skip uploading it).
    pub async fn exists(&self, hash: &str) -> Result<bool> {
        if blake3::Hash::from_hex(hash).is_err() {
            return Ok(false);
        }
        if let Some(dir) = &self.local {
            return Ok(dir.join(hash).exists());
        }
        Ok(self
            .objects
            .head(&self.prefix.clone().join(hash))
            .await
            .is_ok())
    }

    pub async fn read(&self, hash: &str) -> Result<Vec<u8>> {
        Ok(tokio::fs::read(self.path(hash).await?).await?)
    }
}

/// A temp file name no other writer uses, so concurrent puts of one blob never share it.
fn temp_name(dir: &Path, hash: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    dir.join(format!(".{hash}.{}.{n}", std::process::id()))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    use super::*;
    use crate::Store;

    #[tokio::test]
    async fn a_later_put_is_cached_at_once_and_durable_after_settle() {
        let slow = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: Duration::from_millis(200),
                ..ThrottleConfig::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let blobs = BlobStore::new(
            Arc::new(slow),
            ObjectPath::from("blobs"),
            None,
            dir.path().join("cache"),
        );
        let file = dir.path().join("f.bin");
        std::fs::write(&file, b"made here").unwrap();
        let start = Instant::now();
        let h = blobs.put_file_later(&file).await.unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "no wait for the upload"
        );
        assert!(
            blobs.cached(&h).is_some(),
            "peers can fetch it from the disk cache"
        );
        assert!(!blobs.exists(&h).await.unwrap(), "not in the store yet");
        blobs.settle().await.unwrap();
        assert!(blobs.exists(&h).await.unwrap(), "durable after settle");
        assert!(blobs.cache_bytes(&h, b"not these bytes").await.is_err());
    }

    #[tokio::test]
    async fn a_slow_store_blocks_producers_past_the_upload_bound() {
        let slow = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: Duration::from_millis(100),
                ..ThrottleConfig::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let mut blobs = BlobStore::new(
            Arc::new(slow),
            ObjectPath::from("blobs"),
            None,
            dir.path().to_path_buf(),
        );
        // A 1 MiB bound: two 512 KiB blobs in flight at a time.
        blobs.upload_kib = 1024;
        blobs.uploads = Arc::new(tokio::sync::Semaphore::new(1024));
        let start = Instant::now();
        let puts = (0..8u8).map(|i| {
            let b = blobs.clone();
            tokio::spawn(async move { b.put_bytes(vec![i; 512 << 10]).await.unwrap() })
        });
        let hashes = futures::future::join_all(puts).await;
        // Unbounded, all 8 would finish in one 100 ms put; bounded, in four rounds.
        assert!(
            start.elapsed() >= Duration::from_millis(390),
            "{:?}",
            start.elapsed()
        );
        for h in hashes {
            assert!(
                blobs.exists(&h.unwrap()).await.unwrap(),
                "durable once returned"
            );
        }
    }

    #[tokio::test]
    async fn put_twice_is_one_blob() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path().join("s").to_str().unwrap(),
            &dir.path().join("c"),
        )
        .await
        .unwrap();
        let f = dir.path().join("a.txt");
        std::fs::write(&f, b"hello").unwrap();
        let h1 = store.blobs().put_file(&f).await.unwrap();
        let h2 = store.blobs().put_bytes(b"hello".to_vec()).await.unwrap();
        assert_eq!(h1, h2);
        assert_eq!(store.blobs().read(&h1).await.unwrap(), b"hello");
        assert!(dir.path().join("s/_fieldgraph.json").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_puts_of_one_content_all_succeed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path().join("s").to_str().unwrap(),
            &dir.path().join("c"),
        )
        .await
        .unwrap();
        for round in 0..20 {
            let f = dir.path().join(format!("{round}.bin"));
            std::fs::write(&f, format!("content {round}")).unwrap();
            let puts = (0..32).map(|i| {
                let (blobs, f) = (store.blobs().clone(), f.clone());
                tokio::spawn(async move {
                    if i % 2 == 0 {
                        blobs.put_file(&f).await
                    } else {
                        blobs.put_bytes(std::fs::read(&f).unwrap()).await
                    }
                })
            });
            let hashes: Vec<String> = futures::future::join_all(puts)
                .await
                .into_iter()
                .map(|r| r.unwrap().unwrap())
                .collect();
            assert!(hashes.iter().all(|h| h == &hashes[0]));
        }
    }
}
