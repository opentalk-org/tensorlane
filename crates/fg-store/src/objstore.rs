//! Object store under one root: PUT/multipart within a 128 MiB window, LRU disk cache, and outage retries.

use bytes::Bytes;
use fg_model::config::Backoff;
use fg_model::{Error, Result};
use futures::{StreamExt, future::try_join_all};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use url::Url;

pub use crate::local::DiskCache;

pub const SINGLE_PUT: usize = 32 << 20;
pub const PART: usize = 16 << 20;
pub const WINDOW_FLOOR: u64 = 128 << 20;

pub const OUTAGE: Backoff = Backoff {
    first: Duration::from_millis(100),
    cap: Duration::from_secs(5),
    deadline: Duration::from_secs(15),
};
const ATTEMPT: Duration = Duration::from_secs(5);

pub fn window(configured: u64) -> u64 {
    configured.max(WINDOW_FLOOR)
}

pub fn pieces(len: usize) -> Vec<Range<usize>> {
    match len <= SINGLE_PUT {
        true => std::iter::once(0..len).collect(),
        false => (0..len).step_by(PART).map(|s| s..(s + PART).min(len)).collect(),
    }
}

pub(crate) fn store_error(e: object_store::Error) -> Error {
    match e {
        object_store::Error::NotFound { path, .. } => Error::NotFound(path),
        object_store::Error::Generic { .. } => Error::Transient(e.to_string()),
        e => Error::Failed(e.to_string()),
    }
}

pub(crate) async fn retry<T, F: Future<Output = Result<T>>>(
    b: &Backoff,
    mut f: impl FnMut() -> F,
) -> Result<T> {
    let (start, mut n) = (tokio::time::Instant::now(), 0);
    loop {
        match f().await {
            Err(Error::Transient(e)) => match b.wait(n, start.elapsed()) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(Error::Transient(e)),
            },
            done => return done,
        }
        n += 1;
    }
}

pub(crate) fn s3(url: &Url, options: impl Iterator<Item = (String, String)>) -> Result<Box<dyn ObjectStore>> {
    use object_store::aws::AmazonS3Builder;
    let set = |b: AmazonS3Builder, (k, v): (String, String)| match k.to_ascii_lowercase().parse() {
        Ok(k) => b.with_config(k, v),
        Err(_) => b,
    };
    let config = object_store::RetryConfig {
        max_retries: 3,
        retry_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let options = std::iter::once(("connect_timeout".to_owned(), "2s".to_owned())).chain(options);
    let s3 = options.fold(AmazonS3Builder::new().with_url(url.to_string()), set).with_retry(config);
    Ok(Box::new(s3.build().map_err(store_error)?))
}

#[derive(Clone)]
pub struct Store {
    pub(crate) claimed: Arc<std::sync::OnceLock<String>>,
    pub(crate) inner: Arc<dyn ObjectStore>,
    url: Url,
    lance: Arc<lance::io::ObjectStore>,
    window: Arc<Semaphore>,
    cache: Option<DiskCache>,
    pub(crate) local: crate::local::Local,
    pub(crate) lost: Arc<std::sync::atomic::AtomicBool>,
}

impl Store {
    pub fn connect(url: &str, options: &[(&str, &str)]) -> Result<Store> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let parsed = Url::parse(url).map_err(|e| Error::Invalid(format!("store url {url:?}: {e}")))?;
        let cloud = |k: &String| ["AWS_", "GOOGLE_", "AZURE_"].iter().any(|p| k.starts_with(p));
        let env = std::env::vars().filter(|(k, _)| cloud(k)).map(|(k, v)| (k.to_lowercase(), v));
        let options = env.chain(options.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        use object_store::ObjectStoreScheme as Scheme;
        let (inner, prefix) = match Scheme::parse(&parsed).map_err(|e| store_error(e.into()))? {
            (Scheme::AmazonS3, prefix) => (s3(&parsed, options)?, prefix),
            _ => object_store::parse_url_opts(&parsed, options).map_err(store_error)?,
        };
        let inner: Arc<dyn ObjectStore> = match prefix.as_ref().is_empty() {
            true => inner.into(),
            false => Arc::new(object_store::prefix::PrefixStore::new(inner, prefix)),
        };
        Store::new(inner, url)
    }

    pub fn new(inner: Arc<dyn ObjectStore>, url: &str) -> Result<Store> {
        let url = Url::parse(url).map_err(|e| Error::Invalid(format!("store url {url:?}: {e}")))?;
        let local = crate::local::Local::new(inner);
        let inner: Arc<dyn ObjectStore> = Arc::new(local.clone());
        let lance =
            lance::io::ObjectStore::new(inner.clone(), url.clone(), None, None, false, true, 64, 3, None);
        Ok(Store {
            inner,
            url,
            lance: Arc::new(lance),
            window: Arc::new(Semaphore::new(WINDOW_FLOOR as usize)),
            cache: None,
            local,
            claimed: Arc::default(),
            lost: Arc::default(),
        })
    }

    pub fn with_disk_cache(mut self, cache: DiskCache) -> Store {
        self.local.set_cache(cache.clone());
        for p in ["groups", "edges", "_commits", "blobs"] {
            self.local.keep(p, true);
        }
        self.cache = Some(cache);
        self
    }

    pub fn keep_local(&self, prefix: &str, on: bool) {
        self.local.keep(prefix, on);
    }

    pub(crate) fn local_root(&self) -> Option<std::path::PathBuf> {
        self.url.to_file_path().ok()
    }

    pub fn url(&self) -> &Url {
        &self.url
    }

    pub fn local_packs(&self) -> Option<std::path::PathBuf> {
        self.local_root().map(|p| p.join("blobs"))
    }

    pub(crate) fn lance(&self) -> &Arc<lance::io::ObjectStore> {
        &self.lance
    }

    pub(crate) async fn outage<T, F: Future<Output = Result<T>>>(&self, f: impl FnMut() -> F) -> Result<T> {
        use std::sync::atomic::Ordering::Relaxed;
        let (b, within) = match self.lost.load(Relaxed) {
            true => (Backoff { deadline: Duration::ZERO, ..OUTAGE }, ATTEMPT),
            false => (OUTAGE, OUTAGE.deadline + ATTEMPT),
        };
        let silent = Error::Transient(format!("the store answered nothing within {within:?}"));
        let done = tokio::time::timeout(within, retry(&b, f)).await.unwrap_or(Err(silent));
        match &done {
            Ok(_) => self.lost.store(false, Relaxed),
            Err(Error::Transient(_)) => self.lost.store(true, Relaxed),
            Err(_) => {}
        }
        done
    }

    pub async fn put(&self, path: &Path, bytes: Bytes) -> Result<()> {
        let held = (bytes.len() as u64).min(WINDOW_FLOOR) as u32;
        let _permit = self.window.acquire_many(held).await.expect("window never closes");
        let res = match &pieces(bytes.len())[..] {
            [_] => self
                .outage(|| async {
                    self.inner.put(path, PutPayload::from(bytes.clone())).await.map_err(store_error)
                })
                .await
                .map(drop),
            parts => {
                let mut upload = self.inner.put_multipart(path).await.map_err(store_error)?;
                let sent = parts.iter().map(|r| upload.put_part(PutPayload::from(bytes.slice(r.clone()))));
                match try_join_all(sent).await.map_err(store_error) {
                    Ok(_) => upload.complete().await.map(drop).map_err(store_error),
                    Err(e) => {
                        let _ = upload.abort().await;
                        Err(e)
                    }
                }
            }
        };
        if res.is_ok()
            && let Some(c) = &self.cache
            && (path.as_ref().starts_with("groups/")
                || path.as_ref().starts_with("edges/")
                || path.as_ref().starts_with("blobs/"))
        {
            c.put(&crate::local::whole(path), &bytes);
        }
        res
    }

    pub fn sink(&self, path: Path) -> Sink {
        Sink { store: self.clone(), path, buf: vec![], upload: None, parts: vec![], len: 0 }
    }

    pub async fn get(&self, path: &Path, r: Range<u64>) -> Result<Bytes> {
        if let Some(hit) = self.cached(path, r.clone()) {
            return Ok(hit);
        }
        let bytes = self.fetch(path, r.clone()).await?;
        self.cache(path, r, &bytes);
        Ok(bytes)
    }

    pub(crate) async fn fetch(&self, path: &Path, r: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, r).await.map_err(store_error)
    }

    pub(crate) fn cached(&self, path: &Path, r: Range<u64>) -> Option<Bytes> {
        let c = self.cache.as_ref()?;
        c.read(&crate::local::whole(path), r.clone())
            .or_else(|| c.get(&format!("{path}@{}-{}", r.start, r.end)))
    }

    pub(crate) fn cache(&self, path: &Path, r: Range<u64>, bytes: &[u8]) {
        if let Some(c) = &self.cache
            && c.len(&crate::local::whole(path)).is_none()
        {
            c.put(&format!("{path}@{}-{}", r.start, r.end), bytes);
        }
    }

    pub async fn top_prefixes(&self) -> Vec<String> {
        let Ok(list) = self.inner.list_with_delimiter(None).await else { return vec![] };
        list.common_prefixes
            .into_iter()
            .filter_map(|p| p.as_ref().trim_matches('/').split('/').next().map(str::to_owned))
            .collect()
    }

    pub async fn delete(&self, paths: Vec<Path>) -> Result<()> {
        let paths = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
        let gone: Vec<_> = self.inner.delete_stream(paths).collect().await;
        let failed = gone.into_iter().filter_map(|r| r.err().map(store_error));
        failed.filter(|e| !matches!(e, Error::NotFound(_))).map(Err).next().unwrap_or(Ok(()))
    }

    pub async fn get_whole(&self, path: &Path) -> Result<Bytes> {
        let key = crate::local::whole(path);
        if let Some(hit) = self.cache.as_ref().and_then(|c| c.get(&key)) {
            return Ok(hit);
        }
        let bytes = self.inner.get(path).await.map_err(store_error)?.bytes().await.map_err(store_error)?;
        if let Some(c) = &self.cache {
            c.put(&key, &bytes);
        }
        Ok(bytes)
    }

    pub async fn get_opt(&self, path: &Path) -> Result<Option<Bytes>> {
        match self.inner.get(path).await {
            Ok(r) => Ok(Some(r.bytes().await.map_err(store_error)?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(store_error(e)),
        }
    }

    pub async fn head(&self, path: &Path) -> Result<Option<u64>> {
        match self.inner.head(path).await.map_err(store_error) {
            Ok(meta) => Ok(Some(meta.size)),
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

type Part = tokio::task::JoinHandle<object_store::Result<()>>;

pub struct Sink {
    store: Store,
    path: Path,
    buf: Vec<u8>,
    upload: Option<Box<dyn object_store::MultipartUpload>>,
    parts: Vec<Part>,
    len: u64,
}

impl Sink {
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub async fn write(&mut self, b: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(b);
        self.len += b.len() as u64;
        self.flush(None).await
    }

    /// Appends owned `b`, sending a `PART`-sized chunk directly without copying when buffer is empty.
    pub async fn write_bytes(&mut self, b: Bytes) -> Result<()> {
        self.len += b.len() as u64;
        if self.upload.is_none() && self.buf.len() + b.len() <= SINGLE_PUT {
            self.buf.extend_from_slice(&b);
            return Ok(());
        }
        self.flush(Some(b)).await
    }

    async fn flush(&mut self, extra: Option<Bytes>) -> Result<()> {
        let total = self.buf.len() + extra.as_ref().map_or(0, Bytes::len);
        if total <= SINGLE_PUT && (self.upload.is_none() || total < PART) {
            if let Some(b) = extra {
                self.buf.extend_from_slice(&b);
            }
            return Ok(());
        }
        let upload = match &mut self.upload {
            Some(u) => u,
            None => {
                self.upload.insert(self.store.inner.put_multipart(&self.path).await.map_err(store_error)?)
            }
        };
        if let Some(b) = extra {
            if self.buf.is_empty() && b.len() == PART {
                let w = self.store.window.clone().acquire_many_owned(PART as u32).await;
                let p = upload.put_part(PutPayload::from(b));
                self.parts.push(tokio::spawn(async move { (p.await, drop(w)).0 }));
                return Ok(());
            }
            self.buf.extend_from_slice(&b);
        }
        while self.buf.len() >= PART {
            let rest = self.buf.split_off(PART);
            let w = self.store.window.clone().acquire_many_owned(PART as u32).await;
            let p = upload.put_part(PutPayload::from(std::mem::replace(&mut self.buf, rest)));
            self.parts.push(tokio::spawn(async move { (p.await, drop(w)).0 }));
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<u64> {
        let Some(mut upload) = self.upload.take() else {
            let bytes = Bytes::from(std::mem::take(&mut self.buf));
            self.store.put(&self.path, bytes).await?;
            return Ok(self.len);
        };
        if !self.buf.is_empty() {
            self.parts.push(tokio::spawn(upload.put_part(PutPayload::from(std::mem::take(&mut self.buf)))));
        }
        let sent = try_join_all(std::mem::take(&mut self.parts)).await.expect("upload parts do not panic");
        match sent.into_iter().collect::<object_store::Result<Vec<_>>>() {
            Ok(_) => upload.complete().await.map_err(store_error)?,
            Err(e) => {
                let _ = upload.abort().await;
                return Err(store_error(e));
            }
        };
        Ok(self.len)
    }
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Store({})", self.url)
    }
}

#[cfg(test)]
#[path = "tests/objstore.rs"]
mod tests;
