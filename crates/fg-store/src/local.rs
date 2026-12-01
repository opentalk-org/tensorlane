//! A node's disk under the store: `Local`, the `ObjectStore` layer that keeps each upload of a
//! `disk_cache=` table whole in its `DiskCache` and serves later reads of that file from disk, and
//! reads small files whole by one GET (`read_whole`) or from memory when this process wrote them
//! (`hold`).

pub use crate::diskcache::DiskCache;
use crate::diskcache::Partial;
use async_trait::async_trait;
use bytes::Bytes;
use fg_model::ids::TableId;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// The project store under a node's disk (module doc).
#[derive(Clone, Debug)]
pub(crate) struct Local {
    remote: Arc<dyn ObjectStore>,
    cache: Arc<OnceLock<DiskCache>>,
    /// The tables whose uploads stay on disk.
    kept: Arc<RwLock<HashSet<u64>>>,
    /// The newest `WHOLES` small files read whole by one GET (`read_whole`): each serves every
    /// range of its file, so Lance's dependent tail, metadata and page reads cost one round trip.
    wholes: Arc<Mutex<std::collections::VecDeque<(Path, Whole)>>>,
    /// The files whose deferred PUT is in flight (`stage::defer`): reads are served from here.
    landing: Arc<Mutex<std::collections::HashMap<Path, Bytes>>>,
}

type Whole = futures::future::Shared<futures::future::BoxFuture<'static, std::result::Result<Bytes, String>>>;
const WHOLES: usize = 64;

impl Local {
    pub(crate) fn new(remote: Arc<dyn ObjectStore>) -> Local {
        let (cache, kept, wholes, landing) = Default::default();
        Local { remote, cache, kept, wholes, landing }
    }

    /// Reads the file at `at` whole by one GET, starting now (beside the manifest read a reader
    /// makes first), unless the disk cache or memory holds it.
    pub(crate) fn read_whole(&self, at: &Path) {
        if self.held(at).is_some() || self.wholes.lock().unwrap().iter().any(|w| &w.0 == at) {
            return;
        }
        let (remote, path) = (self.remote.clone(), at.clone());
        let read = async move {
            let got = remote.get_opts(&path, GetOptions::default()).await;
            got.map_err(|e| e.to_string())?.bytes().await.map_err(|e| e.to_string())
        };
        let read = futures::FutureExt::shared(futures::FutureExt::boxed(read));
        tokio::spawn(read.clone());
        self.remember(at, read);
    }

    fn remember(&self, at: &Path, whole: Whole) {
        let mut wholes = self.wholes.lock().unwrap();
        wholes.retain(|w| &w.0 != at);
        if wholes.len() == WHOLES {
            wholes.pop_front();
        }
        wholes.push_back((at.clone(), whole));
    }

    /// Serves reads of `at`, this process's upload, from `bytes`: from `landing` until `landed`,
    /// then among the newest `WHOLES` files.
    pub(crate) fn hold(&self, at: &Path, bytes: Bytes) {
        self.landing.lock().unwrap().insert(at.clone(), bytes.clone());
        let ready = futures::future::ready(Ok(bytes));
        self.remember(at, futures::FutureExt::shared(futures::FutureExt::boxed(ready)));
    }

    pub(crate) fn landed(&self, at: &Path) {
        self.landing.lock().unwrap().remove(at);
    }

    /// The bytes of `at` held or read whole, if `hold` or `read_whole` named it; a failed read is
    /// forgotten.
    async fn whole_of(&self, at: &Path) -> Option<Bytes> {
        let landing = self.landing.lock().unwrap().get(at).cloned();
        if landing.is_some() {
            return landing;
        }
        let read = self.wholes.lock().unwrap().iter().find(|w| &w.0 == at).map(|w| w.1.clone())?;
        let got = read.await.ok();
        if got.is_none() {
            self.wholes.lock().unwrap().retain(|w| &w.0 != at);
        }
        got
    }

    pub(crate) fn set_cache(&self, cache: DiskCache) {
        let _ = self.cache.set(cache);
    }

    /// Whether uploads of table `t` stay on disk from now on.
    pub(crate) fn keep(&self, t: TableId, on: bool) {
        let mut kept = self.kept.write().unwrap();
        match on {
            true => kept.insert(t.0),
            false => kept.remove(&t.0),
        };
    }

    /// The disk cache when `at` belongs to a kept table.
    fn kept(&self, at: &Path) -> Option<&DiskCache> {
        let mut parts = at.parts();
        let t = match (parts.next(), parts.next()) {
            (Some(a), Some(b)) if a.as_ref() == "tables" => b.as_ref().parse::<u64>().ok()?,
            _ => return None,
        };
        let cache = self.cache.get()?;
        self.kept.read().unwrap().contains(&t).then_some(cache)
    }

    /// The disk cache and size of `at` when the whole file is on disk.
    fn held(&self, at: &Path) -> Option<(&DiskCache, u64)> {
        let cache = self.cache.get()?;
        Some((cache, cache.len(&whole(at))?))
    }
}

/// A GET of `at` (`size` bytes) answered here, when `read` has the bytes of its range.
fn served(
    at: &Path,
    o: &GetOptions,
    size: u64,
    read: impl FnOnce(Range<u64>) -> Option<Bytes>,
) -> object_store::Result<Option<GetResult>> {
    let range = match &o.range {
        Some(r) => r
            .as_range(size)
            .map_err(|e| object_store::Error::Generic { store: "Local", source: Box::new(e) })?,
        None => 0..size,
    };
    let Some(bytes) = (if o.head { Some(Bytes::new()) } else { read(range.clone()) }) else {
        return Ok(None);
    };
    let meta = ObjectMeta {
        location: at.clone(),
        last_modified: Default::default(),
        size,
        e_tag: None,
        version: None,
    };
    let payload = GetResultPayload::Stream(futures::stream::once(async move { Ok(bytes) }).boxed());
    let (attributes, extensions) = Default::default();
    Ok(Some(GetResult { payload, meta, range, attributes, extensions }))
}

/// Reads fragment `f`'s data file and cell runs of at most 1 MiB in `files` whole, each by one GET,
/// the first time any of their bytes is read (Lance's reads of a file depend on each other).
pub(crate) fn read_small(
    store: &crate::objstore::Store,
    f: fg_model::ids::FileId,
    files: &[fg_model::record::File],
) {
    for file in files.iter().filter(|x| x.fragment == f && x.size > 0 && x.size <= 1 << 20) {
        let name = format!("{}{}", if file.id == f { "f" } else { "c" }, file.id.0);
        store.local.read_whole(&crate::tables::file_path(store, file.table_id, &name));
    }
}

/// The disk cache key of the whole file at `path`.
pub(crate) fn whole(path: &Path) -> String {
    format!("{path}@file")
}

/// An upload of a kept table's file: each part also goes to disk, held once the upload completes.
#[derive(Debug)]
struct Tee {
    remote: Box<dyn MultipartUpload>,
    cache: DiskCache,
    partial: Option<Partial>,
}

#[async_trait]
impl MultipartUpload for Tee {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if let Some(p) = &mut self.partial
            && !data.iter().all(|b| p.write(b))
        {
            self.partial = None;
        }
        self.remote.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let done = self.remote.complete().await?;
        if let Some(p) = self.partial.take() {
            self.cache.commit(p);
        }
        Ok(done)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.partial = None;
        self.remote.abort().await
    }
}

impl std::fmt::Display for Local {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Local({})", self.remote)
    }
}

#[async_trait]
impl ObjectStore for Local {
    async fn put_opts(
        &self,
        at: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let keep = self.kept(at).map(|c| (c, payload.clone()));
        let done = self.remote.put_opts(at, payload, opts).await?;
        if let Some((cache, payload)) = keep
            && let Some(mut p) = cache.begin(&whole(at))
            && payload.iter().all(|b| p.write(b))
        {
            cache.commit(p);
        }
        Ok(done)
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let remote = self.remote.put_multipart_opts(at, opts).await?;
        Ok(match self.kept(at) {
            Some(cache) => Box::new(Tee { remote, cache: cache.clone(), partial: cache.begin(&whole(at)) }),
            None => remote,
        })
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let o = &options;
        let conditional = o.if_match.is_some() || o.if_none_match.is_some() || o.version.is_some();
        let conditional = conditional || o.if_modified_since.is_some() || o.if_unmodified_since.is_some();
        if !conditional && let Some(all) = self.whole_of(at).await {
            let size = all.len() as u64;
            if let Some(got) = served(at, o, size, |r| Some(all.slice(r.start as usize..r.end as usize)))? {
                return Ok(got);
            }
        }
        if let (false, Some((cache, size))) = (conditional, self.held(at))
            && let Some(got) = served(at, o, size, |r| cache.read(&whole(at), r))?
        {
            return Ok(got);
        }
        self.remote.get_opts(at, options).await
    }

    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        if let Some(all) = self.whole_of(at).await
            && ranges.iter().all(|r| r.end <= all.len() as u64)
        {
            return Ok(ranges.iter().map(|r| all.slice(r.start as usize..r.end as usize)).collect());
        }
        if let Some((cache, _)) = self.held(at) {
            let got: Option<Vec<Bytes>> = ranges.iter().map(|r| cache.read(&whole(at), r.clone())).collect();
            if let Some(got) = got {
                return Ok(got);
            }
        }
        self.remote.get_ranges(at, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let cache = self.cache.get().cloned();
        let dropped = paths.inspect_ok(move |p| {
            if let Some(c) = &cache {
                c.remove(&whole(p));
            }
        });
        self.remote.delete_stream(dropped.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.remote.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.remote.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.remote.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
#[path = "tests/local.rs"]
mod tests;
