//! A node's disk under the store: `Local`, the `ObjectStore` layer that keeps each upload of a
//! `disk_cache=` table whole in its `DiskCache` and serves later reads of that file from disk, and
//! reads small files whole by one GET (`read_whole`), and serves an upload still in flight from
//! memory (`hold`).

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
    /// The newest `WHOLES` files read whole (`read_whole`), within `HELD` bytes: each serves every
    /// range of its file, so Lance's dependent tail, metadata and page reads cost one round trip.
    wholes: Arc<Mutex<std::collections::VecDeque<(Path, Whole, u64)>>>,
    /// The files whose deferred PUT is in flight (`stage::defer`): reads are served from here.
    landing: Arc<Mutex<std::collections::HashMap<Path, Bytes>>>,
}

type Whole = futures::future::Shared<futures::future::BoxFuture<'static, std::result::Result<Bytes, String>>>;
const WHOLES: usize = 64;
const HELD: u64 = 256 << 20;
/// A fragment read takes a data file within `SCAN` bytes whole, in `PIECE` ranges fetched in
/// parallel: its GETs scale with the file's bytes / 8 MiB, not with Lance's page reads.
const SCAN: u64 = 32 << 20;
const PIECE: u64 = 8 << 20;

impl Local {
    pub(crate) fn new(remote: Arc<dyn ObjectStore>) -> Local {
        let (cache, kept, wholes, landing) = Default::default();
        Local { remote, cache, kept, wholes, landing }
    }

    /// Reads the small file at `at` whole by one GET once a reader asks for any of it, unless the
    /// disk cache or memory holds it.
    pub(crate) fn read_whole(&self, at: &Path) {
        self.read_sized(at, 1 << 20, 1, false);
    }

    /// `read_whole` of a file of `size` bytes in `pieces` ranges fetched in parallel; `now` starts
    /// it at once (beside the manifest read a fragment's reader makes first).
    fn read_sized(&self, at: &Path, size: u64, pieces: u64, now: bool) {
        if self.held(at).is_some() || self.wholes.lock().unwrap().iter().any(|w| &w.0 == at) {
            return;
        }
        let (remote, path) = (self.remote.clone(), at.clone());
        let read = async move {
            let piece = |i: u64| {
                let range = (pieces > 1).then(|| i * PIECE..((i + 1) * PIECE).min(size));
                let (remote, path, o) = (remote.clone(), path.clone(), GetOptions::new().with_range(range));
                async move { remote.get_opts(&path, o).await?.bytes().await }
            };
            let got =
                futures::future::try_join_all((0..pieces).map(piece)).await.map_err(|e| e.to_string())?;
            Ok(if pieces == 1 { got[0].clone() } else { Bytes::from(got.concat()) })
        };
        let read = futures::FutureExt::shared(futures::FutureExt::boxed(read));
        if now {
            tokio::spawn(read.clone());
        }
        let mut wholes = self.wholes.lock().unwrap();
        while wholes.len() == WHOLES || wholes.iter().map(|w| w.2).sum::<u64>() + size > HELD {
            if wholes.pop_front().is_none() {
                break;
            }
        }
        wholes.push_back((at.clone(), read, size));
    }

    /// Serves reads of `at`, this process's upload in flight, from `bytes`; `None` once it landed.
    pub(crate) fn landing(&self, at: &Path, bytes: Option<Bytes>) {
        let mut landing = self.landing.lock().unwrap();
        match bytes {
            Some(b) => landing.insert(at.clone(), b),
            None => landing.remove(at),
        };
    }

    /// The bytes of `at` held or read whole, if `hold` or `read_whole` named it; a failed read is
    /// forgotten.
    async fn whole_of(&self, at: &Path) -> Option<Bytes> {
        if let held @ Some(_) = self.landing.lock().unwrap().get(at).cloned() {
            return held;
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

/// Reads fragment `f`'s files in `files` whole as its read starts (Lance's reads of a file depend on
/// each other): its cell runs of at most 1 MiB by one GET each, its data file within `SCAN` in
/// 8 MiB pieces.
pub(crate) fn read_small(
    store: &crate::objstore::Store,
    f: fg_model::ids::FileId,
    files: &[fg_model::record::File],
) {
    for file in files.iter().filter(|x| x.fragment == f && x.size > 0) {
        let data = file.id == f;
        let name = format!("{}{}", if data { "f" } else { "c" }, file.id.0);
        let at = crate::tables::file_path(store, file.table_id, &name);
        match file.size {
            n if n <= 1 << 20 => store.local.read_sized(&at, n, 1, true),
            n if data && n <= SCAN => store.local.read_sized(&at, n, n.div_ceil(PIECE), true),
            _ => {}
        }
    }
}

/// Starts reading whole the data files of up to 8 live fragments of `files` within 1 MiB, which a
/// read follows; held after (`Local::read_whole`).
pub fn prefetch(store: &crate::objstore::Store, files: &[fg_model::record::File]) {
    let small = |f: &&fg_model::record::File| f.id == f.fragment && f.size > 0 && f.size <= 1 << 20;
    for f in files.iter().filter(|f| f.retired.is_none()).filter(small).take(8) {
        let at = crate::tables::file_path(store, f.table_id, &format!("f{}", f.id.0));
        store.local.read_sized(&at, f.size, 1, true);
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
