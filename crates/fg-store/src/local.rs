//! Local disk cache layer wrapping an `ObjectStore`, teeing kept container prefixes on write and serving cached files locally.

pub use crate::diskcache::DiskCache;
use crate::diskcache::Partial;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, OnceLock, RwLock};

#[derive(Clone, Debug)]
pub(crate) struct Local {
    remote: Arc<dyn ObjectStore>,
    cache: Arc<OnceLock<DiskCache>>,
    kept: Arc<RwLock<HashSet<String>>>,
}

impl Local {
    pub(crate) fn new(remote: Arc<dyn ObjectStore>) -> Local {
        let (cache, kept) = Default::default();
        Local { remote, cache, kept }
    }
    pub(crate) fn set_cache(&self, cache: DiskCache) {
        let _ = self.cache.set(cache);
    }
    pub(crate) fn keep(&self, prefix: &str, on: bool) {
        let p = prefix.trim_matches('/').to_owned();
        if p.is_empty() {
            return;
        }
        let mut kept = self.kept.write().unwrap();
        match on {
            true => kept.insert(p),
            false => kept.remove(&p),
        };
    }
    fn kept(&self, at: &Path) -> Option<&DiskCache> {
        let s = at.as_ref();
        let hit =
            self.kept.read().unwrap().iter().any(|p| {
                s.strip_prefix(p.as_str()).is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            });
        hit.then_some(self.cache.get()?)
    }
    fn held(&self, at: &Path) -> Option<(&DiskCache, u64)> {
        let cache = self.cache.get()?;
        Some((cache, cache.len(&whole(at))?))
    }
}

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
    Ok(Some(GetResult {
        payload,
        meta,
        range,
        attributes: Default::default(),
        extensions: Default::default(),
    }))
}

pub(crate) fn whole(path: &Path) -> String {
    format!("{path}@file")
}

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
        let cond = o.if_match.is_some()
            || o.if_none_match.is_some()
            || o.version.is_some()
            || o.if_modified_since.is_some()
            || o.if_unmodified_since.is_some();
        if let (false, Some((cache, size))) = (cond, self.held(at))
            && let Some(got) = served(at, o, size, |r| cache.read(&whole(at), r))?
        {
            return Ok(got);
        }
        self.remote.get_opts(at, options).await
    }
    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        if let Some((cache, _)) = self.held(at)
            && let Some(got) = ranges.iter().map(|r| cache.read(&whole(at), r.clone())).collect()
        {
            return Ok(got);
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
