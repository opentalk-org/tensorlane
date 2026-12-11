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

type LocalPackIndex = std::collections::BTreeMap<fg_model::ids::Key, (u64, u64, u64)>;

fn read_local_pack_tail(p: &std::path::Path) -> Option<(std::ops::Range<u64>, LocalPackIndex)> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(p).ok()?;
    let file_len = f.metadata().ok()?.len();
    let end = file_len.checked_sub(4)?;
    f.seek(SeekFrom::End(-4)).ok()?;
    let mut len_buf = [0u8; 4];
    f.read_exact(&mut len_buf).ok()?;
    let flen = u32::from_le_bytes(len_buf) as u64;
    let start = end.checked_sub(flen)?;
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut tail = vec![0u8; flen as usize];
    f.read_exact(&mut tail).ok()?;
    Some((start..file_len, serde_json::from_slice(&tail).ok()?))
}

/// Searches local `.pack` files with an in-memory tail cache keyed by `(path, file_size)`.
pub fn locate_local_pack_blob(
    dir: &std::path::Path,
    key: fg_model::ids::Key,
) -> Option<(fg_model::formats::Span, fg_model::wire::PackFile)> {
    type Cache = std::sync::Mutex<
        std::collections::HashMap<(std::path::PathBuf, u64), (std::ops::Range<u64>, LocalPackIndex)>,
    >;
    static TAIL_CACHE: std::sync::OnceLock<Cache> = std::sync::OnceLock::new();
    let cache = TAIL_CACHE.get_or_init(Default::default);
    for shard in std::fs::read_dir(dir).ok()?.flatten() {
        for entry in std::fs::read_dir(shard.path()).ok().into_iter().flatten().flatten() {
            let p = entry.path();
            if p.extension().and_then(|s| s.to_str()) != Some("pack") {
                continue;
            }
            let Ok(sz) = std::fs::metadata(&p).map(|m| m.len()) else { continue };
            let hit = cache
                .lock()
                .unwrap()
                .get(&(p.clone(), sz))
                .map(|(t, idx)| (t.clone(), idx.get(&key).copied()));
            let (tail, found) = match hit {
                Some(h) => h,
                None => {
                    let Some((tail, idx)) = read_local_pack_tail(&p) else { continue };
                    let found = idx.get(&key).copied();
                    let mut g = cache.lock().unwrap();
                    if g.len() > 2048 {
                        g.clear();
                    }
                    g.insert((p, sz), (tail.clone(), idx));
                    (tail, found)
                }
            };
            if let Some((pid, off, len)) = found {
                let id = fg_model::ids::FileId(pid);
                return Some((
                    fg_model::formats::Span { pack: id, off, len },
                    fg_model::wire::PackFile { id, size: sz, tail },
                ));
            }
        }
    }
    None
}

/// Searches remote (S3/R2/GCS/Az) `.pack` files with an in-memory tail cache keyed by `(url, path, size)`.
pub async fn locate_remote_pack_blob(
    store: &crate::objstore::Store,
    key: fg_model::ids::Key,
) -> fg_model::Result<Option<(fg_model::formats::Span, fg_model::wire::PackFile)>> {
    type RCache = std::sync::Mutex<
        std::collections::HashMap<(String, String, u64), (std::ops::Range<u64>, LocalPackIndex)>,
    >;
    static REMOTE_TAIL_CACHE: std::sync::OnceLock<RCache> = std::sync::OnceLock::new();
    let cache = REMOTE_TAIL_CACHE.get_or_init(Default::default);
    let url = store.url().as_str().to_owned();
    let objs = crate::cache_gc::list_prefix_sized(store, "blobs").await?;
    for (loc, sz, _) in objs {
        if !loc.ends_with(".pack") || sz < 8 {
            continue;
        }
        let ck = (url.clone(), loc.clone(), sz);
        let hit = cache.lock().unwrap().get(&ck).map(|(t, idx)| (t.clone(), idx.get(&key).copied()));
        let (tail, found) = match hit {
            Some(h) => h,
            None => {
                let obj_p = Path::from(loc.as_str());
                let win = sz.min(4096);
                let Ok(buf) = store.get(&obj_p, sz - win..sz).await else { continue };
                if buf.len() < 4 {
                    continue;
                }
                let flen = u32::from_le_bytes(buf[buf.len() - 4..].try_into().unwrap()) as u64;
                let Some(start) = sz.checked_sub(4).and_then(|e| e.checked_sub(flen)) else {
                    continue;
                };
                let json_bytes = if start >= sz - win {
                    let rel = (start - (sz - win)) as usize;
                    buf.slice(rel..buf.len() - 4)
                } else {
                    match store.get(&obj_p, start..sz - 4).await {
                        Ok(b) => b,
                        Err(_) => continue,
                    }
                };
                let Ok(idx) = serde_json::from_slice::<LocalPackIndex>(&json_bytes) else { continue };
                let tail = start..sz;
                let found = idx.get(&key).copied();
                let mut g = cache.lock().unwrap();
                if g.len() > 2048 {
                    g.clear();
                }
                g.insert(ck, (tail.clone(), idx));
                (tail, found)
            }
        };
        if let Some((pid, off, len)) = found {
            let id = fg_model::ids::FileId(pid);
            return Ok(Some((
                fg_model::formats::Span { pack: id, off, len },
                fg_model::wire::PackFile { id, size: sz, tail },
            )));
        }
    }
    Ok(None)
}

pub async fn build_ve_run_spec(
    store: &crate::objstore::Store,
    cat: &crate::commit::StoreCatalog,
    vt: &fg_model::edge::VeTableDef,
    ver: &str,
) -> fg_model::Result<Option<crate::sql::TableSpec>> {
    let run_id = cat.tag_job(ver).await?.unwrap_or_else(|| ver.to_owned());
    let Some(raw) = crate::store::load_run_snapshot(store, cat, &run_id).await? else { return Ok(None) };
    let entries: Vec<fg_model::edge::RunSnapshotEntry> =
        serde_json::from_slice(&raw).map_err(|e| fg_model::Error::Corrupt(format!("run snapshot: {e}")))?;
    let Some(entry) = entries.into_iter().find(|e| e.source_id == vt.source_id) else { return Ok(None) };
    let Some(mut spec) = crate::schema::build_ve_table_spec(store, cat, vt).await? else { return Ok(None) };
    let allow: std::collections::BTreeSet<_> = entry.supergroups.into_iter().collect();
    if !allow.is_empty() {
        spec.groups.retain(|g| allow.contains(&g.group));
    }
    for (col_or_path, eh) in entry.edges {
        if let Some(col) = vt.derived_edges.keys().find(|c| *c == &col_or_path)
            && eh != fg_model::ids::Key::default()
        {
            spec.groups.iter_mut().for_each(|g| {
                g.edge_overrides.insert(col.clone(), crate::sql::EdgeSource::EdgeFile(eh));
            });
        }
    }
    Ok(Some(spec))
}

#[cfg(test)]
#[path = "tests/local.rs"]
mod tests;
