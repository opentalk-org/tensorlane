//! Blob packing, streaming large-file packs, directory manifests, and Arrow blob column rewrites.

use super::Publisher;
use crate::serve::{Puts, StagedBlob};
use crate::storage;
use arrow_array::{Array, ArrayRef, StructArray, builder::FixedSizeBinaryBuilder, cast::AsArray};
use bytes::Bytes;
use fg_model::wire::{PackFile, Round};
use fg_model::{Error, Result, formats, formats::Span, ids::FileId, ids::Key};
use fg_store::objstore::Store;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use object_store::path::Path;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

pub(crate) type Put = Shared<BoxFuture<'static, std::result::Result<PackFile, String>>>;
pub(crate) type Packed = Arc<Mutex<BTreeMap<String, (Span, Put, Option<Arc<[u8]>>)>>>;

pub(crate) struct OpenPack {
    id: FileId,
    off: u64,
    entries: Vec<(String, Key, Span, Arc<[u8]>)>,
    put: Put,
    tx: tokio::sync::oneshot::Sender<std::result::Result<PackFile, String>>,
}

impl OpenPack {
    fn new(id: FileId) -> OpenPack {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let put = async move { rx.await.unwrap_or_else(|_| Err("checkpoint pack dropped".into())) }
            .boxed()
            .shared();
        OpenPack { id, off: 0, entries: vec![], put, tx }
    }
}

impl Publisher {
    pub async fn checkpoint(&mut self, store: &Store, hash: &str, bytes: Vec<u8>) -> Result<FileId> {
        let id = self.pack(store, hash, bytes).await?.pack;
        self.seal_pack()?;
        Ok(id)
    }

    pub async fn pack(&mut self, store: &Store, hash: &str, bytes: Vec<u8>) -> Result<Span> {
        if let Some(e) = self.packed.lock().unwrap().get(hash) {
            return Ok(e.0);
        }
        if let Some((span, pf)) = locate_blob_meta(store, hash).await? {
            self.record_reused_pack(hash, span, pf);
            return Ok(span);
        }
        let (key, len) = (storage::blob_key(hash)?, bytes.len() as u64);
        let fits = self.open_pack.as_ref().is_some_and(|p| {
            len <= fg_model::edge::BLOB_PACK_MAX as u64 && p.off + len <= storage::BLOB_PACK_TARGET as u64
        });
        if !fits {
            self.seal_pack()?;
        }
        let held = match self.open_pack.is_some().then(|| self.outbox.try_hold(len)) {
            Some(Some(h)) => (self.held.push(h), true).1,
            Some(None) => (self.publish_all(Round::Now).await?, false).1,
            None => false,
        };
        if !held {
            self.open_pack = Some(OpenPack::new(self.room(len).await?));
        }
        self.store = Some(store.clone());
        let open = self.open_pack.as_mut().expect("open pack");
        let (span, mem): (_, Arc<[u8]>) = (Span { pack: open.id, off: open.off, len }, bytes.into());
        open.off += len;
        open.entries.push((hash.to_owned(), key, span, mem.clone()));
        self.packed.lock().unwrap().insert(hash.to_owned(), (span, open.put.clone(), Some(mem)));
        Ok(span)
    }

    pub async fn pack_file(
        &mut self,
        store: &Store,
        hash: &str,
        path: Arc<tempfile::TempPath>,
        len: u64,
    ) -> Result<Span> {
        if let Some(e) = self.packed.lock().unwrap().get(hash) {
            return Ok(e.0);
        }
        if let Some((span, pf)) = locate_blob_meta(store, hash).await? {
            self.record_reused_pack(hash, span, pf);
            return Ok(span);
        }
        self.seal_pack()?;
        let (key, id) = (storage::blob_key(hash)?, self.room(len).await?);
        self.store = Some(store.clone());
        let span = Span { pack: id, off: 0, len };
        let tail_len = encode_pack_tail(&BTreeMap::from([(key, (id.0, 0, len))]))?.len() as u64;
        let size = len + tail_len;
        self.next.packs.push(PackFile { id, size, tail: len..size });
        self.next.pending.push(id);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let put: Put =
            async move { rx.await.unwrap_or_else(|_| Err("stream pack dropped".into())) }.boxed().shared();
        self.packed.lock().unwrap().insert(hash.to_owned(), (span, put.clone(), None));
        let (store, h) = (store.clone(), hash.to_owned());
        tokio::spawn(async move {
            let _ = tx.send(crate::serve::stream_pack(store, id, h, path).await);
        });
        self.landing.push((0, id, put));
        Ok(span)
    }

    async fn pack_dir_manifest(
        &mut self,
        store: &Store,
        hash: &str,
        bytes: Vec<u8>,
        puts: &Puts,
    ) -> Result<Span> {
        let Ok(mut v) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return self.pack(store, hash, bytes).await;
        };
        if let Some(entries) = v.get_mut("entries").and_then(|e| e.as_array_mut()) {
            for e in entries {
                let Some(mh) = e.get("h").and_then(|h| h.as_str()).map(str::to_owned) else { continue };
                let existing = self.packed.lock().unwrap().get(&mh).map(|x| x.0);
                let staged = if existing.is_some() { None } else { puts.lock().unwrap().remove(&mh) };
                let span = match (existing, staged) {
                    (Some(s), _) => Some(s),
                    (None, Some(StagedBlob::Mem(b))) => Some(self.pack(store, &mh, b).await?),
                    (None, Some(StagedBlob::File(p, l))) => Some(self.pack_file(store, &mh, p, l).await?),
                    (None, None) => None,
                };
                if let Some(s) = span {
                    let hex: String = formats::blob_at(s).iter().map(|b| format!("{b:02x}")).collect();
                    e["at"] = serde_json::Value::String(hex);
                }
            }
        }
        let enriched = serde_json::to_vec(&v).unwrap_or(bytes);
        self.pack(store, hash, enriched).await
    }

    pub(super) fn seal_pack(&mut self) -> Result<()> {
        let Some(open) = self.open_pack.take() else { return Ok(()) };
        let idx: PackIndex =
            open.entries.iter().map(|(_, k, s, _)| (*k, (open.id.0, s.off, s.len))).collect();
        let size = open.off + encode_pack_tail(&idx)?.len() as u64;
        self.next.packs.push(PackFile { id: open.id, size, tail: open.off..size });
        self.next.pending.push(open.id);
        let (store, packed, id, tx, entries) =
            (self.store.clone().expect("pack store"), self.packed.clone(), open.id, open.tx, open.entries);
        tokio::spawn(async move {
            let mut pack = PackWriter::new(id);
            let hashes: Vec<_> = entries
                .into_iter()
                .map(|(h, k, _, m)| (pack.push(k, bytes::Bytes::from_owner(m)), h).1)
                .collect();
            let res = pack.finish(&store).await.map_err(|e| e.to_string());
            if res.is_ok() {
                let mut map = packed.lock().unwrap();
                hashes.into_iter().for_each(|h| {
                    if let Some(e) = map.get_mut(&h).filter(|e| e.0.pack == id) {
                        e.2 = None;
                    }
                });
            }
            let _ = tx.send(res);
        });
        self.landing.push((0, id, open.put));
        Ok(())
    }

    fn record_reused_pack(&mut self, hash: &str, span: Span, pf: Option<PackFile>) {
        if let Some(pf) = pf
            && !self.next.packs.iter().any(|p| p.id == pf.id)
        {
            self.next.packs.push(pf);
        }
        let ready: Put =
            std::future::ready(Ok(PackFile { id: span.pack, size: 0, tail: 0..0 })).boxed().shared();
        self.packed.lock().unwrap().insert(hash.to_owned(), (span, ready, None));
    }

    pub(crate) fn put_blobs<'a>(
        &'a mut self,
        store: &'a Store,
        values: ArrayRef,
        puts: &'a Puts,
    ) -> BoxFuture<'a, Result<ArrayRef>> {
        Box::pin(async move {
            if let Some(s) = values.as_struct_opt() {
                if let Some(at_idx) = formats::blob_at_idx(s.fields()) {
                    let (hashes, ats) =
                        (s.column(0).as_string::<i32>(), s.column(at_idx).as_fixed_size_binary());
                    if (0..s.len()).all(|i| hashes.is_null(i) || ats.is_valid(i)) {
                        return Ok(values);
                    }
                    let mut at = FixedSizeBinaryBuilder::with_capacity(s.len(), 16);
                    for i in 0..s.len() {
                        let h = hashes.is_valid(i).then(|| hashes.value(i));
                        let mut span = h.and_then(|h| self.packed.lock().unwrap().get(h).map(|e| e.0));
                        let put = h
                            .filter(|_| span.is_none() && ats.is_null(i))
                            .and_then(|h| Some((h, puts.lock().unwrap().remove(h)?)));
                        if let Some((h, staged)) = put {
                            span = Some(match staged {
                                StagedBlob::Mem(bytes)
                                    if bytes.starts_with(b"{\"_fg_dir\":1,\"entries\":[") =>
                                {
                                    self.pack_dir_manifest(store, h, bytes, puts).await?
                                }
                                StagedBlob::Mem(bytes) => self.pack(store, h, bytes).await?,
                                StagedBlob::File(path, len) => self.pack_file(store, h, path, len).await?,
                            });
                        } else if span.is_none()
                            && ats.is_null(i)
                            && let Some(h) = h
                            && let Some((found, pf)) = locate_blob_meta(store, h).await?
                        {
                            self.record_reused_pack(h, found, pf);
                            span = Some(found);
                        }
                        match (ats.is_valid(i), span) {
                            (true, _) => at.append_value(ats.value(i))?,
                            (false, Some(span)) => at.append_value(formats::blob_at(span))?,
                            (false, None) => at.append_null(),
                        }
                    }
                    self.seal_pack()?;
                    let mut cols = s.columns().to_vec();
                    cols[at_idx] = Arc::new(at.finish()) as ArrayRef;
                    return Ok(Arc::new(StructArray::try_new(s.fields().clone(), cols, s.nulls().cloned())?));
                }
                let (mut cols, mut changed) = (Vec::with_capacity(s.num_columns()), false);
                for c in s.columns() {
                    let next = self.put_blobs(store, c.clone(), puts).await?;
                    changed |= !Arc::ptr_eq(&next, c);
                    cols.push(next);
                }
                return Ok(match changed {
                    true => Arc::new(StructArray::try_new(s.fields().clone(), cols, s.nulls().cloned())?),
                    false => values,
                });
            }
            if let Some(l) = values.as_list_opt::<i32>() {
                let next = self.put_blobs(store, l.values().clone(), puts).await?;
                if !Arc::ptr_eq(&next, l.values()) {
                    let arrow_schema::DataType::List(f) = l.data_type() else { unreachable!() };
                    let f = Arc::new(f.as_ref().clone().with_data_type(next.data_type().clone()));
                    return Ok(Arc::new(arrow_array::ListArray::try_new(
                        f,
                        l.offsets().clone(),
                        next,
                        l.nulls().cloned(),
                    )?));
                }
            } else if let Some(l) = values.as_list_opt::<i64>() {
                let next = self.put_blobs(store, l.values().clone(), puts).await?;
                if !Arc::ptr_eq(&next, l.values()) {
                    let arrow_schema::DataType::LargeList(f) = l.data_type() else { unreachable!() };
                    let f = Arc::new(f.as_ref().clone().with_data_type(next.data_type().clone()));
                    return Ok(Arc::new(arrow_array::LargeListArray::try_new(
                        f,
                        l.offsets().clone(),
                        next,
                        l.nulls().cloned(),
                    )?));
                }
            }
            Ok(values)
        })
    }
}

pub(crate) fn blob_key(hash: &str) -> Result<Key> {
    if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut raw = [0u8; 16];
        for (i, slot) in raw.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hash[i * 2..i * 2 + 2], 16)
                .map_err(|_| fg_model::Error::Invalid(format!("blob hash {hash:?}")))?;
        }
        return Ok(Key(raw));
    }
    Ok(Key::derive(fg_model::ids::Domain::Cell, &[hash.as_bytes()]))
}

pub(crate) fn holds_blobs(schema: &arrow_schema::Schema) -> bool {
    use arrow_schema::DataType;
    fn has(dt: &DataType) -> bool {
        match dt {
            DataType::Struct(fs) => formats::is_any_blob(fs) || fs.iter().any(|f| has(f.data_type())),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => has(f.data_type()),
            _ => false,
        }
    }
    schema.fields().iter().any(|f| has(f.data_type()))
}

type PackIndex = BTreeMap<Key, (u64, u64, u64)>;

pub(crate) fn encode_pack_tail(index: &PackIndex) -> Result<Vec<u8>> {
    let mut tail = serde_json::to_vec(index).map_err(|e| Error::Failed(e.to_string()))?;
    let n = u32::try_from(tail.len()).map_err(|_| Error::Invalid("pack tail > 4G".into()))?;
    tail.extend_from_slice(&n.to_le_bytes());
    Ok(tail)
}

pub(crate) struct PackWriter {
    id: FileId,
    buf: Vec<u8>,
    index: PackIndex,
}

impl PackWriter {
    pub(crate) fn new(id: FileId) -> Self {
        Self { id, buf: Vec::new(), index: BTreeMap::new() }
    }
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }
    pub(crate) fn push(&mut self, key: Key, bytes: Bytes) {
        let (off, len) = (self.buf.len() as u64, bytes.len() as u64);
        self.buf.extend_from_slice(&bytes);
        self.index.insert(key, (self.id.0, off, len));
    }
    pub(crate) async fn finish(mut self, store: &Store) -> Result<PackFile> {
        let data_len = self.buf.len() as u64;
        self.buf.extend_from_slice(&encode_pack_tail(&self.index)?);
        let size = self.buf.len() as u64;
        let path = Path::from(fg_store::store::blob_pack_path(self.id.0));
        store.put(&path, Bytes::from(self.buf)).await?;
        Ok(PackFile { id: self.id, size, tail: data_len..size })
    }
}

pub(crate) use crate::zset::StreamPack;

pub(crate) async fn read_blob(store: &Store, span: Span, range: Range<u64>) -> Result<Bytes> {
    read_blob_with_key(store, None, span, range).await
}

pub(crate) async fn read_blob_with_key(
    store: &Store,
    key: Option<Key>,
    span: Span,
    range: Range<u64>,
) -> Result<Bytes> {
    let r = range.start.min(span.len)..range.end.min(span.len);
    if r.is_empty() {
        return Ok(Bytes::new());
    }
    if span.pack.0 == 0 {
        let key = key.ok_or_else(|| Error::NotFound("standalone blob requires key".into()))?;
        return store.get(&Path::from(fg_model::edge::blob_standalone_path(key)), r).await;
    }
    if let Some(hit) =
        super::packs::cached_pack_range(store, span.pack.0, span.off + r.start..span.off + r.end).await
    {
        return Ok(hit);
    }
    if span.off + span.len <= u32::MAX as u64 {
        let desc = fg_model::edge::BlobDesc::packed(
            key.unwrap_or_default(),
            span.pack.0,
            span.off as u32,
            span.len as u32,
        );
        return Ok(Bytes::from(fg_store::store::read_heavy_blob_range(store, None, &desc, r).await?));
    }
    let path = Path::from(fg_store::store::blob_pack_path(span.pack.0));
    store.get(&path, span.off + r.start..span.off + r.end).await
}

pub(crate) async fn locate_blob(store: &Store, hash: &str) -> Result<Option<Span>> {
    Ok(locate_blob_meta(store, hash).await?.map(|(s, _)| s))
}

async fn locate_blob_meta(store: &Store, hash: &str) -> Result<Option<(Span, Option<PackFile>)>> {
    let Ok(key) = blob_key(hash) else { return Ok(None) };
    let sp = Path::from(fg_model::edge::blob_standalone_path(key));
    if let Some(len) = store.head(&sp).await? {
        return Ok(Some((Span { pack: FileId(0), off: 0, len }, None)));
    }
    match store.local_packs() {
        Some(dir) => tokio::task::spawn_blocking(move || {
            fg_store::local::locate_local_pack_blob(&dir, key).map(|(s, pf)| (s, Some(pf)))
        })
        .await
        .map_err(|e| Error::Failed(e.to_string())),
        None => Ok(fg_store::local::locate_remote_pack_blob(store, key).await?.map(|(s, pf)| (s, Some(pf)))),
    }
}

pub(crate) fn prefetch_blobs(store: &Store, batch: &arrow_array::RecordBatch) {
    if holds_blobs(batch.schema_ref()) {
        super::packs::prefetch_packs(store, batch);
    }
}
