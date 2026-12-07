//! Blob packing, streaming large-file packs, directory manifests, and Arrow blob column rewrites.

use super::Publisher;
use crate::serve::{Puts, StagedBlob};
use arrow_array::{Array, ArrayRef, StructArray, builder::FixedSizeBinaryBuilder, cast::AsArray};
use fg_model::wire::{PackFile, Round};
use fg_model::{Result, formats, formats::Span, ids::FileId, ids::Key};
use fg_store::{blobs::PackWriter, objstore::Store};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use std::collections::BTreeMap;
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
        let (key, len) = (fg_store::blobs::key(hash)?, bytes.len() as u64);
        let fits = self.open_pack.as_ref().is_some_and(|p| {
            len <= fg_store::blobs::OWN_PACK as u64 && p.off + len <= fg_store::blobs::PACK as u64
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
        self.seal_pack()?;
        let (key, id) = (fg_store::blobs::key(hash)?, self.room(len).await?);
        self.store = Some(store.clone());
        let span = Span { pack: id, off: 0, len };
        let size = len + formats::encode(&[(key, span)])?.len() as u64;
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
        let mut sorted: Vec<_> = open.entries.iter().map(|(_, k, s, _)| (*k, *s)).collect();
        sorted.sort_by_key(|e| e.0);
        let size = open.off + formats::encode(&sorted)?.len() as u64;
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

    pub(crate) fn put_blobs<'a>(
        &'a mut self,
        store: &'a Store,
        values: ArrayRef,
        puts: &'a Puts,
    ) -> BoxFuture<'a, Result<ArrayRef>> {
        Box::pin(async move {
            if let Some(s) = values.as_struct_opt() {
                if formats::is_blob(s.fields()) {
                    let (hashes, ats) = (s.column(0).as_string::<i32>(), s.column(2).as_fixed_size_binary());
                    if ats.null_count() == s.null_count() {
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
                        }
                        match (ats.is_valid(i), span) {
                            (true, _) => at.append_value(ats.value(i))?,
                            (false, Some(span)) => at.append_value(formats::blob_at(span))?,
                            (false, None) => at.append_null(),
                        }
                    }
                    self.seal_pack()?;
                    let cols =
                        vec![s.column(0).clone(), s.column(1).clone(), Arc::new(at.finish()) as ArrayRef];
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
            }
            Ok(values)
        })
    }
}
