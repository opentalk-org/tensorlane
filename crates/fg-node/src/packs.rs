//! Publisher part sender, checkpoint packs (O-R9), and transient-refusal repack/resend.

use super::{Entry, Publisher};
use crate::{serve::Puts, upload::Outbox};
use arrow_array::{Array, ArrayRef, StructArray, builder::FixedSizeBinaryBuilder, cast::AsArray};
use fg_link::Stream;
use fg_model::wire::{DataFile, ErrorKind, Ids, Landed, Msg, PackFile, Part, Refused, Round};
use fg_model::{Error, Result, formats, formats::Span, ids::FileId, ids::Key};
use fg_store::{blobs::PackWriter, objstore::Store, tables::FileRef};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

pub(crate) const IN_FLIGHT: usize = 8;

pub(crate) enum Send {
    Part { ids: Option<Ids>, part: Part, writes: Vec<Write>, landing: Vec<(u64, FileId, Put)> },
    Again(Option<Ids>, Part),
    Flush(tokio::sync::oneshot::Sender<()>),
}
type Write = tokio::task::JoinHandle<Result<Entry>>;

pub(crate) type Unacked = Arc<Mutex<VecDeque<(Option<Ids>, Part)>>>;

pub(crate) async fn sender(
    mut rx: mpsc::Receiver<Send>,
    stream: Arc<Stream>,
    outbox: Arc<Outbox>,
    unacked: Unacked,
) -> Result<()> {
    let send = async |ids: Option<Ids>, part: Part| {
        if let Some(ids) = ids {
            outbox.waiting(stream.send(Msg::Ids(ids))).await?;
        }
        outbox.waiting(stream.send(Msg::Part(Box::new(part)))).await
    };
    while let Some(s) = rx.recv().await {
        match s {
            Send::Flush(done) => _ = done.send(()),
            Send::Again(ids, part) => send(ids, part).await?,
            Send::Part { ids, mut part, writes, landing } => {
                for w in writes {
                    match w.await.map_err(|e| Error::Failed(e.to_string()))?? {
                        Entry::File(f) => part.files.push(f),
                        Entry::Cell(c) => part.cells.push(c),
                        Entry::Record(f) => part.errors.push(f),
                    }
                }
                {
                    let (acked, mut u) = (outbox.acked(), unacked.lock().unwrap());
                    u.retain(|p| p.1.seq > acked);
                    u.push_back((ids.clone(), part.clone()));
                }
                send(ids, part).await?;
                for (seq, id, put) in landing {
                    let (stream, landed) = (stream.clone(), Msg::Landed(Landed { seq, files: vec![id] }));
                    tokio::spawn(async move {
                        if put.await.is_ok() {
                            _ = stream.send(landed).await;
                        }
                    });
                }
            }
        }
    }
    Ok(())
}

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

pub(crate) fn data_file(id: FileId, f: FileRef) -> DataFile {
    let columns =
        f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::field_text(c))).collect();
    DataFile { id, rows: f.rows, size: f.size, tail: f.tail, columns, extra: f.extra, span: f.span }
}

impl Publisher {
    pub async fn write_errors(&mut self, store: &Store) -> Result<()> {
        if self.errors.is_empty() {
            return Ok(());
        }
        let err = || Error::Invalid("records, but the lease names no block of their dataset".into());
        let (name, job, t, mut at) = self.errors_to.ok_or_else(err)?;
        let norm: Vec<_> = std::mem::take(&mut self.errors)
            .into_iter()
            .map(|b| {
                let r = fg_store::system::dataset_rows(name, &b, job, at)?;
                (at.1 += r.num_rows() as i64, Ok::<_, Error>(r)).1
            })
            .collect::<Result<_>>()?;
        let rows = concat_batches(&norm[0].schema(), &norm)?;
        let (id, own, store) =
            (self.room(rows.get_array_memory_size() as u64).await?, t == self.table(), store.clone());
        self.errors_to = Some((name, job, t, at));
        let write = async move {
            let f = data_file(id, fg_store::tables::write_fragment(&store, t, id, &rows).await?);
            Ok(if own { Entry::File(f) } else { Entry::Record(f) })
        };
        self.writing.push((id, tokio::spawn(write)));
        Ok(())
    }

    pub async fn write_records(&mut self, store: &Store) -> Result<()> {
        self.write_errors(store).await?;
        for i in 0..self.siblings.len() {
            if !self.siblings[i].errors.is_empty() && !self.outbox.has_id() {
                self.publish_all(Round::Now).await?;
            }
            self.siblings[i].write_errors(store).await?;
        }
        Ok(())
    }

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
            let hashes: Vec<_> =
                entries.into_iter().map(|(h, k, _, m)| (pack.push(k, m.to_vec().into()), h).1).collect();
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
                        if let Some((h, bytes)) = put {
                            span = Some(self.pack(store, h, bytes).await?);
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

    pub(super) async fn enqueue(&mut self, s: Send) -> Result<()> {
        self.handoff(s, true).await
    }
    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.flushed(true).await
    }
    async fn handoff(&mut self, s: Send, answer: bool) -> Result<()> {
        let sends = self.sends.clone();
        let sent = async move { sends.send(s).await };
        let sent = if answer { self.awaiting(sent).await? } else { sent.await };
        if sent.is_err() { Err(self.sender_failed().await) } else { Ok(()) }
    }
    async fn flushed(&mut self, answer: bool) -> Result<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handoff(Send::Flush(tx), answer).await?;
        let done = if answer { self.awaiting(rx).await? } else { rx.await };
        if done.is_err() { Err(self.sender_failed().await) } else { Ok(()) }
    }

    async fn sender_failed(&mut self) -> Error {
        match self.sender.take() {
            Some(h) => match h.await {
                Ok(Err(e)) => e,
                Ok(Ok(())) => Error::Failed("the part sender ended".into()),
                Err(e) => Error::Failed(e.to_string()),
            },
            None => Error::Failed("the part sender ended".into()),
        }
    }

    pub(crate) async fn land_pending(&mut self) -> Result<()> {
        let pending: Vec<Put> = self.landing.iter().filter(|l| l.0 == 0).map(|l| l.2.clone()).collect();
        for put in pending {
            put.await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))?;
        }
        Ok(())
    }

    pub async fn land(&mut self, all: bool) -> Result<()> {
        let done = |l: &(u64, FileId, Put)| l.0 > 0 && (all || l.2.peek().is_some());
        let (done, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.landing).into_iter().partition(done);
        self.landing = rest;
        for (_, _, put) in done {
            put.await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))?;
        }
        Ok(())
    }

    pub(super) async fn awaiting<T>(&mut self, f: impl Future<Output = T>) -> Result<T> {
        tokio::pin!(f);
        loop {
            tokio::select! {
                v = &mut f => return Ok(v),
                Some(r) = self.refused.recv() => Box::pin(self.refusal(r)).await?,
            }
        }
    }

    pub(super) async fn refusal(&mut self, r: Refused) -> Result<()> {
        if r.kind != ErrorKind::Transient {
            return Err(Error::Failed(format!("part {} was refused: {}", r.seq, r.why)));
        }
        if self.stale.remove(&r.seq) {
            return Ok(());
        }
        self.flushed(false).await?;
        let (acked, mut parts) = (self.outbox.acked(), std::mem::take(&mut *self.unacked.lock().unwrap()));
        let last = parts.back().map_or(r.seq, |p| p.1.seq);
        for (n, t) in &r.cast {
            let f: arrow_schema::Field =
                serde_json::from_str(t).map_err(|e| Error::Corrupt(format!("{n}: {e}")))?;
            self.types.insert(n.clone(), f.data_type().clone());
        }
        for (ids, part) in parts.iter_mut().filter(|p| p.1.seq >= r.seq && p.1.seq > acked) {
            if !r.cast.is_empty() {
                self.recast(part).await?;
            }
            self.repack(part).await?;
            self.handoff(Send::Again(ids.clone(), part.clone()), false).await?;
        }
        let mut unacked = self.unacked.lock().unwrap();
        *unacked = parts.into_iter().chain(unacked.drain(..)).collect();
        self.stale = (r.seq + 1..=last).collect();
        Ok(())
    }

    async fn recast(&mut self, part: &mut Part) -> Result<()> {
        let Some(store) = self.store.clone() else { return Ok(()) };
        for f in &mut part.files {
            let rows = fg_store::tables::fragment_file(&store, self.table, f.id, f.size).await?;
            let rows = crate::feed::live::cast_up(&mut self.types, &rows)?;
            let written =
                fg_store::tables::write_indexed(&store, self.table, f.id, &rows, (&self.index, &[])).await?;
            *f = super::data_file(f.id, written);
        }
        Ok(())
    }

    async fn repack(&mut self, part: &mut Part) -> Result<()> {
        for pack in &mut part.packs {
            let old = pack.id;
            let mut found: Vec<_> = {
                let map = self.packed.lock().unwrap();
                map.iter().filter(|e| e.1.0.pack == old).map(|e| (e.0.clone(), e.1.clone())).collect()
            };
            let Some(store) = self.store.clone().filter(|_| !found.is_empty()) else { continue };
            found.sort_by_key(|e| e.1.0.off);
            found[0].1.1.clone().await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))?;
            let (outbox, mut moved) = (self.outbox.clone(), vec![]);
            let new_id = Box::pin(outbox.id()).await;
            let mut w = PackWriter::new(new_id);
            for (hash, (span, _, mem)) in found {
                let bytes = match mem {
                    Some(m) => m.to_vec().into(),
                    None => fg_store::blobs::read(&store, span, 0..span.len).await?,
                };
                let s = Span { pack: new_id, off: w.len() as u64, len: bytes.len() as u64 };
                moved.push((hash.clone(), s));
                w.push(fg_store::blobs::key(&hash)?, bytes);
            }
            *pack = w.finish(&store).await?;
            let done: Put = futures::future::ready(Ok(pack.clone())).boxed().shared();
            let mut map = self.packed.lock().unwrap();
            moved.iter().for_each(|(h, s)| _ = map.insert(h.clone(), (*s, done.clone(), None)));
            drop(map);
            for link in &mut part.links {
                let at = link.state.as_ref().and_then(|h| moved.iter().find(|(k, _)| k == h));
                at.inspect(|(_, s)| link.state_at = Some(formats::blob_at(*s)));
            }
            self.landing.retain(|l| l.1 != old);
            part.pending.retain(|f| *f != old);
        }
        Ok(())
    }
}
