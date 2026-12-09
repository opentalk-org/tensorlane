//! Publisher part sender, checkpoint packs (O-R9), and transient-refusal repack/resend.

use super::{Entry, Publisher, Put};
use crate::storage::{self, FileRef, PackWriter};
use crate::upload::Outbox;
use fg_link::Stream;
use fg_model::wire::{DataFile, ErrorKind, Ids, Landed, Msg, Part, Refused};
use fg_model::{Error, Result, formats, formats::Span, ids::FileId};
use fg_store::objstore::Store;
use futures::FutureExt;
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::VecDeque;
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

pub(crate) fn data_file(id: FileId, f: FileRef) -> DataFile {
    let columns =
        f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::field_text(c))).collect();
    DataFile { id, rows: f.rows, size: f.size, tail: f.tail, columns, extra: f.extra, span: f.span }
}

pub(super) fn pos_at(rows: &arrow_array::RecordBatch, last: bool) -> Option<fg_model::ids::Pos> {
    let i = if last { rows.num_rows().checked_sub(1)? } else { (rows.num_rows() > 0).then_some(0)? };
    pos_at_row(rows, i)
}

pub(super) fn pos_at_row(rows: &arrow_array::RecordBatch, i: usize) -> Option<fg_model::ids::Pos> {
    let list = rows.column_by_name("_pos")?.as_any().downcast_ref::<arrow_array::ListArray>()?;
    fg_model::ids::Pos::from_arrow(&list.slice(i, 1)).ok()?.pop()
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
                let r = storage::dataset_rows(name, &b, job, at)?;
                (at.1 += r.num_rows() as i64, Ok::<_, Error>(r)).1
            })
            .collect::<Result<_>>()?;
        let rows = concat_batches(&norm[0].schema(), &norm)?;
        let (id, own, store) =
            (self.room(rows.get_array_memory_size() as u64).await?, t == self.table(), store.clone());
        self.errors_to = Some((name, job, t, at));
        let write = async move {
            let f = data_file(id, storage::write_fragment(&store, t, id, &rows).await?);
            Ok(if own { Entry::File(f) } else { Entry::Record(f) })
        };
        self.writing.push((id, tokio::spawn(write)));
        Ok(())
    }

    pub async fn write_records(&mut self, store: &Store) -> Result<()> {
        self.write_errors(store).await?;
        let mut siblings = std::mem::take(&mut self.siblings);
        let mut done = Ok(());
        for i in 0..siblings.len() {
            if !siblings[i].errors.is_empty() {
                std::mem::swap(self, &mut siblings[i]);
                self.siblings = siblings;
                done = self.write_errors(store).await;
                siblings = std::mem::take(&mut self.siblings);
                std::mem::swap(self, &mut siblings[i]);
                if done.is_err() {
                    break;
                }
            }
        }
        self.siblings = siblings;
        done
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

    pub(crate) fn group_of(&self, file: FileId) -> Option<fg_model::ids::Key> {
        self.unacked.lock().unwrap().iter().rev().find_map(|(_, p)| {
            p.files.iter().find(|f| f.id == file).and_then(|f| {
                f.extra.iter().find_map(|e| match e.map {
                    fg_model::part::MapKind::Group(k) => Some(k),
                    _ => None,
                })
            })
        })
    }

    async fn recast(&mut self, part: &mut Part) -> Result<()> {
        let Some(store) = self.store.clone() else { return Ok(()) };
        for f in &mut part.files {
            let g = f
                .extra
                .iter()
                .find_map(|e| match e.map {
                    fg_model::part::MapKind::Group(k) => Some(k),
                    _ => None,
                })
                .unwrap_or_else(|| storage::group_key(self.table, f.id));
            let rows = storage::one_batch(fg_store::store::read_group(&store, g).await?)?;
            let rows = crate::feed::live::cast_up(&mut self.types, &rows)?;
            let written = storage::write_indexed(&store, self.table, f.id, &rows, &self.index).await?;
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
                    None => storage::read_blob(&store, span, 0..span.len).await?,
                };
                let s = Span { pack: new_id, off: w.len() as u64, len: bytes.len() as u64 };
                moved.push((hash.clone(), s));
                w.push(storage::blob_key(&hash)?, bytes);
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

type PackFut = futures::future::Shared<futures::future::BoxFuture<'static, Option<bytes::Bytes>>>;
static PACK_INFLIGHT: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<(String, u64), PackFut>>,
> = std::sync::OnceLock::new();

pub(crate) async fn cached_pack_range(
    store: &Store,
    pid: u64,
    r: std::ops::Range<u64>,
) -> Option<bytes::Bytes> {
    let key = (store.url().as_str().to_owned(), pid);
    let fut = PACK_INFLIGHT.get_or_init(Default::default).lock().unwrap().get(&key).cloned()?;
    let bytes = fut.await?;
    let (s, e) = (r.start as usize, r.end as usize);
    (e <= bytes.len()).then(|| bytes.slice(s..e))
}

pub(crate) fn prefetch_packs(store: &Store, batch: &arrow_array::RecordBatch) {
    if store.local_packs().is_some() {
        return;
    }
    use arrow_array::{Array, cast::AsArray};
    use futures::FutureExt;
    use std::collections::BTreeSet;
    fn collect(a: &dyn Array, out: &mut BTreeSet<u64>) {
        if let Some(s) = a.as_struct_opt() {
            if s.num_columns() == 3
                && s.fields()[2].name() == "at"
                && let Some(ats) = s.column(2).as_fixed_size_binary_opt()
            {
                for i in 0..ats.len() {
                    if ats.is_valid(i) && ats.value(i).len() >= 4 {
                        let pid = u64::from(u32::from_le_bytes(ats.value(i)[0..4].try_into().unwrap()));
                        if pid > 0 {
                            out.insert(pid);
                        }
                    }
                }
            } else {
                s.columns().iter().for_each(|c| collect(c.as_ref(), out));
            }
        } else if let Some(l) = a.as_list_opt::<i32>() {
            collect(l.values().as_ref(), out);
        }
    }
    let mut packs = BTreeSet::new();
    batch.columns().iter().for_each(|c| collect(c.as_ref(), &mut packs));
    let url = store.url().to_string();
    let seen = PACK_INFLIGHT.get_or_init(Default::default);
    let mut g = seen.lock().unwrap();
    for pid in packs {
        if g.len() > 256 {
            g.clear();
        }
        g.entry((url.clone(), pid)).or_insert_with(|| {
            let s = store.clone();
            let p = object_store::path::Path::from(fg_store::store::blob_pack_path(pid));
            let handle = tokio::spawn(async move { s.get_whole(&p).await.ok() });
            async move { handle.await.ok().flatten() }.boxed().shared()
        });
    }
}

pub(crate) async fn keymap_lookup_rows(
    store: &Store,
    runs: &[crate::storage::Run],
    keys: &[fg_model::ids::Key],
) -> Result<Vec<Option<fg_model::formats::Row>>> {
    let slices: Vec<_> = runs.iter().map(|r| (&r.path, r.tail.clone())).collect();
    let hits = fg_store::lancefile::probe_lsm_slices_indexed(store, &slices, keys).await?;
    Ok(hits
        .into_iter()
        .map(|h| match h {
            Some((ri, fg_model::edge::IndexValue::Inline(b)))
                if b.len() == <fg_model::formats::Row as fg_model::formats::Payload>::WIDTH =>
            {
                let mut r = <fg_model::formats::Row as fg_model::formats::Payload>::get(&b);
                if r.file == FileId(0) {
                    r.file = runs[ri].file;
                }
                Some(r)
            }
            _ => None,
        })
        .collect())
}

pub(crate) async fn keymap_lookup<P: fg_model::formats::Payload>(
    store: &Store,
    runs: &[crate::storage::Run],
    keys: &[fg_model::ids::Key],
) -> Result<Vec<Option<P>>> {
    let mut out = vec![None; keys.len()];
    for run in runs.iter().rev() {
        let need: Vec<_> =
            keys.iter().enumerate().filter(|(i, _)| out[*i].is_none()).map(|(_, &k)| k).collect();
        if need.is_empty() {
            break;
        }
        if run.tail.is_empty() {
            continue;
        }
        let hits = fg_store::index::probe_lsm_slice(store, &run.path, run.tail.clone(), &need).await?;
        for (i, k) in keys.iter().enumerate() {
            if out[i].is_none()
                && let Some(fg_model::edge::IndexValue::Inline(b)) = hits.get(k)
                && b.len() == P::WIDTH
            {
                out[i] = Some(P::get(b));
            }
        }
    }
    Ok(out)
}
