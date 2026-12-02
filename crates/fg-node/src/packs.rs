//! A publisher's sender and checkpoint packs. One task sends the parts, in seq order, each once
//! its files' PUTs landed: the lease goes on meanwhile. Checkpoint packs: each checkpoint is a pack of its own, named by its part as
//! pending while its PUT runs, then `Landed` (O-R9). This lease's chain hosts read them back by
//! hash (`Packed`), before or after they land. When a round names a pack a GC sweep marked, the
//! coordinator refuses that part and every later one (`Refused { Transient }`): the publisher
//! copies the refused parts' checkpoints to fresh packs and sends the parts again, in order,
//! under the same seqs. Failure records go out the same way, as fragments of `fg.errors`.

use super::{Entry, Publisher};
use crate::serve::Puts;
use crate::upload::Outbox;
use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StructArray};
use fg_link::Stream;
use fg_model::formats::{self, Span};
use fg_model::ids::FileId;
use fg_model::wire::{DataFile, ErrorKind, Ids, Landed, Msg, PackFile, Part, Refused, Round};
use fg_model::{Error, Result};
use fg_store::blobs::PackWriter;
use fg_store::objstore::Store;
use fg_store::tables::FileRef;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Parts handed to the sender and not yet sent, at most: the edge credit of parts in flight.
pub(crate) const IN_FLIGHT: usize = 8;

/// What the sender sends, in order: a part once its files' PUTs (`writes`) landed, then its
/// checkpoints' `Landed` as each lands; a part again (a rewind); or a mark that all before went.
pub(crate) enum Send {
    Part { ids: Option<Ids>, part: Part, writes: Vec<Write>, landing: Vec<(u64, FileId, Put)> },
    Again(Option<Ids>, Part),
    Flush(tokio::sync::oneshot::Sender<()>),
}
type Write = tokio::task::JoinHandle<Result<Entry>>;

/// Sent parts not yet acked, each with its `Ids`, for a resend.
pub(crate) type Unacked = Arc<Mutex<VecDeque<(Option<Ids>, Part)>>>;

/// Sends a publisher's parts in seq order, each once its PUTs landed, so the lease never waits
/// for a PUT and part N+1's files upload while part N's round commits. Ends at the first error.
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
                // Each `Landed` goes as its PUT finishes, not with the next part: the round that
                // commits the part waits for it (O-R9). `land` still reports a failed PUT.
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

/// A checkpoint pack's PUT; its error as text, as the result is shared.
pub(crate) type Put = Shared<BoxFuture<'static, std::result::Result<PackFile, String>>>;

/// This lease's checkpoints by blob hash: where each is and its PUT.
pub(crate) type Packed = Arc<Mutex<BTreeMap<String, (Span, Put)>>>;

/// The part entry of fragment `id`, written as `f`.
pub(crate) fn data_file(id: FileId, f: FileRef) -> DataFile {
    let columns = f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::field_text(c)));
    let (columns, extra, span) = (columns.collect(), f.extra, f.span);
    DataFile { id, rows: f.rows, size: f.size, tail: f.tail, columns, extra, span }
}

impl Publisher {
    /// Writes the records buffered so far (failure records, or call records) as one fragment of
    /// `errors_to`'s dataset, its rows at the next positions of the lease's block of it: a file of
    /// the next part when it is this publisher's table (`fg.calls`), else one of its `errors`.
    pub async fn write_errors(&mut self, store: &Store) -> Result<()> {
        let Some(first) = self.errors.first() else { return Ok(()) };
        let records = concat_batches(&first.schema(), &std::mem::take(&mut self.errors))?;
        let no_block = || Error::Invalid("records, but the lease names no block of their dataset".into());
        let (name, job, t, at) = self.errors_to.ok_or_else(no_block)?;
        let rows = fg_store::system::dataset_rows(name, &records, job, at)?;
        let (id, own, store) =
            (self.room(rows.get_array_memory_size() as u64).await?, t == self.table(), store.clone());
        self.errors_to = Some((name, job, t, (at.0, at.1 + rows.num_rows() as i64)));
        let write = async move {
            let f = data_file(id, fg_store::tables::write_fragment(&store, t, id, &rows).await?);
            Ok(if own { Entry::File(f) } else { Entry::Record(f) })
        };
        self.writing.push((id, tokio::spawn(write)));
        Ok(())
    }

    /// Writes the records of each table of the lease. A sibling short of file ids first publishes
    /// every table, as this publisher does (`space`): the round that refills them sees their use.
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

    /// Packs checkpoint `bytes` (blob `hash`, 64 hex) as a pack of its own, named by the next part
    /// as pending while its PUT runs (O-R9); `Landed` follows the PUT (`land`). Returns the pack.
    pub async fn checkpoint(&mut self, store: &Store, hash: &str, bytes: Vec<u8>) -> Result<FileId> {
        let (key, len) = (fg_store::blobs::key(hash)?, bytes.len() as u64);
        let id = self.room(len).await?;
        let run = formats::encode(&[(key, Span { pack: id, off: 0, len })])?;
        let size = len + run.len() as u64;
        self.next.packs.push(PackFile { id, size, tail: len..size });
        self.next.pending.push(id);
        self.store = Some(store.clone());
        let store = store.clone();
        let put = tokio::spawn(async move {
            let mut pack = PackWriter::new(id);
            pack.push(key, bytes.into());
            pack.finish(&store).await
        });
        let put = async move { put.await.map_err(|e| e.to_string())?.map_err(|e| e.to_string()) };
        let put = put.boxed().shared();
        self.packed.lock().unwrap().insert(hash.to_owned(), (Span { pack: id, off: 0, len }, put.clone()));
        self.landing.push((0, id, put));
        Ok(id)
    }

    /// `values` with each blob a worker put (a `{hash, at}` struct with no `at`, its bytes in
    /// `puts`) packed as a pack of its own and its `at` set; one packed here already is reused.
    pub(crate) async fn put_blobs(
        &mut self,
        store: &Store,
        values: ArrayRef,
        puts: &Puts,
    ) -> Result<ArrayRef> {
        let Some(s) = values.as_struct_opt().filter(|s| formats::is_blob(s.fields())) else {
            return Ok(values);
        };
        let (hashes, ats) = (s.column(0).as_string::<i32>(), s.column(2).as_fixed_size_binary());
        if ats.null_count() == s.null_count() {
            return Ok(values);
        }
        let mut at = FixedSizeBinaryBuilder::with_capacity(s.len(), 16);
        for i in 0..s.len() {
            let h = hashes.is_valid(i).then(|| hashes.value(i));
            let mut span = h.and_then(|h| self.packed.lock().unwrap().get(h).map(|e| e.0));
            let put = h.filter(|_| span.is_none() && ats.is_null(i));
            let put = put.and_then(|h| Some((h, puts.lock().unwrap().remove(h)?)));
            if let Some((h, bytes)) = put {
                let len = bytes.len() as u64;
                span = Some(Span { pack: self.checkpoint(store, h, bytes).await?, off: 0, len });
            }
            match (ats.is_valid(i), span) {
                (true, _) => at.append_value(ats.value(i))?,
                (false, Some(span)) => at.append_value(formats::blob_at(span))?,
                (false, None) => at.append_null(),
            }
        }
        let columns = vec![s.column(0).clone(), s.column(1).clone(), Arc::new(at.finish()) as ArrayRef];
        Ok(Arc::new(StructArray::try_new(s.fields().clone(), columns, s.nulls().cloned())?))
    }

    /// Hands `s` to the sender, answering refusals meanwhile; the sender's error if it ended.
    pub(super) async fn enqueue(&mut self, s: Send) -> Result<()> {
        self.handoff(s, true).await
    }

    /// Returns once every part handed to the sender went out.
    pub(super) async fn flush(&mut self) -> Result<()> {
        self.flushed(true).await
    }

    /// `refusal` answers no refusal while it rewinds (`answer` false).
    async fn handoff(&mut self, s: Send, answer: bool) -> Result<()> {
        let sends = self.sends.clone();
        let sent = async move { sends.send(s).await };
        let sent = if answer { self.awaiting(sent).await? } else { sent.await };
        if sent.is_err() {
            return Err(self.sender_failed().await);
        }
        Ok(())
    }

    async fn flushed(&mut self, answer: bool) -> Result<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.handoff(Send::Flush(tx), answer).await?;
        let done = if answer { self.awaiting(rx).await? } else { rx.await };
        if done.is_err() {
            return Err(self.sender_failed().await);
        }
        Ok(())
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

    /// Reports a failed PUT of the packs of sent parts whose PUT finished; with `all`, waits for
    /// them. Their `Landed` went as each finished (`sender`).
    pub async fn land(&mut self, all: bool) -> Result<()> {
        let done = |l: &(u64, FileId, Put)| l.0 > 0 && (all || l.2.peek().is_some());
        let (done, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.landing).into_iter().partition(done);
        self.landing = rest;
        for (_, _, put) in done {
            put.await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))?;
        }
        Ok(())
    }

    /// `f`, answering the refusals that arrive meanwhile.
    pub(super) async fn awaiting<T>(&mut self, f: impl Future<Output = T>) -> Result<T> {
        tokio::pin!(f);
        loop {
            tokio::select! {
                v = &mut f => return Ok(v),
                Some(r) = self.refused.recv() => Box::pin(self.refusal(r)).await?,
            }
        }
    }

    /// A refused part: a transient refusal of seq s rewound the stream to s and refused every
    /// later part too, so the parts from s on are sent again, repacked, and the refusals of the
    /// later seqs already on their way are stale. Any other kind fails the lease.
    pub(super) async fn refusal(&mut self, r: Refused) -> Result<()> {
        if r.kind != ErrorKind::Transient {
            return Err(Error::Failed(format!("part {} was refused: {}", r.seq, r.why)));
        }
        if self.stale.remove(&r.seq) {
            return Ok(());
        }
        self.flushed(false).await?; // every part handed over is sent and in `unacked`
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

    /// Writes `part`'s fragments again, under the same ids, with their columns cast up to `types`:
    /// they are this lease's own files, not committed, so no id changes.
    async fn recast(&mut self, part: &mut Part) -> Result<()> {
        let Some(store) = self.store.clone() else { return Ok(()) };
        for f in &mut part.files {
            let rows = fg_store::tables::fragment_file(&store, self.table, f.id, f.size).await?;
            let rows = crate::feed::live::cast_up(&mut self.types, &rows)?;
            *f = super::data_file(
                f.id,
                fg_store::tables::write_indexed(&store, self.table, f.id, &rows, (&self.index, &[])).await?,
            );
        }
        Ok(())
    }

    /// Copies the checkpoints of `part` to fresh packs, PUT before the part goes again.
    async fn repack(&mut self, part: &mut Part) -> Result<()> {
        for pack in &mut part.packs {
            let old = pack.id;
            let found = self
                .packed
                .lock()
                .unwrap()
                .iter()
                .find(|e| e.1.0.pack == old)
                .map(|e| (e.0.clone(), e.1.clone()));
            let (Some((hash, (span, put))), Some(store)) = (found, self.store.clone()) else { continue };
            put.await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))?;
            let bytes = fg_store::blobs::read(&store, span, 0..span.len).await?;
            let outbox = self.outbox.clone();
            let mut w = PackWriter::new(Box::pin(outbox.id()).await);
            w.push(fg_store::blobs::key(&hash)?, bytes);
            *pack = w.finish(&store).await?;
            let done: Put = futures::future::ready(Ok(pack.clone())).boxed().shared();
            self.packed.lock().unwrap().insert(hash, (Span { pack: pack.id, ..span }, done));
            self.landing.retain(|l| l.1 != old);
            part.pending.retain(|f| *f != old);
        }
        Ok(())
    }
}
