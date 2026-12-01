//! Checkpoint packs of a publisher: each checkpoint is a pack of its own, named by its part as
//! pending while its PUT runs, then `Landed` (O-R9). This lease's chain hosts read them back by
//! hash (`Packed`), before or after they land. When a round names a pack a GC sweep marked, the
//! coordinator refuses that part and every later one (`Refused { Transient }`): the publisher
//! copies the refused parts' checkpoints to fresh packs and sends the parts again, in order,
//! under the same seqs. Failure records go out the same way, as fragments of `fg.errors`.

use super::{Entry, Publisher};
use crate::serve::Puts;
use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StructArray};
use fg_model::formats::{self, Span};
use fg_model::ids::FileId;
use fg_model::wire::{DataFile, ErrorKind, Landed, PackFile, Part, Refused};
use fg_model::{Error, Result};
use fg_store::blobs::PackWriter;
use fg_store::objstore::Store;
use fg_store::tables::FileRef;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// A checkpoint pack's PUT; its error as text, as the result is shared.
pub(crate) type Put = Shared<BoxFuture<'static, std::result::Result<PackFile, String>>>;

/// This lease's checkpoints by blob hash: where each is and its PUT.
pub(crate) type Packed = Arc<Mutex<BTreeMap<String, (Span, Put)>>>;

/// The part entry of fragment `id`, written as `f`.
pub(crate) fn data_file(id: FileId, f: FileRef) -> DataFile {
    let columns = f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::field_text(c)));
    DataFile { id, rows: f.rows, size: f.size, tail: f.tail, columns: columns.collect(), extra: f.extra }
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

    /// Sends each `Landed` of the part just sent as its PUT finishes, not with the next part: the
    /// round that commits the part waits for it (O-R9). `land` still reports a failed PUT.
    pub(super) fn land_each(&self) {
        for (seq, id, put) in self.landing.iter().filter(|l| l.0 == self.seq).cloned() {
            let (stream, landed) =
                (self.stream.clone(), fg_model::wire::Msg::Landed(Landed { seq, files: vec![id] }));
            tokio::spawn(async move {
                if put.await.is_ok() {
                    _ = stream.send(landed).await;
                }
            });
        }
    }

    /// Sends `Landed` for the packs of sent parts whose PUT finished; with `all`, waits for them.
    pub async fn land(&mut self, all: bool) -> Result<()> {
        let done = |l: &(u64, FileId, Put)| l.0 > 0 && (all || l.2.peek().is_some());
        let (done, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.landing).into_iter().partition(done);
        self.landing = rest;
        let mut landed: BTreeMap<u64, Vec<FileId>> = BTreeMap::new();
        for (seq, id, put) in done {
            put.await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))?;
            landed.entry(seq).or_default().push(id);
        }
        for (seq, files) in landed {
            self.outbox.waiting(self.stream.send(fg_model::wire::Msg::Landed(Landed { seq, files }))).await?;
        }
        Ok(())
    }

    /// `f`, answering the refusals that arrive meanwhile.
    pub(super) async fn awaiting<T>(&mut self, f: impl Future<Output = T>) -> Result<T> {
        tokio::pin!(f);
        loop {
            tokio::select! {
                v = &mut f => return Ok(v),
                Some(r) = self.refused.recv() => self.refusal(r).await?,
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
        let (acked, mut parts) = (self.outbox.acked(), std::mem::take(&mut self.unacked));
        for (ids, part) in parts.iter_mut().filter(|p| p.1.seq >= r.seq && p.1.seq > acked) {
            self.repack(part).await?;
            self.send(ids.clone(), part.clone()).await?;
        }
        self.unacked = parts;
        self.stale = (r.seq + 1..=self.seq).collect();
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
