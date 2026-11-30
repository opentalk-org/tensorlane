//! Checkpoint packs of a publisher: each checkpoint is a pack of its own, named by its part as
//! pending while its PUT runs, then `Landed` (O-R9). This lease's chain hosts read them back by
//! hash (`Packed`), before or after they land. When a round names a pack a GC sweep marked, the
//! coordinator refuses that part and every later one (`Refused { Transient }`): the publisher
//! copies the refused parts' checkpoints to fresh packs and sends the parts again, in order,
//! under the same seqs.

use super::Publisher;
use fg_model::formats::{self, Span};
use fg_model::ids::FileId;
use fg_model::wire::{ErrorKind, Landed, PackFile, Part, Refused};
use fg_model::{Error, Result};
use fg_store::blobs::PackWriter;
use fg_store::objstore::Store;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// A checkpoint pack's PUT; its error as text, as the result is shared.
pub(crate) type Put = Shared<BoxFuture<'static, std::result::Result<PackFile, String>>>;

/// This lease's checkpoints by blob hash: where each is and its PUT.
pub(crate) type Packed = Arc<Mutex<BTreeMap<String, (Span, Put)>>>;

impl Publisher {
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
