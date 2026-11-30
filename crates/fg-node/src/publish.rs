//! Publish (core-model §3): the node writes fragments and cell runs straight to the object store
//! and publishes them as parts on its stream `(generation, table)` to the coordinator, with seq
//! 1, 2, … `Publisher` is the only module that fills a `Part`.
//!
//! A part is identified by `(generation, table, seq)` alone: its content is the files written in
//! its round, never the batches that produced them, so a resend after a reconnect is the same part.
//! Its deps are the files read live since the last part that no notice has shown committed. Its
//! files hold their bytes of the upload window until the ack (`upload`). A part with new rows is
//! preceded by `Msg::Ids`: their `_id` hashes, sorted and deduplicated. The gen's first part asks
//! for a round at once (O-D4). A checkpoint's pack is named pending by its part while its PUT
//! runs, and `Landed` follows (O-R9). Acks arrive on the same stream and are applied by a reader task.

use crate::cell::{ADDR, Computed};
use crate::upload::{Held, Outbox};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, UInt32Array, UInt64Array};
use fg_link::Stream;
use fg_model::formats::{self, CellRun, Span, ids_schema};
use fg_model::ids::{FileId, GenId, Key, Pos, TableId};
use fg_model::wire::{
    CellFile, ChainRecord, DataFile, Ids, Landed, LinkRecord, Msg, PackFile, ParentRecord, Part, Round,
    ValueRecord,
};
use fg_model::{Error, Result};
use fg_store::blobs::PackWriter;
use fg_store::cellrun_io::CellWriter;
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use fg_store::tables::{FileKind, FileRef};
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::deps::datafusion::arrow::compute::take;
use std::collections::BTreeMap;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use tokio::task::JoinHandle;

pub struct Publisher {
    generation: GenId,
    table: TableId,
    stream: Arc<Stream>,
    outbox: Arc<Outbox>,
    seq: u64,
    /// The version of the `_id` runs the lease probed.
    probed: u64,
    /// The next part.
    next: Part,
    ids: Vec<(Key, Pos, FileId, u32)>,
    held: Vec<Held>,
    errors: Vec<RecordBatch>,
    read: BTreeSet<FileId>,
    committed: BTreeSet<FileId>,
    /// Sent parts not yet acked, each with its `Ids`, for a resend.
    unacked: VecDeque<(Option<Ids>, Part)>,
    /// Checkpoint packs whose PUT runs: the seq of the part naming them (0 before it is sent).
    landing: Vec<(u64, FileId, JoinHandle<Result<PackFile>>)>,
    /// The table's `index=` columns: each fragment gets an index run per column.
    pub index: Vec<String>,
}

impl Publisher {
    /// Publishes on `stream` and applies the acks that come back on it to `outbox`.
    pub fn new(generation: GenId, table: TableId, stream: Stream, outbox: Arc<Outbox>) -> Publisher {
        let stream = Arc::new(stream);
        let (acks, ackd) = (stream.clone(), outbox.clone());
        tokio::spawn(async move {
            while let Ok(Some(Msg::Ack { seq, ids, .. })) = acks.recv().await {
                ackd.ack(seq, ids);
            }
        });
        let (ids, held, errors, read, committed, unacked, landing) = Default::default();
        let (seq, probed, next) = (0, 0, Part::default());
        Publisher {
            generation,
            table,
            stream,
            outbox,
            seq,
            probed,
            next,
            ids,
            held,
            errors,
            read,
            committed,
            unacked,
            landing,
            index: vec![],
        }
    }

    /// The lease probed the `_id` runs of its table at version `v`.
    pub fn probed(&mut self, v: u64) {
        self.probed = v;
    }

    /// Nothing waits for the next part.
    pub fn is_idle(&self) -> bool {
        let p = &self.next;
        let records =
            p.links.is_empty() && p.chains.is_empty() && p.parents.is_empty() && p.values.is_empty();
        p.cells.is_empty()
            && p.files.is_empty()
            && p.packs.is_empty()
            && p.voids.is_empty()
            && records
            && self.errors.is_empty()
            && self.read.is_empty()
    }

    /// Rows of `files` were read live.
    pub fn read(&mut self, files: &[FileId]) {
        self.read.extend(files.iter().filter(|f| !self.committed.contains(f)));
    }

    /// A notice showed `committed`.
    pub fn notice(&mut self, committed: &[FileId]) {
        self.committed.extend(committed);
        self.read.retain(|f| !self.committed.contains(f));
    }

    /// Room in the window and a file id for a file of `bytes`. When the window is full, the
    /// pending part is sent first, asking for a round now; when the id block is used up, so is it.
    async fn room(&mut self, bytes: u64) -> Result<FileId> {
        let held = match self.outbox.try_hold(bytes) {
            Some(held) => held,
            None => {
                self.publish(Round::Now).await?;
                self.outbox.hold(bytes).await
            }
        };
        self.held.push(held);
        match self.outbox.try_id() {
            Some(id) => Ok(id),
            None => {
                self.publish(Round::Now).await?;
                Ok(self.outbox.id().await)
            }
        }
    }

    /// Writes `rows` (`_id`, `_pos`, …, in `_pos` order) as a fragment of the next part, with its
    /// `_id` run in the tail; their `_id` hashes go to the part's `Ids`.
    pub async fn rows(&mut self, store: &Store, rows: &RecordBatch) -> Result<FileId> {
        let id = self.room(rows.get_array_memory_size() as u64).await?;
        let f = fg_store::tables::write_indexed(store, self.table, id, rows, &self.index).await?;
        let keys = rows.column_by_name("_id").map(|c| fg_store::tables::id_keys(c)).transpose()?;
        let list = rows.column_by_name("_pos").and_then(|p| p.as_any().downcast_ref());
        let positions = list.map(Pos::from_arrow).transpose()?;
        if let (Some(keys), Some(positions)) = (keys, positions) {
            let at = (0..).map(|row| (id, row));
            self.ids.extend(keys.into_iter().zip(positions).zip(at).map(|((k, p), (f, r))| (k, p, f, r)));
        }
        let columns =
            f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::type_name(c.data_type())));
        let (rows, size, tail, columns, extra) = (f.rows, f.size, f.tail, columns.collect(), f.extra);
        self.next.files.push(DataFile { id, rows, size, tail, columns, extra });
        Ok(id)
    }

    /// Writes `run` of recipe `recipe` as a cell file of the next part. Its entries in `refs`
    /// (ascending) are hits, stored as references to the runs that hold their values, never copies.
    pub async fn write(
        &mut self,
        store: &Store,
        run: CellRun,
        refs: &[(usize, Ref)],
        recipe: Key,
    ) -> Result<()> {
        let bytes = run.values.get_array_memory_size() as u64 + 21 * run.keys.len() as u64;
        let id = self.room(bytes).await?;
        let file = fg_store::cellrun_io::write_with_refs(store, self.table, id, &run, refs).await?;
        let mut cell = cell_file(&file)?;
        (cell.refs, cell.recipe, cell.reads) = (refs.len() as u64, recipe, vec![run.fragment]);
        self.next.cells.push(cell);
        Ok(())
    }

    pub fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        self.next.voids.push((fragment, offsets));
    }

    /// Failure records for the next part.
    pub fn fail(&mut self, errors: RecordBatch) {
        if errors.num_rows() > 0 {
            self.errors.push(errors);
        }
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
        let store = store.clone();
        let put = tokio::spawn(async move {
            let mut pack = PackWriter::new(id);
            pack.push(key, bytes.into());
            pack.finish(&store).await
        });
        self.landing.push((0, id, put));
        Ok(id)
    }

    /// Sends `Landed` for the packs of sent parts whose PUT finished; with `all`, waits for them.
    pub async fn land(&mut self, all: bool) -> Result<()> {
        let done = |l: &(u64, FileId, JoinHandle<Result<PackFile>>)| l.0 > 0 && (all || l.2.is_finished());
        let (done, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.landing).into_iter().partition(done);
        self.landing = rest;
        let mut landed: BTreeMap<u64, Vec<FileId>> = BTreeMap::new();
        for (seq, id, put) in done {
            put.await.map_err(|e| Error::Failed(format!("a checkpoint PUT failed: {e}")))??;
            landed.entry(seq).or_default().push(id);
        }
        for (seq, files) in landed {
            self.outbox.waiting(self.stream.send(Msg::Landed(Landed { seq, files }))).await?;
        }
        Ok(())
    }

    pub fn link(&mut self, r: LinkRecord) {
        self.next.links.push(r);
    }

    pub fn chain(&mut self, r: ChainRecord) {
        self.next.chains.push(r);
    }

    pub fn parent(&mut self, r: ParentRecord) {
        self.next.parents.push(r);
    }

    pub fn value(&mut self, r: ValueRecord) {
        self.next.values.push(r);
    }

    /// Sends the next part, even an empty one, after its `Ids` when it has new rows; returns its
    /// seq. The first part asks for a round now.
    pub async fn publish(&mut self, round: Round) -> Result<u64> {
        let errors = match &self.errors[..] {
            [] => RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
            [first, ..] => concat_batches(&first.schema(), &self.errors)?,
        };
        self.errors.clear();
        self.seq += 1;
        let round = match (self.seq, self.outbox.round()) {
            (1, _) | (_, Round::Now) => Round::Now,
            (_, Round::Interval) => round,
        };
        let mut part = std::mem::take(&mut self.next);
        (part.generation, part.table, part.seq, part.round, part.errors) =
            (self.generation, self.table, self.seq, round, errors);
        part.deps = std::mem::take(&mut self.read).into_iter().collect();
        let ids = match self.ids.is_empty() {
            true => None,
            false => {
                Some(Ids { seq: self.seq, probed: self.probed, body: ids(std::mem::take(&mut self.ids))? })
            }
        };
        self.outbox.sent(self.seq, std::mem::take(&mut self.held));
        let acked = self.outbox.acked();
        self.unacked.retain(|p| p.1.seq > acked);
        self.unacked.push_back((ids.clone(), part.clone()));
        self.landing.iter_mut().filter(|l| l.0 == 0).for_each(|l| l.0 = self.seq);
        self.send(ids, part).await?;
        self.land(false).await?;
        Ok(self.seq)
    }

    async fn send(&self, ids: Option<Ids>, part: Part) -> Result<()> {
        if let Some(ids) = ids {
            self.outbox.waiting(self.stream.send(Msg::Ids(ids))).await?;
        }
        self.outbox.waiting(self.stream.send(Msg::Part(Box::new(part)))).await
    }

    /// Sends every unacked part again, unchanged.
    pub async fn resend(&self) -> Result<()> {
        let acked = self.outbox.acked();
        for (ids, part) in self.unacked.iter().filter(|p| p.1.seq > acked) {
            self.send(ids.clone(), part.clone()).await?;
        }
        Ok(())
    }

    /// The seq of the last part sent.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Waits until every checkpoint PUT landed and every sent part is committed.
    pub async fn settled(&mut self) -> Result<()> {
        self.land(true).await?;
        self.outbox.settled(self.seq).await;
        Ok(())
    }
}

/// The `Ids` body: `_id` hashes sorted, deduplicated within the part (emit dedupe).
fn ids(mut rows: Vec<(Key, Pos, FileId, u32)>) -> Result<RecordBatch> {
    rows.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut kept: Vec<(Key, Pos)> = rows.iter().map(|r| (r.0, r.1.clone())).collect();
    fg_logic::commit::dedupe(&mut kept);
    let mut kept = kept.into_iter().peekable();
    rows.retain(|r| match kept.peek() {
        Some(k) if (k.0, &k.1) == (r.0, &r.1) => kept.next().is_some(),
        _ => false,
    });
    let id = FixedSizeBinaryArray::try_from_iter(rows.iter().map(|r| r.0.0))?;
    let pos = Pos::to_arrow(&rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>());
    let file = UInt64Array::from_iter_values(rows.iter().map(|r| r.2.0));
    let row = UInt32Array::from_iter_values(rows.iter().map(|r| r.3));
    let columns: Vec<ArrayRef> = vec![Arc::new(id), Arc::new(pos), Arc::new(file), Arc::new(row)];
    Ok(RecordBatch::try_new(Arc::new(ids_schema()), columns)?)
}

/// A run flushed by a `Writer`, with its hits as references.
pub(crate) type Flushed = (CellRun, Vec<(usize, Ref)>);

/// A column's cell writer that also tracks which entries are hits.
pub(crate) struct Writer {
    cells: CellWriter,
    /// Per fragment: entries pending, and the hits among them by entry.
    refs: BTreeMap<FileId, (usize, Vec<(usize, Ref)>)>,
}

impl Writer {
    pub(crate) fn new(column: &str, op_key: Key) -> Writer {
        Writer { cells: CellWriter::new(column, op_key), refs: BTreeMap::new() }
    }

    /// The runs of the round: one per fragment with buffered cells.
    pub(crate) fn round(&mut self) -> Result<Vec<Flushed>> {
        let runs = self.cells.round()?;
        Ok(runs
            .into_iter()
            .map(|r| (self.refs.remove(&r.fragment).unwrap_or_default().1, r))
            .map(|(f, r)| (r, f))
            .collect())
    }
}

impl Writer {
    /// Pushes the cells of `c`, one run per fragment: each at its row's address. Returns the runs
    /// that reached 32 MiB.
    pub(crate) fn push(&mut self, c: &Computed) -> Result<Vec<Flushed>> {
        let w = self;
        let addrs = c.batch.column_by_name(ADDR).expect("computed rows have addresses");
        let addrs = addrs.as_primitive::<UInt64Type>();
        let values = c.batch.column_by_name(&c.column).expect("the stage's column is set");
        let mut flushed = vec![];
        for cells in c.cells.chunk_by(|a, b| addrs.value(a.0) >> 32 == addrs.value(b.0) >> 32) {
            let fragment = FileId(addrs.value(cells[0].0) >> 32);
            let offsets: Vec<u32> = cells.iter().map(|c| addrs.value(c.0) as u32).collect();
            let keys: Vec<Key> = cells.iter().map(|c| c.1).collect();
            let failed: Vec<u32> = cells.iter().filter(|c| c.2).map(|c| addrs.value(c.0) as u32).collect();
            let picked = crate::cell::rows(&cells.iter().map(|c| c.0).collect::<Vec<_>>());
            let (pending, refs) = w.refs.entry(fragment).or_default();
            refs.extend(cells.iter().enumerate().filter_map(|(e, c)| Some((*pending + e, c.3?))));
            *pending += cells.len();
            if let Some(run) =
                w.cells.push(fragment, &offsets, &keys, &failed, take(values, &picked, None)?)?
            {
                flushed.push((run, w.refs.remove(&fragment).unwrap_or_default().1));
            }
        }
        Ok(flushed)
    }
}

fn cell_file(f: &FileRef) -> Result<CellFile> {
    let FileKind::Cells { fragment, column, op_key, failed } = f.kind.clone() else {
        unreachable!("cellrun_io writes cell runs")
    };
    let value_type = fg_store::schema::type_name(f.schema.field_with_name(&column)?.data_type());
    let (id, rows, size, tail) = (f.id, f.rows, f.size, f.tail.clone());
    Ok(CellFile { id, fragment, column, op_key, value_type, rows, failed, size, tail, ..Default::default() })
}

#[cfg(test)]
#[path = "tests/publish.rs"]
mod tests;
