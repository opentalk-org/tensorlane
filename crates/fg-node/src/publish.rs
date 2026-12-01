//! Publish (core-model §3): the node writes fragments and cell runs straight to the object store
//! and publishes them as parts on its stream `(generation, table)` to the coordinator, with seq
//! 1, 2, … `Publisher` is the only module that fills a `Part`.
//!
//! A part is identified by `(generation, table, seq)` alone: its content is the files written in
//! its round, never the batches that produced them, so a resend after a reconnect is the same part.
//! Its deps are the files read live since the last part that no notice has shown committed. Its
//! files hold their bytes of the upload window until the ack (`upload`). A part with new rows is
//! preceded by `Msg::Ids`: their `_id` hashes, sorted and deduplicated; an `_id` at two positions
//! fails the gen (O6). The gen's first part asks for a round at once (O-D4). A checkpoint's pack is
//! named pending by its part while its PUT runs, and `Landed` follows (O-R9). A reader task applies
//! the acks that arrive on the same stream.

use crate::cell::{ADDR, Computed};
use crate::upload::{Held, Outbox};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use fg_link::Stream;
use fg_model::Result;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use fg_model::wire::{
    CellFile, ChainRecord, Ids, LinkRecord, Msg, ParentRecord, Part, Refused, Round, ValueRecord,
};
use fg_store::cellrun_io::{CellWriter, Ref};
use fg_store::objstore::Store;
use fg_store::tables::{FileKind, FileRef};
use lance::deps::datafusion::arrow::compute::take;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::mpsc;

/// A file of the next part whose PUT runs: the part's PUTs run in parallel and join it at publish.
/// A `Record` is a fragment of another table's records (`write_errors`).
pub(crate) enum Entry {
    File(fg_model::wire::DataFile),
    Cell(CellFile),
    Record(fg_model::wire::DataFile),
}

pub struct Publisher {
    generation: GenId,
    table: TableId,
    /// The part sender (`packs::sender`): parts go out in seq order once their files landed.
    sends: mpsc::Sender<packs::Send>,
    sender: Option<tokio::task::JoinHandle<Result<()>>>,
    outbox: Arc<Outbox>,
    seq: u64,
    /// The version of the `_id` runs the lease probed, and the probe of its parts' `_id`s.
    probed: u64,
    pub(crate) probe: Option<crate::sink::Probe>,
    pub(crate) next: Part,
    writing: Vec<(FileId, tokio::task::JoinHandle<Result<Entry>>)>,
    /// The part's `_id` hashes with their rows, and its fragments' batches to name a duplicate.
    ids: (Vec<crate::sink::Id>, Vec<(FileId, RecordBatch)>),
    held: Vec<Held>,
    errors: Vec<RecordBatch>,
    /// Where buffered records go: their dataset, the job, its table and the next `[block, i]`.
    pub errors_to: Option<(&'static str, JobId, TableId, (i64, i64))>,
    read: BTreeSet<FileId>,
    committed: BTreeSet<FileId>,
    /// Sent parts not yet acked, each with its `Ids`, for a resend.
    unacked: packs::Unacked,
    /// Checkpoint packs whose PUT runs: the seq of the part naming them (0 before it is sent).
    landing: Vec<(u64, FileId, Put)>,
    /// This lease's checkpoints, shared with its chain hosts, and the store they are in.
    pub(crate) packed: Packed,
    store: Option<Store>,
    /// Refusals of sent parts, and the seqs a rewind refuses after the first (`refusal`).
    refused: mpsc::Receiver<Refused>,
    stale: BTreeSet<u64>,
    /// The table's `index=` columns: each fragment gets an index run per column.
    pub index: Vec<String>,
    /// The widest type of each column the table holds or this lease wrote (`stored::cast_up`).
    pub(crate) types: BTreeMap<String, arrow_schema::DataType>,
    /// The publishers of the lease's other tables, which publish with it (`publish_all`).
    pub(crate) siblings: Vec<Publisher>,
}

impl Publisher {
    /// Publishes on `stream` and applies the acks that come back on it to `outbox`.
    pub fn new(generation: GenId, table: TableId, stream: Stream, outbox: Arc<Outbox>) -> Publisher {
        let stream = Arc::new(stream);
        let (acks, ackd, (refusals, refused)) = (stream.clone(), outbox.clone(), mpsc::channel(64));
        tokio::spawn(async move {
            while let Ok(Some(msg)) = acks.recv().await {
                match msg {
                    Msg::Ack { seq, ids, .. } => ackd.ack(seq, ids),
                    Msg::Refused(r) => {
                        if refusals.send(r).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        });
        let (ids, held, errors, read, committed, unacked, landing, writing) = Default::default();
        let (sends, rx) = mpsc::channel(packs::IN_FLIGHT);
        let sender = Some(tokio::spawn(packs::sender(rx, stream, outbox.clone(), Arc::clone(&unacked))));
        let (packed, store, stale) = Default::default();
        let (seq, probed, next) = (0, 0, Part::default());
        Publisher {
            generation,
            table,
            sends,
            sender,
            outbox,
            seq,
            probed,
            probe: None,
            next,
            writing,
            ids,
            held,
            errors,
            errors_to: None,
            read,
            committed,
            unacked,
            landing,
            packed,
            store,
            refused,
            stale,
            index: vec![],
            types: BTreeMap::new(),
            siblings: vec![],
        }
    }

    /// The table this publisher's parts commit to.
    pub fn table(&self) -> TableId {
        self.table
    }

    /// The files the next part provides: a sibling part of the same publish depends on them.
    pub fn provides(&self) -> Vec<FileId> {
        let files = self.next.files.iter().map(|f| f.id).chain(self.writing.iter().map(|w| w.0));
        self.next.cells.iter().map(|c| c.id).chain(files).collect()
    }

    /// The lease probed the `_id` runs of its table at version `v`.
    pub fn probed(&mut self, v: u64) {
        self.probed = v;
    }

    /// Nothing waits for the next part.
    pub fn is_idle(&self) -> bool {
        let p = &self.next;
        let records = p.links.is_empty()
            && p.chains.is_empty()
            && p.parents.is_empty()
            && p.values.is_empty()
            && p.expanded.is_empty();
        p.cells.is_empty()
            && p.files.is_empty()
            && p.packs.is_empty()
            && p.voids.is_empty()
            && records
            && p.errors.is_empty()
            && self.errors.is_empty()
            && self.read.is_empty()
            && self.writing.is_empty()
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
        let (outbox, ids) = (self.outbox.clone(), self.outbox.clone());
        let held = match self.outbox.try_hold(bytes) {
            Some(held) => held,
            None => {
                self.publish_all(Round::Now).await?;
                self.awaiting(async move { outbox.hold(bytes).await }).await?
            }
        };
        self.held.push(held);
        match self.outbox.try_id() {
            Some(id) => Ok(id),
            None => {
                self.publish_all(Round::Now).await?;
                self.awaiting(async move { ids.id().await }).await
            }
        }
    }

    /// Writes `rows` (`_id`, `_pos`, …, in `_pos` order) as a fragment of the next part (`Entry`),
    /// `_id` run in the tail, hashes to the part's `Ids`.
    pub async fn rows(&mut self, store: &Store, rows: &RecordBatch) -> Result<FileId> {
        let rows = &crate::stored::cast_up(&mut self.types, rows)?;
        self.store.get_or_insert_with(|| store.clone()); // `recast` reads its files back
        if self.ids.1.last().is_some_and(|(_, b)| b.schema() != rows.schema()) {
            self.publish_all(Round::Now).await?; // one type per part: the round widens between them
        }
        let id = self.room(rows.get_array_memory_size() as u64).await?;
        let (store, t, put, index) = (store.clone(), self.table, rows.clone(), self.index.clone());
        let write = async move { fg_store::tables::write_indexed(&store, t, id, &put, &index).await };
        self.writing.push((id, tokio::spawn(async move { Ok(Entry::File(data_file(id, write.await?))) })));
        let keys = rows.column_by_name("_id").map(|c| fg_store::tables::id_keys(c)).transpose()?;
        let list = rows.column_by_name("_pos").and_then(|p| p.as_any().downcast_ref());
        let positions = list.map(Pos::from_arrow).transpose()?;
        if let (Some(keys), Some(positions)) = (keys, positions) {
            let at = (0..).map(|row| (id, row));
            self.ids.0.extend(keys.into_iter().zip(positions).zip(at).map(|((k, p), (f, r))| (k, p, f, r)));
            self.ids.1.push((id, rows.clone()));
        }
        Ok(id)
    }

    /// Writes `run` of recipe `recipe` as a cell file of the next part. Its entries in `refs`
    /// (ascending) are hits, stored as references to the runs that hold their values, never copies.
    pub async fn write(
        &mut self,
        store: &Store,
        run: CellRun,
        refs: &[(usize, Ref)],
        (recipe, whole): (Key, bool),
    ) -> Result<()> {
        let bytes = run.values.get_array_memory_size() as u64 + 21 * run.keys.len() as u64;
        let (id, store, t, refs) = (self.room(bytes).await?, store.clone(), self.table, refs.to_vec());
        let write = async move {
            let file = fg_store::cellrun_io::write_with_refs(&store, t, id, &run, &refs).await?;
            let mut cell = crate::sink::cell_file(&file)?;
            (cell.refs, cell.recipe, cell.reads, cell.whole) =
                (refs.len() as u64, recipe, vec![run.fragment], whole);
            Ok(Entry::Cell(cell))
        };
        self.writing.push((id, tokio::spawn(write)));
        Ok(())
    }

    /// A file written elsewhere (a compaction's fragments and folded runs) for the next part.
    pub fn written(&mut self, f: FileRef) -> Result<()> {
        match f.kind {
            FileKind::Fragment => self.next.files.push(data_file(f.id, f)),
            FileKind::Cells { .. } => self.next.cells.push(crate::sink::cell_file(&f)?),
        }
        Ok(())
    }

    pub fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        self.next.voids.push((fragment, offsets));
    }

    /// Failure records for the next part (`write_errors` writes them).
    pub fn fail(&mut self, errors: RecordBatch) {
        if errors.num_rows() > 0 {
            self.errors.push(errors);
        }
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

    pub fn expanded(&mut self, e: fg_model::part::Expanded) {
        self.next.expanded.push(e);
    }

    pub fn value(&mut self, r: ValueRecord) {
        self.next.values.push(r);
    }

    /// Publishes the next part, even an empty one, after its `Ids` when it has new rows; returns
    /// its seq. It goes out once its PUTs land, never holding up the lease; a `Now` publish
    /// returns once every part is sent. The first part asks for a round now.
    pub async fn publish(&mut self, round: Round) -> Result<u64> {
        while let Ok(r) = self.refused.try_recv() {
            self.refusal(r).await?;
        }
        let writes = std::mem::take(&mut self.writing).into_iter().map(|w| w.1).collect();
        let (now, _) = (round == Round::Now, self.seq += 1); // a caller's `Now` sends at once
        let round = match (self.seq, self.outbox.round()) {
            (1, _) | (_, Round::Now) => Round::Now,
            (_, Round::Interval) => round,
        };
        let mut part = std::mem::take(&mut self.next);
        (part.generation, part.table, part.seq, part.round) = (self.generation, self.table, self.seq, round);
        part.deps = std::mem::take(&mut self.read).into_iter().collect();
        if let Some(probe) = &mut self.probe {
            probe.hits(&self.ids, &part.voids).await?;
        }
        let ids = match self.ids.0.is_empty() {
            true => None,
            false => Some(Ids {
                seq: self.seq,
                probed: self.probed,
                body: crate::sink::ids(std::mem::take(&mut self.ids))?,
            }),
        };
        self.outbox.sent(self.seq, std::mem::take(&mut self.held));
        self.landing.iter_mut().filter(|l| l.0 == 0).for_each(|l| l.0 = self.seq);
        let landing = self.landing.iter().filter(|l| l.0 == self.seq).cloned().collect();
        self.enqueue(packs::Send::Part { ids, part, writes, landing }).await?;
        if now {
            self.flush().await?;
        }
        self.land(false).await?;
        Ok(self.seq)
    }

    /// The seq of the last part sent.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Waits until every checkpoint PUT landed and every part is sent and committed.
    pub async fn settled(&mut self) -> Result<()> {
        self.flush().await?;
        self.land(true).await?;
        let (outbox, seq) = (self.outbox.clone(), self.seq);
        self.awaiting(async move { outbox.settled(seq).await }).await
    }
}

/// A `Writer`'s run, its hits as references by entry, and whether it completes its fragment.
pub(crate) type Flushed = (CellRun, Vec<(usize, Ref)>, bool);

/// A column's cell writer that also tracks which entries are hits.
pub(crate) struct Writer {
    cells: CellWriter,
    /// Per fragment: entries pending, and the hits among them by entry.
    refs: BTreeMap<FileId, (usize, Vec<(usize, Ref)>)>,
    /// Per committed fragment of the lease's table: its rows without a successful cell yet.
    left: BTreeMap<FileId, u64>,
}

impl Writer {
    pub(crate) fn new(column: &str, op_key: Key, left: BTreeMap<FileId, u64>) -> Writer {
        Writer { cells: CellWriter::new(column, op_key), refs: BTreeMap::new(), left }
    }

    /// The runs of the round: one per fragment with buffered cells.
    pub(crate) fn round(&mut self) -> Result<Vec<Flushed>> {
        Ok(self.cells.round()?.into_iter().map(|r| self.flushed(r)).collect())
    }

    /// `run` with its hits; whole once every row of its fragment has a successful cell.
    fn flushed(&mut self, run: CellRun) -> Flushed {
        let (refs, whole) =
            (self.refs.remove(&run.fragment).unwrap_or_default().1, self.left.get(&run.fragment));
        (run, refs, whole == Some(&0))
    }

    /// Pushes the cells of `c`, one run per fragment: each at its row's address. Returns the runs
    /// that reached 32 MiB.
    pub(crate) fn push(&mut self, c: &Computed) -> Result<Vec<Flushed>> {
        let w = self;
        let addrs = c.batch.column_by_name(ADDR).expect("computed rows have addresses");
        let addrs = addrs.as_primitive::<UInt64Type>();
        let values = c.batch.column_by_name(&c.column).expect("the stage's column is set");
        let field = c.batch.schema().field_with_name(&c.column).map(|f| f.metadata().clone());
        w.cells.value_meta = field.expect("the stage's column is set");
        let mut flushed = vec![];
        for cells in c.cells.chunk_by(|a, b| addrs.value(a.0) >> 32 == addrs.value(b.0) >> 32) {
            let fragment = FileId(addrs.value(cells[0].0) >> 32);
            let offsets: Vec<u32> = cells.iter().map(|c| addrs.value(c.0) as u32).collect();
            let keys: Vec<Key> = cells.iter().map(|c| c.1).collect();
            let failed: Vec<u32> = cells.iter().filter(|c| c.2).map(|c| addrs.value(c.0) as u32).collect();
            let picked = crate::cell::rows(&cells.iter().map(|c| c.0).collect::<Vec<_>>());
            w.left.entry(fragment).and_modify(|n| *n = n.saturating_sub((cells.len() - failed.len()) as u64));
            let (pending, refs) = w.refs.entry(fragment).or_default();
            refs.extend(cells.iter().enumerate().filter_map(|(e, c)| Some((*pending + e, c.3?))));
            *pending += cells.len();
            let run = w.cells.push(fragment, &offsets, &keys, &failed, take(values, &picked, None)?)?;
            flushed.extend(run.map(|r| w.flushed(r)));
        }
        Ok(flushed)
    }
}

#[path = "packs.rs"]
mod packs;
pub(crate) use packs::Packed;
use packs::{Put, data_file};

#[cfg(test)]
#[path = "tests/publish.rs"]
mod tests;
