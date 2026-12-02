//! Publish (core-model §3): the node writes fragments and cell runs straight to the object store
//! and publishes them as parts on its stream `(generation, table)` to the coordinator, with seq
//! 1, 2, … `Publisher` is the only module that fills a `Part`.
//!
//! A part is identified by `(generation, table, seq)` alone: its content is the files written in its
//! round, never the batches that produced them, so a resend after a reconnect is the same part. Its
//! deps are the files read live since the last part that no notice has shown committed. Its files hold
//! their bytes of the upload window until the ack (`upload`). A part with new rows is preceded by
//! `Msg::Ids`: their `_id` hashes, sorted and deduplicated; an `_id` at two positions fails the gen
//! (O6). The gen's first part asks for a round at once (O-D4). A checkpoint's pack is named pending
//! by its part while its PUT runs, and `Landed` follows (O-R9). A reader task applies the acks.

use crate::upload::{Held, Outbox};
use arrow_array::RecordBatch;
use fg_link::Stream;
use fg_model::Result;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use fg_model::wire::{
    CellFile, ChainRecord, Ids, LinkRecord, Msg, ParentRecord, Part, Refused, Round, ValueRecord,
};
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use fg_store::tables::{FileKind, FileRef};
use lance::deps::datafusion::arrow::compute::take_record_batch;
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

type Owed = Arc<std::sync::Mutex<Option<(Store, String, Vec<u8>)>>>;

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
    /// The round's open fragments of chain yields (`append`), each in `_pos` order: id, rows, batches.
    open: Vec<(FileId, u32, Vec<RecordBatch>)>,
    /// The part's `_id` hashes with their rows, and copies of its fragments' `_id`, `_parent` to name one.
    ids: (Vec<crate::sink::Id>, Vec<(FileId, RecordBatch)>),
    schema: Option<arrow_schema::SchemaRef>, // of the rows last appended: a part has one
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
    /// The run's bundle while this lease owes its pack (`Carried::Put`), shared by its publishers.
    pub(crate) bundle: Owed,
    /// Refusals of sent parts, and the seqs a rewind refuses after the first (`refusal`).
    refused: mpsc::Receiver<Refused>,
    stale: BTreeSet<u64>,
    /// The table's `index=` columns: each fragment gets an index run per column.
    pub index: Vec<String>,
    /// The widest type of each column the table holds or this lease wrote (`feed::live::cast_up`).
    pub(crate) types: BTreeMap<String, arrow_schema::DataType>,
    /// The publishers of the lease's other tables, which publish with it (`publish_all`).
    pub(crate) siblings: Vec<Publisher>,
}

impl Publisher {
    /// Publishes on `stream` and applies the acks that come back on it to `outbox`.
    pub fn new(generation: GenId, table: TableId, stream: Stream, outbox: Arc<Outbox>) -> Publisher {
        let stream = Arc::new(stream);
        outbox.join(table);
        let (acks, ackd, (refusals, refused)) = (stream.clone(), outbox.clone(), mpsc::channel(64));
        tokio::spawn(async move {
            while let Ok(Some(msg)) = acks.recv().await {
                match msg {
                    Msg::Ack { seq, ids, siblings, .. } => {
                        ackd.ack(seq, ids);
                        ackd.siblings_acked(&siblings);
                    }
                    Msg::Refused(r) => {
                        if refusals.send(r).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        });
        let (ids, held, errors, read, committed, unacked, landing, writing, open) = Default::default();
        let (sends, rx) = mpsc::channel(packs::IN_FLIGHT);
        let sender = Some(tokio::spawn(packs::sender(rx, stream, outbox.clone(), Arc::clone(&unacked))));
        let (packed, store, stale, bundle, seq, probed, next, schema) = Default::default();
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
            open,
            ids,
            schema,
            held,
            errors,
            errors_to: None,
            read,
            committed,
            unacked,
            landing,
            packed,
            store,
            bundle,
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
        let files = files.chain(self.open.iter().map(|o| o.0));
        self.next.cells.iter().map(|c| c.id).chain(files).collect()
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
        let files = p.cells.is_empty() && p.files.is_empty() && p.packs.is_empty() && p.voids.is_empty();
        let own =
            self.errors.is_empty() && self.read.is_empty() && self.writing.is_empty() && self.open.is_empty();
        records && files && own && p.expanded.is_empty() && p.errors.is_empty()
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

    /// Room in the window for `bytes`, and a file id unless they join the open fragment. When the window
    /// is full, the pending part goes first, asking for a round now (sealing the open fragment); so when
    /// the ids run out, but for the last one: an owed bundle keeps it for its pack, which that part carries.
    async fn room(&mut self, bytes: u64) -> Result<FileId> {
        Ok(self.space(bytes, None).await?.expect("an id"))
    }

    async fn space(&mut self, bytes: u64, joins: Option<&Option<Pos>>) -> Result<Option<FileId>> {
        let (outbox, ids) = (self.outbox.clone(), self.outbox.clone());
        let held = match self.outbox.try_hold(bytes) {
            Some(held) => held,
            None => {
                self.publish_all(Round::Now).await?;
                self.awaiting(async move { outbox.hold(bytes).await }).await?
            }
        };
        self.held.push(held);
        if joins.is_some_and(|first| self.fit(first).is_some()) {
            return Ok(None);
        }
        match (self.bundle.lock().unwrap().is_none() || self.outbox.spare()).then(|| self.outbox.try_id()) {
            Some(Some(id)) => Ok(Some(id)),
            _ => {
                self.publish_all(Round::Now).await?;
                Ok(Some(self.awaiting(async move { ids.id().await }).await?))
            }
        }
    }

    /// Writes `rows` (`_id`, `_pos`, …, in `_pos` order) as a fragment of the next part (`Entry`).
    pub async fn rows(&mut self, store: &Store, rows: &RecordBatch) -> Result<FileId> {
        self.seal()?; // a fragment of its own
        let id = self.append(store, rows).await?.0;
        self.seal()?;
        Ok(id)
    }

    /// Appends a chain's yielded `rows` to an open fragment of the round, which `publish` writes:
    /// one PUT per chain, table and round, not per yield. A fragment stays in `_pos` order, so rows
    /// go to the one whose last row is the highest below their first (by= buckets interleave), or
    /// open another. Where they land: the file and its first row.
    pub async fn append(&mut self, store: &Store, rows: &RecordBatch) -> Result<(FileId, u32)> {
        let rows = crate::feed::live::cast_up(&mut self.types, rows)?;
        self.store.get_or_insert_with(|| store.clone()); // `recast` reads its files back
        let other = self.schema.replace(rows.schema()).filter(|s| *s != rows.schema());
        if other.is_some() && (!self.open.is_empty() || !self.ids.1.is_empty()) {
            self.publish_all(Round::Now).await?; // one type per part: the round widens between them
        }
        let first = pos_at(&rows, false);
        let i = match self.space(rows.get_array_memory_size() as u64, Some(&first)).await? {
            Some(id) => (self.open.push((id, 0, vec![])), self.open.len() - 1).1,
            None => self.fit(&first).expect("fits"),
        };
        let open = &mut self.open[i];
        let first = open.1;
        open.1 += rows.num_rows() as u32;
        crate::records::hold(&mut open.2, rows);
        Ok((open.0, first))
    }

    /// The open fragment rows starting at `first` keep in `_pos` order (`append`).
    fn fit(&self, first: &Option<Pos>) -> Option<usize> {
        let last = |o: &(FileId, u32, Vec<RecordBatch>)| o.2.last().and_then(|b| pos_at(b, true));
        let fits = self.open.iter().map(last).enumerate().filter(|(_, l)| first.is_none() || l < first);
        fits.max_by(|a, b| a.1.cmp(&b.1)).map(|(i, _)| i)
    }

    /// Writes the open fragments (`append`), `_id` run in the tail, hashes to the part's `Ids`.
    pub(crate) fn seal(&mut self) -> Result<()> {
        std::mem::take(&mut self.open).into_iter().try_for_each(|(id, _, batches)| self.sealed(id, batches))
    }

    fn sealed(&mut self, id: FileId, batches: Vec<RecordBatch>) -> Result<()> {
        let rows = lance::deps::datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
        let keys = rows.column_by_name("_id").map(|c| fg_store::tables::id_keys(c)).transpose()?;
        let list = rows.column_by_name("_pos").and_then(|p| p.as_any().downcast_ref());
        let positions = list.map(Pos::from_arrow).transpose()?;
        if let (Some(keys), Some(positions)) = (keys, positions) {
            self.ids.0.extend(keys.into_iter().zip(positions).zip(0..).map(|((k, p), r)| (k, p, id, r)));
            let cols: Vec<_> = ["_id", "_parent"].iter().flat_map(|c| rows.schema().index_of(c)).collect();
            let all = arrow_array::UInt32Array::from_iter_values(0..rows.num_rows() as u32);
            self.ids.1.push((id, take_record_batch(&rows.project(&cols)?, &all)?));
        }
        let (store, t, index) = (self.store.clone().expect("appended"), self.table, self.index.clone());
        let write = async move { fg_store::tables::write_indexed(&store, t, id, &rows, (&index, &[])).await };
        self.writing.push((id, tokio::spawn(async move { Ok(Entry::File(data_file(id, write.await?))) })));
        Ok(())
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
            crate::records::hold(&mut self.errors, errors);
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
        self.seal()?;
        let writes: Vec<_> = std::mem::take(&mut self.writing).into_iter().map(|w| w.1).collect();
        // An owed bundle pack goes with the first part that writes files: that round waits for it.
        let owed =
            (!writes.is_empty() || !self.next.cells.is_empty()).then(|| self.bundle.lock().unwrap().take());
        if let Some((store, hash, bytes)) = owed.flatten() {
            self.next.bundle = Some(Box::pin(self.checkpoint(&store, &hash, bytes)).await?);
        }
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
        let body = (!self.ids.0.is_empty()).then(|| crate::sink::ids(std::mem::take(&mut self.ids)));
        let ids = body.transpose()?.map(|body| Ids { seq: self.seq, probed: self.probed, body });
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

#[path = "packs.rs"]
mod packs;
pub(crate) use crate::reuse::{Flushed, Writer};
pub(crate) use packs::Packed;
use packs::{Put, data_file};

#[cfg(test)]
#[path = "tests/publish.rs"]
mod tests;

/// `rows`' first or last `_pos`; none without one.
fn pos_at(rows: &RecordBatch, last: bool) -> Option<Pos> {
    let i = if last { rows.num_rows().checked_sub(1)? } else { (rows.num_rows() > 0).then_some(0)? };
    let list = rows.column_by_name("_pos")?.as_any().downcast_ref::<arrow_array::ListArray>()?;
    Pos::from_arrow(&list.slice(i, 1)).ok()?.pop()
}
