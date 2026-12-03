//! Publisher (core-model §3): writes fragments/cell runs to object store and publishes parts on `(generation, table)`.

use crate::upload::{Held, Outbox};
use arrow_array::RecordBatch;
use fg_link::Stream;
use fg_model::Result;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, GenId, JobId, Key, Pos, TableId};
use fg_model::wire::{
    CellFile, ChainRecord, Ids, LinkRecord, Msg, ParentRecord, Part, Refused, Round, ValueRecord,
};
use fg_store::{
    cellrun_io::Ref,
    objstore::Store,
    tables::{FileKind, FileRef},
};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) enum Entry {
    File(fg_model::wire::DataFile),
    Cell(CellFile),
    Record(fg_model::wire::DataFile),
}

type Owed = Arc<std::sync::Mutex<Option<(Store, String, Vec<u8>)>>>;

pub struct Publisher {
    generation: GenId,
    table: TableId,
    sends: mpsc::Sender<packs::Send>,
    sender: Option<tokio::task::JoinHandle<Result<()>>>,
    outbox: Arc<Outbox>,
    seq: u64,
    probed: u64,
    pub(crate) probe: Option<crate::sink::Probe>,
    pub(crate) next: Part,
    writing: Vec<(FileId, tokio::task::JoinHandle<Result<Entry>>)>,
    open: Vec<(FileId, u32, Vec<RecordBatch>)>,
    ids: (Vec<crate::sink::Id>, Vec<(FileId, RecordBatch)>),
    schema: Option<arrow_schema::SchemaRef>,
    held: Vec<Held>,
    errors: Vec<RecordBatch>,
    pub errors_to: Option<(&'static str, JobId, TableId, (i64, i64))>,
    read: BTreeSet<FileId>,
    committed: BTreeSet<FileId>,
    unacked: packs::Unacked,
    landing: Vec<(u64, FileId, Put)>,
    open_pack: Option<packs::OpenPack>,
    pub(crate) packed: Packed,
    store: Option<Store>,
    pub(crate) bundle: Owed,
    refused: mpsc::Receiver<Refused>,
    stale: BTreeSet<u64>,
    pub index: Vec<String>,
    pub(crate) types: BTreeMap<String, arrow_schema::DataType>,
    pub(crate) siblings: Vec<Publisher>,
}

impl Publisher {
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
            open_pack: None,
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

    pub fn table(&self) -> TableId {
        self.table
    }

    pub fn provides(&self) -> Vec<FileId> {
        let files = self.next.files.iter().map(|f| f.id).chain(self.writing.iter().map(|w| w.0));
        self.next.cells.iter().map(|c| c.id).chain(files).chain(self.open.iter().map(|o| o.0)).collect()
    }

    pub fn probed(&mut self, v: u64) {
        self.probed = v;
    }

    pub fn is_idle(&self) -> bool {
        let p = &self.next;
        !self.has_pending()
            && self.open_pack.is_none()
            && p.packs.is_empty()
            && p.errors.is_empty()
            && self.read.is_empty()
    }

    pub fn read(&mut self, files: &[FileId]) {
        self.read.extend(files.iter().filter(|f| f.0 != 0 && !self.committed.contains(f)));
    }

    pub fn notice(&mut self, committed: &[FileId]) {
        self.committed.extend(committed);
        self.read.retain(|f| !self.committed.contains(f));
    }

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

    pub async fn rows(&mut self, store: &Store, rows: &RecordBatch) -> Result<FileId> {
        self.seal()?;
        let id = self.append(store, rows).await?.0;
        self.seal()?;
        Ok(id)
    }

    pub async fn append(&mut self, store: &Store, rows: &RecordBatch) -> Result<(FileId, u32)> {
        let rows = crate::feed::live::cast_up(&mut self.types, rows)?;
        self.store.get_or_insert_with(|| store.clone());
        if self.schema.replace(rows.schema()).is_some_and(|s| s != rows.schema())
            && (!self.open.is_empty() || !self.ids.1.is_empty())
        {
            self.publish_all(Round::Now).await?;
        }
        let first = pos_at(&rows, false);
        let i = match self.space(rows.get_array_memory_size() as u64, Some(&first)).await? {
            Some(id) => (self.open.push((id, 0, vec![])), self.open.len() - 1).1,
            None => self.fit(&first).expect("fits"),
        };
        let open = &mut self.open[i];
        let (id, first) = (open.0, open.1);
        open.1 += rows.num_rows() as u32;
        crate::records::hold(&mut open.2, rows);
        Ok((id, first))
    }

    fn fit(&self, first: &Option<Pos>) -> Option<usize> {
        let last = |o: &(FileId, u32, Vec<RecordBatch>)| o.2.last().and_then(|b| pos_at(b, true));
        let fits = self.open.iter().map(last).enumerate().filter(|(_, l)| first.is_none() || l < first);
        fits.max_by(|a, b| a.1.cmp(&b.1)).map(|(i, _)| i)
    }

    pub(crate) fn seal(&mut self) -> Result<()> {
        for (id, _, batches) in std::mem::take(&mut self.open) {
            self.sealed(id, batches)?;
        }
        Ok(())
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

    pub async fn publish(&mut self, round: Round) -> Result<u64> {
        while let Ok(r) = self.refused.try_recv() {
            self.refusal(r).await?;
        }
        self.seal()?;
        let writes: Vec<_> = std::mem::take(&mut self.writing).into_iter().map(|w| w.1).collect();
        self.seal_pack()?;
        let owed =
            (!writes.is_empty() || !self.next.cells.is_empty()).then(|| self.bundle.lock().unwrap().take());
        if let Some((store, hash, bytes)) = owed.flatten() {
            self.next.bundle = Some(Box::pin(self.checkpoint(&store, &hash, bytes)).await?);
            self.seal_pack()?;
        }
        let (now, _) = (round == Round::Now, self.seq += 1);
        let round = match (self.seq, self.outbox.round()) {
            (1, _) | (_, Round::Now) => Round::Now,
            (_, Round::Interval) => round,
        };
        let mut part = std::mem::take(&mut self.next);
        (part.generation, part.table, part.seq, part.round) = (self.generation, self.table, self.seq, round);
        part.deps = std::mem::take(&mut self.read).into_iter().collect();
        if !part.voids.is_empty() {
            let gone: std::collections::HashSet<(FileId, u32)> =
                part.voids.iter().flat_map(|(f, rs)| rs.iter().map(move |&r| (*f, r))).collect();
            self.ids.0.retain(|r| !gone.contains(&(r.2, r.3)));
        }
        if let Some(probe) = &mut self.probe {
            part.voids.extend(probe.hits(&self.ids, &part.voids).await?);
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

    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn has_pending(&self) -> bool {
        let p = &self.next;
        !(self.writing.is_empty()
            && self.open.is_empty()
            && self.errors.is_empty()
            && p.files.is_empty()
            && p.cells.is_empty()
            && p.voids.is_empty()
            && p.links.is_empty()
            && p.chains.is_empty()
            && p.parents.is_empty()
            && p.expanded.is_empty()
            && p.values.is_empty())
    }

    pub(crate) fn pos_of(&self, file: FileId, offsets: &[u32]) -> Result<Option<Vec<Pos>>> {
        if let Some((_, _, batches)) = self.open.iter().find(|(id, _, _)| *id == file) {
            let mut out = Vec::with_capacity(offsets.len());
            for &o in offsets {
                let mut rem = o as usize;
                for b in batches {
                    if rem < b.num_rows() {
                        if let Some(p) = pos_at_row(b, rem) {
                            out.push(p);
                        }
                        break;
                    }
                    rem -= b.num_rows();
                }
            }
            return Ok(Some(out));
        }
        if self.ids.0.iter().any(|r| r.2 == file) {
            let map: BTreeMap<u32, &Pos> =
                self.ids.0.iter().filter(|r| r.2 == file).map(|r| (r.3, &r.1)).collect();
            return Ok(Some(offsets.iter().filter_map(|o| map.get(o).map(|p| (*p).clone())).collect()));
        }
        Ok(None)
    }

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

fn pos_at(rows: &RecordBatch, last: bool) -> Option<Pos> {
    let i = if last { rows.num_rows().checked_sub(1)? } else { (rows.num_rows() > 0).then_some(0)? };
    pos_at_row(rows, i)
}

fn pos_at_row(rows: &RecordBatch, i: usize) -> Option<Pos> {
    let list = rows.column_by_name("_pos")?.as_any().downcast_ref::<arrow_array::ListArray>()?;
    Pos::from_arrow(&list.slice(i, 1)).ok()?.pop()
}
