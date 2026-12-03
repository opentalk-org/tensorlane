//! The engine's `Sink` (core-model §5): publishes parts and routes rows downstream.

use crate::publish::{Flushed, Publisher};
use crate::{engine::Event, feed::Queue};
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, UInt32Array, UInt64Array, cast::AsArray};
use arrow_schema::DataType;
use fg_model::ids::{FileId, Key, Pos, RowAddr, TableId, ids_schema};
use fg_model::wire::{CellFile, ChainRecord, LinkRecord, Msg, ParentRecord, Round, ValueRecord};
use fg_model::{Error, Result};
use fg_store::{
    objstore::Store,
    tables::{FileKind, FileRef},
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

pub(crate) use crate::reuse::Probe;

pub(crate) struct Sink {
    pub(crate) store: Store,
    pub(crate) publisher: Publisher,
    pub(crate) internal: (BTreeSet<TableId>, BTreeMap<TableId, Vec<usize>>),
    pub(crate) routed: VecDeque<Event>,
    pub(crate) out: (TableId, mpsc::Sender<Msg>),
    pub(crate) edges: Vec<(TableId, mpsc::Sender<Msg>)>,
    pub(crate) tick: tokio::time::Interval,
    pub(crate) fragments: Option<(TableId, Queue, Option<FileId>)>,
    pub(crate) starting: Option<Queue>,
    pub(crate) puts: crate::serve::Puts,
    logs: Option<Arc<crate::tmpdir::LeaseLogs>>,
    pub(crate) held: Duration,
    pub(crate) own_lance: BTreeMap<TableId, (u64, Vec<fg_model::record::File>)>,
    voided_own: Vec<(FileId, Vec<u32>)>,
}

const LOG_WAIT: Duration = Duration::from_secs(1);

impl Sink {
    pub(crate) fn new(
        store: Store,
        publisher: Publisher,
        out: mpsc::Sender<Msg>,
        interval: Duration,
    ) -> Sink {
        let first = tokio::time::Instant::now() + fg_model::part::till_tick(interval, Duration::ZERO);
        let mut tick = tokio::time::interval_at(first, interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (internal, routed, out) = (Default::default(), VecDeque::new(), (publisher.table(), out));
        let (edges, logs, held) = (vec![], crate::tmpdir::lease_logs(), Duration::ZERO);
        Sink {
            store,
            publisher,
            internal,
            routed,
            out,
            edges,
            tick,
            fragments: None,
            starting: None,
            puts: Default::default(),
            logs,
            held,
            own_lance: BTreeMap::new(),
            voided_own: vec![],
        }
    }

    pub(crate) fn tables(
        &mut self,
        others: Vec<(Publisher, mpsc::Sender<Msg>)>,
        internal: BTreeSet<TableId>,
    ) {
        let (others, edges): (Vec<Publisher>, Vec<_>) = others.into_iter().unzip();
        self.edges = others.iter().map(|p| p.table()).zip(edges).collect();
        (self.publisher.siblings, self.internal.0) = (others, internal);
    }

    pub(crate) fn target(&mut self, table: Option<TableId>) {
        let t = table.unwrap_or(self.out.0);
        if t == self.publisher.table() {
            return;
        }
        let mut siblings = std::mem::take(&mut self.publisher.siblings);
        if let Some(other) = siblings.iter_mut().find(|p| p.table() == t) {
            std::mem::swap(&mut self.publisher, other);
        }
        self.publisher.siblings = siblings;
    }

    pub(crate) async fn pack_batch(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let (mut cols, mut changed) = (Vec::with_capacity(batch.num_columns()), false);
        for c in batch.columns() {
            let next = self.publisher.put_blobs(&self.store, c.clone(), &self.puts).await?;
            changed |= !Arc::ptr_eq(&next, c);
            cols.push(next);
        }
        Ok(if changed { RecordBatch::try_new(batch.schema(), cols)? } else { batch.clone() })
    }

    pub(crate) async fn rows(&mut self, batch: &RecordBatch) -> Result<FileId> {
        let batch = self.pack_batch(batch).await?;
        self.publisher.rows(&self.store, &batch).await
    }

    pub(crate) async fn yields(&mut self, batch: &RecordBatch) -> Result<(FileId, u32)> {
        let batch = self.pack_batch(batch).await?;
        self.publisher.append(&self.store, &batch).await
    }

    pub(crate) async fn cells(&mut self, run: Flushed, recipe: Key) -> Result<()> {
        let (mut run, refs, whole) = crate::reuse::sorted(run)?;
        run.values = self.publisher.put_blobs(&self.store, run.values, &self.puts).await?;
        self.publisher.write(&self.store, run, &refs, (recipe, whole)).await
    }

    pub(crate) fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        if self
            .own_lance
            .get(&self.publisher.table())
            .is_some_and(|(_, fs)| fs.iter().any(|f| f.id == fragment))
        {
            self.voided_own.push((fragment, offsets.clone()));
        }
        self.publisher.void(fragment, offsets)
    }

    pub(crate) fn void_own(&mut self, fragment: FileId, offsets: Vec<u32>) {
        let t = self.publisher.table();
        if !offsets.is_empty() && (!self.out.1.is_closed() || self.internal.0.contains(&t)) {
            self.voided_own.push((fragment, offsets.clone()));
        }
        self.publisher.void(fragment, offsets)
    }

    /// Forwards rows voided by a chain/bucket driver as point `Msg::Void` ranges.
    pub(crate) async fn emit_voids(&mut self) -> Result<()> {
        let locs = std::mem::take(&mut self.voided_own);
        let table = self.publisher.table();
        if locs.is_empty() || (self.out.1.is_closed() && !self.internal.0.contains(&table)) {
            return Ok(());
        }
        let own = self.own_lance.get(&table).cloned();
        let (mut positions, mut from_lance, mut flushed) = (vec![], vec![], false);
        for (f, offs) in locs {
            if let Some(ps) = self.publisher.pos_of(f, &offs)? {
                positions.extend(ps);
            } else if own.as_ref().is_some_and(|(_, fs)| fs.iter().any(|x| x.id == f)) {
                from_lance.extend(offs.into_iter().map(|r| RowAddr::new(f, r)));
            } else {
                if !flushed {
                    self.publisher.flush().await?;
                    flushed = true;
                }
                let path = fg_store::tables::file_path(&self.store, table, &format!("f{}", f.0));
                if let Some(size) = self.store.head(&path).await? {
                    let batch = fg_store::tables::fragment_file(&self.store, table, f, size).await?;
                    let all = crate::zset::positions(&batch)?;
                    positions.extend(offs.into_iter().filter_map(|o| all.get(o as usize).cloned()));
                }
            }
        }
        if !from_lance.is_empty()
            && let Some((lance, _)) = own
        {
            let batch = fg_store::tables::take(&self.store, table, lance, &from_lance, &["_pos"]).await?;
            if batch.num_rows() > 0 {
                positions.extend(crate::zset::positions(&batch)?);
            }
        }
        if positions.is_empty() {
            return Ok(());
        }
        let ranges = positions
            .into_iter()
            .map(|p| {
                let mut hi = p.0.clone();
                hi.push(i64::MIN);
                fg_model::ids::PosRange { lo: p, hi: Some(Pos(hi)) }
            })
            .collect();
        self.downstream(Msg::Void(ranges)).await;
        Ok(())
    }

    pub(crate) fn started(&mut self, ev: &Event) -> Option<Queue> {
        let (first, queue, last) = self.fragments.as_mut()?;
        let Msg::Rows { file, .. } = &ev.msg else { return None };
        (ev.table == *first && *last != Some(*file)).then_some(())?;
        *last = Some(*file);
        Some(queue.clone())
    }

    pub(crate) async fn settled(&mut self) -> Result<()> {
        self.publisher.settled().await
    }

    pub(crate) async fn checkpoint(
        &mut self,
        mut bytes: Vec<u8>,
    ) -> Result<(String, fg_model::formats::Span)> {
        use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
        if let Ok(mut r) = StreamReader::try_new(std::io::Cursor::new(&bytes), None)
            && let Some(Ok(b)) = r.next()
        {
            let p = self.pack_batch(&b).await?;
            if !p.columns().iter().zip(b.columns()).all(|(a, b)| Arc::ptr_eq(a, b)) {
                bytes = crate::records::ipc(&p)?;
            }
        }
        let hash = fg_store::blobs::hash(&bytes);
        Ok((hash.clone(), self.publisher.pack(&self.store, &hash, bytes).await?))
    }

    pub(crate) fn link(&mut self, r: LinkRecord) {
        self.publisher.link(r)
    }

    pub(crate) fn supersede(&mut self, stale: &[(TableId, ChainRecord, Vec<fg_model::formats::Loc>)]) {
        for (table, chain, rows) in stale {
            self.target(Some(*table));
            rows.iter().for_each(|l| self.void_own(l.file, (l.row..l.row + l.n).collect()));
            self.chain(ChainRecord { links: 0, ..chain.clone() });
        }
        self.target(None);
    }

    pub(crate) fn chain(&mut self, r: ChainRecord) {
        self.publisher.chain(r)
    }

    pub(crate) fn parent(&mut self, r: ParentRecord) {
        self.publisher.parent(r)
    }

    pub(crate) fn expanded(&mut self, e: fg_model::part::Expanded) {
        self.publisher.expanded(e)
    }

    pub(crate) fn value(&mut self, r: ValueRecord) {
        self.publisher.value(r)
    }

    pub(crate) fn error(&mut self, batch: RecordBatch) {
        self.record(fg_store::system::ERRORS, batch)
    }

    pub(crate) fn call(&mut self, batch: RecordBatch) {
        self.record(fg_store::system::CALLS, batch)
    }

    fn lines(&mut self) -> Result<bool> {
        let lines = self.logs.as_ref().map(|l| l.take());
        let batch = lines.map(|(lines, dropped)| crate::records::logs(lines, dropped)).transpose()?.flatten();
        Ok(batch.map(|b| self.record(fg_store::system::LOGS, b)).is_some())
    }

    fn record(&mut self, dataset: &str, batch: RecordBatch) {
        let ours = |p: &Publisher| p.errors_to.is_some_and(|e| e.0 == dataset);
        if let Some(p) = self.publisher.siblings.iter_mut().find(|p| ours(p)) {
            p.fail(batch);
        } else if ours(&self.publisher) || dataset == fg_store::system::ERRORS {
            self.publisher.fail(batch);
        }
    }

    pub(crate) fn read(&mut self, files: &[FileId]) {
        self.publisher.read(files)
    }

    pub(crate) async fn downstream(&mut self, msg: Msg) {
        self.route(msg.clone());
        if self.internal.1.contains_key(&self.publisher.table()) {
            return;
        }
        let at = std::time::Instant::now();
        drop(self.edge().send(msg).await);
        self.held += at.elapsed();
    }

    pub(crate) fn route(&mut self, msg: Msg) {
        let table = self.publisher.table();
        if self.internal.0.contains(&table) {
            self.routed.push_back(Event { table, msg });
        }
    }

    pub(crate) fn edge(&self) -> mpsc::Sender<Msg> {
        let t = self.publisher.table();
        self.edges.iter().find(|e| e.0 == t).map_or(&self.out.1, |e| &e.1).clone()
    }

    pub(crate) async fn due(&mut self) {
        self.tick.tick().await;
    }

    pub(crate) async fn publish(&mut self, round: Round) -> Result<()> {
        self.lines()?;
        self.publisher.write_records(&self.store).await?;
        self.publisher.publish_all(round).await
    }

    pub(crate) async fn settle_all(&mut self) -> Result<Vec<(TableId, u64)>> {
        if let Some(logs) = self.logs.clone() {
            logs.settle(LOG_WAIT).await;
        }
        self.lines()?;
        self.publisher.write_records(&self.store).await?;
        let siblings = std::mem::take(&mut self.publisher.siblings);
        let (unused, used) = siblings.into_iter().partition(|p: &Publisher| p.seq() == 0 && p.is_idle());
        self.publisher.siblings = used;
        let n = Some(1 + self.publisher.siblings.len() as u32);
        self.publisher.siblings.iter_mut().for_each(|p| p.next.last = n);
        self.publisher.next.last = n;
        self.publish(Round::Now).await?;
        let mut last = vec![];
        self.publisher.settled().await?;
        last.push((self.publisher.table(), self.publisher.seq()));
        for p in &mut self.publisher.siblings {
            p.settled().await?;
            last.push((p.table(), p.seq()));
        }
        self.publisher.siblings.extend(unused);
        last.sort();
        Ok(last)
    }
}

impl Publisher {
    pub(crate) async fn publish_all(&mut self, round: Round) -> Result<()> {
        let mut siblings = std::mem::take(&mut self.siblings);
        let mut all: Vec<&mut Publisher> = std::iter::once(&mut *self).chain(&mut siblings).collect();
        all.iter_mut().try_for_each(|p| p.seal())?;
        let sends = |i: usize, p: &Publisher| (i == 0 && round == Round::Now) || p.next.last.is_some();
        let busy: Vec<bool> = all.iter().enumerate().map(|(i, p)| sends(i, p) || !p.is_idle()).collect();
        let provides: Vec<Vec<FileId>> = all.iter().map(|p| p.provides()).collect();
        let mut done = Ok(());
        for (i, p) in all.iter_mut().enumerate().filter(|(i, _)| busy[*i]) {
            let others = provides.iter().enumerate().filter(|(j, _)| *j != i && busy[*j]);
            p.read(&others.flat_map(|(_, f)| f.clone()).collect::<Vec<_>>());
            done = done.and(p.publish(round).await.map(drop));
        }
        self.siblings = siblings;
        done
    }
}

pub(crate) type Id = (Key, Pos, FileId, u32);

/// Builds the sorted `Ids` body, deduping same-position emits and rejecting duplicate `_id`s.
pub(crate) fn ids((mut rows, batches): (Vec<Id>, Vec<(FileId, RecordBatch)>)) -> Result<RecordBatch> {
    rows.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    rows.dedup_by(|b, a| (a.0, &a.1) == (b.0, &b.1));
    if let Some(w) = rows.windows(2).find(|w| w[0].0 == w[1].0) {
        let ((id, first), (_, second)) = (named(&w[0], &batches), named(&w[1], &batches));
        return Err(Error::Invalid(format!("_id {id} written twice, {first} and {second}")));
    }
    let id = FixedSizeBinaryArray::try_from_sparse_iter_with_size(rows.iter().map(|r| Some(r.0.0)), 16)?;
    let pos = Pos::to_arrow(&rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>());
    let file = UInt64Array::from_iter_values(rows.iter().map(|r| r.2.0));
    let row = UInt32Array::from_iter_values(rows.iter().map(|r| r.3));
    let columns: Vec<ArrayRef> = vec![Arc::new(id), Arc::new(pos), Arc::new(file), Arc::new(row)];
    Ok(RecordBatch::try_new(Arc::new(ids_schema()), columns)?)
}

/// Prepends `_rowaddr` for `rows` written at `(file, first)`.
pub(crate) fn addressed((file, first): (FileId, u32), rows: &RecordBatch) -> Result<RecordBatch> {
    let n = first + rows.num_rows() as u32;
    let addr = UInt64Array::from_iter_values((first..n).map(|o| u64::from(RowAddr::new(file, o))));
    let (schema, at) = (rows.schema(), crate::cell::ADDR);
    let kept = schema.fields().iter().cloned().zip(rows.columns().to_vec()).filter(|c| c.0.name() != at);
    let addr = (Arc::new(arrow_schema::Field::new(at, DataType::UInt64, true)), Arc::new(addr) as ArrayRef);
    let (fields, columns): (Vec<_>, Vec<_>) = std::iter::once(addr).chain(kept).unzip();
    let schema = arrow_schema::Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

pub(crate) fn named(r: &Id, batches: &[(FileId, RecordBatch)]) -> (String, String) {
    let text = |c: &str| text(&batches.iter().find(|b| b.0 == r.2)?.1, c, r.3 as usize);
    let by = text("_parent").map_or(format!("at {:?}", r.1.0), |p| format!("by parent {p}"));
    (text("_id").unwrap_or_else(|| format!("{:?}", r.0)), by)
}

pub(crate) fn text(batch: &RecordBatch, column: &str, row: usize) -> Option<String> {
    let b =
        lance::deps::datafusion::arrow::compute::cast(batch.column_by_name(column)?, &DataType::Utf8).ok()?;
    Some(b.as_string::<i32>().value(row).to_owned())
}

pub(crate) fn cell_file(f: &FileRef) -> Result<CellFile> {
    let FileKind::Cells { fragment, column, op_key, failed, .. } = f.kind.clone() else {
        unreachable!("cellrun_io writes cell runs")
    };
    let value_type = fg_store::schema::field_text(f.schema.field_with_name(&column)?);
    let (id, rows, size, tail) = (f.id, f.rows, f.size, f.tail.clone());
    Ok(CellFile { id, fragment, column, op_key, value_type, rows, failed, size, tail, ..Default::default() })
}
