//! The engine's `Sink` (core-model §5): where drivers put what they produce. Files and records go
//! into the next part of the table the current driver writes, rows go downstream, and a lease
//! that writes several tables (a loop component) publishes one part per table together.

use crate::engine::Event;
use crate::feed::Queue;
use crate::publish::{Flushed, Publisher};
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::DataType;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, RowAddr, TableId, ids_schema};
use fg_model::lease::{Lease, RunRef};
use fg_model::wire::{CellFile, ChainRecord, LinkRecord, Msg, ParentRecord, Round, ValueRecord};
use fg_model::{Error, Result};
use fg_store::keymap::Run;
use fg_store::objstore::Store;
use fg_store::tables::{FileKind, FileRef};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

/// Where drivers put what they produce: files and records go into the next part, rows downstream.
pub(crate) struct Sink {
    pub(crate) store: Store,
    /// The publisher of the current driver's table; its siblings publish the lease's other tables.
    /// Rows of a table another driver of the lease reads (`internal.0`) go to it (`routed`); the
    /// readers of a table a driver (`.1`: by table) makes rows of and a Cell extends take each from the
    /// Cell (rows the driver made; the feed's committed rows they read themselves).
    pub(crate) publisher: Publisher,
    pub(crate) internal: (BTreeSet<TableId>, BTreeMap<TableId, usize>),
    pub(crate) routed: VecDeque<Event>,
    /// The followers' edge of the lease's table, and of each other table it writes.
    pub(crate) out: (TableId, mpsc::Sender<Msg>),
    pub(crate) edges: Vec<(TableId, mpsc::Sender<Msg>)>,
    pub(crate) tick: tokio::time::Interval,
    /// The first input's fragments of a stealable lease, and the last one a driver started.
    pub(crate) fragments: Option<(TableId, Queue, Option<FileId>)>,
    /// Set while an event holds a fragment's first batch: a driver that computes it later takes
    /// it and calls `started` once computed; else the fragment counts as started on delivery.
    pub(crate) starting: Option<Queue>,
    /// The blobs the lease's workers put, packed when a cell run names them.
    pub(crate) puts: crate::serve::Puts,
    /// The output lines of the lease's workers, for `fg.logs`.
    logs: Option<Arc<crate::tmpdir::LeaseLogs>>,
    pub(crate) held: Duration, // waiting on readers' credit (`fg.edges` `blocked_s`)
}

/// How long a finished lease waits for its calls' last output lines.
const LOG_WAIT: Duration = Duration::from_secs(1);

impl Sink {
    pub(crate) fn new(
        store: Store,
        publisher: Publisher,
        out: mpsc::Sender<Msg>,
        interval: Duration,
    ) -> Sink {
        let first = tokio::time::Instant::now() + fg_model::part::till_tick(interval, Duration::ZERO);
        let tick = tokio::time::interval_at(first, interval); // one grid for every lease (`till_tick`)
        let (internal, routed, out) = (Default::default(), VecDeque::new(), (publisher.table(), out));
        let (fragments, starting, puts) = (None, None, Default::default());
        let (edges, logs, held) = (vec![], crate::tmpdir::lease_logs(), Duration::ZERO);
        Sink { store, publisher, internal, routed, out, edges, tick, fragments, starting, puts, logs, held }
    }

    /// The lease also writes the tables of `others`; `internal` are those its drivers read.
    /// Each other table's followers' edge is `others`' sender.
    pub(crate) fn tables(
        &mut self,
        others: Vec<(Publisher, mpsc::Sender<Msg>)>,
        internal: BTreeSet<TableId>,
    ) {
        let (others, edges): (Vec<Publisher>, Vec<_>) = others.into_iter().unzip();
        self.edges = others.iter().map(|p| p.table()).zip(edges).collect();
        (self.publisher.siblings, self.internal.0) = (others, internal);
    }

    /// Sends what follows to the publisher of `table` (the lease's table when `None`).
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

    /// Writes `batch` (`_id`, `_pos`, …) as a fragment of the next part.
    pub(crate) async fn rows(&mut self, batch: &RecordBatch) -> Result<FileId> {
        self.publisher.rows(&self.store, batch).await
    }

    /// A chain's yields: into the round's one fragment of the table (`Publisher::append`).
    pub(crate) async fn yields(&mut self, batch: &RecordBatch) -> Result<(FileId, u32)> {
        self.publisher.append(&self.store, batch).await
    }

    /// A cell run of recipe `recipe`; its entries in `refs` are hits, stored as references.
    pub(crate) async fn cells(&mut self, run: Flushed, recipe: Key) -> Result<()> {
        let (mut run, refs, whole) = crate::reuse::sorted(run)?;
        run.values = self.publisher.put_blobs(&self.store, run.values, &self.puts).await?;
        self.publisher.write(&self.store, run, &refs, (recipe, whole)).await
    }

    pub(crate) fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        self.publisher.void(fragment, offsets)
    }

    /// The queue when `ev` is a fragment's first batch of the first input: the feed may open the next.
    pub(crate) fn started(&mut self, ev: &Event) -> Option<Queue> {
        let (first, queue, last) = self.fragments.as_mut()?;
        let Msg::Rows { file, .. } = &ev.msg else { return None };
        (ev.table == *first && *last != Some(*file)).then_some(())?;
        *last = Some(*file);
        Some(queue.clone())
    }

    /// Waits until every part sent is committed.
    pub(crate) async fn settled(&mut self) -> Result<()> {
        self.publisher.settled().await
    }

    /// A checkpoint: its blob hash (64 hex) and pack, see `Publisher::checkpoint`.
    pub(crate) async fn checkpoint(&mut self, bytes: Vec<u8>) -> Result<(String, FileId)> {
        let hash = fg_store::blobs::hash(&bytes);
        let pack = self.publisher.checkpoint(&self.store, &hash, bytes).await?;
        Ok((hash, pack))
    }

    pub(crate) fn link(&mut self, r: LinkRecord) {
        self.publisher.link(r)
    }

    /// Voids the rows of stored chains whose code the lease replaced, and records them emptied.
    pub(crate) fn supersede(&mut self, stale: &[(TableId, ChainRecord, Vec<fg_model::formats::Loc>)]) {
        for (table, chain, rows) in stale {
            self.target(Some(*table));
            rows.iter().for_each(|l| self.void(l.file, (l.row..l.row + l.n).collect()));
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

    /// Input fragments a 1→N op expanded whole (`Part::expanded`).
    pub(crate) fn expanded(&mut self, e: fg_model::part::Expanded) {
        self.publisher.expanded(e)
    }

    pub(crate) fn value(&mut self, r: ValueRecord) {
        self.publisher.value(r)
    }

    /// Failure records: `_id`, `column`, `error_type`, `message`, `traceback`.
    pub(crate) fn error(&mut self, batch: RecordBatch) {
        self.publisher.fail(batch)
    }

    /// Call records (`records::calls`) for `fg.calls`; `publish` writes them beside the cell runs in flight.
    pub(crate) fn call(&mut self, batch: RecordBatch) {
        self.record(fg_store::system::CALLS, batch)
    }

    /// Moves the lease's output lines so far to its `fg.logs` publisher; whether there were any.
    fn lines(&mut self) -> Result<bool> {
        let lines = self.logs.as_ref().map(|l| l.take());
        let batch = lines.map(|(lines, dropped)| crate::records::logs(lines, dropped)).transpose()?.flatten();
        Ok(batch.map(|b| self.record(fg_store::system::LOGS, b)).is_some())
    }

    fn record(&mut self, dataset: &str, batch: RecordBatch) {
        let ours = |p: &Publisher| p.errors_to.is_some_and(|e| e.0 == dataset);
        match ours(&self.publisher) {
            true => self.publisher.fail(batch),
            false => {
                self.publisher.siblings.iter_mut().filter(|p| ours(p)).for_each(|p| p.fail(batch.clone()))
            }
        }
    }

    /// Rows of `files` were read live: the next part depends on them.
    pub(crate) fn read(&mut self, files: &[FileId]) {
        self.publisher.read(files)
    }

    /// Sends `msg` to the lease's readers and the followers of the current table (gone ones: fine).
    pub(crate) async fn downstream(&mut self, msg: Msg) {
        self.route(msg.clone());
        if self.internal.1.contains_key(&self.publisher.table()) {
            return;
        }
        let at = std::time::Instant::now();
        drop(self.edge().send(msg).await);
        self.held += at.elapsed();
    }

    /// Sends `msg` to the lease's drivers that read the current driver's table.
    pub(crate) fn route(&mut self, msg: Msg) {
        let table = self.publisher.table();
        if self.internal.0.contains(&table) {
            self.routed.push_back(Event { table, msg });
        }
    }

    /// The downstream edge of the current driver's table, for work that emits in order on its own.
    pub(crate) fn edge(&self) -> mpsc::Sender<Msg> {
        let t = self.publisher.table();
        let other = self.edges.iter().find(|e| e.0 == t);
        other.map_or(&self.out.1, |e| &e.1).clone()
    }

    /// Resolves at the end of the next commit interval.
    pub(crate) async fn due(&mut self) {
        self.tick.tick().await;
    }

    /// Publishes the next part of each table: always for `Now`, when it holds anything for
    /// `Interval`.
    pub(crate) async fn publish(&mut self, round: Round) -> Result<()> {
        self.lines()?;
        self.publisher.write_records(&self.store).await?;
        self.publisher.publish_all(round).await
    }

    /// Publishes the final parts, waits for every ack; returns each table's last seq (`Ended.last`).
    pub(crate) async fn settle_all(&mut self) -> Result<Vec<(TableId, u64)>> {
        if let Some(logs) = self.logs.clone() {
            logs.settle(LOG_WAIT).await; // a call's last lines may trail its reply
        }
        self.lines()?; // the last lines and errors decide which tables hold anything
        self.publisher.write_records(&self.store).await?;
        // A table the lease wrote nothing to (an `fg.logs` with no lines) sends no part at all.
        let siblings = std::mem::take(&mut self.publisher.siblings);
        let (unused, used) = siblings.into_iter().partition(|p: &Publisher| p.seq() == 0 && p.is_idle());
        self.publisher.siblings = used;
        let n = Some(1 + self.publisher.siblings.len() as u32); // the final parts: `Part::last`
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
    /// Publishes the next part of each table the lease writes that holds anything or ends (`last`),
    /// and this one's for `Now`: each depends on the others' files, so `commit::closure` commits them.
    pub(crate) async fn publish_all(&mut self, round: Round) -> Result<()> {
        let mut siblings = std::mem::take(&mut self.siblings);
        let mut all: Vec<&mut Publisher> = std::iter::once(&mut *self).chain(&mut siblings).collect();
        let sends = |i: usize, p: &Publisher| (i == 0 && round == Round::Now) || p.next.last.is_some();
        let busy: Vec<bool> = all.iter().enumerate().map(|(i, p)| sends(i, p) || !p.is_idle()).collect();
        let provides: Vec<Vec<FileId>> = all.iter().map(|p| p.provides()).collect();
        all.iter_mut().try_for_each(|p| p.seal())?; // every table's PUTs at once, before any waits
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

/// An `_id` hash, its `_pos`, and its row in a fragment of the part.
pub(crate) type Id = (Key, Pos, FileId, u32);

/// The `Ids` body: `_id` hashes sorted, a row emitted twice kept once (emit dedupe). An `_id` at
/// two positions fails, naming the id and both rows' parents (or positions) from `batches`.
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

/// `rows` written as fragment `file`, with each row's `_rowaddr` first: what a reader of the rows
/// downstream (a column stage) addresses its cells by.
pub(crate) fn addressed((file, first): (FileId, u32), rows: &RecordBatch) -> Result<RecordBatch> {
    let n = first + rows.num_rows() as u32;
    let addr =
        UInt64Array::from_iter_values((first..n).map(|o| u64::from(fg_model::ids::RowAddr::new(file, o))));
    let (schema, at) = (rows.schema(), crate::cell::ADDR);
    let kept = schema.fields().iter().cloned().zip(rows.columns().to_vec()).filter(|c| c.0.name() != at);
    let addr = (Arc::new(arrow_schema::Field::new(at, DataType::UInt64, true)), Arc::new(addr) as ArrayRef);
    let (fields, columns): (Vec<_>, Vec<_>) = std::iter::once(addr).chain(kept).unzip(); // codec tags kept
    let schema = arrow_schema::Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// Row `r`'s `_id` and where it is (`by parent P`, or its position), for a duplicate's reason.
fn named(r: &Id, batches: &[(FileId, RecordBatch)]) -> (String, String) {
    let text = |c: &str| text(&batches.iter().find(|b| b.0 == r.2)?.1, c, r.3 as usize);
    let by = text("_parent").map_or(format!("at {:?}", r.1.0), |p| format!("by parent {p}"));
    (text("_id").unwrap_or_else(|| format!("{:?}", r.0)), by)
}

fn text(batch: &RecordBatch, column: &str, row: usize) -> Option<String> {
    let b =
        lance::deps::datafusion::arrow::compute::cast(batch.column_by_name(column)?, &DataType::Utf8).ok()?;
    Some(b.as_string::<i32>().value(row).to_owned())
}

/// The `_id` runs at version V of a table a 1→N op writes, and its Lance version: a part's
/// children are probed against them (the coordinator checks the runs committed after V).
pub(crate) struct Probe {
    store: Store,
    runs: Vec<Run>,
    table: (TableId, u64),
    /// Committed rows this lease voided: they no longer hold their `_id`.
    voided: BTreeSet<(FileId, u32)>,
}

impl Probe {
    /// For a lease whose graph has a 1→N op (its children carry `_parent`).
    pub(crate) fn of(store: &Store, lease: &Lease, graph: &fg_logic::ir::GraphSpec) -> Option<Probe> {
        let expands =
            graph.nodes.values().any(|n| matches!(n, fg_logic::ir::Node::Rows { over: Some(_), .. }));
        let lance = lease.lance.iter().find(|l| l.0 == lease.table).filter(|_| expands)?.1;
        let ids = lease.state.id_runs.iter().filter(|r| r.table == lease.table);
        let path = |r: &RunRef| fg_store::tables::file_path(store, r.table, &format!("f{}", r.file.0));
        let runs = ids.map(|r| Run { path: path(r), tail: r.tail.clone() }).collect();
        Some(Probe { store: store.clone(), runs, table: (lease.table, lance), voided: BTreeSet::new() })
    }

    /// Fails when a child in the part has the `_id` of a committed child of another parent that
    /// this lease has not voided (with the part's `voids`), naming both parents. Other hits are
    /// upserts, which the coordinator applies.
    pub(crate) async fn hits(
        &mut self,
        (rows, batches): &(Vec<Id>, Vec<(FileId, RecordBatch)>),
        voids: &[(FileId, Vec<u32>)],
    ) -> Result<()> {
        self.voided.extend(voids.iter().flat_map(|(f, rs)| rs.iter().map(move |r| (*f, *r))));
        let children = batches.iter().any(|b| b.1.column_by_name("_parent").is_some());
        if self.runs.is_empty() || rows.is_empty() || !children {
            return Ok(());
        }
        let mut keys: Vec<Key> = rows.iter().map(|r| r.0).collect();
        keys.sort();
        keys.dedup();
        let found = fg_store::keymap::lookup::<Row>(&self.store, &self.runs, &keys).await?;
        let live = |r: &Row| !self.voided.contains(&(r.file, r.row));
        let hits: Vec<(Key, Row)> =
            keys.into_iter().zip(found).filter_map(|(k, r)| Some((k, r.filter(live)?))).collect();
        if hits.is_empty() {
            return Ok(());
        }
        let addrs: Vec<RowAddr> = hits.iter().map(|h| RowAddr::new(h.1.file, h.1.row)).collect();
        let columns = ["_id", "_parent"];
        let old = fg_store::tables::take(&self.store, self.table.0, self.table.1, &addrs, &columns).await?;
        // A row deleted at V (an update's old child) is not taken: only the rows taken are hits.
        let taken = old.column_by_name("_id").map(|c| fg_store::tables::id_keys(c)).transpose()?;
        for (i, key) in taken.into_iter().flatten().enumerate() {
            let Some(new) = rows.iter().find(|r| r.0 == key) else { continue };
            let ((id, by), was) = (named(new, batches), text(&old, "_parent", i));
            if let Some(was) = was.filter(|p| by != format!("by parent {p}")) {
                return Err(Error::Invalid(format!("_id {id} written twice, by parent {was} and {by}")));
            }
        }
        Ok(())
    }
}

/// The part's record of a cell run the writer wrote.
pub(crate) fn cell_file(f: &FileRef) -> Result<CellFile> {
    let FileKind::Cells { fragment, column, op_key, failed, .. } = f.kind.clone() else {
        unreachable!("cellrun_io writes cell runs")
    };
    let value_type = fg_store::schema::field_text(f.schema.field_with_name(&column)?);
    let (id, rows, size, tail) = (f.id, f.rows, f.size, f.tail.clone());
    Ok(CellFile { id, fragment, column, op_key, value_type, rows, failed, size, tail, ..Default::default() })
}
