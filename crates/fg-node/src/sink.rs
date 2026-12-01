//! The engine's `Sink` (core-model §5): where drivers put what they produce. Files and records go
//! into the next part of the table the current driver writes, rows go downstream, and a lease
//! that writes several tables (a loop component) publishes one part per table together.

use super::Event;
use crate::feed::Queue;
use crate::publish::Publisher;
use arrow_array::RecordBatch;
use fg_model::Result;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::wire::{ChainRecord, LinkRecord, Msg, ParentRecord, Round, ValueRecord};
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;
use tokio::sync::mpsc;

/// Where drivers put what they produce: files and records go into the next part, rows downstream.
pub(crate) struct Sink {
    pub(crate) store: Store,
    /// The publisher of the table the current driver writes; its siblings publish the lease's
    /// other tables. Rows of a table another driver of the lease reads (`internal`) go to it
    /// (`routed`).
    pub(super) publisher: Publisher,
    pub(super) internal: BTreeSet<TableId>,
    pub(super) routed: VecDeque<Event>,
    /// The followers' edge of the lease's table.
    pub(super) out: (TableId, mpsc::Sender<Msg>),
    pub(super) tick: tokio::time::Interval,
    /// The first input's fragments of a stealable lease, and the last one a driver started.
    pub(super) fragments: Option<(TableId, Queue, Option<FileId>)>,
    /// Set while an event holds a fragment's first batch: a driver that computes it later takes
    /// it and calls `started` once computed; else the fragment counts as started on delivery.
    pub(crate) starting: Option<Queue>,
    /// The blobs the lease's workers put, packed when a cell run names them.
    pub(crate) puts: crate::serve::Puts,
}

impl Sink {
    pub(crate) fn new(
        store: Store,
        publisher: Publisher,
        out: mpsc::Sender<Msg>,
        interval: Duration,
    ) -> Sink {
        let tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        let (internal, routed, out) = (BTreeSet::new(), VecDeque::new(), (publisher.table(), out));
        let (fragments, starting, puts) = (None, None, Default::default());
        Sink { store, publisher, internal, routed, out, tick, fragments, starting, puts }
    }

    /// The lease also writes the tables of `others`; `internal` are those its drivers read.
    pub(crate) fn tables(&mut self, others: Vec<Publisher>, internal: BTreeSet<TableId>) {
        (self.publisher.siblings, self.internal) = (others, internal);
    }

    /// Sends what follows to the publisher of `table` (the lease's table when `None`).
    pub(super) fn target(&mut self, table: Option<TableId>) {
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

    /// A cell run of recipe `recipe`; its entries in `refs` are hits, stored as references.
    pub(crate) async fn cells(&mut self, mut run: CellRun, refs: &[(usize, Ref)], recipe: Key) -> Result<()> {
        run.values = self.publisher.put_blobs(&self.store, run.values, &self.puts).await?;
        self.publisher.write(&self.store, run, refs, recipe).await
    }

    pub(crate) fn void(&mut self, fragment: FileId, offsets: Vec<u32>) {
        self.publisher.void(fragment, offsets)
    }

    /// The fragment queue, when `ev` holds the first batch of a fragment of the first input: once
    /// the drivers took it, the feed may open the next fragment.
    pub(super) fn started(&mut self, ev: &Event) -> Option<Queue> {
        let (first, queue, last) = self.fragments.as_mut()?;
        let Msg::Rows { file, .. } = &ev.msg else { return None };
        (ev.table == *first && *last != Some(*file)).then(|| {
            *last = Some(*file);
            queue.clone()
        })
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

    /// Rows of `files` were read live: the next part depends on them.
    pub(crate) fn read(&mut self, files: &[FileId]) {
        self.publisher.read(files)
    }

    /// Sends `msg` to the lease's followers, and to its drivers that read the table; a follower
    /// gone is not an error. Only the first table of a lease has followers.
    pub(crate) async fn downstream(&mut self, msg: Msg) {
        let table = self.publisher.table();
        if self.internal.contains(&table) {
            self.routed.push_back(Event { table, msg: msg.clone() });
        }
        if self.out.0 == table {
            drop(self.out.1.send(msg).await)
        }
    }

    /// The downstream edge, for work that emits in order on its own.
    pub(crate) fn edge(&self) -> mpsc::Sender<Msg> {
        self.out.1.clone()
    }

    /// Resolves at the end of the next commit interval.
    pub(crate) async fn due(&mut self) {
        self.tick.tick().await;
    }

    /// Publishes the next part of each table: always for `Now`, when it holds anything for
    /// `Interval`.
    pub(crate) async fn publish(&mut self, round: Round) -> Result<()> {
        self.publisher.write_errors(&self.store).await?;
        for p in &mut self.publisher.siblings {
            p.write_errors(&self.store).await?;
        }
        self.publisher.publish_all(round).await
    }

    /// Waits until every part sent is committed; returns each table's last seq (`Ended.last`).
    pub(crate) async fn settle_all(&mut self) -> Result<Vec<(TableId, u64)>> {
        let mut last = vec![];
        self.publisher.settled().await?;
        last.push((self.publisher.table(), self.publisher.seq()));
        for p in &mut self.publisher.siblings {
            p.settled().await?;
            last.push((p.table(), p.seq()));
        }
        last.sort();
        Ok(last)
    }
}

impl Publisher {
    /// Publishes the next part, and its siblings' when the lease writes several tables: each
    /// depends on the files of the others, so the round commits them together (`commit::closure`
    /// keeps cycles). A part that waits for room publishes them all, so none waits on a sibling.
    pub(crate) async fn publish_all(&mut self, round: Round) -> Result<()> {
        let mut siblings = std::mem::take(&mut self.siblings);
        let mut all: Vec<&mut Publisher> = std::iter::once(&mut *self).chain(&mut siblings).collect();
        let busy: Vec<bool> = all.iter().map(|p| round == Round::Now || !p.is_idle()).collect();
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
