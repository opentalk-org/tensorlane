//! 1→N expansion (core-model §5: Cell driver, PerRow / Children / Entries / Worker).
//!
//! Each parent row is one call, seeded from its call key. Its yields are cut into chunks of at most
//! `CHUNK_ROWS` rows or `CHUNK_BYTES` bytes; each chunk is written as a fragment of the output
//! table as soon as it closes, sent downstream, and recorded as `partial(c)` of its parent, so a
//! large parent streams in bounded memory. Up to `in_flight` parents (workers × `concurrency=`)
//! run at once, each with its own queue of `AHEAD` chunks; chunks are taken from whichever parent
//! has one, so a slow parent holds back no other (readers order by `_pos`). The last chunk records
//! `done(n)`. An input `Void` of a parent voids its children and passes downstream (its ranges
//! hold the children's positions too): a running parent stops, a parent that ended in the lease
//! voids the chunks it sent, and children committed before the lease are found by a scan. A child
//! is `_id` (its `key=` field, else the parent `_id`, `/`, its index),
//! `_pos = P ++ [i]`, `_parent` and `__fg_h = H(parent call key, i)` (`stamp::children`).
//!
//! A failed parent is called again up to `retries` attempts. The retry reconciles with what was
//! sent: children that match by `_id` are skipped; from the first mismatch the sent tail is voided
//! and rewritten (voided here and downstream as `P++[m..)`), and a retry that yields fewer voids
//! the rest. A parent that still fails keeps its committed chunks, stays `partial`, and is a failure record.

use crate::batcher::{self, Policy};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::parents::{Fill, Parent, Parents, Placed};
use crate::stamp::{self, Head};
use crate::{cell::ADDR, drivers::under, procs::Slots, reuse::Reuse};
use arrow_array::RecordBatch;
use fg_logic::ir::{OpSpec, Param};
use fg_model::formats::Row;
use fg_model::ids::{Key, Pos, PosRange, TableId};
use fg_model::wire::{Mark, Msg, ParentRecord, ParentStatus, Round};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{AbortHandle, JoinSet};

/// Chunks in flight ahead of the driver per parent slot.
const AHEAD: usize = 2;

/// A 1→N op (`name`, its Rows name): its call, its `key=` field, the table whose rows drive it,
/// and the rank of the writer whose table it writes (children then sit at `[rank] ++ P ++ [i]`).
pub(crate) struct Spec {
    pub(crate) name: String,
    pub(crate) op: OpSpec,
    pub(crate) params: Vec<(String, Param)>,
    pub(crate) constants: Vec<u8>,
    pub(crate) id_field: String,
    pub(crate) over: TableId,
    pub(crate) rank: Option<i64>,
    /// The streams it reads, at their versions (K19): its parents' call keys take them.
    pub(crate) streams: Vec<Key>,
}

/// What a parent's task hands the driver.
pub(crate) enum Out {
    Chunk {
        first: u64,
        rows: RecordBatch,
    },
    /// Children at and after this index that were sent are gone.
    Void(u64),
    /// All the children, this many.
    Done(u64),
    Failed(RecordBatch),
}

/// A parent whose outputs are not all taken: its call, row address, task and sent chunks.
struct Open {
    call: Key,
    at: Row,
    task: AbortHandle,
    chunks: Chunks,
}

/// The chunks a parent sent: first child, fragment, offset in it, rows.
type Chunks = Vec<Placed>;
/// The 1→N driver.
pub(crate) struct Expand {
    parents: Arc<Parents>,
    permits: Arc<Semaphore>,
    tasks: JoinSet<Result<()>>,
    /// Parents running, indexed by `_pos`.
    open: BTreeMap<Pos, Open>,
    /// Shared bounded output queue for every open parent.
    out_tx: mpsc::Sender<(Pos, Out)>,
    out_rx: mpsc::Receiver<(Pos, Out)>,
    /// Parents that ended in this lease, with the chunks they sent.
    ended: BTreeMap<Pos, Chunks>,
    /// The output table and its Lance version at the lease start: children committed before.
    output: Option<(TableId, u64)>,
    reuse: Reuse,
    /// Chunks waiting to share a fragment, and since when.
    fill: Fill,
    since: Option<std::time::Instant>,
    /// Notified by each parent output.
    wake: Arc<tokio::sync::Notify>,
    /// Parents waiting to share a call, and how many a call takes (`batcher::Limit::rows`).
    pending: Vec<Parent>,
    limit: Arc<batcher::Limit>,
    /// Input voids of running parents to vet against their rows' next versions, and whether a round
    /// passed since: a row back with the same call key goes on (core-model: "Parent changed").
    vet: (Vec<PosRange>, bool),
}

impl Expand {
    pub(crate) fn new(
        spec: Spec,
        (slots, in_flight): (Slots<'static>, usize),
        output: Option<(TableId, u64)>,
        reuse: Reuse,
    ) -> Expand {
        let (retries, timeout) =
            (spec.op.exec.retries.max(1), spec.op.exec.timeout_ms.map(std::time::Duration::from_millis));
        let policy = Policy { retries, timeout, backoff: Default::default() };
        let parents = Arc::new(Parents::new(spec, slots, policy));
        let (permits, tasks, open) =
            (Arc::new(Semaphore::new(in_flight.max(1))), JoinSet::new(), BTreeMap::new());
        let (fill, since, wake) = (Fill::default(), None, Arc::new(tokio::sync::Notify::new()));
        let (pending, limit, ended, vet) =
            (vec![], Arc::new(batcher::Limit::new(1)), BTreeMap::new(), (vec![], false));
        let (out_tx, out_rx) = mpsc::channel((in_flight.max(1) * AHEAD).max(64));
        Expand {
            parents,
            permits,
            tasks,
            open,
            out_tx,
            out_rx,
            ended,
            output,
            reuse,
            fill,
            since,
            wake,
            pending,
            limit,
            vet,
        }
    }

    /// Takes an output of open parent `pos`; `Done` and `Failed` close it.
    async fn take(&mut self, (pos, out): (Pos, Out), sink: &mut Sink) -> Result<()> {
        let Some(o) = self.open.get_mut(&pos) else { return Ok(()) };
        match out {
            Out::Chunk { first, rows } => {
                let parent = (pos, o.call, o.at);
                if !self.fill.fits(&rows) {
                    self.flush(sink).await?;
                }
                self.since = self.since.or_else(|| Some(std::time::Instant::now()));
                if self.fill.push(parent, first, rows) {
                    self.flush(sink).await?;
                }
            }
            Out::Void(from) => {
                self.flush(sink).await?;
                let Some(o) = self.open.get_mut(&pos) else { return Ok(()) };
                for (first, file, off, n) in &mut o.chunks {
                    let gone: Vec<u32> =
                        (0..*n).filter(|o| *first + *o as u64 >= from).map(|o| *off + o).collect();
                    *n -= gone.len() as u32;
                    if !gone.is_empty() {
                        sink.void(*file, gone);
                    }
                }
                sink.downstream(Msg::Void(vec![PosRange::tail(pos, from as i64)])).await;
            }
            Out::Done(n) => {
                let o = self.open.remove(&pos).expect("open parent");
                self.fill.done(
                    ParentRecord { call_key: o.call, parent: o.at, status: ParentStatus::Done(n) },
                    sink,
                );
                self.ended.insert(pos, o.chunks);
            }
            Out::Failed(records) => {
                let o = self.open.remove(&pos).expect("open parent");
                self.ended.insert(pos, o.chunks);
                self.reuse.failed = true;
                sink.error(records);
            }
        }
        Ok(())
    }

    /// Voids `ranges`, but for one position of a running parent: that waits for its row's next
    /// version (`vet`), so a relabel goes on and only a call-key change aborts.
    async fn voided(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        let one = |r: &PosRange| r.hi == r.lo.successor() && self.open.contains_key(&r.lo);
        let (doubt, now): (Vec<_>, Vec<_>) = ranges.into_iter().partition(one);
        self.vet.0.extend(doubt);
        self.void(now, sink).await
    }

    async fn settle(&mut self, sink: &mut Sink) -> Result<()> {
        let doubts = (std::mem::take(&mut self.vet.0), self.vet.1 = false).0; // their rows never came back
        self.void(doubts, sink).await
    }

    /// Voids, once, the children of the parents deleted since their fragment was expanded.
    async fn sweep(&mut self, sink: &mut Sink) -> Result<()> {
        let deleted = self.reuse.deleted();
        self.void(deleted, sink).await
    }

    /// Voids the children of the parents within `ranges`, here and downstream: a running parent
    /// stops; what this lease sent is voided, and what earlier ones committed is found by a scan.
    async fn void(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        self.flush(sink).await?;
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        let (mut chunks, mut stopped) = (vec![], vec![]);
        for (pos, o) in std::mem::take(&mut self.open) {
            match within(&pos) {
                true => (stopped.push(o.task), chunks.extend(o.chunks)).1,
                false => drop(self.open.insert(pos, o)),
            }
        }
        // A call shared with parents still running goes on; their siblings' outputs are dropped.
        let running = |t: &AbortHandle| self.open.values().any(|o| o.task.id() == t.id());
        stopped.iter().filter(|t| !running(t)).for_each(AbortHandle::abort);
        let (gone, kept): (BTreeMap<_, _>, _) =
            std::mem::take(&mut self.ended).into_iter().partition(|e| within(&e.0));
        self.ended = kept;
        chunks.extend(gone.into_iter().flat_map(|e: (Pos, Vec<_>)| e.1));
        chunks.iter().filter(|c| c.3 > 0).for_each(|c| sink.void(c.1, (c.2..c.2 + c.3).collect()));
        let gone = &mut self.reuse.gone;
        crate::drivers::void_stored(sink, self.output, &ranges, |a| gone.insert(a)).await?;
        sink.downstream(Msg::Void(ranges)).await;
        Ok(())
    }

    /// Calls the waiting parents together once a call slot is free.
    async fn launch(&mut self, sink: &mut Sink) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let permit = loop {
            let wake = tokio::select! {
                p = self.permits.clone().acquire_owned() => Wake::Slot(p.expect("the permits never close")),
                Some(out) = self.out_rx.recv() => Wake::Out(out),
                _ = sink.due() => Wake::Due,
            };
            match wake {
                Wake::Slot(p) => break p,
                Wake::Out(out) => self.take(out, sink).await?,
                Wake::Due => {
                    self.drain(sink, false).await?;
                    self.flush(sink).await?;
                    sink.publish(Round::Interval).await?;
                }
            }
        };
        let group = std::mem::take(&mut self.pending);
        let heads: Vec<(Pos, Key, Row)> =
            group.iter().map(|p| (p.head.pos.clone(), p.head.call, p.head.at)).collect();
        let (parents, limit) = (self.parents.clone(), self.limit.clone());
        let task = self.tasks.spawn(async move {
            let done = crate::parents::group(&parents, group, &limit).await;
            drop(permit);
            done
        });
        for (pos, call, at) in heads {
            self.open.insert(pos, Open { call, at, task: task.clone(), chunks: vec![] });
        }
        Ok(())
    }

    /// Writes the chunks waiting in `fill` and adds each to its parent's chunks.
    async fn flush(&mut self, sink: &mut Sink) -> Result<()> {
        self.since = None;
        for (pos, chunk) in self.fill.flush(sink).await? {
            let open = self.open.get_mut(&pos).map(|o| &mut o.chunks);
            open.or_else(|| self.ended.get_mut(&pos)).expect("the parent of a waiting chunk").push(chunk);
        }
        Ok(())
    }

    /// Takes what the parents handed over; with `all`, until every parent ended.
    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        let mut left = (self.open.len() + 1) * AHEAD; // what is queued: an endless parent starves no input
        loop {
            self.parents.calls()?.into_iter().for_each(|c| sink.call(c));
            while let Some(done) = self.tasks.try_join_next() {
                if !done.as_ref().is_err_and(|e| e.is_cancelled()) {
                    done.map_err(|e| Error::Failed(format!("a parent task failed: {e}")))??;
                }
            }
            match self.out_rx.try_recv().ok() {
                Some(out) if !all && left == 1 => {
                    self.wake.notify_one();
                    return self.take(out, sink).await;
                }
                Some(out) => (left = left.saturating_sub(1), self.take(out, sink).await?).1,
                // Waiting for the last parents, what the others sent still commits each interval.
                None if all && !self.open.is_empty() => tokio::select! {
                    Some(out) = self.out_rx.recv() => self.take(out, sink).await?,
                    Some(done) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                        if !done.as_ref().is_err_and(|e| e.is_cancelled()) {
                            done.map_err(|e| Error::Failed(format!("a parent task failed: {e}")))??;
                        }
                    }
                    _ = sink.due() => (self.flush(sink).await?, sink.publish(Round::Interval).await?).1,
                },
                None => return Ok(()),
            }
        }
    }
}

/// What woke a driver waiting for a parent slot.
enum Wake {
    Slot(tokio::sync::OwnedSemaphorePermit),
    Out((Pos, Out)),
    Due,
}

impl Driver for Expand {
    fn inputs(&self) -> Vec<InputSpec> {
        let mut leaves = vec![];
        stamp::leaves(&self.parents.spec.params, &mut leaves);
        let mut columns: Vec<String> = [ADDR, "_id", "_pos"].map(String::from).to_vec();
        columns.extend(leaves.into_iter().map(|l| l.0.to_owned()));
        vec![InputSpec { table: self.parents.spec.over, ordered: true, columns }]
    }

    fn skips(&self, table: TableId) -> std::collections::BTreeSet<fg_model::ids::FileId> {
        if table == self.parents.spec.over { self.reuse.skips() } else { Default::default() }
    }

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (batch, file) = match ev.msg {
                Msg::Rows { batch, file } => (batch, file),
                Msg::Void(ranges) => {
                    let k = self.parents.spec.rank; // a writer's input ranges sit under its rank
                    let ranges: Vec<PosRange> =
                        ranges.into_iter().map(|r| k.map_or(r.clone(), |k| under(k, r))).collect();
                    self.drain(sink, false).await?;
                    self.settle(sink).await?;
                    return self.voided(ranges, sink).await;
                }
                _ => return self.drain(sink, false).await,
            };
            self.sweep(sink).await?;
            sink.read(&[file]);
            for r in 0..batch.num_rows() {
                let row = batch.slice(r, 1);
                let (id, pos) = Head::place(&self.parents.spec, &row)?;
                if !self.vet.0.iter().any(|r| r.contains(&pos)) && self.reuse.skip(file, &id) {
                    continue; // covered: its rows may lack the columns its key reads
                }
                let head = Head::of(&self.parents.spec, &row)?;
                if let Some(i) = self.vet.0.iter().position(|r| r.contains(&head.pos)) {
                    let doubt = self.vet.0.remove(i);
                    if self.open.get(&head.pos).is_some_and(|o| o.call == head.call) {
                        continue; // relabelled: its parent goes on
                    }
                    self.void(vec![doubt], sink).await?;
                }
                if self.reuse.skip(file, &head.id) {
                    continue;
                }
                if self.reuse.stale(sink, self.output, &head.pos).await? {
                    sink.downstream(Msg::Void(vec![PosRange::children(head.pos.clone())])).await;
                }
                let tx = crate::parents::Tx::new(head.pos.clone(), self.out_tx.clone(), self.wake.clone());
                self.pending.push(Parent::new(row, head, tx));
                if self.pending.len() >= self.limit.rows() {
                    self.launch(sink).await?;
                }
            }
            self.launch(sink).await?;
            self.drain(sink, false).await
        })
    }

    /// On a parent's output or the commit interval: takes what the parents sent; chunks waiting to
    /// share a fragment are written once they waited an interval.
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.drain(sink, false).await?;
            if !self.vet.0.is_empty() && std::mem::replace(&mut self.vet.1, true) {
                self.settle(sink).await?; // a round passed: those rows were deleted
            }
            let due = self.since.is_some_and(|t| t.elapsed() >= sink.tick.period());
            if due { self.flush(sink).await } else { Ok(()) }
        })
    }

    fn idle(&self) -> bool {
        self.open.is_empty()
    }

    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        (self.wake = wake, true).1
    }

    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.settle(sink).await?;
            self.sweep(sink).await?; // an emptied input sends no rows; its deleted parents still go
            self.drain(sink, true).await?;
            self.flush(sink).await?;
            self.reuse.expanded(&self.parents.spec).into_iter().for_each(|e| sink.expanded(e));
            self.parents.slots.give_back().await;
            sink.downstream(Msg::Mark(Mark::End)).await;
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "tests/expand.rs"]
mod tests;
