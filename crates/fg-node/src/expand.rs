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
use crate::cell::ADDR;
use crate::drivers::under;
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::parents::{Fill, Parent, Parents, Placed};
use crate::procs::Slots;
use crate::reuse::Reuse;
use crate::stamp::{self, Head};
use arrow_array::RecordBatch;
use fg_logic::ir::{OpSpec, Param};
use fg_model::formats::Row;
use fg_model::ids::{Key, Pos, PosRange, TableId};
use fg_model::wire::{Mark, Msg, ParentRecord, ParentStatus, Round};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{AbortHandle, JoinSet};

/// Chunks a parent may run ahead of the parents before it.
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

/// A parent whose outputs are not all taken: its queue and the chunks it sent.
struct Open {
    pos: Pos,
    call: Key,
    at: Row,
    rx: mpsc::Receiver<Out>,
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
    /// Parents in input order.
    open: VecDeque<Open>,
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
    pending: Vec<(Parent, mpsc::Receiver<Out>)>,
    limit: Arc<batcher::Limit>,
    /// Input voids of running parents that wait for the rows' next versions, and whether a round
    /// passed since: a row back with the same call key goes on (core-model: "Parent changed").
    doubts: (Vec<PosRange>, bool),
}

/// The next output of any open parent (by index), `None` once that parent ended: a slow parent
/// holds back no other (readers order by `_pos`, core-model §3 "Read order").
async fn next(open: &mut VecDeque<Open>) -> (usize, Option<Out>) {
    if open.is_empty() {
        return std::future::pending().await;
    }
    let recv = open.iter_mut().enumerate().map(|(i, o)| Box::pin(async move { (i, o.rx.recv().await) }));
    futures::future::select_all(recv).await.0
}

impl Expand {
    pub(crate) fn new(
        spec: Spec,
        (slots, in_flight): (Slots<'static>, usize),
        output: Option<(TableId, u64)>,
        reuse: Reuse,
    ) -> Expand {
        let policy = Policy {
            retries: spec.op.exec.retries.max(1),
            timeout: spec.op.exec.timeout_ms.map(std::time::Duration::from_millis),
            backoff: Default::default(),
        };
        let parents = Arc::new(Parents::new(spec, slots, policy));
        let (permits, tasks, open) =
            (Arc::new(Semaphore::new(in_flight.max(1))), JoinSet::new(), VecDeque::new());
        let (fill, since, wake) = (Fill::default(), None, Arc::new(tokio::sync::Notify::new()));
        let (pending, limit, ended) = (vec![], Arc::new(batcher::Limit::new(1)), BTreeMap::new());
        let doubts = (vec![], false);
        Expand {
            parents,
            permits,
            tasks,
            open,
            ended,
            output,
            reuse,
            fill,
            since,
            wake,
            pending,
            limit,
            doubts,
        }
    }

    /// Parents per call: one for an op with stream parameters (each call passes over its streams).
    fn per_call(&self) -> usize {
        let streams = self.parents.spec.params.iter().any(|p| matches!(p.1, Param::Stream { .. }));
        if streams { 1 } else { self.limit.rows() }
    }

    /// Takes an output of open parent `i`; `None` closes it.
    async fn take(&mut self, (i, out): (usize, Option<Out>), sink: &mut Sink) -> Result<()> {
        let (Some(out), Some(o)) = (out, self.open.get_mut(i)) else {
            self.ended.extend(self.open.remove(i).map(|o| (o.pos, o.chunks)));
            return Ok(());
        };
        match out {
            Out::Chunk { first, rows } => {
                let parent = (o.pos.clone(), o.call, o.at);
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
                let o = &mut self.open[i];
                for (first, file, off, n) in &mut o.chunks {
                    let gone: Vec<u32> =
                        (0..*n).filter(|o| *first + *o as u64 >= from).map(|o| *off + o).collect();
                    *n -= gone.len() as u32;
                    if !gone.is_empty() {
                        sink.void(*file, gone);
                    }
                }
                sink.downstream(Msg::Void(vec![PosRange::tail(o.pos.clone(), from as i64)])).await;
            }
            Out::Done(n) => self
                .fill
                .done(ParentRecord { call_key: o.call, parent: o.at, status: ParentStatus::Done(n) }, sink),
            Out::Failed(records) => (self.reuse.failed = true, sink.error(records)).1,
        }
        Ok(())
    }

    /// Voids `ranges`, but for one position of a running parent: that waits for its row's next
    /// version (`doubts`), so a relabel goes on and only a call-key change aborts.
    async fn voided(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        let one = |r: &PosRange| r.hi == r.lo.successor() && self.open.iter().any(|o| o.pos == r.lo);
        let (doubt, now): (Vec<_>, Vec<_>) = ranges.into_iter().partition(one);
        self.doubts.0.extend(doubt);
        self.cut(now, sink).await
    }

    /// Voids `ranges` here and downstream.
    async fn cut(&mut self, ranges: Vec<PosRange>, sink: &mut Sink) -> Result<()> {
        if !ranges.is_empty() {
            self.void(&ranges, sink).await?;
            sink.downstream(Msg::Void(ranges)).await;
        }
        Ok(())
    }

    /// Voids the doubted parents whose rows did not come back.
    async fn settle(&mut self, sink: &mut Sink) -> Result<()> {
        let doubts = std::mem::take(&mut self.doubts.0);
        self.cut(doubts, sink).await
    }

    /// Voids, once, the children of the parents deleted since their fragment was expanded.
    async fn sweep(&mut self, sink: &mut Sink) -> Result<()> {
        let deleted = self.reuse.deleted(sink, self.parents.spec.over, self.parents.spec.rank).await?;
        if !deleted.is_empty() {
            self.void(&deleted, sink).await?;
            sink.downstream(Msg::Void(deleted)).await;
        }
        Ok(())
    }

    /// Voids the children of the parents within `ranges`: a running parent stops; what this lease
    /// sent is voided, and what earlier ones committed is found by a scan from each range's start.
    async fn void(&mut self, ranges: &[PosRange], sink: &mut Sink) -> Result<()> {
        self.flush(sink).await?;
        let within = |p: &Pos| ranges.iter().any(|r| r.contains(p));
        let (mut chunks, mut stopped) = (vec![], vec![]);
        for o in std::mem::take(&mut self.open) {
            match within(&o.pos) {
                true => (stopped.push(o.task), chunks.extend(o.chunks)).1,
                false => self.open.push_back(o),
            }
        }
        // A call shared with parents still running goes on; their siblings' outputs are dropped.
        let running = |t: &AbortHandle| self.open.iter().any(|o| o.task.id() == t.id());
        stopped.iter().filter(|t| !running(t)).for_each(AbortHandle::abort);
        let (gone, kept): (BTreeMap<_, _>, _) =
            std::mem::take(&mut self.ended).into_iter().partition(|e| within(&e.0));
        self.ended = kept;
        chunks.extend(gone.into_iter().flat_map(|e: (Pos, Vec<_>)| e.1));
        chunks.iter().filter(|c| c.3 > 0).for_each(|c| sink.void(c.1, (c.2..c.2 + c.3).collect()));
        let gone = &mut self.reuse.gone;
        crate::drivers::void_stored(sink, self.output, ranges, |a| gone.insert(a)).await
    }

    /// Calls the waiting parents together once a call slot is free.
    async fn launch(&mut self, sink: &mut Sink) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let permit = loop {
            let wake = tokio::select! {
                p = self.permits.clone().acquire_owned() => Wake::Slot(p.expect("the permits never close")),
                out = next(&mut self.open) => Wake::Out(out),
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
        let (group, rxs): (Vec<Parent>, Vec<_>) = std::mem::take(&mut self.pending).into_iter().unzip();
        let heads: Vec<(Pos, Key, Row)> =
            group.iter().map(|p| (p.head.pos.clone(), p.head.call, p.head.at)).collect();
        let (parents, limit) = (self.parents.clone(), self.limit.clone());
        let task = self.tasks.spawn(async move {
            let done = crate::parents::group(&parents, group, &limit).await;
            drop(permit);
            done
        });
        for ((pos, call, at), rx) in heads.into_iter().zip(rxs) {
            self.open.push_back(Open { pos, call, at, rx, task: task.clone(), chunks: vec![] });
        }
        Ok(())
    }

    /// Writes the chunks waiting in `fill` and adds each to its parent's chunks.
    async fn flush(&mut self, sink: &mut Sink) -> Result<()> {
        self.since = None;
        for (pos, chunk) in self.fill.flush(sink).await? {
            let open = self.open.iter_mut().find(|o| o.pos == pos).map(|o| &mut o.chunks);
            open.or_else(|| self.ended.get_mut(&pos)).expect("the parent of a waiting chunk").push(chunk);
        }
        Ok(())
    }

    /// Takes what the parents handed over; with `all`, until every parent ended.
    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        loop {
            self.parents.calls()?.into_iter().for_each(|c| sink.call(c));
            while let Some(done) = self.tasks.try_join_next() {
                match done {
                    Err(e) if e.is_cancelled() => {}
                    done => done.map_err(|e| Error::Failed(format!("a parent task failed: {e}")))??,
                }
            }
            let ready = self.open.iter_mut().enumerate().find_map(|(i, o)| match o.rx.try_recv() {
                Ok(out) => Some((i, Some(out))),
                Err(mpsc::error::TryRecvError::Disconnected) => Some((i, None)),
                Err(mpsc::error::TryRecvError::Empty) => None,
            });
            match ready {
                Some(out) => self.take(out, sink).await?,
                // Waiting for the last parents, what the others sent still commits each interval.
                None if all && !self.open.is_empty() => tokio::select! {
                    out = next(&mut self.open) => self.take(out, sink).await?,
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
    Out((usize, Option<Out>)),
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
                let head = Head::of(&self.parents.spec, &row)?;
                if let Some(i) = self.doubts.0.iter().position(|r| r.contains(&head.pos)) {
                    let doubt = self.doubts.0.remove(i);
                    if self.open.iter().any(|o| o.pos == head.pos && o.call == head.call) {
                        continue; // relabelled: its parent goes on
                    }
                    self.cut(vec![doubt], sink).await?;
                }
                if self.reuse.skip(file, &head.id) {
                    continue;
                }
                if self.reuse.stale(sink, self.output, &head.pos).await? {
                    sink.downstream(Msg::Void(vec![PosRange::children(head.pos.clone())])).await;
                }
                let (tx, rx) = mpsc::channel(AHEAD);
                self.pending
                    .push((Parent::new(row, head, crate::parents::Tx::new(tx, self.wake.clone())), rx));
                if self.pending.len() >= self.per_call() {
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
            if !self.doubts.0.is_empty() && std::mem::replace(&mut self.doubts.1, true) {
                (self.doubts.1, _) = (false, self.settle(sink).await?); // a round passed: deleted
            }
            match self.since.is_some_and(|t| t.elapsed() >= sink.tick.period()) {
                true => self.flush(sink).await,
                false => Ok(()),
            }
        })
    }

    fn idle(&self) -> bool {
        self.open.is_empty()
    }

    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        self.wake = wake;
        true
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
