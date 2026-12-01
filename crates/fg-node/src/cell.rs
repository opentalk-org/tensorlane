//! The Cell driver for 1→1 ops (core-model §5: PerRow / Cell / Cells / Worker); its stages are
//! `column::Column`s.
//!
//! Input batches are cut into slices of one call's misses (`Column::cuts`): hits cost no call, so
//! a batch of hits is one slice, and each call's rows commit as it returns, so a slow row holds
//! back only its slice. Slices run concurrently, at least `IN_FLIGHT` and as many as the stages'
//! calls in flight. A slice's cells commit as soon as computed, so a slow row holds back no other
//! row's cells; its computed rows (never hits or covered rows: they are stored already) go
//! downstream in arrival order, so a void or mark arriving behind a batch leaves behind it. Input rows carry
//! `_rowaddr` (Lance's `fragment << 32 | offset`), `_id`, the argument columns and the committed
//! values of earlier columns.

use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::procs::Procs;
use crate::publish::{Flushed, Writer};
use crate::stamp;
use arrow_array::{RecordBatch, UInt32Array};
use fg_logic::ir;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::wire::{Msg, Round};
use fg_model::{Error, Result};
use futures::future::BoxFuture;

/// Hears once a slice sent its first call.
type Sent = oneshot::Sender<()>;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;

/// Input batches in flight per lease.
const IN_FLIGHT: usize = 8;

/// The address column of input rows.
pub const ADDR: &str = "_rowaddr";

pub(crate) use crate::column::{Column, Computed, Probed, rows};
pub use crate::stages::Stage;

/// What the stages' released batches left for the next round.
#[derive(Default)]
struct Out {
    writers: Vec<Option<Writer>>,
    flushed: Vec<(Flushed, Key)>,
    errors: Vec<RecordBatch>,
    calls: Vec<RecordBatch>,
    /// Released messages for the lease's drivers reading the table (a value over its cells).
    routed: Vec<Msg>,
}

struct Shared {
    columns: Vec<Column<'static>>,
    out: Mutex<Out>,
}

impl Shared {
    fn routed(&self, msg: Msg) {
        self.out.lock().unwrap().routed.push(msg);
    }

    /// Computes the columns over `batch`, the first over its probe; `sent` hears once its first
    /// call is sent.
    async fn compute(
        &self,
        mut batch: RecordBatch,
        mut first: Option<(Probed, Sent)>,
    ) -> Result<Vec<Computed>> {
        let (mut stages, mut failed) = (vec![], BTreeMap::<&str, BTreeSet<usize>>::new());
        let mut fresh = BTreeMap::<&str, BTreeSet<usize>>::new();
        for c in &self.columns {
            let mut reads = vec![];
            stamp::leaves(&c.stage.params, &mut reads);
            let of = |m: &BTreeMap<&str, BTreeSet<usize>>| -> BTreeSet<usize> {
                reads.iter().flat_map(|r| m.get(r.0)).flatten().copied().collect()
            };
            let (skip, new) = (of(&failed), of(&fresh));
            let done = match first.take() {
                Some((p, sent)) => c.computed(batch, &skip, p, Some(sent)).await?,
                None => c.compute(batch, (&skip, &new)).await?,
            };
            fresh.insert(&c.stage.column, done.computed.iter().map(|r| *r as usize).chain(new).collect());
            let own = done.cells.iter().filter(|cell| cell.2).map(|cell| cell.0);
            failed.insert(&c.stage.column, own.chain(skip).collect());
            batch = done.batch.clone();
            stages.push(done);
        }
        Ok(stages)
    }

    /// Keeps the cells and failures of one batch; returns its computed rows.
    fn release(&self, stages: Vec<Computed>) -> Result<RecordBatch> {
        let mut out = self.out.lock().unwrap();
        let out = &mut *out;
        let mut computed: Vec<u32> = vec![];
        for ((c, w), col) in stages.iter().zip(&mut out.writers).zip(&self.columns) {
            if let Some(w) = w {
                out.flushed.extend(w.push(c)?.into_iter().map(|f| (f, col.stage.recipe())));
            }
            out.errors.extend(c.errors.clone());
            out.calls.extend(c.calls.clone());
            computed.extend(&c.computed);
        }
        computed.sort();
        computed.dedup();
        let batch = &stages.last().expect("a lease has stages").batch;
        Ok(match computed.len() == batch.num_rows() {
            true => batch.clone(),
            false => take_record_batch(batch, &UInt32Array::from(computed))?,
        })
    }
}

/// The Cell driver: a lease's 1→1 stages over one input table.
pub(crate) struct Cell {
    table: TableId,
    shared: Option<Arc<Shared>>,
    order: Ordered,
    procs: Option<Arc<Procs>>,
}

impl Cell {
    /// Drives `columns`, in order; their workers go back to `procs` when the lease ends well.
    pub(crate) fn new(table: TableId, columns: Vec<Column<'static>>, procs: Option<Arc<Procs>>) -> Cell {
        let writer = |c: &Column| match c.stage.store {
            ir::Store::Stored => Some(Writer::new(&c.stage.column, c.stage.op.op_key)),
            ir::Store::Unstored => None,
        };
        let out = Out { writers: columns.iter().map(writer).collect(), ..Out::default() };
        let in_flight = columns.iter().map(|c| c.limit.max()).max().unwrap_or(1).max(IN_FLIGHT);
        let shared = Some(Arc::new(Shared { columns, out: Mutex::new(out) }));
        Cell { table, shared, order: Ordered::new(in_flight), procs }
    }

    /// Room for one more slice in flight, flushing rounds that come due meanwhile.
    async fn permit(&mut self, sink: &mut Sink) -> Result<Permit> {
        loop {
            tokio::select! {
                p = self.order.permit() => return Ok(p),
                _ = sink.due() => {
                    self.drain(sink, true).await?;
                    sink.publish(Round::Interval).await?;
                }
            }
        }
    }

    /// Waits until a slice sent its first call, or needs none, or a quick call's time passed (a
    /// stuck link holds back no other worker); what was computed meanwhile commits.
    async fn sent(&mut self, mut heard: oneshot::Receiver<()>, sink: &mut Sink) -> Result<()> {
        let stuck = tokio::time::sleep(crate::batcher::QUICK);
        tokio::pin!(stuck);
        loop {
            tokio::select! {
                _ = &mut heard => return Ok(()),
                () = &mut stuck => return Ok(()),
                _ = sink.due() => {
                    self.drain(sink, true).await?;
                    sink.publish(Round::Interval).await?;
                }
            }
        }
    }

    fn shared(&self) -> Arc<Shared> {
        self.shared.clone().expect("a running driver")
    }

    /// Moves what released batches left into the sink; with `all`, flushes every writer too.
    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        self.order.reap(false).await?;
        let (flushed, errors, calls, routed) = {
            let shared = self.shared();
            let mut out = shared.out.lock().unwrap();
            let Out { writers, flushed, errors, calls, routed } = &mut *out;
            if all {
                for (w, col) in writers.iter_mut().zip(&shared.columns) {
                    let runs = w.as_mut().map(Writer::round).transpose()?.into_iter().flatten();
                    flushed.extend(runs.map(|f| (f, col.stage.recipe())));
                }
            }
            let taken = (std::mem::take(flushed), std::mem::take(errors), std::mem::take(calls));
            (taken.0, taken.1, taken.2, std::mem::take(routed))
        };
        calls.into_iter().for_each(|c| sink.call(c));
        routed.into_iter().for_each(|m| sink.route(m));
        for (run, recipe) in flushed {
            let (run, refs) = crate::sink::sorted(run)?;
            sink.cells(run, &refs, recipe).await?;
        }
        errors.into_iter().for_each(|e| sink.error(e));
        Ok(())
    }
}

impl Driver for Cell {
    fn inputs(&self) -> Vec<InputSpec> {
        let shared = self.shared();
        let mut columns = vec![ADDR.to_owned(), "_id".to_owned(), "_pos".to_owned()];
        for c in &shared.columns {
            columns.push(c.stage.column.clone());
            let mut leaves = vec![];
            stamp::leaves(&c.stage.params, &mut leaves);
            columns.extend(leaves.into_iter().map(|l| l.0.to_owned()));
        }
        columns.dedup();
        vec![InputSpec { table: self.table, ordered: true, columns }]
    }

    /// The fragments every stage covers (requests.md `run.1pct`: coverage skips them unread),
    /// unless `refresh=` slices rows that may be in them.
    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        let shared = self.shared();
        let mut stages = shared.columns.iter().filter(|_| table == self.table);
        let Some(first) = stages.next().filter(|_| shared.columns.iter().all(|c| c.sliced.is_empty())) else {
            return BTreeSet::new();
        };
        stages.fold(first.covered.clone(), |all, c| all.intersection(&c.covered).copied().collect())
    }

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (shared, edge) = (self.shared(), sink.edge());
            let routes = sink.internal.contains(&self.table);
            match ev.msg {
                Msg::Rows { batch, file } => {
                    sink.read(&[file]);
                    let mut start = sink.starting.take();
                    let (probe, mut at) = (shared.columns[0].probed(&batch).await?, 0);
                    while at < batch.num_rows() {
                        // Cut once its turn comes, a slice takes the rows per call that the calls
                        // before it taught; it is cut once the one before sent its call, so a
                        // worker serving calls in turn gets rows in order.
                        let permit = self.permit(sink).await?;
                        let per = shared.columns.iter().map(|c| c.per_call()).max().unwrap_or(1);
                        let (cut, probed) = probe.cut(at, per, batch.num_rows());
                        at = cut.end;
                        let rows = batch.slice(cut.start, cut.len());
                        let (edge, start, tee) = (edge.clone(), start.take(), routes.then(|| shared.clone()));
                        let (sent, heard) = oneshot::channel();
                        let work = (shared.clone(), rows, (probed, sent));
                        // Its cells commit as soon as computed; its rows go downstream in order.
                        let work = async move { work.0.release(work.0.compute(work.1, Some(work.2)).await?) };
                        self.order.spawn(permit, work, move |batch| {
                            Box::pin(async move {
                                start.inspect(|q| q.started());
                                if batch.num_rows() > 0 {
                                    tee.inspect(|s| s.routed(Msg::Rows { batch: batch.clone(), file }));
                                    drop(edge.send(Msg::Rows { batch, file }).await);
                                }
                                Ok(())
                            })
                        });
                        self.sent(heard, sink).await?;
                    }
                }
                msg => {
                    let (permit, tee) = (self.permit(sink).await?, routes.then(|| shared.clone()));
                    self.order.spawn(permit, async { Ok(()) }, move |()| {
                        Box::pin(async move {
                            tee.filter(|_| matches!(msg, Msg::Void(_))).inspect(|s| s.routed(msg.clone()));
                            drop(edge.send(msg).await);
                            Ok(())
                        })
                    })
                }
            }
            self.drain(sink, false).await
        })
    }

    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.drain(sink, true))
    }

    fn advances(&self) -> bool {
        true
    }

    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            loop {
                tokio::select! {
                    () = self.order.idle() => break,
                    // Slices that end commit while a slow one runs on.
                    _ = sink.due() => {
                        self.drain(sink, true).await?;
                        sink.publish(Round::Interval).await?;
                    }
                }
            }
            self.order.reap(true).await?;
            self.drain(sink, true).await?;
            for c in self.shared.take().iter().flat_map(|s| &s.columns) {
                for (w, up) in c.slots.release().await {
                    match (&self.procs, up) {
                        (Some(procs), true) => procs.give(w),
                        _ => w.kill().await,
                    }
                }
            }
            Ok(())
        })
    }
}

/// Work released in arrival order: tasks run concurrently, at most `n` at once, and each one's
/// release step runs after the one before it released.
pub(crate) struct Ordered {
    /// `n` tasks working, and `AHEAD × n` not yet released.
    permits: (Arc<Semaphore>, Arc<Semaphore>),
    n: u32,
    tail: Option<oneshot::Receiver<()>>,
    tasks: VecDeque<JoinHandle<Result<()>>>,
}

/// Tasks not yet released, per task working: a slow task holds back the release, not the work,
/// of this many behind it.
const AHEAD: u32 = 8;

/// A task's room to work (freed when its work ends) and to wait for its release.
pub(crate) type Permit = (OwnedSemaphorePermit, OwnedSemaphorePermit);

impl Ordered {
    pub(crate) fn new(n: usize) -> Ordered {
        let n = n as u32;
        let permits = (Arc::new(Semaphore::new(n as usize)), Arc::new(Semaphore::new((AHEAD * n) as usize)));
        Ordered { permits, n, tail: None, tasks: VecDeque::new() }
    }

    /// Ends when no task runs or waits (each holds its permit to its release); cancel-safe.
    pub(crate) fn idle(&self) -> impl Future<Output = ()> + Send + 'static {
        let (permits, n) = (self.permits.1.clone(), AHEAD * self.n);
        async move { drop(permits.acquire_many_owned(n).await.expect("the permits never close")) }
    }

    /// Room for one more task.
    pub(crate) fn permit(&self) -> impl Future<Output = Permit> + Send + 'static {
        let (work, held) = self.permits.clone();
        async move {
            let held = held.acquire_owned().await.expect("the permits never close");
            (work.acquire_owned().await.expect("the permits never close"), held)
        }
    }

    /// Runs `work`, then `release` on its output once every earlier task released.
    pub(crate) fn spawn<T: Send + 'static>(
        &mut self,
        (permit, held): Permit,
        work: impl Future<Output = Result<T>> + Send + 'static,
        release: impl FnOnce(T) -> BoxFuture<'static, Result<()>> + Send + 'static,
    ) {
        let (done, next) = oneshot::channel();
        let before = self.tail.replace(next);
        self.tasks.push_back(tokio::spawn(async move {
            let out = work.await;
            drop(permit);
            if let Some(before) = before {
                drop(before.await);
            }
            let released = match out {
                Ok(t) => release(t).await,
                Err(e) => Err(e),
            };
            drop((done.send(()), held));
            released
        }));
    }

    /// Takes the released tasks from the front, or waits for all of them when `all`; the first
    /// error fails the lease.
    pub(crate) async fn reap(&mut self, all: bool) -> Result<()> {
        while self.tasks.front().is_some_and(|t| all || t.is_finished()) {
            let task = self.tasks.pop_front().expect("a front task");
            task.await.map_err(|e| Error::Failed(format!("a stage task failed: {e}")))??;
        }
        Ok(())
    }
}

impl Drop for Ordered {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

#[cfg(test)]
#[path = "tests/cell.rs"]
pub(crate) mod tests;
