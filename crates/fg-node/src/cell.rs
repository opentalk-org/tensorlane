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
use crate::publish::{Flushed, Writer};
use crate::stamp;
use arrow_array::{RecordBatch, UInt32Array};
use fg_logic::ir;
use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::wire::{Hits, Mark, Msg, Round};
use fg_model::{Error, Result};
use futures::future::BoxFuture;

use crate::flight::{Ordered, Permit};
use crate::slots::Turn;

/// What the cell hears of a slice's turn.
type Heard = oneshot::Receiver<()>;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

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

    /// Computes the columns over `batch`, the first over its probe; `turn` hears its first call's
    /// turn.
    async fn compute(
        &self,
        mut batch: RecordBatch,
        mut first: Option<(Probed, Turn)>,
    ) -> Result<Vec<Computed>> {
        let (mut stages, mut failed) = (vec![], BTreeMap::<&str, BTreeSet<usize>>::new());
        let mut known = stamp::Known::new(); // hits left unread so far: later stages key from them
        let mut fresh = BTreeMap::<&str, BTreeSet<usize>>::new();
        for (i, c) in self.columns.iter().enumerate() {
            let mut reads = vec![];
            stamp::leaves(&c.stage.params, &mut reads);
            let of = |m: &BTreeMap<&str, BTreeSet<usize>>| -> BTreeSet<usize> {
                reads.iter().flat_map(|r| m.get(r.0)).flatten().copied().collect()
            };
            let (skip, new) = (of(&failed), of(&fresh));
            let (p, turn) = match first.take() {
                Some((p, turn)) => (p, Some(turn)),
                None => (c.probe(&batch, &new, &known).await?, None),
            };
            batch = crate::stages::fill((&self.columns, c), (&p, &skip), &mut known, batch).await?;
            crate::stages::unread(c, &p, &mut known);
            let early = |c: Computed| self.cells(0, &c); // the first stage's cells
            let early: Option<&crate::column::Early<'_>> = turn.is_some().then_some(&early);
            let done = c.computed(batch, &skip, p, (turn, early)).await?;
            if i + 1 < self.columns.len() {
                // Only later stages read which rows are fresh or failed.
                fresh.insert(&c.stage.column, done.computed.iter().map(|r| *r as usize).chain(new).collect());
                let own = done.cells.iter().filter(|cell| cell.2).map(|cell| cell.0);
                failed.insert(&c.stage.column, own.chain(skip).collect());
            }
            batch = done.batch.clone();
            stages.push(done);
        }
        Ok(stages)
    }

    /// Keeps the cells of stage `i` that `c` holds.
    fn cells(&self, i: usize, c: &Computed) -> Result<()> {
        let mut out = self.out.lock().unwrap();
        let out = &mut *out;
        if let Some(w) = &mut out.writers[i] {
            out.flushed.extend(w.push(c)?.into_iter().map(|f| (f, self.columns[i].stage.read())));
        }
        Ok(())
    }

    /// Keeps the cells and failures of one batch; returns its computed rows, all its rows (a
    /// value of the lease reads hits too), and the notices of its hits (`Mark::Hits`: a held
    /// reader reads them from their runs, as they are never sent).
    fn release(&self, stages: Vec<Computed>) -> Result<(RecordBatch, RecordBatch, Vec<Msg>)> {
        let mut hits = vec![];
        for (c, col) in
            stages.iter().zip(&self.columns).filter(|(c, _)| c.cells.iter().any(|x| x.3.is_some()))
        {
            let pos = crate::chain::positions(&c.batch)?; // a hit's notice names its position
            let mut runs: BTreeMap<FileId, Vec<(Pos, u32)>> = BTreeMap::new();
            for (r, _, failed, at) in &c.cells {
                if let (Some(at), false) = (at, failed) {
                    runs.entry(at.file).or_default().push((pos[*r].clone(), at.row));
                }
            }
            for (file, rows) in runs {
                let run = col.hits.cache.iter().find(|f| f.id == file).cloned();
                let run = run.ok_or_else(|| Error::Corrupt(format!("hit in unknown run c{}", file.0)))?;
                let (column, run) = (col.stage.column.clone(), Box::new(run));
                hits.push(Msg::Mark(Mark::Hits(Hits { column, run, rows })));
            }
        }
        stages.iter().enumerate().try_for_each(|(i, c)| self.cells(i, c))?;
        let (mut out, mut computed) = (self.out.lock().unwrap(), BTreeSet::<u32>::new());
        for c in &stages {
            out.errors.extend(c.errors.clone());
            out.calls.extend(c.calls.clone());
            computed.extend(&c.computed);
        }
        let batch = &stages.last().expect("a lease has stages").batch;
        let computed = match computed.len() == batch.num_rows() {
            true => batch.clone(),
            false => take_record_batch(batch, &UInt32Array::from_iter_values(computed))?,
        };
        Ok((computed, batch.clone(), hits))
    }
}

/// The Cell driver: a lease's 1→1 stages over one input table.
pub(crate) struct Cell {
    table: TableId,
    shared: Option<Arc<Shared>>,
    order: Ordered,
}

impl Cell {
    /// Drives `columns`, in order, over a table whose committed fragments hold `rows` rows each.
    pub(crate) fn new(table: TableId, columns: Vec<Column<'static>>, rows: &BTreeMap<FileId, u64>) -> Cell {
        let writer = |c: &Column| match c.stage.store {
            ir::Store::Stored => Some(Writer::new(&c.stage.column, c.stage.op.op_key, rows.clone())),
            ir::Store::Unstored => None,
        };
        let out = Out { writers: columns.iter().map(writer).collect(), ..Out::default() };
        // A stored column's hits are references, unread unless a later stage reads a field of them
        // (a whole value keys from its stored value key; a call that misses reads it, `fill`) or a
        // driver of the lease reads the table (`event`).
        for (i, c) in columns.iter().enumerate() {
            let mut leaves = vec![];
            columns[i + 1..].iter().for_each(|l| stamp::leaves(&l.stage.params, &mut leaves));
            let read = leaves.iter().any(|l| l.0 == c.stage.column && !l.1.is_empty());
            c.read_hits.store(read || matches!(c.stage.store, ir::Store::Unstored), Relaxed);
        }
        let in_flight = columns.iter().map(|c| c.limit.max()).max().unwrap_or(1).max(IN_FLIGHT);
        let shared = Some(Arc::new(Shared { columns, out: Mutex::new(out) }));
        Cell { table, shared, order: Ordered::new(in_flight) }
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

    /// Waits until a slice's first call holds a slot (or it needs none), then until it is sent,
    /// at most a quick call's time (a stuck link holds back no other worker); what was computed
    /// meanwhile commits.
    async fn sent(&mut self, (mut roomed, mut sent): (Heard, Heard), sink: &mut Sink) -> Result<()> {
        let mut stuck = None;
        loop {
            let deadline = async {
                match stuck {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                got = &mut roomed, if stuck.is_none() => match got {
                    Ok(()) => stuck = Some(tokio::time::Instant::now() + crate::batcher::QUICK),
                    Err(_) => return Ok(()),
                },
                _ = &mut sent => return Ok(()),
                () = deadline => return Ok(()),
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
                    flushed.extend(runs.map(|f| (f, col.stage.read())));
                }
            }
            let taken = (std::mem::take(flushed), std::mem::take(errors), std::mem::take(calls));
            (taken.0, taken.1, taken.2, std::mem::take(routed))
        };
        calls.into_iter().for_each(|c| sink.call(c));
        routed.into_iter().for_each(|m| sink.route(m));
        for (run, recipe) in flushed {
            sink.cells(run, recipe).await?;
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

    /// The fragments every stage covers (requests.md `run.1pct`), unless `refresh=` slices rows.
    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        let (shared, mut all) = (self.shared(), None::<BTreeSet<FileId>>);
        for c in shared.columns.iter().filter(|_| table == self.table) {
            let covered = if c.sliced.is_empty() { c.covered.clone() } else { BTreeSet::new() };
            all = Some(all.map_or(covered.clone(), |a| a.intersection(&covered).copied().collect()));
        }
        all.unwrap_or_default()
    }

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (shared, edge) = (self.shared(), sink.edge());
            let (routes, relay) = (&sink.internal.0, &sink.internal.1);
            let (routes, relay) = (routes.contains(&self.table), relay.contains_key(&self.table));
            shared.columns.iter().filter(|_| routes).for_each(|c| c.read_hits.store(true, Relaxed));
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
                        let per = per.min(crate::batcher::fit(&batch));
                        let (cut, probed) = probe.cut(at, per, batch.num_rows());
                        at = cut.end;
                        let rows = batch.slice(cut.start, cut.len());
                        let (edge, start, tee) = (edge.clone(), start.take(), routes.then(|| shared.clone()));
                        let ((roomed, has_room), (sent, was_sent)) = (oneshot::channel(), oneshot::channel());
                        let work = (shared.clone(), rows, (probed, Turn { roomed, sent }));
                        // Its cells commit as soon as computed; its rows go downstream in order.
                        let work = async move { work.0.release(work.0.compute(work.1, Some(work.2)).await?) };
                        self.order.spawn(permit, work, move |(batch, all, hits)| {
                            Box::pin(async move {
                                start.inspect(|q| q.started());
                                let (batch, hits) = if relay { (all.clone(), vec![]) } else { (batch, hits) };
                                if let Some(s) = tee.filter(|_| all.num_rows() > 0) {
                                    s.routed(Msg::Rows { batch: all, file });
                                }
                                // Hits first: a reader passes a position on its rows, and a hit's
                                // value must be there by then.
                                for notice in hits {
                                    drop(edge.send(notice).await);
                                }
                                if batch.num_rows() > 0 {
                                    drop(edge.send(Msg::Rows { batch, file }).await);
                                }
                                Ok(())
                            })
                        });
                        self.sent((has_room, was_sent), sink).await?;
                    }
                }
                msg => {
                    let (permit, tee) = (self.permit(sink).await?, routes.then(|| shared.clone()));
                    self.order.spawn(permit, async { Ok(()) }, move |()| {
                        Box::pin(async move {
                            // Relayed, the maker's marks reach the lease's readers from it, after its rows.
                            let ours = relay || matches!(msg, Msg::Void(_));
                            tee.filter(|_| ours).inspect(|s| s.routed(msg.clone()));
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
                c.slots.give_back().await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "tests/cell.rs"]
pub(crate) mod tests;
