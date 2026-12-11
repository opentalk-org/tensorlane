//! The Cell driver for 1→1 ops (core-model §5).

use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::flight::{Ordered, Permit};
use crate::publish::{Flushed, Writer};
use crate::slots::Turn;
use crate::stamp;
use arrow_array::{RecordBatch, UInt32Array};
use fg_logic::ir;
use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::wire::{Hits, Mark, Msg, Round};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, atomic::Ordering::Relaxed};
use tokio::sync::oneshot;
type Heard = oneshot::Receiver<()>;
const IN_FLIGHT: usize = 8;
pub const ADDR: &str = "_rowaddr";
pub(crate) use crate::column::{Column, Computed, rows};
pub(crate) use crate::stages::Probed;
pub use crate::stages::Stage;
#[derive(Default)]
struct Out {
    writers: Vec<Option<Writer>>,
    flushed: Vec<(Flushed, Key)>,
    errors: Vec<RecordBatch>,
    calls: Vec<RecordBatch>,
    routed: Vec<Msg>,
    wake: Option<Arc<tokio::sync::Notify>>,
}
struct Shared {
    columns: Vec<Column<'static>>,
    out: Mutex<Out>,
}
impl Shared {
    fn routed(&self, msg: Msg) {
        let mut out = self.out.lock().unwrap();
        out.routed.push(msg);
        if let Some(w) = &out.wake {
            w.notify_one();
        }
    }

    async fn compute(
        &self,
        mut batch: RecordBatch,
        mut first: Option<(Probed, Turn)>,
    ) -> Result<Vec<Computed>> {
        let (mut stages, mut failed) = (vec![], BTreeMap::<&str, BTreeSet<usize>>::new());
        let (mut known, mut fresh) = (stamp::Known::new(), BTreeMap::<&str, BTreeSet<usize>>::new());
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
            let early = |c: Computed| self.cells(0, &c);
            let early: Option<&crate::column::Early<'_>> =
                (turn.is_some() && self.columns.len() == 1).then_some(&early);
            let done = c.computed(batch, &skip, p, (turn, early)).await?;
            let gpu_profile = c.stage.op.exec.profile.as_deref().is_some_and(|p| {
                p.parse::<crate::budget::Profile>().ok() == Some(crate::budget::Profile::Gpu)
            });
            if self.columns.len() > 16 || (self.columns.len() > 1 && gpu_profile) {
                c.slots.park().await;
            } else if self.columns.len() > 1 {
                c.slots.park_gpu().await;
            }
            if i + 1 < self.columns.len() {
                fresh.insert(&c.stage.column, done.computed.iter().map(|r| *r as usize).chain(new).collect());
                let own = done.cells.iter().filter(|cell| cell.2).map(|cell| cell.0);
                failed.insert(&c.stage.column, own.chain(skip).collect());
            }
            batch = done.batch.clone();
            stages.push(done);
        }
        Ok(stages)
    }

    fn cells(&self, i: usize, c: &Computed) -> Result<()> {
        let mut out = self.out.lock().unwrap();
        let out = &mut *out;
        if let Some(w) = &mut out.writers[i] {
            out.flushed.extend(w.push(c)?.into_iter().map(|f| (f, self.columns[i].stage.read())));
        }
        Ok(())
    }

    fn release(&self, stages: Vec<Computed>) -> Result<(RecordBatch, RecordBatch, Vec<Msg>)> {
        let mut hits = vec![];
        for (c, col) in
            stages.iter().zip(&self.columns).filter(|(c, _)| c.cells.iter().any(|x| x.3.is_some()))
        {
            let pos = crate::chain::positions(&c.batch)?;
            let mut runs: BTreeMap<FileId, Vec<(Pos, u32)>> = BTreeMap::new();
            for (r, _, failed, at) in &c.cells {
                if let (Some(at), false) = (at, failed) {
                    runs.entry(at.file).or_default().push((pos[*r].clone(), at.row));
                }
            }
            for (file, rows) in runs {
                let run = col.hits.cache.iter().find(|f| f.id == file).cloned();
                let run = run.ok_or_else(|| Error::Corrupt(format!("hit in unknown run c{}", file.0)))?;
                hits.push(Msg::Mark(Mark::Hits(Hits {
                    column: col.stage.column.clone(),
                    run: Box::new(run),
                    rows,
                })));
            }
        }
        stages.iter().enumerate().try_for_each(|(i, c)| self.cells(i, c))?;
        let mut batch = stages.last().expect("a lease has stages").batch.clone();
        let n_rows = batch.num_rows();
        let (mut out, mut computed, mut n_comp) = (self.out.lock().unwrap(), vec![false; n_rows], 0usize);
        let mut failed: Vec<Vec<&str>> = vec![vec![]; n_rows];
        let mut mark = |r: usize| n_comp += usize::from(!std::mem::replace(&mut computed[r], true));
        for c in &stages {
            out.errors.extend(c.errors.clone());
            out.calls.extend(c.calls.clone());
            c.computed.iter().for_each(|&r| mark(r as usize));
            c.cells.iter().filter(|x| x.2).for_each(|x| (failed[x.0].push(&c.column), mark(x.0)).1);
        }
        if failed.iter().any(|f| !f.is_empty()) {
            let arr = arrow_array::StringArray::from_iter(
                failed.iter().map(|f| (!f.is_empty()).then(|| f.join(","))),
            );
            batch = stamp::with_column(&batch, "__fg_failed", Default::default(), Arc::new(arr))?;
        }
        let computed = if n_comp == n_rows {
            batch.clone()
        } else {
            let idx = UInt32Array::from_iter_values(
                computed.into_iter().enumerate().filter_map(|(i, b)| b.then_some(i as u32)),
            );
            take_record_batch(&batch, &idx)?
        };
        Ok((computed, batch, hits))
    }
}

pub(crate) struct Cell {
    table: TableId,
    shared: Option<Arc<Shared>>,
    order: Ordered,
    full: bool,
}

impl Cell {
    pub(crate) fn new(table: TableId, columns: Vec<Column<'static>>, rows: &BTreeMap<FileId, u64>) -> Cell {
        let writer = |c: &Column| match c.stage.store {
            ir::Store::Stored => Some(Writer::new(&c.stage.column, c.stage.op.op_key, rows.clone())),
            ir::Store::Unstored => None,
        };
        let out = Out { writers: columns.iter().map(writer).collect(), ..Out::default() };
        for (i, c) in columns.iter().enumerate() {
            let mut leaves = vec![];
            columns[i + 1..].iter().for_each(|l| stamp::leaves(&l.stage.params, &mut leaves));
            let read = leaves.iter().any(|l| l.0 == c.stage.column && !l.1.is_empty());
            c.read_hits.store(read || matches!(c.stage.store, ir::Store::Unstored), Relaxed);
        }
        let in_flight = columns.iter().map(|c| c.limit.max()).max().unwrap_or(1).max(IN_FLIGHT);
        let shared = Some(Arc::new(Shared { columns, out: Mutex::new(out) }));
        Cell { table, shared, order: Ordered::new(in_flight), full: false }
    }

    pub(crate) fn full(mut self, full: bool) -> Cell {
        self.full = full;
        self
    }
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

    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        self.order.reap(false).await?;
        let (flushed, errors, calls, routed) = {
            let shared = self.shared();
            let mut out = shared.out.lock().unwrap();
            let Out { writers, flushed, errors, calls, routed, .. } = &mut *out;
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
        if self.full {
            return vec![InputSpec { table: self.table, ordered: true, columns: vec![] }];
        }
        let shared = self.shared();
        let mut columns = vec![ADDR.to_owned(), "_id".to_owned(), "_pos".to_owned()];
        for c in &shared.columns {
            columns.push(c.stage.column.clone());
            let mut leaves = vec![];
            stamp::leaves(&c.stage.params, &mut leaves);
            columns.extend(leaves.into_iter().map(|l| l.0.to_owned()));
            if let Some(cost) = c.stage.op.exec.batch.as_ref().and_then(|b| b.cost.as_ref()) {
                columns.push(cost.clone());
            }
        }
        columns.dedup();
        vec![InputSpec { table: self.table, ordered: true, columns }]
    }

    fn skips(&self, table: TableId) -> BTreeSet<FileId> {
        let (shared, mut all) = (self.shared(), None::<BTreeSet<FileId>>);
        let stored = |c: &&Column| table == self.table && matches!(c.stage.store, ir::Store::Stored);
        for c in shared.columns.iter().filter(stored) {
            let covered = if c.sliced.is_empty() { c.covered.clone() } else { BTreeSet::new() };
            all = Some(all.map_or(covered.clone(), |a| a.intersection(&covered).copied().collect()));
        }
        all.unwrap_or_default()
    }

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (shared, edge) = (self.shared(), sink.edge());
            let (routes, relay) =
                (sink.internal.0.contains(&self.table), sink.internal.1.contains_key(&self.table));
            shared.columns.iter().filter(|_| routes).for_each(|c| c.read_hits.store(true, Relaxed));
            match ev.msg {
                Msg::Rows { batch, file } => {
                    sink.read(&[file]);
                    if let Some(n) = sink.publisher.local_rows(file) {
                        let mut out = shared.out.lock().unwrap();
                        out.writers.iter_mut().flatten().for_each(|w| w.add_rows(file, n));
                    }
                    crate::storage::prefetch_blobs(&sink.store, &batch);
                    let mut start = sink.starting.take();
                    let (probe, mut at) = (shared.columns[0].probed(&batch).await?, 0);
                    let (misses, bytes) =
                        (probe.hits.iter().filter(|h| h.is_none()).count(), batch.get_array_memory_size());
                    let want = (misses / 512).max((bytes / (2 << 20)).min(misses));
                    if misses > 0 && want > 0 {
                        shared.columns[0].slots.warm(want);
                    }
                    let huge = bytes >= 32 << 20;
                    let slots = shared.columns.iter().map(|c| c.stage.slots).max().unwrap_or(1).max(1);
                    let (lo, hi) =
                        if misses >= 1000 { (512, (misses / slots).max(512)) } else { (1, usize::MAX) };
                    while at < batch.num_rows() {
                        let permit = self.permit(sink).await?;
                        let per = shared.columns.iter().map(|c| c.per_call()).max().unwrap_or(1);
                        let cap = per.clamp(lo, hi).min(crate::batcher::fit(&batch));
                        let (cut, probed) = probe.cut(at, cap, batch.num_rows());
                        at = cut.end;
                        let rows = batch.slice(cut.start, cut.len());
                        let (edge, tee) = (edge.clone(), routes.then(|| shared.clone()));
                        let defer_start = huge.then(|| start.take()).flatten();
                        let ((roomed, has_room), (sent, was_sent)) = (oneshot::channel(), oneshot::channel());
                        let work = (shared.clone(), rows, (probed, Turn { roomed, sent }));
                        let work = async move { work.0.release(work.0.compute(work.1, Some(work.2)).await?) };
                        self.order.spawn(permit, work, move |(batch, all, hits)| {
                            Box::pin(async move {
                                defer_start.inspect(|q| q.started());
                                let (batch, hits) = if relay { (all.clone(), vec![]) } else { (batch, hits) };
                                if let Some(s) = tee.filter(|_| all.num_rows() > 0) {
                                    s.routed(Msg::Rows { batch: all, file });
                                }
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
                        if !huge {
                            start.take().inspect(|q| q.started());
                        }
                    }
                    start.take().inspect(|q| q.started());
                }
                msg => {
                    let (permit, tee) = (self.permit(sink).await?, routes.then(|| shared.clone()));
                    self.order.spawn(permit, async { Ok(()) }, move |()| {
                        Box::pin(async move {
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

    fn idle(&self) -> bool {
        self.order.is_idle()
    }

    fn wake<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let first = sink.publisher.seq() == 0;
            self.drain(sink, first).await?;
            if first && sink.publisher.has_pending() {
                sink.publish(Round::Now).await?;
            }
            Ok(())
        })
    }

    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.drain(sink, true))
    }

    fn advances(&self) -> bool {
        true
    }

    fn wake_on(&mut self, wake: Arc<tokio::sync::Notify>) -> bool {
        self.order.wake_on(wake.clone());
        self.shared().out.lock().unwrap().wake = Some(wake);
        true
    }

    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            loop {
                tokio::select! {
                    () = self.order.idle() => break,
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
