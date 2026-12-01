//! The Cell driver for 1→1 ops (core-model §5: PerRow / Cell / Cells / Worker); its stages are
//! `column::Column`s.
//!
//! Input batches are cut into slices of as many rows as a stage's calls in flight hold (`slice`).
//! Slices run concurrently, at most `IN_FLIGHT`, and release in arrival order: each slice's cells
//! and computed rows (never hits or covered rows: they are stored already) go out after the batch
//! before it, so a void or mark arriving behind a batch leaves behind it. Input rows carry
//! `_rowaddr` (Lance's `fragment << 32 | offset`), `_id`, the argument columns and the committed
//! values of earlier columns.

use crate::batcher::Ordered;
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::procs::Procs;
use crate::publish::{Flushed, Writer};
use crate::stamp;
use arrow_array::{RecordBatch, UInt32Array};
use fg_logic::ir;
use fg_model::Result;
use fg_model::ids::{Key, TableId};
use fg_model::wire::{Msg, Round};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// Input batches in flight per lease.
const IN_FLIGHT: usize = 8;

/// The address column of input rows.
pub const ADDR: &str = "_rowaddr";

pub(crate) use crate::column::{Column, Computed, rows};
pub use crate::feed::Stage;

/// What the stages' released batches left for the next round.
#[derive(Default)]
struct Out {
    writers: Vec<Option<Writer>>,
    flushed: Vec<(Flushed, Key)>,
    errors: Vec<RecordBatch>,
}

struct Shared {
    columns: Vec<Column<'static>>,
    out: Mutex<Out>,
}

impl Shared {
    async fn compute(&self, mut batch: RecordBatch) -> Result<Vec<Computed>> {
        let (mut stages, mut failed) = (vec![], BTreeMap::<&str, BTreeSet<usize>>::new());
        for c in &self.columns {
            let mut reads = vec![];
            stamp::leaves(&c.stage.params, &mut reads);
            let skip: BTreeSet<usize> =
                reads.iter().flat_map(|r| failed.get(r.0)).flatten().copied().collect();
            let done = c.compute(batch, &skip).await?;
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
    /// Input rows per slice: as many as the stages' calls in flight hold, so a slow row holds
    /// back only its slice, and the slices before it commit.
    slice: usize,
}

impl Cell {
    /// Drives `columns`, in order; their workers go back to `procs` when the lease ends well.
    pub(crate) fn new(table: TableId, columns: Vec<Column<'static>>, procs: Option<Arc<Procs>>) -> Cell {
        let writer = |c: &Column| match c.stage.store {
            ir::Store::Stored => Some(Writer::new(&c.stage.column, c.stage.op.op_key)),
            ir::Store::Unstored => None,
        };
        let out = Out { writers: columns.iter().map(writer).collect(), ..Out::default() };
        let per_call = |c: &Column| c.stage.op.exec.batch.as_ref().map_or(1, |b| b.max_items.max(1) as usize);
        let slice = columns.iter().map(|c| c.limit.max() * per_call(c)).min().unwrap_or(1);
        let shared = Some(Arc::new(Shared { columns, out: Mutex::new(out) }));
        Cell { table, shared, order: Ordered::new(IN_FLIGHT), procs, slice }
    }

    /// Room for one more slice in flight, flushing rounds that come due meanwhile.
    async fn permit(&mut self, sink: &mut Sink) -> Result<tokio::sync::OwnedSemaphorePermit> {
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

    fn shared(&self) -> Arc<Shared> {
        self.shared.clone().expect("a running driver")
    }

    /// Moves what released batches left into the sink; with `all`, flushes every writer too.
    async fn drain(&mut self, sink: &mut Sink, all: bool) -> Result<()> {
        self.order.reap(false).await?;
        let (flushed, errors) = {
            let shared = self.shared();
            let mut out = shared.out.lock().unwrap();
            let Out { writers, flushed, errors } = &mut *out;
            if all {
                for (w, col) in writers.iter_mut().zip(&shared.columns) {
                    let runs = w.as_mut().map(Writer::round).transpose()?.into_iter().flatten();
                    flushed.extend(runs.map(|f| (f, col.stage.recipe())));
                }
            }
            (std::mem::take(flushed), std::mem::take(errors))
        };
        for ((run, refs), recipe) in flushed {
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

    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let (shared, edge) = (self.shared(), sink.edge());
            match ev.msg {
                Msg::Rows { batch, file } => {
                    sink.read(&[file]);
                    let mut start = sink.starting.take();
                    for at in (0..batch.num_rows()).step_by(self.slice) {
                        let rows = batch.slice(at, self.slice.min(batch.num_rows() - at));
                        let (shared, edge, start) = (shared.clone(), edge.clone(), start.take());
                        let work = (shared.clone(), rows);
                        let work = async move { work.0.compute(work.1).await };
                        let permit = self.permit(sink).await?;
                        self.order.spawn(permit, work, move |stages| {
                            Box::pin(async move {
                                start.inspect(|q| q.started());
                                let batch = shared.release(stages)?;
                                if batch.num_rows() > 0 {
                                    drop(edge.send(Msg::Rows { batch, file }).await);
                                }
                                Ok(())
                            })
                        });
                    }
                }
                msg => {
                    let permit = self.permit(sink).await?;
                    self.order.spawn(permit, async { Ok(()) }, move |()| {
                        Box::pin(async move {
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

    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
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

#[cfg(test)]
#[path = "tests/cell.rs"]
pub(crate) mod tests;
