//! The Cell driver for 1→1 ops (core-model §5: PerRow / Cell / Cells / Worker).
//!
//! Per input batch, each stage in turn: rows of covered fragments are skipped before any probe;
//! the others get their cell keys (`stamp::cell_keys`), probed in the op's cache key map. A hit
//! takes its value from the cell run that holds it, and its cell is stored as a reference to that
//! run, never as a copy. Misses go to the batcher, which packs, calls, splits and retries them; a
//! row that still fails is a failure record, never a cached cell. A 1→1 cell is a 1→N call with
//! n = 1 whose sink writes at its parent row's address.
//!
//! Input batches are cut into slices of as many rows as a stage's calls in flight hold (`slice`).
//! Slices run concurrently, at most `IN_FLIGHT`, and release in arrival order: each slice's cells
//! and computed rows (never hits or covered rows: they are stored already) go out after the batch
//! before it, so a void or mark arriving behind a batch leaves behind it. Input rows carry
//! `_rowaddr` (Lance's `fragment << 32 | offset`), `_id`, the argument columns and the committed
//! values of earlier columns.

use crate::batcher::Ordered;
use crate::batcher::{self, Failure, Limit, Meta, Policy};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::procs::{Procs, Slots};
use crate::publish::{Flushed, Writer};
use crate::stamp;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::DataType;
use fg_logic::ir;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::wire::{Msg, Round};
use fg_model::{Error, Result};
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use fg_store::schema;
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::{interleave, take, take_record_batch};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// Input batches in flight per lease.
const IN_FLIGHT: usize = 8;

/// The address column of input rows.
pub const ADDR: &str = "_rowaddr";

pub use crate::feed::Stage;

/// Where a row's value comes from: its input, a hit, or row `j` of call `i`.
enum Source {
    Covered,
    Hit((ArrayRef, Ref, Meta)),
    Call(usize, usize),
}

/// One stage of the Cell driver: its op's cache, coverage and workers.
pub(crate) struct Column<'a> {
    pub(crate) stage: Stage,
    store: Store,
    slots: Slots<'a>,
    covered: BTreeSet<FileId>,
    pub(crate) hits: crate::stamp::Hits,
    policy: Policy,
    pub(crate) limit: Limit,
    /// `refresh={op: view}`: the `_id`s called again; their fragments are not covered.
    sliced: BTreeSet<String>,
}

/// One input batch through one stage.
pub(crate) struct Computed {
    /// The input with the stage's column set.
    pub batch: RecordBatch,
    /// Failure records, see `batcher::records`.
    pub errors: Option<RecordBatch>,
    /// Rows computed by a call: not covered, not hits, not failed.
    pub computed: Vec<u32>,
    /// `(row, cell key, failed, hit)` of each cell the sink writes, in row order.
    pub(crate) cells: Vec<(usize, Key, bool, Option<Ref>)>,
    pub(crate) column: String,
}

impl<'a> Column<'a> {
    /// Drives `stage` on the calls of `slots`.
    pub(crate) fn new(stage: Stage, store: Store, slots: Slots<'a>) -> Column<'a> {
        let covered = crate::stamp::covered(&stage);
        let hits = crate::stamp::Hits::new(&store, &stage.cache);
        let (policy, limit) =
            (stage.policy(), Limit::new(stage.slots * stage.op.exec.concurrency.max(1) as usize));
        Column { stage, store, slots, covered, hits, policy, limit, sliced: BTreeSet::new() }
    }

    pub(crate) fn sliced(mut self, ids: &[String]) -> Column<'a> {
        self.covered.retain(|_| ids.is_empty());
        self.sliced = ids.iter().cloned().collect();
        self
    }

    /// Computes the stage over `batch` but rows in `skip`, whose inputs failed: they get no
    /// call, no cell and no failure record.
    pub(crate) async fn compute(&self, batch: RecordBatch, skip: &BTreeSet<usize>) -> Result<Computed> {
        let addrs =
            batch.column_by_name(ADDR).ok_or_else(|| Error::Invalid("rows without _rowaddr".into()))?;
        let addrs = addrs.as_primitive::<UInt64Type>();
        let n = batch.num_rows();
        let open =
            (0..n).filter(|r| !skip.contains(r) && !self.covered.contains(&FileId(addrs.value(*r) >> 32)));
        let open: Vec<usize> = open.collect();
        let mut sources: Vec<Source> = (0..n).map(|_| Source::Covered).collect();
        let st = &self.stage;
        let keys = match open.is_empty() {
            true => vec![],
            false => stamp::cell_keys(&st.op.op_key, &st.constants, &st.params, &batch)?,
        };
        let probed: Vec<Key> = open.iter().map(|r| keys[*r]).collect();
        let (mut misses, ids) = (vec![], batch.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()));
        let sliced = |r: usize| ids.is_some_and(|ids| self.sliced.contains(ids.value(r)));
        for (&r, hit) in open.iter().zip(self.hits.probe(&self.store, &probed).await?) {
            match hit {
                Some(loc) if !sliced(r) => sources[r] = Source::Hit(self.hits.get(&self.store, loc).await?),
                _ => misses.push(r),
            }
        }
        let cost = st.op.exec.batch.as_ref().and_then(|b| b.cost.as_deref());
        let cost = cost.and_then(|c| batch.column_by_name(c));
        let costs = cost.map(|c| batcher::costs(&take(c, &rows(&misses), None)?)).transpose()?;
        let groups = batcher::pack(misses.len(), costs.as_deref(), st.op.exec.batch.as_ref());
        let call = |group: Vec<usize>| -> BoxFuture<'_, Result<(Meta, ArrayRef), batcher::Fault>> {
            let picked: Vec<usize> = group.iter().map(|i| misses[*i]).collect();
            let (batch, key) = (&batch, keys[picked[0]]);
            Box::pin(async move {
                let lost = |e: Error| batcher::Fault::Lost(e.to_string());
                let args = stamp::args(&st.params, batch, &picked).map_err(lost)?;
                let call = stamp::call(&st.op, key, args);
                let replies = batcher::exchange(&self.slots, call, self.policy.timeout).await?;
                batcher::values(replies, picked.len())
            })
        };
        let called = batcher::attempt(groups, &self.policy, &self.limit, &call).await;
        let mut failed = vec![];
        let mut replies = vec![];
        for (i, (group, got)) in called.into_iter().enumerate() {
            for (j, m) in group.iter().enumerate() {
                sources[misses[*m]] = Source::Call(i, j);
                if let Err(f) = &got {
                    failed.push((misses[*m], keys[misses[group[0]]].to_string(), f.clone()));
                }
            }
            replies.push(got);
        }
        self.assemble(batch, sources, open.iter().map(|r| (*r, keys[*r])).collect(), replies, failed)
    }

    /// Sets the stage's column from `sources` and gathers the failure records.
    fn assemble(
        &self,
        batch: RecordBatch,
        sources: Vec<Source>,
        keys: Vec<(usize, Key)>,
        replies: Vec<Result<(Meta, ArrayRef), Failure>>,
        failed: Vec<(usize, String, Failure)>,
    ) -> Result<Computed> {
        let (n, column) = (batch.num_rows(), self.stage.column.clone());
        let input = batch.column_by_name(&column).cloned();
        let called = replies.iter().filter_map(|r| r.as_ref().ok());
        let hits = sources.iter().filter_map(|s| if let Source::Hit(h) = s { Some(h) } else { None });
        let types = called.clone().map(|r| r.1.data_type()).chain(hits.clone().map(|h| h.0.data_type()));
        let field = batch.schema_ref().field_with_name(&column).ok();
        let meta = stamp::tag(called.map(|r| &r.0).chain(hits.map(|h| &h.2)), field);
        let mut ty = DataType::Null;
        for t in input.iter().map(|a| a.data_type()).chain(types) {
            ty = schema::widen(&column, &ty, t)?;
        }
        let as_ty = |a: ArrayRef| match a.data_type() == &ty {
            true => Ok(a),
            false => schema::cast(&column, &a, &ty),
        };
        let input = match input {
            Some(a) => as_ty(a)?,
            None => new_null_array(&ty, n),
        };
        let mut arrays = vec![input, new_null_array(&ty, 1)];
        let first = arrays.len();
        for r in &replies {
            arrays.push(r.as_ref().map_or_else(|_| Ok(new_null_array(&ty, 0)), |(_, a)| as_ty(a.clone()))?);
        }
        let (mut at, mut computed, mut refs) = (vec![], vec![], BTreeMap::new());
        for (r, s) in sources.into_iter().enumerate() {
            at.push(match s {
                Source::Covered => (0, r),
                Source::Hit((a, to, _)) => {
                    arrays.push(as_ty(a)?);
                    refs.insert(r, to);
                    (arrays.len() - 1, 0)
                }
                Source::Call(i, j) if replies[i].is_ok() => {
                    computed.push(r as u32);
                    (first + i, j)
                }
                Source::Call(..) => (1, 0),
            });
        }
        let refs_: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        let values = interleave(&refs_, &at)?;
        let batch = stamp::with_column(&batch, &column, meta, values)?;
        let records: Vec<(usize, String, &Failure)> =
            failed.iter().map(|f| (f.0, f.1.clone(), &f.2)).collect();
        let errors = batcher::records(&batch, &column, &self.stage.op.name, &records)?;
        let failed_row = |r: usize| failed.iter().any(|f| f.0 == r);
        let cells = keys.into_iter().map(|(r, k)| (r, k, failed_row(r), refs.get(&r).copied())).collect();
        Ok(Computed { batch, errors, computed, cells, column })
    }
}

pub(crate) fn rows(rows: &[usize]) -> UInt32Array {
    UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32))
}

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
            let shared = self.shared.take().and_then(Arc::into_inner);
            for (w, up) in shared.into_iter().flat_map(|s| s.columns).flat_map(|c| c.slots.into_workers()) {
                match (&self.procs, up) {
                    (Some(procs), true) => procs.give(w),
                    _ => w.kill().await,
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "tests/cell.rs"]
pub(crate) mod tests;
