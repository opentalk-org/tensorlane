//! A table's pipeline: rows arrive (from a listed producer, or a scan of the version read
//! at job start), flow through the table's listed per-row columns in dependency order, and
//! go on to the table's readers. Each column: cell keys → probe (the row's own stored key,
//! then the op cache) → misses to a worker → results committed as cells and cache entries.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, new_null_array};
use arrow::compute::interleave;
use fg_core::{Error, Hasher, Key, Result, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{ArgSpec, ArgValue, NodeKind, OpSpec, Progress};
use fg_store::cache::{CACHE_KEY, cell_entries, cell_keys, entries_of, entry_keys, merge_probe};
use fg_store::coverage::{Consumer, Read};
use fg_store::system::{CallArgs, CallEvent, CallTimes};

use super::Waited;
use fg_store::tables::{
    ROWADDR_COLUMN, internal_key_column, internal_recipe_column, is_internal, key_array, key_at,
};
use futures::{FutureExt, StreamExt, TryStreamExt};

use super::{ResolvedValue, call_args, fg_catalog_now, report_errors, resolve_value_args};
use crate::execution::commit::Write;
use crate::execution::edge::{Msg, Receiver, Sender};
use crate::execution::reorder::ReorderBuffer;
use crate::execution::runtime::Ctx;
use crate::execution::util::{
    cast_to, common_type, quote, set_column, str_array, strings, take_rows, take_values,
};

mod compute;

/// Where a column's cells are kept.
#[derive(Clone, Copy, PartialEq)]
enum Keep {
    /// In the table and the cache.
    Table,
    /// In the cache only.
    Cache,
    /// `store=False`: readers key their cells by its values.
    Value,
    /// `store=False`: readers key their cells by its cell key.
    Identity,
}

pub(crate) struct ColumnPlan {
    pub(crate) node: String,
    /// Column name in stage batches: the recipe name, or `~<node>` when unnamed.
    pub(crate) name: String,
    keep: Keep,
    pub(crate) op: OpSpec,
    /// The op key, with the code version a worker in another language declared for it.
    op_key: Key,
    pub(crate) key_base: Key,
    pub(crate) args: Vec<ArgSpec>,
    /// `init` Values: (producer's table, the call key holding the value). Their content
    /// joins `key_base` before the first row is keyed.
    /// Nodes whose return values are `init` arguments of the op.
    init_values: Vec<String>,
    /// `Value` arguments, resolved when the stage starts.
    values: Vec<ResolvedValue>,
    /// `fg.calls.args`, set when the stage starts.
    call_args: Arc<CallArgs>,
    /// Batches whose cells all hit.
    hits_only: super::Hits,
    /// In `refresh=`, or reads a refreshed column by identity: computes every cell.
    refreshed: bool,
    /// `refresh={op: slice}`: the `_id`s of the rows whose cells it computes again.
    slice: Option<Arc<std::collections::HashSet<String>>>,
    /// Read only by later columns of this stage: computed for the rows where one misses.
    lazy: bool,
}

/// Per lazy column of a batch: the rows computed so far, and the rows that failed.
struct LazyCells {
    have: Vec<bool>,
    failed: Vec<bool>,
}

type Lazy = HashMap<String, LazyCells>;

/// Where a table stage's rows come from.
pub enum Input {
    /// The version read at job start (or the leases' commits, or a system table).
    Stored,
    /// The one listed node producing them.
    Producer(Receiver),
    /// The listed writers named `writers`, each through its edge in rank order, after the
    /// committed rows of the table's other writers.
    Writers {
        writers: Vec<String>,
        inputs: Vec<Receiver>,
    },
}

/// A reader of a table stage's rows and what of them it reads. A row whose cell failed
/// reaches only the readers that do not read that cell.
pub struct Reader {
    pub out: Sender,
    pub reads: Reads,
    /// The reading node's id.
    pub node: String,
    /// The listed column nodes of the table the reader writes (a 1→N op's children).
    pub children: Vec<String>,
    /// No listed node reads the table the reader writes.
    pub sole: bool,
    /// The fragments whose rows it is sent; `None`: every row.
    pub only: Option<std::collections::HashSet<u64>>,
}

/// What of a table stage's rows a reader takes.
pub enum Reads {
    /// Whole rows.
    Rows,
    /// These columns.
    Columns(Vec<String>),
    /// Every row, its failed cells marked: a partition lease's rows for the home node of a
    /// split job, whose readers each take their part there.
    Marked,
}

impl Reader {
    /// What of `table` `node` reads.
    pub fn reads(node: &fg_protocol::NodeSpec, table: &str) -> Reads {
        let NodeKind::Call { args, .. } = &node.kind else {
            return Reads::Rows;
        };
        let mut reads = Vec::new();
        for a in args {
            match &a.value {
                ArgValue::Column {
                    table: t, column, ..
                }
                | ArgValue::Stream {
                    table: t,
                    column: Some(column),
                    ..
                } if t == table => reads.push(column.clone()),
                ArgValue::Rows { table: t } | ArgValue::Stream { table: t, .. } if t == table => {
                    return Reads::Rows;
                }
                _ => {}
            }
        }
        Reads::Columns(reads)
    }

    /// This reader's part of a message: the rows of its fragments, without the rows whose
    /// read cells failed.
    fn part(&self, msg: &Msg) -> Result<Option<Msg>> {
        let msg = &match (&self.only, msg.batch.column_by_name(ROWADDR_COLUMN)) {
            (Some(only), Some(addr)) if !msg.kind.is_deleted() => {
                let addr = addr.as_primitive::<arrow::datatypes::UInt64Type>();
                let keep: Vec<u32> = (0..addr.len() as u32)
                    .filter(|i| only.contains(&(addr.value(*i as usize) >> 32)))
                    .collect();
                if keep.is_empty() {
                    return Ok(None);
                }
                Msg::rows(take_rows(&msg.batch, &keep)?, msg.kind.is_fresh())
            }
            _ => msg.clone(),
        };
        let schema = msg.batch.schema();
        let failed: Vec<usize> = (0..schema.fields().len())
            .filter(|i| schema.field(*i).name().starts_with(FAILED))
            .collect();
        if msg.kind.is_deleted() || failed.is_empty() || matches!(self.reads, Reads::Marked) {
            return Ok(Some(msg.clone()));
        }
        let mut drop = vec![false; msg.batch.num_rows()];
        for i in &failed {
            let column = &schema.field(*i).name()[FAILED.len()..];
            if let Reads::Columns(r) = &self.reads
                && !r.iter().any(|c| c == column)
            {
                continue;
            }
            let f = msg.batch.column(*i).as_boolean();
            for (d, j) in drop.iter_mut().zip(0..f.len()) {
                *d |= f.value(j);
            }
        }
        let keep: Vec<u32> = (0..drop.len() as u32)
            .filter(|j| !drop[*j as usize])
            .collect();
        if keep.is_empty() {
            return Ok(None);
        }
        let visible: Vec<usize> = (0..schema.fields().len())
            .filter(|i| !failed.contains(i))
            .collect();
        let batch = take_rows(&msg.batch, &keep)?
            .project(&visible)
            .map_err(Error::storage)?;
        Ok(Some(Msg::rows(batch, msg.kind.is_fresh())))
    }
}

/// Deliver a table stage's message to each reader, as its part.
pub(crate) async fn send(readers: &[&Reader], msg: &Msg) -> Result<()> {
    for r in readers {
        if let Some(m) = r.part(msg)? {
            r.out.send(m).await?;
        }
    }
    Ok(())
}

/// Coverage to record for fragments of `table` read at version `read`.
pub struct Pending {
    pub table: String,
    consumers: Vec<Consumer>,
    read: u64,
    fragments: Vec<u64>,
    /// The stage's own consumers: the `fg.calls` row of each of its columns when every
    /// cell is a hit (op, op key, arguments), so the coordinator can end such a job
    /// itself. Empty for a reader's.
    hits: Vec<serde_json::Value>,
}

impl Pending {
    /// Record it when only this job changed the table's data since `read`: another writer
    /// may have changed what the consumers read.
    /// The coordinator checks it: it holds the table's latest version and its commits.
    pub async fn record(&self, ctx: &Ctx) -> Result<()> {
        let consumers = serde_json::json!({
            "consumers": serde_json::to_value(&self.consumers).map_err(Error::protocol)?,
            "hits": self.hits,
        });
        ctx.control
            .cover(
                &ctx.job_id,
                &self.table,
                self.read,
                self.fragments.clone(),
                consumers,
            )
            .await
    }
}

/// Per computed column with failed cells: which rows failed (`__fg_failed:<column>`).
const FAILED: &str = "__fg_failed:";

pub struct TableStage {
    table: String,
    columns: Vec<ColumnPlan>,
    /// Every computed column of the table (listed or not).
    computed: Vec<String>,
    /// The project's partition count, for `fg.calls.partition`.
    partitions: u32,
    /// A cell failed: the table does not hold every cell of the rows read.
    incomplete: std::sync::atomic::AtomicBool,
}

impl TableStage {
    fn waited(&self, ctx: &Ctx, w: Waited) {
        w.report(ctx, self.columns.iter().map(|c| &c.op.name));
    }

    pub fn new(index: &GraphIndex<'_>, table: &str, nodes: Vec<String>) -> Result<TableStage> {
        let spec = index.table(table).ok();
        let mut cols = Vec::new();
        for id in &nodes {
            let node = index.node(id)?;
            let NodeKind::Call {
                op, key_base, args, ..
            } = &node.kind
            else {
                continue;
            };
            let cs = spec.and_then(|s| s.columns.iter().find(|c| &c.node == id));
            let op_spec = index.op(op)?;
            let mut init_values = Vec::new();
            for iv in &op_spec.init_values {
                let NodeKind::Call { .. } = &index.node(&iv.node)?.kind else {
                    return Err(Error::Planning(format!(
                        "op {}: init {:?} is not the result of a call",
                        op_spec.name, iv.param
                    )));
                };
                init_values.push(iv.node.clone());
            }
            cols.push(ColumnPlan {
                node: id.clone(),
                name: cs
                    .map(|c| c.name.clone())
                    .unwrap_or_else(|| format!("~{id}")),
                keep: match (index.op(op)?.options.store, cs.is_some_and(|c| c.stored)) {
                    (false, _) => Keep::Value,
                    (true, true) => Keep::Table,
                    (true, false) => Keep::Cache,
                },
                op: index.op(op)?.clone(),
                op_key: index.op(op)?.op_key,
                key_base: *key_base,
                args: args.clone(),
                init_values,
                values: Vec::new(),
                call_args: Arc::default(),
                hits_only: Default::default(),
                refreshed: false,
                slice: None,
                lazy: false,
            });
        }
        // Dependency order: a column reading another computed column of this table runs after it.
        let mut ordered: Vec<ColumnPlan> = Vec::new();
        while !cols.is_empty() {
            let pos = cols
                .iter()
                .position(|c| {
                    c.args.iter().all(|a| match &a.value {
                        ArgValue::Column { column, .. } => {
                            !cols.iter().any(|o| &o.name == column && o.node != c.node)
                        }
                        _ => true,
                    })
                })
                .ok_or_else(|| {
                    Error::Planning(format!(
                        "columns of {table} depend on each other in a cycle"
                    ))
                })?;
            ordered.push(cols.remove(pos));
        }
        Ok(TableStage {
            table: table.to_string(),
            columns: ordered,
            computed: spec
                .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
                .unwrap_or_default(),
            partitions: 1,
            incomplete: Default::default(),
        })
    }

    /// Wait for the `init` Values of this table's ops (their calls may run in this job) and
    /// mix each value's content into its column's keys: a retrained model recomputes.
    async fn resolve_init_values(&mut self, ctx: &Ctx) -> Result<()> {
        self.partitions = match ctx.plan.partition {
            Some(r) => r.count,
            None => ctx.plan.partitions,
        };
        for c in &mut self.columns {
            if let Some(code) = ctx.workers.code_version(&c.op.name)? {
                c.op_key = Hasher::new("fg-code")
                    .raw(&c.op_key.0)
                    .field(code.as_bytes())
                    .finish();
                c.key_base = Hasher::new("fg-code")
                    .raw(&c.key_base.0)
                    .field(code.as_bytes())
                    .finish();
            }
            for node in &c.init_values {
                let blob = ctx
                    .value_blob(node)
                    .await
                    .map_err(|e| Error::Planning(format!("op {}: init Value: {e}", c.op.name)))?;
                c.key_base = Hasher::new("fg-init")
                    .raw(&c.key_base.0)
                    .raw(blob.as_bytes())
                    .finish();
            }
            let (values, key) = resolve_value_args(ctx, &c.args, c.key_base)
                .await
                .map_err(|e| Error::Planning(format!("op {}: Value argument: {e}", c.op.name)))?;
            c.values = values;
            c.key_base = key;
            c.call_args = super::args_text(ctx, &c.args).await?;
        }
        Ok(())
    }

    /// A `store=False` column outside a feedback loop and without a stream parameter (or
    /// one in `refresh=`, whose values may change under the same key) is keyed by its cell
    /// key. It is lazy when only later columns of this stage read it: an unchanged rerun whose
    /// readers all hit never runs it.
    fn plan_lazy(&mut self, ctx: &Ctx, outs: &[Reader]) {
        for i in 0..self.columns.len() {
            let c = &self.columns[i];
            let refreshed = ctx.plan.refresh.contains(&c.op.name)
                || c.args.iter().any(|a| {
                    matches!(&a.value, ArgValue::Column { column, .. }
                        if self.columns[..i].iter().any(|o| &o.name == column && o.keep == Keep::Identity && o.refreshed))
                });
            let slice = ctx
                .plan
                .slices
                .get(&c.op.name)
                .map(|ids| Arc::new(ids.iter().cloned().collect()));
            let c = &mut self.columns[i];
            c.refreshed = refreshed;
            c.slice = slice;
            if matches!(c.keep, Keep::Value)
                && ctx.plan.loop_of(&c.node).is_none()
                && !c
                    .args
                    .iter()
                    .any(|a| matches!(a.value, ArgValue::Stream { .. }))
            {
                c.keep = Keep::Identity;
            }
        }
        // A view reads the columns its SQL names (any of them, for `*`); other readers say.
        let read_outside = |column: &str| {
            outs.iter().any(|r| match &r.reads {
                Reads::Columns(rs) => rs.iter().any(|c| c == column),
                Reads::Marked => true,
                Reads::Rows => match ctx.plan.graph.node(&r.node).map(|n| &n.kind) {
                    Some(NodeKind::View { sql, .. }) => sql.contains('*') || mentions(sql, column),
                    _ => true,
                },
            })
        };
        let reads = |c: &ColumnPlan, column: &str| {
            c.args.iter().any(
                |a| matches!(&a.value, ArgValue::Column { column: x, .. } if x.as_str() == column),
            )
        };
        let lazy: Vec<bool> = self
            .columns
            .iter()
            .map(|c| {
                let readers: Vec<&ColumnPlan> =
                    self.columns.iter().filter(|o| reads(o, &c.name)).collect();
                c.keep == Keep::Identity
                    && !readers.is_empty()
                    && readers.iter().all(|r| ctx.plan.loop_of(&r.node).is_none())
                    && !read_outside(&c.name)
            })
            .collect();
        for (c, l) in self.columns.iter_mut().zip(lazy) {
            c.lazy = l;
        }
    }

    /// The arrays a column's cell keys hash, in parameter order: the values it reads, or the
    /// cell keys of the `store=False` columns it reads by identity.
    fn key_arrays(&self, c: &ColumnPlan, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let mut arrays = Vec::new();
        for a in &c.args {
            match &a.value {
                ArgValue::Column { column, fields, .. }
                    if self
                        .columns
                        .iter()
                        .any(|o| &o.name == column && o.keep == Keep::Identity) =>
                {
                    let keys = batch
                        .column_by_name(&internal_key_column(column))
                        .ok_or_else(|| Error::Worker(format!("no cell keys of {column}")))?;
                    if fields.is_empty() {
                        arrays.push(keys.clone());
                    } else {
                        arrays.push(key_array((0..keys.len()).map(|i| {
                            let mut h = Hasher::new("fg-field");
                            h.raw(&key_at(keys.as_ref(), i)?.0);
                            for f in fields {
                                h.field(f.as_bytes());
                            }
                            Some(h.finish())
                        })));
                    }
                }
                ArgValue::Column { column, fields, .. } => {
                    arrays.push(crate::execution::util::extract(batch, column, fields).0)
                }
                ArgValue::Rows { .. } => {
                    arrays.push(crate::execution::util::row_struct(batch, &self.computed)?)
                }
                _ => {}
            }
        }
        Ok(arrays)
    }

    /// Compute the lazy columns `c` reads for `rows` (indices into `batch`).
    fn fill_args<'a>(
        &'a self,
        ctx: &'a Arc<Ctx>,
        c: &'a ColumnPlan,
        mut batch: RecordBatch,
        rows: &'a [u32],
        lazy: &'a mut Lazy,
        worked: &'a mut Worked,
    ) -> futures::future::BoxFuture<'a, Result<RecordBatch>> {
        Box::pin(async move {
            for a in &c.args {
                if let ArgValue::Column { column, .. } = &a.value
                    && let Some(l) = self.columns.iter().find(|o| &o.name == column && o.lazy)
                {
                    batch = self.fill(ctx, l, batch, rows, lazy, worked).await?;
                }
            }
            Ok(batch)
        })
    }

    /// Compute lazy column `l` for those of `rows` it has not computed yet.
    async fn fill(
        &self,
        ctx: &Arc<Ctx>,
        l: &ColumnPlan,
        batch: RecordBatch,
        rows: &[u32],
        lazy: &mut Lazy,
        worked: &mut Worked,
    ) -> Result<RecordBatch> {
        let need: Vec<u32> = {
            let st = &lazy[&l.name];
            rows.iter()
                .copied()
                .filter(|i| !st.have[*i as usize] && !st.failed[*i as usize])
                .collect()
        };
        if need.is_empty() {
            return Ok(batch);
        }
        let batch = self.fill_args(ctx, l, batch, &need, lazy, worked).await?;
        let mut run = Vec::with_capacity(need.len());
        for i in need {
            if lazy_args_failed(&self.columns, l, lazy, i as usize) {
                lazy.get_mut(&l.name).unwrap().failed[i as usize] = true;
            } else {
                run.push(i);
            }
        }
        if run.is_empty() {
            return Ok(batch);
        }
        let mut skip = vec![false; run.len()];
        let (sub, _) =
            Box::pin(self.compute(ctx, l, take_rows(&batch, &run)?, &mut skip, None, worked))
                .await?;
        let (sub, handles) = fg_protocol::split_handles(&sub);
        for (h, producer) in handles {
            ctx.workers.discard(&producer, h).await;
        }
        let i = sub.schema().index_of(&l.name).map_err(Error::storage)?;
        let (values, meta) = (
            sub.column(i).clone(),
            sub.schema().field(i).metadata().clone(),
        );
        let n = batch.num_rows();
        let existing = batch
            .column_by_name(&l.name)
            .cloned()
            .unwrap_or_else(|| new_null_array(values.data_type(), n));
        let dt = common_type(&[&existing, &values]);
        let (existing, values) = (cast_to(&existing, &dt)?, cast_to(&values, &dt)?);
        let mut idx: Vec<(usize, usize)> = (0..n).map(|r| (0, r)).collect();
        let st = lazy.get_mut(&l.name).unwrap();
        for (j, r) in run.iter().enumerate() {
            if skip[j] {
                st.failed[*r as usize] = true;
            } else {
                st.have[*r as usize] = true;
                idx[*r as usize] = (1, j);
            }
        }
        let column =
            interleave(&[existing.as_ref(), values.as_ref()], &idx).map_err(Error::storage)?;
        set_column(&batch, &l.name, column, meta)
    }

    /// A lazy column's cell keys, without computing it.
    fn with_keys(&self, c: &ColumnPlan, batch: RecordBatch) -> Result<RecordBatch> {
        let keys = cell_keys(
            &c.key_base,
            &self.key_arrays(c, &batch)?,
            &[],
            batch.num_rows(),
        );
        set_column(
            &batch,
            &internal_key_column(&c.name),
            key_array(keys.into_iter().map(Some)),
            Default::default(),
        )
    }

    pub async fn run(mut self, ctx: Arc<Ctx>, input: Input, outs: Vec<Reader>) -> Result<()> {
        self.resolve_init_values(&ctx).await?;
        self.plan_lazy(&ctx, &outs);
        // The op caches open (with their key indexes) while the input is read: the first
        // probe finds them open. A failed open fails that probe instead.
        for c in self.columns.iter().filter(|c| c.op.options.store) {
            let (ctx, op) = (ctx.clone(), c.op.name.clone());
            tokio::spawn(async move {
                let _ = ctx.op_cache(&op).await;
            });
        }
        let this = Arc::new(self);
        let batch_rows = ctx.config.batch_rows;
        let received = move |rx: Receiver| {
            futures::stream::try_unfold(rx, move |mut rx| async move {
                Ok(rx.recv_batch(batch_rows).await?.map(|m| (m, rx)))
            })
            .boxed()
        };
        // Each arm ends its readers' input (drops `outs`) before waiting for its commits:
        // a reader inside the job never waits for a commit (readers of the committed table
        // wait for `done`, set once they are in).
        match input {
            Input::Producer(rx) => {
                this.drive(&ctx, received(rx), &outs).await?;
                drop(outs);
            }
            Input::Writers { writers, inputs } => {
                // Rows of the writers this job does not run, as committed, then the rows
                // of those it runs: in rank order when a reader reads in order.
                let others = this.clone().other_writers(ctx.clone(), writers).await?;
                let ordered = outs.iter().any(|r| r.out.is_ordered());
                let mine = inputs.into_iter().map(received);
                let mine = match ordered {
                    true => futures::stream::iter(mine).flatten().boxed(),
                    false => futures::stream::select_all(mine).boxed(),
                };
                this.drive(&ctx, others.chain(mine).boxed(), &outs).await?;
                drop(outs);
            }
            Input::Stored if this.table.starts_with("fg.") => {
                this.follow_system(&ctx, &outs).await?;
                drop(outs);
            }
            Input::Stored
                if ctx.plan.partition.is_some()
                    && ctx
                        .plan
                        .split
                        .as_ref()
                        .is_some_and(|s| s.tailed.contains(&this.table)) =>
            {
                let msgs = this.clone().tail(ctx.clone());
                this.drive(&ctx, msgs, &outs).await?;
                drop(outs);
            }
            Input::Stored => {
                let mut outs = this.needed(&ctx, outs).await?;
                // A stored table is read as planned: at its head then, which needs no
                // listing (loops and follow jobs read the latest of each round or edit).
                let planned = (ctx.plan.loops.is_empty() && !ctx.plan.follow)
                    .then(|| ctx.plan.heads.get(&this.table).copied())
                    .flatten();
                let version = ctx.plan.fixed.get(&this.table).copied().or(planned);
                let ds = match version {
                    Some(0) => None,
                    Some(v) => Some(ctx.tables.at(&this.table, v).await?),
                    None => ctx.latest(&this.table).await?,
                };
                let read_version = ds.as_ref().map(|d| d.version().version).unwrap_or(0);
                // The stage reads the fragments its columns or a reader need, and sends each
                // reader only its own. A reader without coverage takes every row.
                let consumers = this.consumers(&ctx);
                let index = GraphIndex::new(&ctx.plan.graph)?;
                let mut by_reader = Vec::new();
                for r in &outs {
                    by_reader.push(this.reader_consumer(&ctx, &index, r)?);
                }
                let coverable = consumers.is_some() && by_reader.iter().all(Option::is_some);
                let mut pending = Vec::new();
                // A lease reads only its own fragments (design §7).
                let by_fragment = ctx.plan.partition.filter(|_| !ctx.plan.split_rows);
                let mine = |f: &u64| by_fragment.is_none_or(|r| r.contains_fragment(*f));
                let fresh = match &ds {
                    Some(ds) if coverable => {
                        // Read at the planned head: the plan's coverage rows, with no query.
                        let rows = match ctx.plan.coverage.get(&this.table) {
                            Some(rows) if planned.is_some() && version == planned => rows
                                .iter()
                                .map(|(c, f, b, d)| ((c.clone(), *f), (b.clone(), d.clone())))
                                .collect(),
                            _ => ctx.sql.catalog().coverage(&this.table).await?,
                        };
                        let own = consumers.as_deref().unwrap_or_default();
                        let mut union: std::collections::BTreeMap<u64, _> =
                            fg_store::coverage::uncovered(ds, own, &rows)
                                .into_iter()
                                .filter(|f| mine(&f.id))
                                .map(|f| (f.id, f))
                                .collect();
                        for (r, c) in outs.iter_mut().zip(by_reader) {
                            let c = c.expect("coverable");
                            let theirs: Vec<_> =
                                fg_store::coverage::uncovered(ds, std::slice::from_ref(&c), &rows)
                                    .into_iter()
                                    .filter(|f| mine(&f.id))
                                    .collect();
                            let ids: Vec<u64> = theirs.iter().map(|f| f.id).collect();
                            r.only = Some(ids.iter().copied().collect());
                            pending.push((c, ids));
                            union.extend(theirs.into_iter().map(|f| (f.id, f)));
                        }
                        this.count_skipped(&ctx, ds, &union);
                        Some(union.into_values().collect::<Vec<_>>())
                    }
                    Some(ds) => {
                        let all: Vec<u64> = ds
                            .manifest()
                            .fragments
                            .iter()
                            .map(|f| f.id)
                            .filter(mine)
                            .collect();
                        for c in by_reader.into_iter().flatten() {
                            pending.push((c, all.clone()));
                        }
                        by_fragment.map(|_| {
                            ds.manifest()
                                .fragments
                                .iter()
                                .filter(|f| mine(&f.id))
                                .cloned()
                                .collect::<Vec<_>>()
                        })
                    }
                    None => None,
                };
                let read: Vec<u64> = match (&fresh, &ds) {
                    (Some(f), _) => f.iter().map(|f| f.id).collect(),
                    (None, Some(ds)) => ds.manifest().fragments.iter().map(|f| f.id).collect(),
                    (None, None) => vec![],
                };
                let idle = outs.is_empty() && this.columns.is_empty();
                if let Some(ds) =
                    ds.filter(|_| !idle && fresh.as_ref().is_none_or(|f| !f.is_empty()))
                {
                    let left = ctx.plan.cap(&this.table).map(|l| l as usize);
                    let columns = this.read_columns(&ds, &outs);
                    let scan = ctx
                        .tables
                        .scan_addressed_columns(
                            &ds,
                            fresh,
                            columns.as_deref(),
                            ctx.config.batch_rows,
                        )
                        .await?;
                    let msgs = futures::stream::try_unfold(
                        (scan, left, this.clone(), ctx.clone()),
                        |(mut scan, mut left, this, ctx)| async move {
                            if left == Some(0) {
                                return Ok(None);
                            }
                            let Some(b) = scan.try_next().await.map_err(Error::storage)? else {
                                return Ok(None);
                            };
                            let mut b = b;
                            if let Some(r) = ctx.plan.partition.filter(|_| ctx.plan.split_rows) {
                                b = in_partitions(&b, r, true)?;
                            }
                            if let Some(l) = left.as_mut() {
                                b = b.slice(0, b.num_rows().min(*l));
                                *l -= b.num_rows();
                            }
                            for c in &this.columns {
                                ctx.control.progress(
                                    &ctx.job_id,
                                    &c.op.name,
                                    Progress {
                                        read: b.num_rows() as u64,
                                        ..Default::default()
                                    },
                                );
                            }
                            let m = Msg::rows(this.mask_stale(&ctx, b)?, false);
                            Ok(Some((m, (scan, left, this, ctx))))
                        },
                    )
                    .boxed();
                    this.drive(&ctx, msgs, &outs).await?;
                }
                if ctx.plan.live_tables.contains(&this.table) {
                    this.follow_edits(&ctx, &outs, read_version).await?;
                }
                drop(outs);
                if read_version > 0 && consumers.is_some() {
                    // The calls' records commit in the same log as the cells.
                    this.record_hits(&ctx);
                    futures::try_join!(this.finish_sinks(&ctx), ctx.system.flush())?;
                    let mut after = ctx.after_job.lock().unwrap();
                    if let Some(cs) = consumers.filter(|cs| !cs.is_empty() && !read.is_empty())
                        && !this.incomplete.load(Ordering::Relaxed)
                    {
                        let hits = this
                            .columns
                            .iter()
                            .map(|c| {
                                serde_json::json!({
                                    "op": c.op.name,
                                    "op_key": c.op_key.to_hex(),
                                    "args": *c.call_args,
                                })
                            })
                            .collect();
                        after.push(Pending {
                            table: this.table.clone(),
                            consumers: cs,
                            read: read_version,
                            fragments: read,
                            hits,
                        });
                    }
                    for (c, fragments) in pending.into_iter().filter(|(_, f)| !f.is_empty()) {
                        after.push(Pending {
                            table: this.table.clone(),
                            consumers: vec![c],
                            read: read_version,
                            fragments,
                            hits: Vec::new(),
                        });
                    }
                }
            }
        }
        // The hit records go in the log of the stage's last writes.
        this.record_hits(&ctx);
        this.finish_sinks(&ctx).await?;
        Ok(())
    }

    /// The `fg.calls` record of each column whose every cell was a hit (once).
    fn record_hits(&self, ctx: &Ctx) {
        for c in &self.columns {
            c.hits_only
                .record(ctx, &c.op.name, c.op_key, Some(c.call_args.clone()));
        }
    }

    async fn finish_sinks(&self, ctx: &Arc<Ctx>) -> Result<()> {
        // The rows' sink hands the cache entries of their cells to the same log first.
        if ctx.has_sink(&self.table) {
            ctx.sink(&self.table).finish().await?;
        }
        for c in &self.columns {
            if ctx.has_sink(&format!("cache:{}", c.op.name)) {
                ctx.sink(&format!("cache:{}", c.op.name)).finish().await?;
            }
        }
        Ok(())
    }

    /// What a scan of the stored rows reads: `None` (every column) when a reader takes
    /// whole rows or a column reads them; else the `_`-prefixed and `__fg_*` columns, the
    /// columns the listed columns read and the ones readers read. Value columns only a
    /// hit would pass on (audio, large structs) stay unread.
    fn read_columns(&self, ds: &lance::Dataset, outs: &[Reader]) -> Option<Vec<String>> {
        let mut want: Vec<&str> = Vec::new();
        for r in outs {
            match &r.reads {
                Reads::Columns(cs) => want.extend(cs.iter().map(String::as_str)),
                Reads::Rows | Reads::Marked => return None,
            }
        }
        for c in &self.columns {
            // A `Batch(cost=<column>)` reads that column of each row.
            if let Some(fg_protocol::Cost::Column(cost)) =
                c.op.options.batch.as_ref().and_then(|b| b.cost.as_ref())
            {
                want.push(cost);
            }
            for a in &c.args {
                match &a.value {
                    ArgValue::Column { column, .. } => want.push(column),
                    ArgValue::Rows { .. } => return None,
                    _ => {}
                }
            }
        }
        Some(
            ds.schema()
                .fields
                .iter()
                .map(|f| f.name.clone())
                .filter(|f| f.starts_with('_') || want.contains(&f.as_str()))
                .collect(),
        )
    }

    /// The readers that need this stage's rows. A streaming or N→1 call whose call already
    /// succeeded under its call key (which names the identity of its inputs) reads none:
    /// it returns the stored Value or output, so it is not sent the rows.
    async fn needed(&self, ctx: &Ctx, outs: Vec<Reader>) -> Result<Vec<Reader>> {
        let index = GraphIndex::new(&ctx.plan.graph)?;
        let mut needed = Vec::new();
        for r in outs {
            let done = match (ctx.plan.calls.get(&r.node), index.node(&r.node)) {
                (Some(call), Ok(node)) => match &node.kind {
                    NodeKind::Call {
                        op,
                        shape: fg_protocol::Shape::Reduce | fg_protocol::Shape::Stream,
                        ..
                    } => {
                        let op = index.op(op)?;
                        let table = index.table_of(&r.node);
                        call.by.is_none()
                            && op.options.resume.is_none()
                            && !ctx.refresh(&op.name)
                            && ctx.plan.loop_of(&r.node).is_none()
                            && (table.is_none() || op.options.store)
                            && ctx
                                .control
                                .find_call(call.call_key)
                                .await?
                                .is_some_and(|c| c.status == fg_protocol::CallStatus::Succeeded)
                    }
                    _ => false,
                },
                _ => false,
            };
            if !done {
                needed.push(r);
            }
        }
        Ok(needed)
    }

    /// The coverage consumers of this stage (redesign rule 9): each column it stores in the
    /// table, by its effective base, reading its arguments in parameter order (a `store=False`
    /// column it keys by identity nests its own reads). `None` when the stage must read every
    /// row: a lease, `limit=`, `follow`, or a column whose cells are not
    /// in the table or not fixed by the row (refreshed, in a loop, a stream parameter).
    fn consumers(&self, ctx: &Ctx) -> Option<Vec<Consumer>> {
        if ctx.plan.partition.is_some()
            || ctx.plan.split.is_some()
            || ctx.plan.cap(&self.table).is_some()
            || ctx.plan.follow
        {
            return None;
        }
        if self.columns.is_empty() {
            return Some(Vec::new());
        }
        let mut out = Vec::new();
        for c in &self.columns {
            // A `store=False` column only later columns read is computed where they miss.
            if c.keep == Keep::Identity && c.lazy {
                continue;
            }
            if c.keep != Keep::Table
                || c.refreshed
                || ctx.refresh(&c.op.name)
                || ctx.plan.loop_of(&c.node).is_some()
                || c.args
                    .iter()
                    .any(|a| matches!(a.value, ArgValue::Stream { .. }))
            {
                return None;
            }
            let mut base = Hasher::new("fg-coverage-base");
            base.field(ctx.recipe(&self.table, &c.name).unwrap_or("").as_bytes());
            let mut reads = Vec::new();
            self.coverage_reads(c, "", &mut base, &mut reads);
            for own in [
                c.name.clone(),
                internal_key_column(&c.name),
                internal_recipe_column(&c.name),
            ] {
                reads.push(("own".to_string(), Read::Path(vec![own])));
            }
            out.push(Consumer {
                name: c.name.clone(),
                base: base.finish(),
                reads,
                keeps_rows: false,
            });
        }
        (!out.is_empty()).then_some(out)
    }

    /// What `c`'s cells read, under parameter labels `<prefix><index>`, and the bases it
    /// mixes in.
    fn coverage_reads(
        &self,
        c: &ColumnPlan,
        prefix: &str,
        base: &mut Hasher,
        reads: &mut Vec<(String, Read)>,
    ) {
        base.raw(&c.key_base.0);
        for (i, a) in c.args.iter().enumerate() {
            let param = format!("{prefix}{i}");
            match &a.value {
                ArgValue::Column { column, fields, .. } => {
                    match self
                        .columns
                        .iter()
                        .find(|o| &o.name == column && o.keep == Keep::Identity)
                    {
                        Some(o) => {
                            base.field(fields.join(".").as_bytes());
                            self.coverage_reads(o, &format!("{param}."), base, reads)
                        }
                        None => reads.push((
                            param,
                            Read::Path(std::iter::once(column).chain(fields).cloned().collect()),
                        )),
                    }
                }
                ArgValue::Rows { .. } => reads.push((
                    param,
                    Read::Rows {
                        except: self.computed.clone(),
                    },
                )),
                _ => {}
            }
        }
    }

    /// The rows of the fragments of `ds` not in `read` count as cached for every column.
    fn count_skipped<T>(
        &self,
        ctx: &Ctx,
        ds: &lance::Dataset,
        read: &std::collections::BTreeMap<u64, T>,
    ) {
        let skipped: u64 = ds
            .manifest()
            .fragments
            .iter()
            .filter(|f| !read.contains_key(&f.id))
            .map(|f| f.num_rows().unwrap_or(0) as u64)
            .sum();
        if skipped == 0 {
            return;
        }
        for c in &self.columns {
            ctx.control.progress(
                &ctx.job_id,
                &c.op.name,
                Progress {
                    cached: skipped,
                    ..Default::default()
                },
            );
            c.hits_only.add(skipped, skipped, skipped, None);
        }
    }

    /// The coverage consumer of a per-row reader: a 1→N op over this table whose children
    /// table no listed node reads, with no Value or stream argument. Its base mixes the
    /// bases of the children's listed columns, so a new or changed column rereads the
    /// parents and the op sends their children again. `None`: the reader takes every row.
    fn reader_consumer(
        &self,
        ctx: &Ctx,
        index: &GraphIndex<'_>,
        r: &Reader,
    ) -> Result<Option<Consumer>> {
        let Ok(node) = index.node(&r.node) else {
            return Ok(None);
        };
        // A stored row-local view that nothing in the job reads takes only the fragments it
        // has not read yet: it catches up deletes and other inputs from version diffs.
        if let NodeKind::View { .. } = &node.kind {
            let Some(sql) = super::view::coverage_identity(index, &ctx.plan, node)? else {
                return Ok(None);
            };
            if !r.sole || !r.children.is_empty() {
                return Ok(None);
            }
            let mut base = Hasher::new("fg-coverage-view");
            base.field(sql.as_bytes());
            return Ok(Some(Consumer {
                name: format!(">{}", index.table_of(&r.node).unwrap_or(&r.node)),
                base: base.finish(),
                reads: vec![("rows".into(), Read::Rows { except: vec![] })],
                keeps_rows: true,
            }));
        }
        let NodeKind::Call {
            op,
            key_base,
            args,
            shape: fg_protocol::Shape::Expand,
            row_table: Some(parent),
            ..
        } = &node.kind
        else {
            return Ok(None);
        };
        let Some(children) = index.table_of(&r.node) else {
            return Ok(None);
        };
        let plain = |args: &[ArgSpec]| {
            !args
                .iter()
                .any(|a| matches!(a.value, ArgValue::Value { .. } | ArgValue::Stream { .. }))
        };
        let simple = |id: &str, op: &OpSpec, args: &[ArgSpec]| {
            plain(args)
                && op.init_values.is_empty()
                && !ctx.refresh(&op.name)
                && ctx.plan.loop_of(id).is_none()
        };
        if parent != &self.table || !r.sole || !simple(&r.node, index.op(op)?, args) {
            return Ok(None);
        }
        let mut base = Hasher::new("fg-coverage-reader");
        base.raw(&key_base.0);
        base.field(ctx.workers.code_version(op)?.unwrap_or_default().as_bytes());
        for id in &r.children {
            let child = index.node(id)?;
            let NodeKind::Call {
                op, key_base, args, ..
            } = &child.kind
            else {
                return Ok(None);
            };
            let Some((_, column)) = index.column_of(id) else {
                return Ok(None);
            };
            if !simple(id, index.op(op)?, args) {
                return Ok(None);
            }
            base.field(column.as_bytes());
            base.raw(&key_base.0);
            base.field(ctx.workers.code_version(op)?.unwrap_or_default().as_bytes());
            base.field(ctx.recipe(children, column).unwrap_or("").as_bytes());
        }
        let mut reads = Vec::new();
        for (i, a) in args.iter().enumerate() {
            match &a.value {
                ArgValue::Column { column, fields, .. } => reads.push((
                    i.to_string(),
                    Read::Path(std::iter::once(column).chain(fields).cloned().collect()),
                )),
                ArgValue::Rows { .. } => reads.push((
                    i.to_string(),
                    Read::Rows {
                        except: self.computed.clone(),
                    },
                )),
                _ => {}
            }
        }
        Ok(Some(Consumer {
            name: format!(">{children}"),
            base: base.finish(),
            reads,
            keeps_rows: true,
        }))
    }

    /// The committed rows of a table with writers that writers other than `writers` wrote.
    async fn other_writers(
        self: Arc<Self>,
        ctx: Arc<Ctx>,
        writers: Vec<String>,
    ) -> Result<futures::stream::BoxStream<'static, Result<Msg>>> {
        let Some(ds) = ctx.latest(&self.table).await? else {
            return Ok(futures::stream::empty().boxed());
        };
        let scan = ctx
            .tables
            .scan_addressed(&ds, None, ctx.config.batch_rows)
            .await?;
        Ok(scan
            .map_err(Error::storage)
            .try_filter_map(move |b| {
                let (this, ctx, writers) = (self.clone(), ctx.clone(), writers.clone());
                async move {
                    let keep: BooleanArray = strings(&b, fg_core::SOURCE_COLUMN)
                        .iter()
                        .map(|w| Some(w.as_ref().is_none_or(|w| !writers.contains(w))))
                        .collect();
                    let b =
                        arrow::compute::filter_record_batch(&b, &keep).map_err(Error::storage)?;
                    if b.num_rows() == 0 {
                        return Ok(None);
                    }
                    Ok(Some(Msg::rows(this.mask_stale(&ctx, b)?, false)))
                }
            })
            .boxed())
    }

    /// Run chunks of batches, as many as hold `inflight_batches` batches of rows and as
    /// `ChunkRows` opens lanes; they finish out of order. Per-row readers take each as it
    /// finishes; ordered readers get them back in input order through the reorder buffer.
    /// A delete waits for the chunks before it, so an updated row's delete never overtakes
    /// its new version. Chunks are what the columns compute in about `CHUNK_TIME`, so the
    /// rows of slow ops reach the next column and the readers as they finish, not a whole
    /// batch later, while the chunks behind them probe and fetch their blobs.
    async fn drive(
        self: &Arc<Self>,
        ctx: &Arc<Ctx>,
        mut msgs: futures::stream::BoxStream<'static, Result<Msg>>,
        outs: &[Reader],
    ) -> Result<()> {
        let rows = ctx.config.inflight_batches.max(1) * ctx.config.batch_rows.max(1);
        let (slots, mut done) = Inflight::new(rows);
        let chunk = Arc::new(self.chunk_rows(ctx.config.batch_rows, ctx.config.inflight_batches));
        // Dropping the stage (an error, or a cancel) aborts the chunks still running.
        let mut tasks = tokio::task::JoinSet::new();
        let feeder = async {
            let mut seq = 0u64;
            let mut rest: Option<Msg> = None;
            loop {
                let msg = match rest.take() {
                    Some(m) => m,
                    None => {
                        let waiting = Instant::now();
                        let next = msgs.next().await.transpose()?;
                        self.waited(ctx, Waited::Starved(waiting.elapsed()));
                        match next {
                            Some(m) => m,
                            None => break,
                        }
                    }
                };
                ctx.check_cancelled()?;
                while tasks.try_join_next().is_some() {}
                let n = chunk.rows();
                let msg = if !msg.kind.is_deleted() && msg.batch.num_rows() > n {
                    let len = msg.batch.num_rows() - n;
                    rest = Some(Msg::rows(msg.batch.slice(n, len), msg.kind.is_fresh()));
                    Msg::rows(msg.batch.slice(0, n), msg.kind.is_fresh())
                } else {
                    msg
                };
                if msg.kind.is_deleted() {
                    slots.all().await?.finish(seq, Ok(Some(msg))).await;
                } else {
                    let waiting = Instant::now();
                    let slot = slots.rows(msg.batch.num_rows()).await?;
                    let lane = chunk.lane().await?;
                    self.waited(ctx, Waited::Saturated(waiting.elapsed()));
                    let (this, ctx) = (self.clone(), ctx.clone());
                    let chunk = chunk.clone();
                    tasks.spawn(async move {
                        let rows = msg.batch.num_rows();
                        let started = Instant::now();
                        let mut worked = Worked::default();
                        let r = caught(&this.table, this.process(&ctx, msg, &mut worked)).await;
                        drop(lane);
                        chunk.finished(rows, worked, started.elapsed());
                        slot.finish(seq, r).await;
                    });
                }
                seq += 1;
            }
            drop(slots);
            Ok::<_, Error>(())
        };
        let (ordered, unordered): (Vec<&Reader>, Vec<&Reader>) =
            outs.iter().partition(|r| r.out.is_ordered());
        let drain = async {
            let mut reorder = ReorderBuffer::new(&ctx.memory);
            while let Some((seq, r, permit)) = done.recv().await {
                let m = r?;
                let sending = Instant::now();
                if let Some(m) = &m {
                    send(&unordered, m).await?;
                }
                if !ordered.is_empty() {
                    reorder.insert(seq, m)?;
                    while let Some(m) = reorder.pop()? {
                        send(&ordered, &m).await?;
                    }
                }
                self.waited(ctx, Waited::Blocked(sending.elapsed()));
                drop(permit);
            }
            if reorder.waiting() > 0 {
                return Err(Error::Worker(format!(
                    "{}: {} batches never finished",
                    self.table,
                    reorder.waiting()
                )));
            }
            Ok::<_, Error>(())
        };
        // A failed drain leaves finished chunks holding their rows' slots: the feeder would
        // wait for them forever, so it stops with the drain.
        tokio::try_join!(feeder, drain).map(|_| ())
    }

    /// Chunks are never smaller than what a `batch=` column packs, so its batches fill, nor
    /// than an async column's `concurrency`, so its calls overlap. A column with `timeout=`
    /// (a slow op) gets the smallest chunks: a row that hangs then holds up no other row
    /// while the worker has a free process (design §3.3). A table with no column to compute
    /// keeps its batches whole.
    fn chunk_rows(&self, batch_rows: usize, lanes: usize) -> ChunkRows {
        if self.columns.is_empty() {
            return ChunkRows::new(batch_rows, batch_rows, lanes);
        }
        let min = self
            .columns
            .iter()
            .map(|c| match &c.op.options.batch {
                Some(b) => b.max_items as usize,
                None => c.op.options.concurrency as usize,
            })
            .max()
            .unwrap_or(1);
        let timed = self.columns.iter().any(|c| c.op.options.timeout.is_some());
        ChunkRows::new(min, if timed { min } else { batch_rows }, lanes)
    }

    /// A partition lease's rows of a table its source fills on the home node of a split job
    /// (`SplitPlan::tailed`), as they commit: the fragments of each version not read yet,
    /// less the rows at or before the last one read (a compaction rewrites fragments read
    /// before), until it read a version holding every row the source wrote.
    fn tail(self: Arc<Self>, ctx: Arc<Ctx>) -> futures::stream::BoxStream<'static, Result<Msg>> {
        struct Tail {
            read: std::collections::HashSet<u64>,
            last: Option<Vec<u64>>,
            end: Option<u64>,
            scan: Option<futures::stream::BoxStream<'static, Result<RecordBatch>>>,
            done: bool,
        }
        let start = Tail {
            read: Default::default(),
            last: None,
            end: None,
            scan: None,
            done: false,
        };
        futures::stream::try_unfold((start, self, ctx), |(mut t, this, ctx)| async move {
            loop {
                if let Some(scan) = t.scan.as_mut() {
                    let Some(b) = scan.try_next().await? else {
                        t.scan = None;
                        continue;
                    };
                    let b = match ctx.plan.split_rows {
                        true => in_partitions(&b, ctx.plan.partition.unwrap(), true)?,
                        false => b,
                    };
                    let b = after_pos(&b, t.last.as_deref())?;
                    if b.num_rows() == 0 {
                        continue;
                    }
                    t.last = last_pos(&b)?;
                    let m = Msg::rows(this.mask_stale(&ctx, b)?, false);
                    return Ok(Some((m, (t, this, ctx))));
                }
                if t.done {
                    return Ok(None);
                }
                ctx.check_cancelled()?;
                if t.end.is_none() {
                    t.end = ctx.control.produced(&this.table).await?;
                }
                let ds = ctx.latest(&this.table).await?;
                let version = ds.as_ref().map_or(0, |d| d.version().version);
                t.done = t.end.is_some_and(|v| version >= v);
                if let Some(ds) = ds {
                    let lease = ctx.plan.partition.unwrap();
                    let fresh: Vec<_> = ds
                        .get_fragments()
                        .iter()
                        .filter(|f| t.read.insert(f.id() as u64))
                        .filter(|f| ctx.plan.split_rows || lease.contains_fragment(f.id() as u64))
                        .map(|f| f.metadata().clone())
                        .collect();
                    if !fresh.is_empty() {
                        let scan = ctx
                            .tables
                            .scan_addressed(&ds, Some(fresh), ctx.config.batch_rows)
                            .await?;
                        t.scan = Some(scan.boxed());
                        continue;
                    }
                }
                if !t.done {
                    tokio::time::sleep(TAIL_POLL).await;
                }
            }
        })
        .boxed()
    }

    /// A listed editable table is read live (design §3.4): edits after the version read at
    /// job start flow through the columns to the readers. An updated row is sent as a delete
    /// then the new row; a deleted row as a delete. Edits not known by `_id` (too many, or
    /// one too large to diff) send the table again (`reread`). A finite job takes the edits
    /// made until its scan ends; a continuous job follows edits until it is cancelled, and
    /// settles each time it caught up (`settle`).
    async fn follow_edits(
        self: &Arc<Self>,
        ctx: &Arc<Ctx>,
        outs: &[Reader],
        mut version: u64,
    ) -> Result<()> {
        let mut rx = ctx.tables.subscribe(&self.table);
        let mut settled = None;
        loop {
            ctx.check_cancelled()?;
            let Some(changes) = ctx.tables.changes_since(&self.table, version) else {
                version = self.reread(ctx, outs, version).await?;
                continue;
            };
            if changes.version > version {
                let gone: Vec<String> = changes
                    .deleted
                    .iter()
                    .chain(&changes.written)
                    .cloned()
                    .collect();
                // In full, as `version` held them: a reader maps them through its query.
                // Version 0 is the table before its first commit: no rows to take back.
                if !gone.is_empty() && version > 0 {
                    let readers: Vec<&Reader> = outs.iter().collect();
                    let old = ctx.tables.at(&self.table, version).await?;
                    for chunk in gone.chunks(1000) {
                        let list: Vec<String> = chunk.iter().map(|i| quote(i)).collect();
                        let filter = format!("_id IN ({})", list.join(","));
                        for b in ctx
                            .tables
                            .scan(&old, None, Some(&filter), ctx.config.batch_rows)
                            .await?
                        {
                            send(&readers, &Msg::deleted_rows(b)).await?;
                        }
                    }
                }
                if !changes.written.is_empty()
                    && let Some(ds) = ctx.latest(&self.table).await?
                {
                    for chunk in changes.written.chunks(1000) {
                        let list: Vec<String> = chunk.iter().map(|i| quote(i)).collect();
                        let filter = format!("_id IN ({})", list.join(","));
                        for b in ctx
                            .tables
                            .scan(&ds, None, Some(&filter), ctx.config.batch_rows)
                            .await?
                        {
                            let b = self.mask_stale(ctx, b)?;
                            if let Some(m) = self
                                .process(ctx, Msg::rows(b, true), &mut Worked::default())
                                .await?
                            {
                                send(&outs.iter().collect::<Vec<_>>(), &m).await?;
                            }
                        }
                    }
                }
                version = changes.version;
            }
            if !ctx.plan.follow {
                return Ok(());
            }
            if settled != Some(version) && self.settle(ctx, version).await? {
                settled = Some(version);
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(200), rx.changed()).await;
        }
    }

    /// When a followed view reads this table and no edit came after `version`: commit the
    /// cells computed so far and report the version they leave, which holds every edit seen
    /// with its cells. An edit seen while committing, or committed but not seen yet (a
    /// node runtime hears of edits after they commit), waits for the next round. Returns
    /// whether it settled.
    async fn settle(&self, ctx: &Arc<Ctx>, version: u64) -> Result<bool> {
        let Some(tx) = ctx.settler(&self.table) else {
            return Ok(true);
        };
        let caught_up = || {
            ctx.tables
                .changes_since(&self.table, version)
                .is_some_and(|c| c.version == version)
        };
        if !caught_up() {
            return Ok(false);
        }
        if ctx.has_sink(&self.table) {
            ctx.sink(&self.table).flush().await?;
        }
        let v = ctx.latest_version(&self.table).await?.unwrap_or(0);
        if !caught_up() {
            return Ok(false);
        }
        if v > version {
            let jobs = ctx
                .sql
                .catalog()
                .version_jobs(&self.table, version, v)
                .await?;
            if !only_jobs_wrote(&ctx.tables, &self.table, version, v, &jobs).await? {
                return Ok(false);
            }
        }
        tx.send_if_modified(|s| s.replace(v) != Some(v));
        Ok(true)
    }

    /// Send every row of the table again after a delete of every row of `version`; returns
    /// the version read.
    async fn reread(&self, ctx: &Arc<Ctx>, outs: &[Reader], version: u64) -> Result<u64> {
        let readers: Vec<&Reader> = outs.iter().collect();
        let (read, msgs) = reread(&ctx.tables, &self.table, version, ctx.config.batch_rows).await?;
        let mut msgs = std::pin::pin!(msgs);
        while let Some(m) = msgs.try_next().await? {
            let mut b = m.batch;
            if let Some(r) = ctx.plan.partition {
                b = in_partitions(&b, r, ctx.plan.split_rows)?;
            }
            if m.kind.is_deleted() {
                let ids = b.project(&[b.schema().index_of("_id").map_err(Error::storage)?]);
                send(&readers, &Msg::deleted_rows(ids.map_err(Error::storage)?)).await?;
                continue;
            }
            if let Some(m) = self
                .process(
                    ctx,
                    Msg::rows(self.mask_stale(ctx, b)?, true),
                    &mut Worked::default(),
                )
                .await?
            {
                send(&readers, &m).await?;
            }
        }
        Ok(read)
    }

    /// A growing system table read live in a continuous job (design §3.7): its rows, then
    /// each row appended later, go to the readers. It is polled every commit interval.
    async fn follow_system(&self, ctx: &Arc<Ctx>, outs: &[Reader]) -> Result<()> {
        let name = self.table.trim_start_matches("fg.");
        let (mut version, mut from) = (None, 0u64);
        loop {
            ctx.check_cancelled()?;
            let now = ctx.latest_version(&self.table).await?;
            if now != version {
                for b in ctx.sql.system_since(name, from).await? {
                    if b.num_rows() > 0 {
                        from += b.num_rows() as u64;
                        send(&outs.iter().collect::<Vec<_>>(), &Msg::rows(b, true)).await?;
                    }
                }
                version = now;
            }
            tokio::time::sleep(ctx.config.commit_interval).await;
        }
    }

    /// Cells computed under a recipe other than the pinned one read as NULL (design §3.3).
    fn mask_stale(&self, ctx: &Ctx, batch: RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let mut out = batch.clone();
        for f in schema.fields() {
            let name = f.name();
            if is_internal(name) || name.starts_with('_') {
                continue;
            }
            let rc = internal_recipe_column(name);
            let Some(stored) = batch.column_by_name(&rc) else {
                continue;
            };
            let current = ctx
                .recipe(&self.table, name)
                .and_then(Key::from_hex)
                .map(|k| k.stored());
            let keep: Vec<bool> = (0..stored.len())
                .map(|i| {
                    let at = key_at(stored.as_ref(), i);
                    current.is_some() && at == current
                })
                .collect();
            if keep.iter().all(|k| *k) {
                continue;
            }
            let col = batch.column_by_name(name).unwrap();
            let nulls = new_null_array(col.data_type(), col.len());
            let mask = arrow::array::BooleanArray::from(keep);
            let masked =
                arrow::compute::kernels::zip::zip(&mask, col, &nulls).map_err(Error::storage)?;
            out = set_column(&out, name, masked, f.metadata().clone())?;
        }
        Ok(out)
    }

    /// Compute the columns of a batch; `worked` grows by the time its workers computed and
    /// the time its calls waited for them.
    async fn process(&self, ctx: &Arc<Ctx>, msg: Msg, worked: &mut Worked) -> Result<Option<Msg>> {
        if msg.kind.is_deleted() {
            return Ok(Some(msg));
        }
        let mut batch = msg.batch;
        ctx.keep_read_blobs(&self.table, &batch);
        let n = batch.num_rows();
        // A failed cell skips the columns computed from it, not the row's other columns.
        let mut failed_by: HashMap<&str, Vec<bool>> = HashMap::new();
        let mut fresh = msg.kind.is_fresh();
        let mut lazy: Lazy = HashMap::new();
        for c in &self.columns {
            let mut skip = vec![false; n];
            for a in &c.args {
                if let ArgValue::Column { column, .. } = &a.value
                    && let Some(f) = failed_by.get(column.as_str())
                {
                    for (s, f) in skip.iter_mut().zip(f) {
                        *s |= *f;
                    }
                }
            }
            if c.lazy {
                batch = self.with_keys(c, batch)?;
                lazy.insert(
                    c.name.clone(),
                    LazyCells {
                        have: vec![false; n],
                        failed: skip,
                    },
                );
                continue;
            }
            let (b, computed) = self
                .compute(ctx, c, batch, &mut skip, Some(&mut lazy), worked)
                .await?;
            batch = b;
            fresh |= computed;
            failed_by.insert(c.name.as_str(), skip);
        }
        for c in self.columns.iter().filter(|c| c.lazy) {
            failed_by.insert(c.name.as_str(), lazy.remove(&c.name).unwrap().failed);
        }
        if failed_by.values().any(|f| f.contains(&true)) {
            self.incomplete.store(true, Ordering::Relaxed);
            ctx.failed_rows.store(true, Ordering::Relaxed);
        }
        // GPU handles no column of this table read go back to their producers; the batch
        // leaves the stage without them.
        let (batch, unread) = fg_protocol::split_handles(&batch);
        for (h, producer) in unread {
            ctx.workers.discard(&producer, h).await;
        }
        let visible: Vec<usize> = (0..batch.num_columns())
            .filter(|i| {
                let name = batch.schema().field(*i).name().clone();
                !is_internal(&name) && !self.columns.iter().any(|c| c.lazy && c.name == name)
            })
            .collect();
        let mut batch = batch.project(&visible).map_err(Error::storage)?;
        for (column, skip) in failed_by.iter().filter(|(_, s)| s.contains(&true)) {
            let mask = Arc::new(BooleanArray::from(skip.clone())) as ArrayRef;
            batch = set_column(
                &batch,
                &format!("{FAILED}{column}"),
                mask,
                Default::default(),
            )?;
        }
        Ok((batch.num_rows() > 0).then_some(Msg::rows(batch, fresh)))
    }

    /// Move the GPU handles of the columns `args` read whole from `batch` into the call's
    /// `input` (as `HANDLES<param>`): each handle reaches one reader. Returns the batch without
    /// them, the input with them, and the parameters that got handles.
    fn hand_over_handles(
        args: &[ArgSpec],
        mut batch: RecordBatch,
        mut input: RecordBatch,
    ) -> Result<(RecordBatch, RecordBatch, Vec<String>)> {
        let mut handed = Vec::new();
        for a in args {
            let ArgValue::Column { column, fields, .. } = &a.value else {
                continue;
            };
            let name = format!("{}{column}", fg_protocol::HANDLES);
            let (Some(h), true) = (batch.column_by_name(&name).cloned(), fields.is_empty()) else {
                continue;
            };
            let meta = batch
                .schema()
                .field_with_name(&name)
                .map_err(Error::storage)?
                .metadata()
                .clone();
            input = set_column(
                &input,
                &format!("{}{}", fg_protocol::HANDLES, a.param),
                h,
                meta,
            )?;
            let keep: Vec<usize> = (0..batch.num_columns())
                .filter(|i| batch.schema().field(*i).name() != &name)
                .collect();
            batch = batch.project(&keep).map_err(Error::storage)?;
            handed.push(a.param.clone());
        }
        Ok((batch, input, handed))
    }

    /// Compute one column for a batch. Returns the batch with the column set and whether
    /// any cell changed.
    /// The partition label of row `i` in `fg.calls`: that of its root `_id` (design §7).
    fn partition_of(&self, batch: &RecordBatch, i: usize) -> u32 {
        let root = ["_parent", "_id"].iter().find_map(|c| {
            let a = batch.column_by_name(c)?.as_string_opt::<i32>()?;
            a.is_valid(i).then(|| a.value(i))
        });
        fg_core::partition_of(root.unwrap_or(""), self.partitions)
    }
}

/// Whether `sql` names `word` as an identifier.
fn mentions(sql: &str, word: &str) -> bool {
    let ident = |c: char| c.is_alphanumeric() || c == '_';
    sql.match_indices(word).any(|(i, _)| {
        !sql[..i].chars().next_back().is_some_and(ident)
            && !sql[i + word.len()..].chars().next().is_some_and(ident)
    })
}

/// Whether a lazy column `c` reads failed in row `i`.
fn lazy_args_failed(columns: &[ColumnPlan], c: &ColumnPlan, lazy: &Lazy, i: usize) -> bool {
    c.args.iter().any(|a| {
        matches!(&a.value, ArgValue::Column { column, .. }
            if columns.iter().any(|o| &o.name == column && o.lazy)
                && lazy.get(column).is_some_and(|st| st.failed[i]))
    })
}

/// The rows of `b` in partitions `r`: a row's partition follows its root `_id` (its
/// `_parent` for a 1→N child).
/// The `_id`s (and `_parent`s) of `table` at `version` as deletes, then the rows of its latest version, a
/// batch at a time; and the version those rows are from.
async fn reread(
    tables: &fg_store::tables::Tables,
    table: &str,
    version: u64,
    batch_rows: usize,
) -> Result<(u64, impl futures::Stream<Item = Result<Msg>> + use<>)> {
    let gone = match version {
        0 => None,
        v => {
            let mut scan = tables.at(table, v).await?.scan();
            scan.project(&["_id", "_parent"]).map_err(Error::storage)?;
            scan.with_row_address();
            scan.batch_size(batch_rows);
            Some(scan.try_into_stream().await.map_err(Error::storage)?)
        }
    };
    let gone = futures::stream::iter(gone)
        .flatten()
        .map(|b| b.map(Msg::deleted_rows).map_err(Error::storage));
    let Some(ds) = tables.latest(table).await? else {
        return Ok((0, gone.boxed()));
    };
    let read = ds.version().version;
    let rows = tables
        .scan_addressed(&ds, None, batch_rows)
        .await?
        .map(|b| b.map(|b| Msg::rows(b, true)));
    Ok((read, gone.chain(rows).boxed()))
}

/// How often a partition lease looks for new commits of a table it tails.
const TAIL_POLL: Duration = Duration::from_millis(200);

/// The rows of `b` after position `last`.
fn after_pos(b: &RecordBatch, last: Option<&[u64]>) -> Result<RecordBatch> {
    let Some(last) = last else {
        return Ok(b.clone());
    };
    let pos = crate::execution::split::positions(b)?;
    let keep: BooleanArray = pos.iter().map(|p| Some(p.as_slice() > last)).collect();
    arrow::compute::filter_record_batch(b, &keep).map_err(Error::storage)
}

fn last_pos(b: &RecordBatch) -> Result<Option<Vec<u64>>> {
    Ok(crate::execution::split::positions(&b.slice(b.num_rows().saturating_sub(1), 1))?.pop())
}

/// The rows of `b` the lease `r` holds (design §7): by root `_id` when the job splits rows,
/// else by fragment (`_rowaddr`).
fn in_partitions(b: &RecordBatch, r: fg_core::PartitionRange, rows: bool) -> Result<RecordBatch> {
    use arrow::array::{AsArray, BooleanArray, StringArray};
    let keep: BooleanArray = if rows {
        let ids = b
            .column_by_name("_id")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| Error::Storage("a scanned batch has no _id".into()))?;
        let parents = b
            .column_by_name("_parent")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        (0..b.num_rows())
            .map(|i| {
                let root = match parents {
                    Some(p) if p.is_valid(i) => p.value(i),
                    _ => ids.value(i),
                };
                Some(r.contains_hash(fg_core::partition_hash(root)))
            })
            .collect()
    } else {
        let addrs = b
            .column_by_name(ROWADDR_COLUMN)
            .and_then(|c| c.as_primitive_opt::<arrow::datatypes::UInt64Type>())
            .ok_or_else(|| Error::Storage("a scanned batch has no _rowaddr".into()))?;
        addrs
            .iter()
            .map(|a| Some(a.is_some_and(|a| r.contains_fragment(a >> 32))))
            .collect()
    };
    arrow::compute::filter_record_batch(b, &keep).map_err(Error::storage)
}

/// How long the workers should compute a chunk of a stage batch, over the table's columns.
const CHUNK_TIME: Duration = Duration::from_millis(100);

/// Chunks being processed in a table stage at most: each one waits for its probe and blob
/// reads, so many small chunks of a slow op keep the store busy while earlier ones compute.
const CHUNKS: usize = 64;

type Done = (u64, Result<Option<Msg>>, tokio::sync::OwnedSemaphorePermit);

/// `f`'s result, or its panic as an error: the chunk's slot then carries the error and the
/// job fails, instead of the slot dropping with the chunk's rows.
async fn caught<T>(table: &str, f: impl Future<Output = Result<T>>) -> Result<T> {
    std::panic::AssertUnwindSafe(f)
        .catch_unwind()
        .await
        .unwrap_or_else(|p| {
            let text = p
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| p.downcast_ref::<String>().cloned());
            Err(Error::Worker(format!(
                "{table}: panicked: {}",
                text.as_deref().unwrap_or("a panic")
            )))
        })
}

/// Rows of chunks being processed or finished and not yet taken by the drain: at most `n`.
/// A finished chunk's result carries its permit, so a drain blocked on a slow reader stops
/// the feeder instead of letting results pile up.
struct Inflight {
    permits: Arc<tokio::sync::Semaphore>,
    n: u32,
    tx: tokio::sync::mpsc::Sender<Done>,
}

/// A place for one chunk's result (or, for a delete, all of them).
struct Slot {
    permit: tokio::sync::OwnedSemaphorePermit,
    tx: tokio::sync::mpsc::Sender<Done>,
}

impl Inflight {
    fn new(n: usize) -> (Inflight, tokio::sync::mpsc::Receiver<Done>) {
        let n = n.max(1);
        let (tx, rx) = tokio::sync::mpsc::channel(CHUNKS);
        let permits = Arc::new(tokio::sync::Semaphore::new(n));
        let n = n as u32;
        (Inflight { permits, n, tx }, rx)
    }

    async fn rows(&self, rows: usize) -> Result<Slot> {
        self.slot((rows as u32).clamp(1, self.n)).await
    }

    /// Waits for every chunk before it to be taken by the drain.
    async fn all(&self) -> Result<Slot> {
        self.slot(self.n).await
    }

    async fn slot(&self, n: u32) -> Result<Slot> {
        let permit = self.permits.clone().acquire_many_owned(n).await;
        Ok(Slot {
            permit: permit.map_err(Error::worker)?,
            tx: self.tx.clone(),
        })
    }
}

impl Slot {
    async fn finish(self, seq: u64, r: Result<Option<Msg>>) {
        let _ = self.tx.send((seq, r, self.permit)).await;
    }
}

/// Time a chunk's worker calls took: computing, and waiting for a free process (or a
/// `batch=` queue).
#[derive(Clone, Copy, Default)]
struct Worked {
    compute: Duration,
    queued: Duration,
}

/// The rows per chunk: starts at the smallest, at most doubles after each chunk computed
/// within `CHUNK_TIME`, and shrinks to fit `CHUNK_TIME` after a slower one. Only compute
/// counts: a probe, blob fetch or commit takes its round trips whatever the chunk's size.
/// And the chunks processed at once (lanes): `inflight_batches` at first, then one more
/// after each finished chunk while lanes are fewer than `inflight_batches` times its wall
/// time, less its wait for busy workers, over its compute, up to `CHUNKS`. A chunk that
/// waits for the store ten times as long as it computes needs ten times the lanes to keep
/// its workers as busy as one that never waits; more lanes for busy workers only queue more
/// chunks for them, out of table order. One lane at a time lets chunk sizes grow before the
/// lanes fill.
struct ChunkRows {
    rows: AtomicUsize,
    min: usize,
    max: usize,
    lanes: Arc<tokio::sync::Semaphore>,
    first: usize,
    opened: AtomicUsize,
}

impl ChunkRows {
    fn new(min: usize, max: usize, lanes: usize) -> ChunkRows {
        let min = min.clamp(1, max.max(1));
        let lanes = lanes.clamp(1, CHUNKS);
        ChunkRows {
            rows: AtomicUsize::new(min),
            min,
            max: max.max(min),
            lanes: Arc::new(tokio::sync::Semaphore::new(lanes)),
            first: lanes,
            opened: AtomicUsize::new(lanes),
        }
    }

    fn rows(&self) -> usize {
        self.rows.load(Ordering::Relaxed)
    }

    async fn lane(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        self.lanes
            .clone()
            .acquire_owned()
            .await
            .map_err(Error::worker)
    }

    /// A chunk of `rows` finished: its workers `worked`, in a chunk that took `wall` from
    /// its start.
    fn finished(&self, rows: usize, worked: Worked, wall: Duration) {
        let took = worked.compute.as_secs_f64().max(1e-6);
        let fit = (rows as f64 * CHUNK_TIME.as_secs_f64() / took) as usize;
        let next = fit.min(2 * self.rows()).clamp(self.min, self.max);
        self.rows.store(next, Ordering::Relaxed);
        let wall = wall.saturating_sub(worked.queued).as_secs_f64();
        let want = (self.first as f64 * wall / took) as usize;
        let want = want.clamp(self.first, CHUNKS);
        let more = |n: usize| (n < want).then_some(n + 1);
        if self
            .opened
            .try_update(Ordering::Relaxed, Ordering::Relaxed, more)
            .is_ok()
        {
            self.lanes.add_permits(1);
        }
    }
}

/// Whether jobs made every version of `table` after `after` up to `upto` that changed its
/// data, given the job the catalog records for each (`None`: an edit): jobs write cells
/// only, while an edit's rows have no cells until a table stage sees the edit. A version
/// the catalog does not record yet counts as an edit.
async fn only_jobs_wrote(
    tables: &fg_store::tables::Tables,
    table: &str,
    after: u64,
    upto: u64,
    jobs: &std::collections::BTreeMap<u64, Option<String>>,
) -> Result<bool> {
    Ok(tables
        .data_versions(table, after, upto)
        .await?
        .iter()
        .all(|v| jobs.get(v).is_some_and(Option::is_some)))
}

#[cfg(test)]
mod tests;
