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
use fg_cache::{CACHE_KEY, cell_entries, cell_keys, entry_keys, merge_probe};
use fg_core::{Error, Hasher, Key, Result, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{ArgSpec, ArgValue, NodeKind, OpSpec, Progress};
use fg_system::{CallArgs, CallEvent, CallTimes};

use super::Waited;
use fg_tables::{
    ROWADDR_COLUMN, internal_key_column, internal_recipe_column, is_internal, key_array, key_at,
};
use futures::{FutureExt, StreamExt, TryStreamExt};

use super::{ResolvedValue, call_args, fg_catalog_now, report_errors, resolve_value_args};
use crate::commit::Write;
use crate::edge::{Msg, Receiver, Sender};
use crate::reorder::ReorderBuffer;
use crate::runtime::Ctx;
use crate::util::{
    cast_to, common_type, quote, set_column, str_array, strings, take_rows, take_values,
};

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

    /// This reader's part of a message: without the rows whose read cells failed.
    fn part(&self, msg: &Msg) -> Result<Option<Msg>> {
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

    pub fn new(
        ctx: &Arc<Ctx>,
        index: &GraphIndex<'_>,
        table: &str,
        nodes: Vec<String>,
    ) -> Result<TableStage> {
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
                key_base: ctx.plan.kept.get(id).copied().unwrap_or(*key_base),
                args: args.clone(),
                init_values,
                values: Vec::new(),
                call_args: Arc::default(),
                hits_only: Default::default(),
                refreshed: false,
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
            None => ctx.sql.catalog().partitions(None).await?,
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
            let refreshed = ctx.refresh(&c.op.name)
                || c.args.iter().any(|a| {
                    matches!(&a.value, ArgValue::Column { column, .. }
                        if self.columns[..i].iter().any(|o| &o.name == column && o.keep == Keep::Identity && o.refreshed))
                });
            let c = &mut self.columns[i];
            c.refreshed = refreshed;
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
                    arrays.push(crate::util::extract(batch, column, fields).0)
                }
                ArgValue::Rows { .. } => {
                    arrays.push(crate::util::row_struct(batch, &self.computed)?)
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
        let this = Arc::new(self);
        let batch_rows = ctx.config.batch_rows;
        let received = move |rx: Receiver| {
            futures::stream::try_unfold(rx, move |mut rx| async move {
                Ok(rx.recv_batch(batch_rows).await?.map(|m| (m, rx)))
            })
            .boxed()
        };
        match input {
            Input::Producer(rx) => this.drive(&ctx, received(rx), &outs).await?,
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
            }
            Input::Stored if this.table.starts_with("fg.") => {
                this.follow_system(&ctx, &outs).await?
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
            }
            Input::Stored => {
                let version = ctx.plan.fixed.get(&this.table).copied();
                let ds = match version {
                    Some(0) => None,
                    Some(v) => Some(ctx.tables.at(&this.table, v).await?),
                    None => ctx.tables.latest(&this.table).await?,
                };
                let read_version = ds.as_ref().map(|d| d.version().version).unwrap_or(0);
                let sig = this.signature(&ctx);
                let fresh = match (&sig, &ds) {
                    (Some(sig), Some(ds)) if outs.is_empty() => {
                        this.fresh_fragments(&ctx, ds, sig).await?
                    }
                    _ => None,
                };
                if let Some(ds) = ds.filter(|_| fresh.as_ref().is_none_or(|f| !f.is_empty())) {
                    let left = ctx.plan.cap(&this.table).map(|l| l as usize);
                    let columns = this.read_columns(&ctx, &ds, &outs);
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
                            if let Some(r) = ctx.plan.partition {
                                b = in_partitions(&b, r)?;
                            }
                            if let Some(l) = left.as_mut() {
                                b = b.slice(0, b.num_rows().min(*l));
                                *l -= b.num_rows();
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
                if let Some(sig) = sig.filter(|_| read_version > 0) {
                    this.finish_sinks(&ctx).await?;
                    this.record_current(&ctx, &sig, read_version).await?;
                }
            }
        }
        this.finish_sinks(&ctx).await?;
        for c in &this.columns {
            c.hits_only
                .record(&ctx, &c.op.name, c.op_key, Some(c.call_args.clone()));
        }
        Ok(())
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
    /// hit would pass on (audio, large structs) stay unread, except a `keep=` column's: its
    /// hits are written again under the current recipe.
    fn read_columns(&self, ctx: &Ctx, ds: &lance::Dataset, outs: &[Reader]) -> Option<Vec<String>> {
        let mut want: Vec<&str> = Vec::new();
        for r in outs {
            match &r.reads {
                Reads::Columns(cs) => want.extend(cs.iter().map(String::as_str)),
                Reads::Rows | Reads::Marked => return None,
            }
        }
        for c in &self.columns {
            if ctx.plan.kept.contains_key(&c.node) {
                want.push(&c.name);
            }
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

    /// The identity of what this stage computes for a stored row, when nothing but the row
    /// enters its cells: the effective key of each listed column (op key, code version,
    /// `init` and `Value` contents, `keep=`) and its pinned recipe. `None` when the stage
    /// must see every row: a partition lease, `limit=`, `refresh=`, a feedback loop, or a
    /// stream parameter (its identity enters the keys per job).
    fn signature(&self, ctx: &Ctx) -> Option<String> {
        if ctx.plan.partition.is_some()
            || ctx.plan.split.is_some()
            || ctx.plan.cap(&self.table).is_some()
            || ctx.plan.follow
            || self.columns.is_empty()
        {
            return None;
        }
        let mut h = Hasher::new("fg-current-cells");
        for c in &self.columns {
            // Only cells stored in the table stay current; others compute on every read.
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
            h.field(c.name.as_bytes());
            h.raw(&c.key_base.0);
            h.field(&[c.keep as u8]);
            h.field(ctx.recipe(&self.table, &c.name).unwrap_or("").as_bytes());
        }
        Some(h.finish().to_hex())
    }

    /// The fragments of `ds` that may hold rows without current cells, when the catalog
    /// knows a version at which every row held them under `sig` and `ds` only appended
    /// to it since: each fragment of that version is in `ds` with the same data files
    /// (deletions may differ: a deleted row needs no cell). `None`: read every row. The
    /// skipped rows count as cached.
    async fn fresh_fragments(
        &self,
        ctx: &Ctx,
        ds: &lance::Dataset,
        sig: &str,
    ) -> Result<Option<Vec<lance::table::format::Fragment>>> {
        let Some((at, stamp)) = ctx.sql.catalog().current_cells(&self.table, sig).await? else {
            return Ok(None);
        };
        if at > ds.version().version {
            return Ok(None);
        }
        let then = match ctx.tables.at(&self.table, at).await {
            Ok(d) => d,
            Err(Error::VersionGone(_) | Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        if then.version().timestamp.timestamp_micros() != stamp {
            return Ok(None);
        }
        let files = |f: &lance::table::format::Fragment| -> Vec<String> {
            f.files.iter().map(|d| d.path.clone()).collect()
        };
        let now: HashMap<u64, &lance::table::format::Fragment> =
            ds.manifest().fragments.iter().map(|f| (f.id, f)).collect();
        let mut old = std::collections::HashSet::new();
        for f in then.manifest().fragments.iter() {
            match now.get(&f.id) {
                Some(n) if files(n) == files(f) && n.physical_rows == f.physical_rows => {
                    old.insert(f.id);
                }
                Some(_) => return Ok(None),
                None if f.num_rows() == Some(0) => {}
                None => return Ok(None),
            }
        }
        let mut skipped = 0u64;
        let mut fresh = Vec::new();
        for f in ds.manifest().fragments.iter() {
            match old.contains(&f.id) {
                true => skipped += f.num_rows().unwrap_or(0) as u64,
                false => fresh.push(f.clone()),
            }
        }
        if skipped > 0 {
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
        Ok(Some(fresh))
    }

    /// After a stored scan whose every cell is now current: record the version that holds
    /// them, when only this job changed the table's data since `read` (another writer's rows
    /// were not read) and no cell failed.
    async fn record_current(&self, ctx: &Ctx, sig: &str, read: u64) -> Result<()> {
        if self.incomplete.load(Ordering::Relaxed) {
            return Ok(());
        }
        let Some(ds) = ctx.tables.latest(&self.table).await? else {
            return Ok(());
        };
        let upto = ds.version().version;
        if upto > read {
            let jobs = ctx
                .sql
                .catalog()
                .version_jobs(&self.table, read, upto)
                .await?;
            let ours = ctx
                .tables
                .data_versions(&self.table, read, upto)
                .await?
                .iter()
                .all(|v| {
                    jobs.get(v)
                        .is_some_and(|j| j.as_deref() == Some(ctx.job_id.as_str()))
                });
            if !ours {
                return Ok(());
            }
        }
        ctx.sql
            .catalog()
            .set_current_cells(
                &self.table,
                sig,
                upto,
                ds.version().timestamp.timestamp_micros(),
            )
            .await
    }

    /// The committed rows of a table with writers that writers other than `writers` wrote.
    async fn other_writers(
        self: Arc<Self>,
        ctx: Arc<Ctx>,
        writers: Vec<String>,
    ) -> Result<futures::stream::BoxStream<'static, Result<Msg>>> {
        let Some(ds) = ctx.tables.latest(&self.table).await? else {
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
                    let b = in_partitions(&b, ctx.plan.partition.unwrap())?;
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
                let ds = ctx.tables.latest(&this.table).await?;
                let version = ds.as_ref().map_or(0, |d| d.version().version);
                t.done = t.end.is_some_and(|v| version >= v);
                if let Some(ds) = ds {
                    let fresh: Vec<_> = ds
                        .get_fragments()
                        .iter()
                        .filter(|f| t.read.insert(f.id() as u64))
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
                    && let Some(ds) = ctx.tables.latest(&self.table).await?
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
        let v = ctx.tables.latest_version(&self.table).await?.unwrap_or(0);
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
                b = in_partitions(&b, r)?;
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
            let now = ctx.tables.latest_version(&self.table).await?;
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
            // A column whose op keeps its earlier code's cells (`keep=`) reads them too: this
            // stage writes them again under the current recipe.
            let earlier = self
                .columns
                .iter()
                .find(|c| c.name == *name)
                .and_then(|c| ctx.plan.kept.get(&c.node))
                .map(|k| k.stored());
            let keep: Vec<bool> = (0..stored.len())
                .map(|i| {
                    let at = key_at(stored.as_ref(), i);
                    (current.is_some() && at == current) || (earlier.is_some() && at == earlier)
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
    /// The partition of row `i`: that of its root `_id` (design §7).
    fn partition_of(&self, batch: &RecordBatch, i: usize) -> u32 {
        let root = ["_parent", "_id"].iter().find_map(|c| {
            let a = batch.column_by_name(c)?.as_string_opt::<i32>()?;
            a.is_valid(i).then(|| a.value(i))
        });
        fg_core::partition_of(root.unwrap_or(""), self.partitions)
    }

    async fn compute(
        &self,
        ctx: &Arc<Ctx>,
        c: &ColumnPlan,
        batch: RecordBatch,
        failed: &mut [bool],
        lazy: Option<&mut Lazy>,
        worked: &mut Worked,
    ) -> Result<(RecordBatch, bool)> {
        let n = batch.num_rows();
        let arrays = self.key_arrays(c, &batch)?;
        // Inside a feedback loop streams are read live, and cells are not cached on their own
        // (the loop is cached as a whole, design §3.10).
        let looped = ctx.plan.loop_of(&c.node).is_some();
        let in_loop = ctx.loop_logs(&c.node);
        let streams = match in_loop {
            Some(_) => None,
            None => super::stream::row_feed(ctx, &c.op.name, &c.args).await?,
        };
        // The streams' identity as planned (a listed producer by its node, an unlisted table
        // by its version): a stored view rewritten with the same rows changes no cell key.
        let stream_ids = match (&streams, ctx.plan.calls.get(&c.node)) {
            (Some(_), Some(plan)) => plan.streams.clone(),
            _ => streams.as_ref().map(|s| s.1.clone()).unwrap_or_default(),
        };
        let keys = cell_keys(&c.key_base, &arrays, &stream_ids, n);
        let ids = strings(&batch, "_id");
        let refresh = looped || c.refreshed;
        let recipe = ctx.recipe(&self.table, &c.name).and_then(Key::from_hex);

        // Probe 1: the row already holds this cell under this key (a rerun reading its own table),
        // computed by the current recipe, or by the earlier code `keep=` keeps (written again
        // under this recipe, or readers would mask it as stale). A cell under any other
        // recipe reads as NULL (`mask_stale`): it is no hit.
        let mut source: Vec<Option<(usize, usize)>> = vec![None; n];
        let mut restamp = vec![false; n];
        if !refresh
            && c.op.options.store
            && let Some(k) = batch.column_by_name(&internal_key_column(&c.name))
        {
            let stamps = batch.column_by_name(&internal_recipe_column(&c.name));
            let current = recipe.map(|k| k.stored());
            let earlier = ctx.plan.kept.get(&c.node).map(|k| k.stored());
            for (i, hit) in merge_probe(&keys, k.as_ref()).into_iter().enumerate() {
                if !hit || failed[i] {
                    continue;
                }
                match stamps.map(|rc| key_at(rc.as_ref(), i)) {
                    Some(at) if at == current => {}
                    Some(at) if earlier.is_some() && at == earlier => restamp[i] = true,
                    Some(_) => continue,
                    None => {}
                }
                source[i] = Some((0, i));
            }
        }
        // Probe 2: the op cache, for any table's rows.
        let want: Vec<Key> = (0..n)
            .filter(|i| !failed[*i] && source[*i].is_none())
            .map(|i| keys[i])
            .collect();
        let mut cached_batch: Option<RecordBatch> = None;
        if !refresh && c.op.options.store && !want.is_empty() {
            let found = ctx
                .op_cache(&c.op.name)
                .await?
                .cells(&ctx.tables, &want)
                .await?;
            if let Some(cb) = found {
                let mut at: HashMap<StoredKey, usize> = HashMap::new();
                for (j, k) in entry_keys(&cb).into_iter().enumerate() {
                    if let Some(k) = k {
                        at.entry(k).or_insert(j);
                    }
                }
                for i in 0..n {
                    if !failed[i]
                        && source[i].is_none()
                        && let Some(j) = at.get(&keys[i].stored())
                    {
                        source[i] = Some((1, *j));
                    }
                }
                cached_batch = Some(cb);
            }
        }
        let own_hits = source.iter().filter(|s| matches!(s, Some((0, _)))).count() as u64;
        let cache_hits = source.iter().filter(|s| matches!(s, Some((1, _)))).count() as u64;

        // Misses go to a worker, with the lazy columns they read computed for them first.
        let mut misses: Vec<u32> = (0..n as u32)
            .filter(|i| !failed[*i as usize] && source[*i as usize].is_none())
            .collect();
        let batch = match lazy {
            Some(lazy) if !misses.is_empty() => {
                let batch = self.fill_args(ctx, c, batch, &misses, lazy, worked).await?;
                for i in &misses {
                    if lazy_args_failed(&self.columns, c, lazy, *i as usize) {
                        failed[*i as usize] = true;
                    }
                }
                misses.retain(|i| !failed[*i as usize]);
                batch
            }
            _ => batch,
        };
        let (_, input) = call_args(&c.node, &c.args, &batch, &self.computed, &c.values)?;
        let (batch, input, handed) = Self::hand_over_handles(&c.args, batch, input)?;
        let mut computed_values: Option<(ArrayRef, crate::util::Metadata)> = None;
        let mut computed_handles: Option<(ArrayRef, String)> = None;
        let mut computed_ok = 0u64;
        let mut errors_n = 0u64;
        let mut slow = false;
        if !handed.is_empty() {
            // GPU handles of rows that do not run (hits, failed rows) reach no reader.
            let idle: Vec<u32> = (0..n as u32)
                .filter(|i| failed[*i as usize] || source[*i as usize].is_some())
                .collect();
            if !idle.is_empty() {
                let idle = take_rows(&input, &idle)?;
                for (h, producer) in fg_protocol::split_handles(&idle).1 {
                    ctx.workers.discard(&producer, h).await;
                }
            }
        }
        // The batch is pending while its misses run; a row whose input cell failed is a
        // failed row of this column too.
        ctx.control.progress(
            &ctx.job_id,
            &c.op.name,
            Progress {
                rows_in: n as u64,
                done: 0,
                cached: own_hits + cache_hits,
                failed: failed.iter().filter(|f| **f).count() as u64,
                ..Default::default()
            },
        );
        if !misses.is_empty() {
            let mut req_input = take_rows(&input, &misses)?;
            if in_loop.is_some() {
                let (host_only, handles) = fg_protocol::split_handles(&req_input);
                for (h, producer) in handles {
                    ctx.workers.discard(&producer, h).await;
                }
                req_input = host_only;
            }
            let started = Instant::now();
            let call_id = new_call_id();
            let mut times = None;
            let resp = match &in_loop {
                Some(logs) => {
                    let node = ctx
                        .plan
                        .graph
                        .node(&c.node)
                        .ok_or_else(|| Error::NotFound(format!("node {}", c.node)))?;
                    let seeds: Vec<u64> = misses
                        .iter()
                        .map(|i| fg_protocol::seed(&keys[*i as usize]))
                        .collect();
                    super::loop_rows::loop_cells(ctx, node, &c.op.name, &req_input, &seeds, logs)
                        .await?
                }
                None => {
                    let mut blobs = Vec::new();
                    fg_store::batch_blobs(&req_input, &mut blobs);
                    let fetching = Instant::now();
                    if !blobs.is_empty() {
                        let hashes: Vec<String> = blobs.iter().map(|k| k.to_hex()).collect();
                        let store = ctx.tables.store().blobs();
                        if let Err(e) = ctx.workers.fetch_blobs(&c.op.name, store, &hashes).await {
                            tracing::debug!("fetching blobs ahead of {}: {e}", c.op.name);
                        }
                    }
                    let calling = Instant::now();
                    let blob = calling.duration_since(fetching);
                    let resp = super::misses::call(
                        ctx,
                        c,
                        &batch,
                        &misses,
                        crate::util::set_column(
                            &req_input,
                            fg_protocol::SEED,
                            crate::util::seeds(&keys, &misses),
                            Default::default(),
                        )?,
                        streams
                            .as_ref()
                            .map(|s| s.0.clone() as Arc<dyn crate::worker::StreamFeed>),
                    )
                    .await?;
                    let wait = calling.elapsed().saturating_sub(resp.compute);
                    worked.queued += wait;
                    times = Some(CallTimes {
                        wait: wait.as_secs_f64(),
                        blob: blob.as_secs_f64(),
                        worker: resp.in_worker.map(|w| w.as_secs_f64()),
                        transfer: resp
                            .in_worker
                            .map(|w| resp.compute.saturating_sub(w).as_secs_f64()),
                        bytes_in: req_input.get_array_memory_size() as u64,
                        bytes_out: resp.values.get_array_memory_size() as u64,
                    });
                    resp
                }
            };
            let miss_ids: Vec<Option<String>> =
                misses.iter().map(|i| ids[*i as usize].clone()).collect();
            worked.compute += resp.compute;
            report_errors(ctx, &c.op.name, Some(&call_id), &miss_ids, &resp.errors);
            let mut bad = vec![false; misses.len()];
            for e in &resp.errors {
                bad[e.row as usize] = true;
            }
            for (j, i) in misses.iter().enumerate() {
                if bad[j] {
                    failed[*i as usize] = true;
                } else {
                    source[*i as usize] = Some((2, j));
                }
            }
            errors_n = bad.iter().filter(|b| **b).count() as u64;
            computed_ok = misses.len() as u64 - errors_n;
            let vi = resp
                .values
                .schema()
                .index_of("value")
                .map_err(|_| Error::Worker("worker result has no value column".into()))?;
            let values = resp.values.column(vi).clone();
            let meta = resp.values.schema().field(vi).metadata().clone();
            computed_handles = fg_protocol::split_handles(&resp.values).1.pop();
            ctx.system.call(CallEvent {
                id: call_id,
                job: ctx.job_id.clone(),
                op: c.op.name.clone(),
                op_key: c.op_key.to_hex(),
                call_key: None,
                partition: self.partition_of(&batch, misses[0] as usize),
                worker: resp.worker.clone(),
                attempt: 1,
                started: fg_catalog_now() - started.elapsed().as_micros() as i64,
                finished: Some(fg_catalog_now()),
                status: if errors_n == 0 {
                    "succeeded".into()
                } else {
                    "failed".into()
                },
                rows_in: n as u64,
                rows_out: computed_ok + own_hits + cache_hits,
                rows_cached: own_hits + cache_hits,
                cursor: None,
                gpu_seconds: 0.0,
                times,
                args: Some(c.call_args.clone()),
            });
            // Cache entries for the cells just computed.
            let ok: Vec<u32> = (0..misses.len() as u32)
                .filter(|j| !bad[*j as usize])
                .collect();
            if c.op.options.store && !looped && !ok.is_empty() {
                let entry = if c.keep == Keep::Table {
                    let (ok_keys, ok_ids): (Vec<Key>, Vec<&str>) = ok
                        .iter()
                        .filter_map(|j| {
                            let row = misses[*j as usize] as usize;
                            ids[row].as_deref().map(|id| (keys[row], id))
                        })
                        .unzip();
                    cell_entries(&ok_keys, &self.table, &c.name, &ok_ids, &ctx.job_id)?
                } else {
                    let ok_keys = ok.iter().map(|j| keys[misses[*j as usize] as usize]);
                    let v = take_rows(
                        &RecordBatch::try_new(resp.values.schema(), resp.values.columns().to_vec())
                            .map_err(Error::storage)?,
                        &ok,
                    )?;
                    let entry =
                        RecordBatch::try_from_iter([(CACHE_KEY, key_array(ok_keys.map(Some)))])
                            .map_err(Error::storage)?;
                    set_column(&entry, "value", v.column(vi).clone(), meta.clone())?
                };
                ctx.sink(&format!("cache:{}", c.op.name))
                    .write(Write::Append(entry))
                    .await?;
            }
            computed_values = Some((values, meta));
            slow = resp.compute > ctx.config.commit_interval;
        } else if own_hits + cache_hits > 0 {
            // All hits: no worker ran, but the rows and hits still count.
            let hits = own_hits + cache_hits;
            c.hits_only.add(hits, hits, hits, None);
        }

        // Assemble the column from its three sources.
        let existing = batch
            .column_by_name(&c.name)
            .cloned()
            .unwrap_or_else(|| new_null_array(&arrow::datatypes::DataType::Null, n));
        let existing_meta = batch
            .schema()
            .field_with_name(&c.name)
            .map(|f| f.metadata().clone())
            .unwrap_or_default();
        let (cached_vals, cached_meta) = match &cached_batch {
            Some(cb) => {
                let i = cb.schema().index_of("value").map_err(Error::storage)?;
                (
                    cb.column(i).clone(),
                    cb.schema().field(i).metadata().clone(),
                )
            }
            None => (
                new_null_array(&arrow::datatypes::DataType::Null, 0),
                Default::default(),
            ),
        };
        let (computed, computed_meta) = computed_values.unwrap_or_else(|| {
            (
                new_null_array(&arrow::datatypes::DataType::Null, 0),
                Default::default(),
            )
        });
        let dt = common_type(&[&computed, &cached_vals, &existing]);
        let meta = [&computed_meta, &cached_meta, &existing_meta]
            .into_iter()
            .find(|m| !m.is_empty())
            .cloned()
            .unwrap_or_default();
        let pieces = [
            cast_to(&existing, &dt)?,
            cast_to(&cached_vals, &dt)?,
            cast_to(&computed, &dt)?,
        ];
        let nulls = new_null_array(&dt, 1);
        let refs: Vec<&dyn Array> = vec![
            pieces[0].as_ref(),
            pieces[1].as_ref(),
            pieces[2].as_ref(),
            nulls.as_ref(),
        ];
        let idx: Vec<(usize, usize)> = source.iter().map(|s| s.unwrap_or((3, 0))).collect();
        // One source in row order (every row computed now, or every row as stored): the
        // column is that array, not a copy, so a tensor a worker handed over in shared
        // memory goes on to the next reader in place.
        let whole = (0..3)
            .find(|p| pieces[*p].len() == n && idx.iter().enumerate().all(|(i, s)| *s == (*p, i)));
        let column = match whole {
            Some(p) => pieces[p].clone(),
            None => interleave(&refs, &idx).map_err(Error::storage)?,
        };
        let mut out = set_column(&batch, &c.name, column.clone(), meta.clone())?;
        if c.keep == Keep::Identity {
            out = set_column(
                &out,
                &internal_key_column(&c.name),
                key_array(keys.iter().copied().map(Some)),
                Default::default(),
            )?;
        }
        if let Some((h, producer)) = computed_handles {
            if whole == Some(2) {
                // The column is the worker's values as they came: its GPU handles go along
                // to the next reader of the column.
                let meta = [(fg_protocol::PRODUCER.to_string(), producer)].into();
                out = set_column(
                    &out,
                    &format!("{}{}", fg_protocol::HANDLES, c.name),
                    h,
                    meta,
                )?;
            } else {
                ctx.workers.discard(&producer, h).await;
            }
        }

        // Cells to commit: computed or taken from the cache (the row did not hold them yet).
        if c.keep == Keep::Table {
            let write: Vec<u32> = (0..n as u32)
                .filter(|i| {
                    matches!(source[*i as usize], Some((1, _)) | Some((2, _)))
                        || restamp[*i as usize]
                })
                .collect();
            if !write.is_empty() {
                let wk = key_array(write.iter().map(|i| Some(keys[*i as usize])));
                let mut cells = RecordBatch::try_from_iter([(
                    "_id",
                    str_array(write.iter().map(|i| ids[*i as usize].clone()).collect()),
                )])
                .map_err(Error::storage)?;
                if let Some(a) = batch.column_by_name(ROWADDR_COLUMN) {
                    let a = take_values(a, &write)?;
                    cells = set_column(&cells, ROWADDR_COLUMN, a, Default::default())?;
                }
                let vals = take_values(&column, &write)?;
                let cells = set_column(&cells, &c.name, vals, meta)?;
                let cells = set_column(
                    &cells,
                    &internal_key_column(&c.name),
                    wk,
                    Default::default(),
                )?;
                let cells = set_column(
                    &cells,
                    &internal_recipe_column(&c.name),
                    key_array(vec![recipe; write.len()]),
                    Default::default(),
                )?;
                ctx.sink(&self.table).write(Write::Cells(cells)).await?;
                out = set_column(
                    &out,
                    &internal_key_column(&c.name),
                    key_array(keys.iter().copied().map(Some)),
                    Default::default(),
                )?;
            }
        }
        // An op slower than the commit interval commits each batch as it finishes (the table's
        // commit takes the cache entries of its cells along); the batch goes on meanwhile.
        if slow && c.op.options.store {
            match c.keep {
                Keep::Table => ctx.sink(&self.table).soon().await,
                _ => ctx.sink(&format!("cache:{}", c.op.name)).soon().await,
            }
        }
        ctx.control.progress(
            &ctx.job_id,
            &c.op.name,
            Progress {
                rows_in: 0,
                done: computed_ok,
                cached: 0,
                failed: errors_n,
                ..Default::default()
            },
        );
        // Cells a reader has not seen: written now. A store=False column's values follow
        // from its inputs, so they alone do not make the rows fresh.
        let written = (computed_ok > 0 && c.op.options.store) || cache_hits > 0;
        Ok((out, written))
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
    tables: &fg_tables::Tables,
    table: &str,
    version: u64,
    batch_rows: usize,
) -> Result<(u64, impl futures::Stream<Item = Result<Msg>> + use<>)> {
    let gone = match version {
        0 => None,
        v => {
            let mut scan = tables.at(table, v).await?.scan();
            scan.project(&["_id", "_parent"]).map_err(Error::storage)?;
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
    let pos = crate::split::positions(b)?;
    let keep: BooleanArray = pos.iter().map(|p| Some(p.as_slice() > last)).collect();
    arrow::compute::filter_record_batch(b, &keep).map_err(Error::storage)
}

fn last_pos(b: &RecordBatch) -> Result<Option<Vec<u64>>> {
    Ok(crate::split::positions(&b.slice(b.num_rows().saturating_sub(1), 1))?.pop())
}

fn in_partitions(b: &RecordBatch, r: fg_core::PartitionRange) -> Result<RecordBatch> {
    use arrow::array::{BooleanArray, StringArray};
    let ids = b
        .column_by_name("_id")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Error::Storage("a scanned batch has no _id".into()))?;
    let parents = b
        .column_by_name("_parent")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let keep: BooleanArray = (0..b.num_rows())
        .map(|i| {
            let root = match parents {
                Some(p) if p.is_valid(i) => p.value(i),
                _ => ids.value(i),
            };
            Some(r.contains_hash(fg_core::partition_hash(root)))
        })
        .collect();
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
    tables: &fg_tables::Tables,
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
mod tests {
    use super::*;
    use futures::FutureExt;

    #[tokio::test]
    async fn a_chunk_that_panics_finishes_with_an_error() {
        let r: Result<()> = caught("t", async { panic!("decoder state") }).await;
        let e = r.unwrap_err().to_string();
        assert!(e.contains("t: panicked: decoder state"), "{e}");
    }

    #[tokio::test]
    async fn finished_chunks_hold_their_rows_until_the_drain_takes_them() {
        let (slots, mut done) = Inflight::new(2 * 1024);
        for seq in 0..2 {
            slots.rows(1024).await.unwrap().finish(seq, Ok(None)).await;
        }
        assert!(
            slots.rows(1).now_or_never().is_none(),
            "two results wait for the drain: no third chunk starts"
        );
        let taken = done.recv().await.unwrap();
        assert!(slots.rows(1).now_or_never().is_none());
        drop(taken);
        assert!(slots.rows(1024).now_or_never().is_some());
        assert!(
            slots.all().now_or_never().is_none(),
            "a delete waits for the drain"
        );
    }

    #[tokio::test]
    async fn a_version_no_job_made_holds_rows_without_cells() {
        use arrow::array::Int64Array;
        let tmp = fg_testing::TempStore::new();
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = fg_tables::Tables::new(store);
        let rows = |ids: &[&str]| {
            let user = RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from(vec![1; ids.len()])) as ArrayRef,
            )])
            .unwrap();
            fg_tables::with_system_columns(
                fg_tables::SystemColumns {
                    ids: ids.iter().map(|s| s.to_string()).collect(),
                    positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                    job: None,
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        let seen = t
            .upsert_rows("t", vec![rows(&["a"])])
            .await
            .unwrap()
            .unwrap();
        t.set_index("t", &["x".to_string()], None).await.unwrap();
        t.maintain_indexes("t").await.unwrap();
        let indexed = t.latest_version("t").await.unwrap().unwrap();
        // An edit committed that this node has not heard of yet, nor the catalog recorded.
        let edit = t
            .upsert_rows("t", vec![rows(&["b"])])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(t.data_versions("t", seen, edit).await.unwrap(), [edit]);
        assert!(indexed > seen, "an index build");
        assert_eq!(
            t.data_versions("t", seen, indexed).await.unwrap(),
            [] as [u64; 0]
        );
        let wrote = |job: Option<&str>| [(edit, job.map(str::to_string))].into_iter().collect();
        let settles = |jobs| {
            let t = &t;
            async move { only_jobs_wrote(t, "t", seen, edit, &jobs).await.unwrap() }
        };
        assert!(!settles(Default::default()).await, "not recorded yet");
        assert!(!settles(wrote(None)).await, "an edit");
        assert!(settles(wrote(Some("job-1"))).await, "a job's cells");
    }

    #[tokio::test]
    async fn a_reread_deletes_what_was_read_then_sends_the_latest_rows() {
        use arrow::array::Int64Array;
        let tmp = fg_testing::TempStore::new();
        let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = fg_tables::Tables::new(store);
        let rows = |ids: &[&str], x: &[i64]| {
            let user = RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from(x.to_vec())) as ArrayRef,
            )])
            .unwrap();
            fg_tables::with_system_columns(
                fg_tables::SystemColumns {
                    ids: ids.iter().map(|s| s.to_string()).collect(),
                    positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                    job: None,
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        let v1 = t
            .upsert_rows("t", vec![rows(&["a", "b", "c"], &[1, 2, 3])])
            .await
            .unwrap();
        t.upsert_rows("t", vec![rows(&["b", "d"], &[20, 4])])
            .await
            .unwrap();
        let v2 = t.delete("t", "_id = 'c'").await.unwrap().unwrap();
        let (read, msgs) = reread(&t, "t", v1.unwrap(), 2).await.unwrap();
        assert_eq!(read, v2);
        let msgs: Vec<Msg> = msgs.try_collect().await.unwrap();
        let ids = |deleted: bool| -> Vec<String> {
            let mut v: Vec<String> = msgs
                .iter()
                .filter(|m| m.kind.is_deleted() == deleted)
                .flat_map(|m| strings(&m.batch, "_id").into_iter().flatten())
                .collect();
            v.sort();
            v
        };
        assert_eq!(ids(true), ["a", "b", "c"]);
        assert_eq!(ids(false), ["a", "b", "d"]);
        let first_row = msgs.iter().position(|m| !m.kind.is_deleted()).unwrap();
        assert!(msgs[first_row..].iter().all(|m| !m.kind.is_deleted()));
        let b = msgs
            .iter()
            .find(|m| !m.kind.is_deleted() && strings(&m.batch, "_id").contains(&Some("b".into())));
        let b = &b.unwrap().batch;
        let i = strings(b, "_id")
            .iter()
            .position(|s| s.as_deref() == Some("b"))
            .unwrap();
        let x = b
            .column_by_name("x")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(x.value(i), 20);
    }

    #[test]
    fn chunks_grow_while_fast_and_shrink_to_fit_slow_rows() {
        let ms = Duration::from_millis;
        let c = ChunkRows::new(1, 1024, 4);
        c.finished(1, computed(ms(1)), ms(1));
        assert_eq!(c.rows(), 2, "growth at most doubles");
        for _ in 0..20 {
            c.finished(c.rows(), computed(ms(1)), ms(1));
        }
        assert_eq!(c.rows(), 1024);
        c.finished(1024, computed(ms(10 * 1024)), ms(10 * 1024));
        assert_eq!(c.rows(), 10, "10 ms per row: 100 ms chunks");
        c.finished(
            10,
            computed(Duration::from_secs(30)),
            Duration::from_secs(30),
        );
        assert_eq!(c.rows(), 1);
        let batched = ChunkRows::new(64, 1024, 4);
        batched.finished(
            64,
            computed(Duration::from_secs(10)),
            Duration::from_secs(10),
        );
        assert_eq!(batched.rows(), 64, "never below a batch= max_items");
    }

    fn computed(compute: Duration) -> Worked {
        Worked {
            compute,
            queued: Duration::ZERO,
        }
    }

    #[test]
    fn lanes_open_while_chunks_wait_longer_than_they_compute() {
        let ms = Duration::from_millis;
        let c = ChunkRows::new(1, 1024, 4);
        let held: Vec<_> = (0..4)
            .map(|_| c.lane().now_or_never().unwrap().unwrap())
            .collect();
        assert!(c.lane().now_or_never().is_none(), "4 lanes at first");
        c.finished(1, computed(ms(100)), ms(110));
        assert!(
            c.lane().now_or_never().is_none(),
            "a chunk that barely waits opens none"
        );
        c.finished(10, computed(ms(100)), ms(500));
        assert_eq!(c.lanes.available_permits(), 1, "one lane at a time");
        for _ in 0..30 {
            c.finished(10, computed(ms(100)), ms(500));
        }
        assert_eq!(c.lanes.available_permits(), 16, "5 times as long: 20 lanes");
        c.finished(10, computed(ms(100)), ms(200));
        assert_eq!(c.lanes.available_permits(), 16, "lanes never close");
        for _ in 0..2 * CHUNKS {
            c.finished(10, computed(ms(1)), Duration::from_secs(1));
        }
        drop(held);
        assert_eq!(c.lanes.available_permits(), CHUNKS);
    }

    #[test]
    fn chunks_waiting_for_busy_workers_open_no_lanes() {
        let ms = Duration::from_millis;
        let c = ChunkRows::new(1, 1024, 4);
        let queued = Worked {
            compute: ms(100),
            queued: ms(400),
        };
        for _ in 0..10 {
            c.finished(10, queued, ms(500));
        }
        assert_eq!(
            c.lanes.available_permits(),
            4,
            "the workers are the bottleneck"
        );
        c.finished(
            10,
            Worked {
                compute: ms(100),
                queued: ms(100),
            },
            ms(500),
        );
        assert_eq!(
            c.lanes.available_permits(),
            5,
            "300 ms waiting for the store"
        );
    }
}
