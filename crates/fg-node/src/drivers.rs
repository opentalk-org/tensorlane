//! The drivers of a lease besides the Cell driver: a stored view's, a writer's, and the chain
//! drivers of its source and stream calls.

use crate::actor::{Actor, Asks};
use crate::bucket::{self, Buckets};
use crate::chain::{Spec as ChainSpec, Start, Stream as ChainStream};
use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::range::Range;
use crate::spill::Spill;
use crate::view::{View, ViewDriver};
use crate::zset::df;
use arrow_array::RecordBatchOptions;
use arrow_array::UInt32Array;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_logic::ir::{LeaseIr, Name, Node as IrNode, Param};
use fg_logic::keys;
use fg_model::ids::pos_type;
use fg_model::ids::{Key, Pos, TableId};
use fg_model::record::ChainKind;
use fg_model::record::{File, Recipe};
use fg_model::rpc::WorkerDef;
use fg_model::wire::Msg;
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::StreamExt;
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use lance::deps::datafusion::catalog::TableProvider;
use std::path::Path;
use std::sync::Arc;

/// The View driver of a lease's stored view, if it runs one. The tables its SQL reads that the
/// lease follows (all of them in a batch lease) are live inputs, fed like any input; the others are
/// fixed sides at the lease version. It spills under `dir`, the lease's own directory.
pub(crate) async fn view(
    node: &Node,
    lease: &Lease,
    ir: &LeaseIr,
    dir: &Path,
) -> Result<Option<Box<dyn Driver>>> {
    let view = |n| match ir.graph.nodes.get(n) {
        Some(fg_logic::ir::Node::View { sql, .. }) => Some(sql),
        _ => None,
    };
    let Some(sql) = ir.run.iter().find_map(view) else { return Ok(None) };
    let (ctx, mut live, mut tables) = (crate::zset::session(), vec![], vec![]);
    let statement = ctx.state().sql_to_statement(sql, &Default::default()).map_err(df)?;
    for r in ctx.state().resolve_table_references(&statement).map_err(df)? {
        let name = r.table();
        let head = lease.heads.iter().find(|h| h.0 == name);
        let &(_, t, head) = head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {name}")))?;
        let lance = lease.lance.iter().find(|l| l.0 == t).map(|l| l.1).or(head);
        let state = &lease.state;
        let files = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
        let recipes = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
        match lease.inputs.is_empty() || lease.inputs.iter().any(|i| i.table == t) {
            true => live.push((name.to_owned(), schema(&node.store, t, lance, files, recipes).await?)),
            false => drop(ctx.register_table(name, provider(t)?).map_err(df)?),
        }
        tables.extend(live.last().filter(|l| l.0 == name).map(|_| t));
    }
    let local = object_store::local::LocalFileSystem::new_with_prefix(dir).map_err(df)?;
    let store = Store::new(Arc::new(local), &format!("file://{}", dir.display()))?;
    let spill = Spill { store, dir: "spill".into(), budget: crate::view::BUDGET };
    let (sql, block, held) = (sql.clone(), lease.blocks.start, (vec![], 0));
    let mut lazy =
        LazyView { tables, pending: Some(Pending { ctx, sql, live, block, spill, held }), built: None };
    lazy.build().await?; // no event held yet
    Ok(Some(Box::new(lazy)))
}

/// A view whose live inputs' schemas come from their first rows when the lease starts before
/// their first commit (a view over an output of the same job): events wait, up to `HELD` bytes,
/// until every live input has one; an input that ends without rows reads as `_id`, `_pos`.
struct LazyView {
    tables: Vec<TableId>,
    pending: Option<Pending>,
    built: Option<ViewDriver>,
}

struct Pending {
    ctx: lance::deps::datafusion::prelude::SessionContext,
    sql: String,
    live: Vec<(String, Option<SchemaRef>)>,
    block: i64,
    spill: Spill,
    held: (Vec<Event>, usize),
}

/// Bytes of input events a view holds while it waits for its inputs' schemas.
const HELD: usize = 64 << 20;

impl LazyView {
    /// Builds the view once every live input has a schema; returns the held events to replay.
    async fn build(&mut self) -> Result<Vec<Event>> {
        let Some(p) = self.pending.take_if(|p| p.live.iter().all(|l| l.1.is_some())) else {
            return Ok(vec![]);
        };
        let live = p.live.into_iter().map(|(n, s)| (n, s.expect("known"))).collect();
        let view = View::new(p.ctx, &p.sql, live, p.block, &p.spill).await?;
        self.built = Some(ViewDriver::new(view, self.tables.clone(), &p.spill));
        Ok(p.held.0)
    }

    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        if let Some(p) = &mut self.pending {
            let k =
                self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
            let rows = match &ev.msg {
                Msg::Rows { batch, .. } => Some(batch),
                _ => None,
            };
            p.live[k].1.get_or_insert_with(|| rows.map_or_else(ids, |b| b.schema()));
            p.held.1 += rows.map_or(0, |b| b.get_array_memory_size());
            if p.held.1 > HELD {
                return Err(Error::Invalid("a view's inputs have no schema after 64 MiB of rows".into()));
            }
            p.held.0.push(ev);
            return self.replay(sink).await;
        }
        self.built.as_mut().expect("a view is built or pending").event(ev, sink).await
    }

    async fn replay(&mut self, sink: &mut Sink) -> Result<()> {
        for ev in self.build().await? {
            self.built.as_mut().expect("built").event(ev, sink).await?;
        }
        Ok(())
    }
}

impl Driver for LazyView {
    fn inputs(&self) -> Vec<InputSpec> {
        self.tables.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        match &mut self.built {
            Some(v) => v.round(sink),
            None => Box::pin(std::future::ready(Ok(()))),
        }
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let Some(p) = &mut self.pending {
                p.live.iter_mut().filter(|l| l.1.is_none()).for_each(|l| l.1 = Some(ids()));
                self.replay(sink).await?;
            }
            self.built.as_mut().expect("built").finish(sink).await
        })
    }
}

/// The schema of a table with no rows yet: `_id`, `_pos`.
fn ids() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8, true), Field::new("_pos", pos_type(), true)]))
}

/// The schema of table `t` as the feed reads it: its first live fragment's (one batch read); `None`
/// while it has none. S-data's provider will give it without a read.
async fn schema(
    store: &Store,
    t: TableId,
    lance: Option<u64>,
    files: Vec<File>,
    r: Vec<Recipe>,
) -> Result<Option<SchemaRef>> {
    let first = files.iter().find(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id);
    let (Some(v), Some(first)) = (lance, first) else { return Ok(None) };
    let mut rows = fg_store::tables::fragment_rows(store, t, v, first, files, r, None).await?;
    Ok(rows.next().await.transpose()?.map(|b| b.schema()))
}

/// A fixed side of a view: table `t` as SQL reads it at the lease version.
fn provider(t: TableId) -> Result<Arc<dyn TableProvider>> {
    Err(Error::Invalid(format!("table {t:?} as a view's fixed side needs S-data's `tables::provider`")))
}

/// The writer a lease runs, if any: it copies the rows of its source into the lease's table.
pub(crate) fn writer(lease: &Lease, ir: &LeaseIr) -> Result<Option<Box<dyn Driver>>> {
    for name in &ir.run {
        let (Name::Writer { source, .. }, Some(fg_logic::ir::Node::Writer { column })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        if column.is_some() {
            return Err(Error::Invalid("column writers are not run by nodes yet".into()));
        }
        let head = lease.heads.iter().find(|h| &h.0 == source);
        let source = head.ok_or_else(|| Error::Invalid(format!("the lease has no head of {source}")))?.1;
        return Ok(Some(Box::new(Writer { source, rank: lease.blocks.start })));
    }
    Ok(None)
}

/// A writer copying table `source`: each row at `[rank] ++ its source _pos`, with the source's
/// columns but `_rowaddr` and the `__fg_*` fields. The lease's block is the writer's rank.
struct Writer {
    source: TableId,
    rank: i64,
}

impl Writer {
    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        match ev.msg {
            Msg::Rows { batch, file } => {
                sink.read(&[file]);
                let rows = ranked(&batch, self.rank)?;
                if rows.num_rows() > 0 {
                    let file = sink.rows(&rows).await?;
                    sink.downstream(Msg::Rows { batch: rows, file }).await;
                }
            }
            Msg::Void(ranges) if ranges.is_empty() => {}
            Msg::Void(_) => {
                return Err(Error::Invalid("a writer does not copy its source's voids yet".into()));
            }
            msg => sink.downstream(msg).await,
        }
        Ok(())
    }
}

/// `batch`'s copied columns, `_pos` under prefix `[rank]`.
fn ranked(batch: &RecordBatch, rank: i64) -> Result<RecordBatch> {
    let schema = batch.schema();
    let keep = |i: &usize| {
        let name = schema.field(*i).name();
        name != "_rowaddr" && !name.starts_with("__fg_")
    };
    let rows = batch.project(&(0..batch.num_columns()).filter(keep).collect::<Vec<_>>())?;
    let Some(at) = rows.schema().index_of("_pos").ok() else { return Ok(rows) };
    let list = rows.column(at).as_any().downcast_ref::<ListArray>();
    let list = list.ok_or_else(|| Error::Invalid("_pos is not a position list".into()))?;
    let pos: Vec<Pos> =
        Pos::from_arrow(list)?.into_iter().map(|p| Pos([&[rank][..], &p.0].concat())).collect();
    let mut columns: Vec<ArrayRef> = rows.columns().to_vec();
    columns[at] = Arc::new(Pos::to_arrow(&pos));
    Ok(RecordBatch::try_new(rows.schema(), columns)?)
}

impl Driver for Writer {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![InputSpec { table: self.source, ordered: true, columns: vec![] }]
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.on(ev, sink))
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn finish<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// The actor an actor lease hosts, and the calls routed to it (`actor/<name>/<seq>/<ticket>`,
/// the ticket being the lease's `region.session`). Its chain is keyed by its init call
/// (`cell_key(op_key, constants, [])`) and starts where the lease's stored chain says. `resume` is
/// not in the IR yet: the session runs without it.
pub(crate) async fn actor(node: &Node, lease: &Lease, ir: &LeaseIr) -> Result<Option<(Actor, Asks)>> {
    for name in &ir.run {
        let (Name::Actor(named), Some(IrNode::Actor { op, params, constants })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        let params: Vec<(String, Param)> = params.clone().into_iter().collect();
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?;
        let init = crate::stamp::args(&params, &row, &[0])?;
        let call_key = keys::cell_key(&op.op_key, &constants.0, &[]);
        let host = Arc::new(calls_on(node, lease, op).await?);
        let actor = Actor::new(op.clone(), init, false, host, start(lease, call_key));
        let ticket = lease.region.session.clone().unwrap_or_default();
        return Ok(Some((actor, node.host.actors.open(named, lease.generation, &ticket))));
    }
    Ok(None)
}

/// Rank `r` of a `count=N` group, the lease's region: input row j in table order goes to rank
/// `j mod N`, so this rank's chain reads rows `j ≡ r`. The ranks' group links are not closed here:
/// each rank runs in a lease of its own.
struct Rank {
    range: Range,
    r: u32,
    n: u32,
    /// Input rows seen: the next row's j.
    next: u64,
}

impl Driver for Rank {
    fn inputs(&self) -> Vec<InputSpec> {
        Driver::inputs(&self.range)
    }
    fn event<'a>(&'a mut self, mut ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        if let Msg::Rows { batch, .. } = &mut ev.msg {
            let (j, n, r) = (self.next, self.n as u64, self.r as u64);
            let mine: Vec<u32> =
                (0..batch.num_rows() as u64).filter(|i| (j + i) % n == r).map(|i| i as u32).collect();
            self.next += batch.num_rows() as u64;
            match take_record_batch(batch, &UInt32Array::from(mine)) {
                Ok(b) => *batch = b,
                Err(e) => return Box::pin(std::future::ready(Err(e.into()))),
            }
        }
        Driver::event(&mut self.range, ev, sink)
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Driver::round(&mut self.range, sink)
    }
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Driver::finish(&mut self.range, sink)
    }
}

/// The chain drivers of a lease: a `Range` per source or stream call (a value op, or a
/// row-producing op with no row input) and `Buckets` per `by=` call. Each starts fresh at link 0:
/// the lease carries no stored link decisions yet.
pub(crate) async fn chains(node: &Node, lease: &Lease, ir: &LeaseIr) -> Result<Vec<Box<dyn Driver>>> {
    let mut drivers: Vec<Box<dyn Driver>> = vec![];
    for (spec, call_key, split) in calls(lease, ir)? {
        let host: Arc<dyn bucket::Host> = Arc::new(calls_on(node, lease, &spec.op).await?);
        let range = |spec| Range::new(spec, host.clone(), start(lease, call_key));
        let starts = || lease.state.chains.iter().cloned().map(Into::into).collect();
        drivers.push(match split {
            Split::One => Box::new(range(spec)),
            Split::By(by) => {
                Box::new(Buckets::new(spec, host.clone(), call_key, &by, lease.blocks.start, starts()))
            }
            Split::Rank(r, n) => Box::new(Rank { range: range(spec), r, n, next: 0 }),
        });
    }
    Ok(drivers)
}

/// `n` worker slots of `op` under `env`; a class op's calls run on its `Init`.
pub(crate) async fn slots(
    node: &Node,
    env: &fg_model::wire::Env,
    op: &fg_logic::ir::OpSpec,
    n: usize,
) -> Result<crate::procs::Slots<'static>> {
    let slots = node.worker_slots(env, op, n).await?;
    if let Some(init) = crate::stamp::init(op)? {
        slots.instance(init.instance, init);
    }
    Ok(slots)
}

/// The host of a chain driver of `op` in `lease`.
async fn calls_on(node: &Node, lease: &Lease, op: &fg_logic::ir::OpSpec) -> Result<crate::upload::Calls> {
    let (store, lease) = (node.store.clone(), Arc::new(lease.clone()));
    Ok(crate::upload::Calls { slots: slots(node, &lease.env, op, 1).await?, store, lease })
}

/// Where call `call_key` starts: its stored start in the lease, else fresh at link 0 of the lease's block.
pub(crate) fn start(lease: &Lease, call_key: Key) -> Start {
    let stored = lease.state.chains.iter().find(|s| s.call_key == call_key).cloned().map(Into::into);
    stored.unwrap_or(Start { call_key, block: lease.blocks.start, ..Default::default() })
}

/// How a chain call splits its input.
#[derive(Debug, PartialEq)]
pub(crate) enum Split {
    One,
    /// `by=` buckets on the column.
    By(String),
    /// Rank r of a `count=N` group (r, N).
    Rank(u32, u32),
}

/// The chain calls of a lease: their spec, call key and split.
pub(crate) fn calls(lease: &Lease, ir: &LeaseIr) -> Result<Vec<(ChainSpec, Key, Split)>> {
    let mut calls = vec![];
    for name in &ir.run {
        let (op, params, constants, by, value) = match (name, ir.graph.nodes.get(name)) {
            (Name::Value(v), Some(IrNode::Value { op, params, constants })) => {
                (op, params, constants, None, Some(v))
            }
            (_, Some(IrNode::Rows { op, params, constants, over: None, by, .. })) => {
                (op, params, constants, by.as_ref(), None)
            }
            _ => continue,
        };
        let head = |t: &str| lease.heads.iter().find(|h| h.0 == t);
        let (mut streams, mut others, mut keys) = (vec![], vec![], vec![]);
        for (param, p) in params {
            let Param::Stream { table, column, .. } = p else {
                others.push((param.clone(), p.clone()));
                continue;
            };
            let h = head(table.as_str())
                .ok_or_else(|| Error::Invalid(format!("the lease has no head of {table}")))?;
            keys.push(keys::stream_key(h.1, column.as_deref()));
            let (param, table, columns) = (param.clone(), table.clone(), column.iter().cloned().collect());
            streams.push(ChainStream { param, table, id: h.1, columns });
        }
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let args = crate::stamp::args(
            &others,
            &RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?,
            &[0],
        )?;
        let mut call_key = keys::cell_key(&op.op_key, &constants.0, &keys);
        let mut split = by.cloned().map_or(Split::One, Split::By);
        let lists = |w: &&WorkerDef| w.ops.iter().any(|l| l.op == op.name);
        let n = lease.env.workers.iter().filter(lists).map(|w| w.count).max().unwrap_or(1);
        if n > 1 && split == Split::One && !streams.is_empty() && value.is_none() {
            let (r, of) =
                lease.region.rank.ok_or_else(|| Error::Invalid("a count=N lease has no rank".into()))?;
            (call_key, split) = (keys::bucket_key(&keys::group_key(&call_key, of), r), Split::Rank(r, of));
        }
        let read_version =
            streams.first().and_then(|s| head(s.table.as_str())).and_then(|h| h.2).unwrap_or(0);
        let kind = match (&split, streams.is_empty()) {
            (Split::Rank(..), _) => ChainKind::Group,
            (_, true) => ChainKind::Source,
            (_, false) => ChainKind::Stream,
        };
        let (op, value, retries) = (op.clone(), value.cloned(), op.exec.retries);
        let spec = ChainSpec { op, kind, streams, args, read_version, value, retries };
        calls.push((spec, call_key, split));
    }
    Ok(calls)
}
