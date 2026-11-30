//! The drivers of a lease besides the Cell driver and the chain drivers (`calls`): a stored
//! view's and a writer's, and the worker slots of an op.

use crate::engine::{Driver, Event, InputSpec, Lease, Node, Sink};
use crate::spill::Spill;
use crate::view::{View, ViewDriver};
use crate::zset::df;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_logic::ir::{LeaseIr, Name};
use fg_model::ids::{Pos, TableId, pos_type};
use fg_model::record::{File, Recipe};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::StreamExt;
use futures::future::BoxFuture;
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
            let schema = match (rows, &ev.msg) {
                (Some(b), _) => Some(b.schema()),
                (None, Msg::Mark(Mark::End)) => Some(ids()),
                _ => None,
            };
            if let (None, Some(s)) = (&p.live[k].1, schema) {
                p.live[k].1 = Some(s);
            }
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
