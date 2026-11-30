//! Views on nodes (core-model §5, "Set-based views"). One `View` runs one view's SQL over its
//! inputs' Z-set deltas and gives back the view's weighted rows at once, without waiting for a
//! commit (`zset`). Every table the SQL reads is an input: live inputs send edge chunks, and the
//! other tables (fixed sides) are read once into their join state, then send only their edits.
//!
//! - **Row-local** (filter, project, `UNION ALL`, joins): the plan runs per delta over the delta and
//!   the rows its joins find (`join::Joined`). Output rows take the driving row's `_pos`; arm `k`
//!   of a `UNION ALL` takes `_pos ++ [k]`.
//! - **Set-based** (GROUP BY, DISTINCT): the aggregate's input is row-local, then per-group state
//!   sends upserts as −old/+new (`aggregate`).
//!
//! A void of a row-local view's input is resolved to the view's own rows by position (`resolve`).

#![allow(dead_code)] // until N-cell's `engine::build` runs `View` as a `Driver`

use crate::aggregate::{Aggregate, Source};
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::join::{Joined, scans};
use crate::spill::Spill;
use crate::zset::{Linear, df, weighted, weights};
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use fg_model::Result;
use fg_model::ids::{Pos, PosRange, TableId};
use fg_model::wire::{Mark, Msg};
use futures::future::BoxFuture;
use futures::stream::StreamExt;
use lance::deps::datafusion::arrow::compute::cast;
use lance::deps::datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Bytes of join and group state a view holds in memory before it spills.
pub(crate) const BUDGET: usize = 64 << 20;

enum Shape {
    Linear(Joined),
    Set(Box<Aggregate>),
}

pub(crate) struct View {
    ctx: SessionContext,
    /// Live inputs, then fixed tables.
    inputs: Vec<(String, SchemaRef)>,
    live: usize,
    shape: Shape,
    source: Option<Box<dyn Source>>,
}

impl View {
    /// Plans `sql` over `live` inputs (table name, edge schema). The other tables `ctx` holds are
    /// fixed sides, read once here. Group rows of a set-based view sit at `[block, i]`.
    pub(crate) async fn new(
        ctx: SessionContext,
        sql: &str,
        live: Vec<(String, SchemaRef)>,
        block: i64,
        spill: &Spill,
    ) -> Result<View> {
        let spill = &Spill { dir: format!("{}/v{block}", spill.dir), ..spill.clone() };
        let plan = Linear::plan(&ctx, sql, &live).await?;
        let (mut inputs, mut fixed) = (live.clone(), vec![]);
        for t in scans(&plan) {
            if !inputs.iter().any(|i| i.0 == t) {
                let provider = ctx.table_provider(t.as_str()).await.map_err(df)?;
                inputs.push((t, provider.schema()));
                fixed.push((inputs.len() - 1, provider));
            }
        }
        let plan = match fixed.is_empty() {
            true => plan,
            false => Linear::plan(&ctx, sql, &inputs).await?,
        };
        let shape = match crate::zset::aggregate(&plan).is_some() {
            true => Shape::Set(Box::new(Aggregate::new(&ctx, plan, &inputs, block, spill)?)),
            false => Shape::Linear(Joined::new(plan, &inputs, 0, spill)?),
        };
        let mut view = View { ctx, inputs, live: live.len(), shape, source: None };
        if let Some(k) = view.joined().changing().into_iter().find(|k| *k < live.len()) {
            return Err(df(format!("a join keeps unmatched rows while live {} changes", view.inputs[k].0)));
        }
        for (k, provider) in fixed {
            let mut rows = view.ctx.read_table(provider).map_err(df)?.execute_stream().await.map_err(df)?;
            while let Some(b) = rows.next().await {
                let ctx = view.ctx.clone();
                let b = conform(&b.map_err(df)?, &view.inputs[k].1)?;
                view.joined().load(&ctx, k, &b).await?;
            }
        }
        Ok(view)
    }

    fn joined(&mut self) -> &mut Joined {
        match &mut self.shape {
            Shape::Linear(j) => j,
            Shape::Set(a) => a.prefix(),
        }
    }

    /// Where a set-based view reads its first input's current rows for recomputes.
    pub(crate) fn source(&mut self, source: Box<dyn Source>) {
        self.source = Some(source);
    }

    /// The input reading table `name`.
    pub(crate) fn input(&self, name: &str) -> Option<usize> {
        self.inputs.iter().position(|i| i.0 == name)
    }

    /// The view's weighted rows for a delta of input `k`: edge rows of a live input, edits of a
    /// fixed one.
    pub(crate) async fn rows(&mut self, k: usize, rows: &RecordBatch) -> Result<Option<RecordBatch>> {
        let conformed;
        let rows = match k < self.live {
            true => rows,
            false => {
                conformed = conform(rows, &self.inputs[k].1)?;
                &conformed
            }
        };
        match &mut self.shape {
            Shape::Linear(j) => j.apply(&self.ctx, k, rows, true).await,
            Shape::Set(agg) => agg.apply(&self.ctx, k, rows, self.source.as_deref()).await,
        }
    }

    /// Input `k` has sent every row below `pos`.
    pub(crate) fn advanced(&mut self, k: usize, pos: &Pos) -> Result<()> {
        self.joined().advanced(k, pos)
    }

    /// Rows of input `k` held in memory for joins.
    pub(crate) fn held(&mut self, k: usize) -> usize {
        self.joined().held(k)
    }

    /// Rows the plan ran over at the last delta.
    pub(crate) fn bound(&mut self) -> usize {
        self.joined().bound()
    }

    /// Runs of join state spilled.
    pub(crate) fn runs(&mut self) -> usize {
        self.joined().runs()
    }

    /// One edge event of input `k`, as the messages the view sends on: its rows (weighted) and
    /// marks. Voids of a row-local view's input are resolved by the caller (`resolve`).
    pub(crate) async fn event(&mut self, k: usize, msg: Msg) -> Result<Vec<Msg>> {
        Ok(match msg {
            Msg::Rows { batch, file } => match self.rows(k, &batch).await? {
                Some(batch) => vec![Msg::Rows { batch, file }],
                None => vec![],
            },
            Msg::Mark(Mark::Advanced(pos)) => {
                self.advanced(k, &pos)?;
                vec![Msg::Mark(Mark::Advanced(pos))]
            }
            Msg::Mark(mark) => vec![Msg::Mark(mark)],
            other => return Err(df(format!("{other:?} on a view's edge"))),
        })
    }
}

/// A view as an engine driver (contracts §5.3): it reads its live inputs' edges by table id and
/// streams its weighted rows and marks downstream at once. It writes nothing: a stored view's rows
/// are not written yet. A void of a filter or projection's input voids the same positions of the
/// view (rows inherit their driving row's `_pos`); other voids need the old rows' values, which
/// edges do not carry yet, and fail.
pub(crate) struct ViewDriver {
    pub view: View,
    /// The table of each live input.
    pub tables: Vec<TableId>,
}

impl ViewDriver {
    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        let k = self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
        let msgs = match ev.msg {
            Msg::Rows { file, .. } => {
                sink.read(&[file]);
                self.view.event(k, ev.msg).await?
            }
            Msg::Void(ranges) => match &self.view.shape {
                Shape::Linear(j) if j.plain() => vec![Msg::Void(ranges)],
                _ => {
                    return Err(df("a void of a view with joins, arms or groups needs the old rows' values"));
                }
            },
            msg => self.view.event(k, msg).await?,
        };
        for m in msgs {
            sink.downstream(m).await;
        }
        Ok(())
    }
}

impl Driver for ViewDriver {
    fn inputs(&self) -> Vec<InputSpec> {
        self.tables.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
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

/// An edit delta of a fixed table as the table's rows were loaded: its columns, in order and cast to
/// their types, then the weights.
fn conform(delta: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let column = |f: &Arc<Field>| {
        let c = delta.column_by_name(f.name()).ok_or_else(|| df(format!("an edit without {}", f.name())))?;
        Ok(cast(c, f.data_type())?)
    };
    let columns = schema.fields().iter().map(column).collect::<Result<Vec<_>>>()?;
    let fields: Vec<Arc<Field>> =
        schema.fields().iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))).collect();
    weighted(&RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?, &weights(delta)?)
}

/// The addresses of a row-local view's rows that a void of input positions `ranges` removes:
/// rows at `P` (no `UNION ALL`), or at `P ++ [arm]` for the void of arm `arm`'s input, `P` in `ranges`.
pub(crate) fn resolve(ranges: &[PosRange], arm: Option<i64>, rows: &[(Pos, u64)]) -> Vec<u64> {
    let input = |p: &Pos| match arm {
        None => Some(p.clone()),
        Some(k) => (p.0.last() == Some(&k)).then(|| Pos(p.0[..p.0.len() - 1].to_vec())),
    };
    let hit = |p: &Pos| input(p).is_some_and(|q| ranges.iter().any(|r| r.contains(&q)));
    rows.iter().filter(|(p, _)| hit(p)).map(|r| r.1).collect()
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
