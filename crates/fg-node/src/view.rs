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
//! Deletes and updates reach a view as −1 rows; `ViewDriver` stores the view's rows by `_id`.

use crate::aggregate::{Aggregate, Source};
use crate::join::{Joined, scans};
use crate::spill::Spill;
use crate::zset::{Linear, POS, df, positions, weighted, weights};
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use fg_model::ids::{Pos, PosRange};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use futures::stream::StreamExt;
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::HashSet;
use std::sync::Arc;

/// Bytes of join and group state a view holds in memory before it spills.
pub(crate) const BUDGET: usize = 64 << 20;

enum Shape {
    Linear(Joined),
    Set(Box<Aggregate>),
}

pub(crate) struct View {
    ctx: SessionContext,
    /// The stored rows' schema: the SQL's columns, then `_pos`.
    pub(crate) stored: SchemaRef,
    /// Live inputs, then fixed tables.
    inputs: Vec<(String, SchemaRef)>,
    live: usize,
    shape: Shape,
    source: Option<Box<dyn Source>>,
    /// What `new` planned from, to plan again over a widened input (`widen`).
    planned: (String, i64, Spill),
}

/// `rows` in `_pos` order, as a stored fragment keeps them: a join's delta finds the rows that give
/// the positions in its own order.
fn in_pos_order(rows: RecordBatch) -> Result<RecordBatch> {
    let pos = crate::zset::positions(&rows)?;
    let mut order: Vec<u32> = (0..rows.num_rows() as u32).collect();
    order.sort_by_key(|&i| &pos[i as usize]);
    Ok(lance::deps::datafusion::arrow::compute::take_record_batch(
        &rows,
        &arrow_array::UInt32Array::from(order),
    )?)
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
        let given = spill.clone();
        let spill = &Spill { dir: format!("{}/v{block}", spill.dir), ..spill.clone() };
        let plan = Linear::plan(&ctx, sql, &live).await.map_err(df)?;
        let (mut inputs, mut fixed) = (live.clone(), vec![]);
        for t in scans(&plan) {
            if !inputs.iter().any(|i| i.0 == t) {
                let provider = ctx.table_provider(crate::zset::reference(&t)).await.map_err(df)?;
                inputs.push((t, provider.schema()));
                fixed.push((inputs.len() - 1, provider));
            }
        }
        let plan = match fixed.is_empty() {
            true => plan,
            false => Linear::plan(&ctx, sql, &inputs).await.map_err(df)?,
        };
        // Planning stood empty tables in for the fixed sides; a view run whole reads the real ones.
        for (k, provider) in &fixed {
            let named = crate::zset::reference(&inputs[*k].0);
            ctx.deregister_table(named.clone()).map_err(df)?;
            ctx.register_table(named, provider.clone()).map_err(df)?;
        }
        // Output rows take the `_pos` of the first live table the SQL reads.
        let first = scans(&plan).into_iter().find_map(|t| live.iter().position(|l| l.0 == t));
        let driving = first.unwrap_or_default();
        let mut fields: Vec<Arc<Field>> = plan.schema().as_arrow().fields().iter().cloned().collect();
        fields.retain(|f| !f.name().starts_with("__fg_") && f.name() != POS);
        fields.push(Arc::new(Field::new(POS, fg_model::ids::pos_type(), false)));
        let stored = Arc::new(Schema::new(fields));
        let shape = match crate::zset::aggregate(&plan).is_some() {
            true => Shape::Set(Box::new(Aggregate::new(&ctx, plan, &inputs, (block, driving), spill)?)),
            false => Shape::Linear(Joined::new(plan, &inputs, driving, spill)?),
        };
        let planned = (sql.to_string(), block, given);
        let mut view = View { ctx, stored, inputs, live: live.len(), shape, source: None, planned };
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

    /// Whether the view is row-local (no GROUP BY or DISTINCT).
    /// Whether a row-local view's rows take input `k`'s `_pos` (`Some`), and then whether arm `j` of
    /// a `UNION ALL` takes `_pos ++ [j]`.
    pub(crate) fn positions_of(&self, k: usize) -> Option<bool> {
        match &self.shape {
            Shape::Linear(j) => j.positions_of(k),
            Shape::Set(_) => None,
        }
    }

    pub(crate) fn row_local(&self) -> bool {
        matches!(self.shape, Shape::Linear(_))
    }

    fn joined(&mut self) -> &mut Joined {
        match &mut self.shape {
            Shape::Linear(j) => j,
            Shape::Set(a) => a.prefix(),
        }
    }

    #[allow(dead_code)] // N-cell's follow feed calls it (requests/N-cell.md)
    /// Where a set-based view reads its first input's current rows for recomputes.
    pub(crate) fn source(&mut self, source: Box<dyn Source>) {
        self.source = Some(source);
    }

    #[allow(dead_code)] // N-cell's follow feed calls it (requests/N-cell.md)
    /// The input reading table `name`.
    pub(crate) fn input(&self, name: &str) -> Option<usize> {
        self.inputs.iter().position(|i| i.0 == name)
    }

    /// The view's weighted rows for a delta of input `k`: edge rows of a live input, edits of a
    /// fixed one.
    pub(crate) async fn rows(&mut self, k: usize, rows: &RecordBatch) -> Result<Option<RecordBatch>> {
        if k < self.live {
            self.widen(k, &rows.schema()).await?;
        }
        let rows = &match k < self.live {
            true => typed(rows, &self.inputs[k].1)?,
            false => conform(rows, &self.inputs[k].1)?,
        };
        match &mut self.shape {
            Shape::Linear(j) => j.apply(&self.ctx, k, rows, true).await?.map(in_pos_order).transpose(),
            Shape::Set(agg) => agg.apply(&self.ctx, k, rows, self.source.as_deref()).await,
        }
    }

    /// Plans the view again when live input `k`'s `rows` widen its types (ints, then floats: the
    /// store widens the rows already written on commit). A row-local view over one live input holds
    /// none of its rows, so nothing else changes; a view holding rows in the old type is relet (`Gone`).
    async fn widen(&mut self, k: usize, rows: &SchemaRef) -> Result<()> {
        let had = self.inputs[k].1.clone();
        let mut fields: Vec<Arc<Field>> = had.fields().iter().cloned().collect();
        for f in fields.iter_mut() {
            let Some(new) = rows.field_with_name(f.name()).ok().filter(|_| !f.name().starts_with('_')) else {
                continue;
            };
            let ty = fg_store::schema::widen(f.name(), f.data_type(), new.data_type())?;
            if ty != *f.data_type() {
                if !self.row_local() || self.live > 1 {
                    let (name, was) = (f.name(), f.data_type());
                    let why =
                        format!("view input column {name} widens from {was} to {ty}: relet from the store");
                    return Err(Error::Gone(why)); // it reads its inputs again in the wider type
                }
                let tag = if f.metadata().is_empty() { new.metadata() } else { f.metadata() }.clone();
                *f = Arc::new(f.as_ref().clone().with_data_type(ty).with_metadata(tag));
            }
        }
        // A column a later record type brings (one generator's yields): only a row-local view over one
        // live input plans again with it; another view does not see it.
        let new = rows
            .fields()
            .iter()
            .filter(|f| !f.name().starts_with('_') && had.field_with_name(f.name()).is_err());
        if self.row_local() && self.live == 1 {
            fields.extend(new.map(|f| Arc::new(f.as_ref().clone().with_nullable(true))));
            for f in fields.iter_mut().filter(|f| !f.is_nullable() && rows.field_with_name(f.name()).is_err())
            {
                *f = Arc::new(f.as_ref().clone().with_nullable(true)); // a lacking column reads as nulls
            }
        }
        if fields.len() == had.fields().len() && fields.iter().zip(had.fields()).all(|(a, b)| a == b) {
            return Ok(());
        }
        let live = vec![(
            self.inputs[k].0.clone(),
            Arc::new(Schema::new_with_metadata(fields, had.metadata().clone())) as SchemaRef,
        )];
        let (sql, block, spill) = self.planned.clone();
        let source = self.source.take();
        *self = View::new(self.ctx.clone(), &sql, live, block, &spill).await?;
        self.source = source;
        Ok(())
    }

    /// Input `k` has sent every row below `pos`.
    pub(crate) async fn advanced(&mut self, k: usize, pos: &Pos) -> Result<()> {
        self.joined().advanced(k, pos).await
    }

    #[cfg(test)]
    /// Rows of input `k` held in memory for joins.
    pub(crate) fn held(&mut self, k: usize) -> usize {
        self.joined().held(k)
    }

    #[cfg(test)]
    /// Rows the plan ran over at the last delta.
    pub(crate) fn bound(&mut self) -> usize {
        self.joined().bound()
    }

    #[cfg(test)]
    /// Runs of join state spilled.
    pub(crate) fn runs(&mut self) -> usize {
        self.joined().runs()
    }

    /// One edge event of input `k`, as the messages the view sends on: its rows (weighted) and
    /// marks. A view whose rows take input `k`'s `_pos` (no `UNION ALL`) takes its −1 rows, then
    /// voids the positions of those its SQL dropped (for `ViewDriver` alone), then its +1 rows: a −1
    /// row may lack cells this job computed (`merge::Watch` reads it at the lease's files).
    pub(crate) async fn event(&mut self, k: usize, msg: Msg) -> Result<Vec<Msg>> {
        Ok(match msg {
            Msg::Rows { batch, file } => {
                let as_msg = |batch| Msg::Rows { batch, file };
                let split = if self.positions_of(k) == Some(false) { retracted(&batch)? } else { None };
                let Some((minus, plus)) = split else {
                    return Ok(self.rows(k, &batch).await?.map(as_msg).into_iter().collect());
                };
                let out = self.rows(k, &minus).await?;
                let kept = out.as_ref().map(positions).transpose()?.unwrap_or_default();
                let kept: HashSet<Pos> = kept.into_iter().collect();
                let dropped = positions(&minus)?.into_iter().filter(|p| !kept.contains(p));
                let gone: Vec<PosRange> = dropped.map(|p| PosRange { hi: p.successor(), lo: p }).collect();
                let mut out: Vec<Msg> = out.map(as_msg).into_iter().collect();
                if !gone.is_empty() {
                    out.push(Msg::Void(gone));
                }
                if plus.num_rows() > 0 {
                    out.extend(self.rows(k, &plus).await?.map(as_msg));
                }
                out
            }
            Msg::Mark(Mark::Advanced(pos)) => {
                self.advanced(k, &pos).await?;
                vec![Msg::Mark(Mark::Advanced(pos))]
            }
            Msg::Mark(mark) => vec![Msg::Mark(mark)],
            other => return Err(df(format!("{other:?} on a view's edge"))),
        })
    }
}

/// `batch`'s −1 rows and its +1 rows; `None` when it has no −1 row.
fn retracted(batch: &RecordBatch) -> Result<Option<(RecordBatch, RecordBatch)>> {
    let w = weights(batch)?;
    if w.iter().all(|w| *w > 0) {
        return Ok(None);
    }
    let side = |plus: bool| BooleanArray::from_iter(w.iter().map(|w| Some((*w > 0) == plus)));
    Ok(Some((filter_record_batch(batch, &side(false))?, filter_record_batch(batch, &side(true))?)))
}

/// An edit delta of a fixed table as the table's rows were loaded: its columns, in order and cast to
/// their types, then the weights.
fn conform(delta: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let column = |f: &Arc<Field>| {
        let c = delta.column_by_name(f.name()).ok_or_else(|| df(format!("an edit without {}", f.name())))?;
        fg_store::schema::cast(f.name(), c, f.data_type())
    };
    let columns = schema.fields().iter().map(column).collect::<Result<Vec<_>>>()?;
    let fields: Vec<Arc<Field>> =
        schema.fields().iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))).collect();
    weighted(&RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?, &weights(delta)?)
}

/// Live rows with each all-null column (a computed column with no cell yet) at its declared type,
/// and an input column they lack (another record type's) as nulls.
fn typed(rows: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let null = |f: &Arc<Field>| crate::feed::live::untyped(f.data_type());
    let lacks = |f: &&Arc<Field>| rows.column_by_name(f.name()).is_none();
    if !rows.schema().fields().iter().any(null) && !schema.fields().iter().any(|f| lacks(&f)) {
        return Ok(rows.clone());
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for f in schema.fields().iter().filter(lacks) {
        fields.push(Arc::new(f.as_ref().clone().with_nullable(true)));
        columns.push(arrow_array::new_null_array(f.data_type(), rows.num_rows()));
    }
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let to = schema.field_with_name(f.name()).ok().filter(|_| null(f));
        fields.push(to.map_or(f.clone(), |to| {
            Arc::new(f.as_ref().clone().with_data_type(to.data_type().clone()).with_nullable(true))
        }));
        columns.push(match to {
            Some(to) => fg_store::schema::cast(f.name(), c, to.data_type())?,
            None => c.clone(),
        });
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
