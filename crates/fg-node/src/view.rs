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
use crate::engine::{Driver, Event, InputSpec, Sink};
use crate::join::{Joined, scans};
use crate::spill::{Keyed, Spill, consolidate, keys_of};
use crate::zset::{Linear, POS, WEIGHT, df, weighted, weights};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_array::{ArrayRef, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{Field, Schema, SchemaRef};
use fg_model::Result;
use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::wire::{Mark, Msg};
use futures::future::BoxFuture;
use futures::stream::StreamExt;
use lance::deps::datafusion::arrow::compute::cast;
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::BTreeMap;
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
    stored: SchemaRef,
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
        let mut view = View { ctx, stored, inputs, live: live.len(), shape, source: None };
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
        let rows = &match k < self.live {
            true => typed(rows, &self.inputs[k].1)?,
            false => conform(rows, &self.inputs[k].1)?,
        };
        match &mut self.shape {
            Shape::Linear(j) => j.apply(&self.ctx, k, rows, true).await,
            Shape::Set(agg) => agg.apply(&self.ctx, k, rows, self.source.as_deref()).await,
        }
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
    /// marks.
    pub(crate) async fn event(&mut self, k: usize, msg: Msg) -> Result<Vec<Msg>> {
        Ok(match msg {
            Msg::Rows { batch, file } => match self.rows(k, &batch).await? {
                Some(batch) => vec![Msg::Rows { batch, file }],
                None => vec![],
            },
            Msg::Mark(Mark::Advanced(pos)) => {
                self.advanced(k, &pos).await?;
                vec![Msg::Mark(Mark::Advanced(pos))]
            }
            Msg::Mark(mark) => vec![Msg::Mark(mark)],
            other => return Err(df(format!("{other:?} on a view's edge"))),
        })
    }
}

/// A view as an engine driver (contracts §5.3): it reads its live inputs' edges by table id,
/// streams its weighted rows and marks downstream at once, and stores its rows: +1 rows are written
/// as fragments of the view's table, and a −1 row voids the address its `_id` was written at
/// (`written`: `_id` → `(file, row)`, a spilling `Keyed` index, so memory stays bounded). Deletes
/// and updates reach a view as −1 rows that carry the old values (a bare void of positions names no
/// `_id`, so it fails).
pub(crate) struct ViewDriver {
    view: View,
    /// The table of each live input.
    tables: Vec<TableId>,
    written: Keyed,
    /// Whether the view's table has no rows yet and this run wrote none: it then commits an
    /// empty fragment, so the table has the view's columns.
    empty: bool,
}

impl ViewDriver {
    pub(crate) fn new(view: View, tables: Vec<TableId>, spill: &Spill, fresh: bool) -> ViewDriver {
        ViewDriver { view, tables, written: Keyed::new(spill, "written"), empty: fresh }
    }

    async fn on(&mut self, ev: Event, sink: &mut Sink) -> Result<()> {
        let k = self.tables.iter().position(|t| *t == ev.table).ok_or_else(|| df("an event of no input"))?;
        let msgs = match ev.msg {
            Msg::Rows { file, .. } => {
                sink.read(&[file]);
                self.view.event(k, ev.msg).await?
            }
            Msg::Void(ranges) if ranges.is_empty() => vec![],
            Msg::Void(_) => return Err(df("a void of a view's input must carry the old rows (−1 rows)")),
            msg => self.view.event(k, msg).await?,
        };
        for m in msgs {
            let m = match m {
                Msg::Rows { batch, file } => match self.store(&batch, sink).await? {
                    // The lease's readers of the view take its stored rows; followers the weighted.
                    Some((file, plus)) => {
                        sink.route(Msg::Rows { batch: crate::sink::addressed(file, &plus)?, file });
                        drop(sink.edge().send(Msg::Rows { batch, file }).await);
                        continue;
                    }
                    None => Msg::Rows { batch, file },
                },
                m => m,
            };
            sink.downstream(m).await;
        }
        Ok(())
    }

    /// Stores the view's weighted rows `out`: voids the −1 rows' addresses, then writes the +1 rows
    /// as one fragment, which it returns.
    async fn store(&mut self, out: &RecordBatch, sink: &mut Sink) -> Result<Option<(FileId, RecordBatch)>> {
        let out = consolidate(out)?;
        let w = weights(&out)?;
        let ids = out.column_by_name("_id").ok_or_else(|| df("a stored view must select _id"))?;
        let keys = keys_of(ids.as_ref())?;
        let gone: Vec<Option<Key>> = keys.iter().zip(&w).map(|(k, w)| k.filter(|_| *w < 0)).collect();
        let wanted = gone.iter().flatten().count();
        if wanted > 0 {
            let at = self.written.probe(&gone).await?.ok_or_else(|| df("a −1 row the view never wrote"))?;
            if at.num_rows() != wanted {
                return Err(df("a −1 row of an _id the view did not write in this lease"));
            }
            let (files, rows) =
                (at.column(1).as_primitive::<UInt64Type>(), at.column(2).as_primitive::<UInt32Type>());
            let mut by_file: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
            files
                .values()
                .iter()
                .zip(rows.values())
                .for_each(|(f, r)| by_file.entry(*f).or_default().push(*r));
            by_file.into_iter().for_each(|(f, offsets)| sink.void(FileId(f), offsets));
            self.written
                .insert(&keys_of(at.column(0).as_ref())?, &weighted(&at, &vec![-1; at.num_rows()])?)
                .await?;
        }
        let plus = filter_record_batch(&out, &w.iter().map(|w| *w > 0).collect::<Vec<_>>().into())?;
        if plus.num_rows() == 0 {
            return Ok(None);
        }
        let data: Vec<usize> =
            (0..plus.num_columns()).filter(|&i| plus.schema().field(i).name() != WEIGHT).collect();
        let stored = plus.project(&data)?;
        let file = sink.rows(&stored).await?;
        self.empty = false;
        let ids = plus.column_by_name("_id").expect("selected").clone();
        let n = plus.num_rows();
        let files: ArrayRef = Arc::new(UInt64Array::from(vec![file.0; n]));
        let rows: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..n as u32));
        let index = RecordBatch::try_from_iter([("_id", ids.clone()), ("file", files), ("row", rows)])?;
        self.written.insert(&keys_of(ids.as_ref())?, &index).await?;
        Ok(Some((file, stored)))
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
    fn finish<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if std::mem::take(&mut self.empty) {
                sink.rows(&RecordBatch::new_empty(self.view.stored.clone())).await?;
            }
            Ok(())
        })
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

/// Live rows with each all-null column (a computed column with no cell yet) at its declared type.
fn typed(rows: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let null = |f: &Arc<Field>| f.data_type() == &arrow_schema::DataType::Null;
    if !rows.schema().fields().iter().any(null) {
        return Ok(rows.clone());
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let to = schema.field_with_name(f.name()).ok().filter(|_| null(f));
        fields.push(to.map_or(f.clone(), |to| {
            Arc::new(f.as_ref().clone().with_data_type(to.data_type().clone()).with_nullable(true))
        }));
        columns.push(match to {
            Some(to) => cast(c, to.data_type())?,
            None => c.clone(),
        });
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
