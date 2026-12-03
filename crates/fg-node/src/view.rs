//! Streaming SQL views over Z-set deltas (core-model §5).

use crate::aggregate::{Aggregate, Source};
use crate::join::{Joined, scans};
use crate::spill::Spill;
use crate::zset::{Linear, POS, df, positions, typed, weighted, weights, without_addr};
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use fg_model::ids::{Pos, PosRange};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use futures::stream::StreamExt;
use lance::deps::datafusion::arrow::compute::{filter_record_batch, take_record_batch};
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::HashSet;
use std::sync::Arc;

pub(crate) const BUDGET: usize = 64 << 20;

enum Shape {
    Linear(Joined),
    Set(Box<Aggregate>),
    Batch(Vec<Vec<RecordBatch>>),
}

pub(crate) struct View {
    ctx: SessionContext,
    pub(crate) stored: SchemaRef,
    inputs: Vec<(String, SchemaRef)>,
    live: usize,
    shape: Shape,
    source: Option<Box<dyn Source>>,
    planned: (String, i64, Spill),
}

fn in_pos_order(rows: RecordBatch) -> Result<RecordBatch> {
    let pos = positions(&rows)?;
    if pos.windows(2).all(|w| w[0] <= w[1]) {
        return Ok(rows);
    }
    let mut order: Vec<u32> = (0..rows.num_rows() as u32).collect();
    order.sort_by_key(|&i| &pos[i as usize]);
    Ok(take_record_batch(&rows, &arrow_array::UInt32Array::from(order))?)
}

impl View {
    pub(crate) async fn new(
        ctx: SessionContext,
        sql: &str,
        live: Vec<(String, SchemaRef)>,
        block: i64,
        spill: &Spill,
    ) -> Result<View> {
        let live: Vec<_> = live.into_iter().map(|(n, s)| (n, without_addr(s))).collect();
        let given = spill.clone();
        let spill = &Spill { dir: format!("{}/v{block}", spill.dir), ..spill.clone() };
        let plan = Linear::plan(&ctx, sql, &live).await.map_err(df)?;
        let (mut inputs, mut fixed) = (live.clone(), vec![]);
        for t in scans(&plan) {
            if !inputs.iter().any(|i| i.0 == t) {
                let provider = ctx.table_provider(crate::zset::reference(&t)).await.map_err(df)?;
                inputs.push((t, without_addr(provider.schema())));
                fixed.push((inputs.len() - 1, provider));
            }
        }
        let plan = match fixed.is_empty() {
            true => plan,
            false => Linear::plan(&ctx, sql, &inputs).await.map_err(df)?,
        };
        for (k, provider) in &fixed {
            let named = crate::zset::reference(&inputs[*k].0);
            ctx.deregister_table(named.clone()).map_err(df)?;
            ctx.register_table(named, provider.clone()).map_err(df)?;
        }
        let driving =
            scans(&plan).into_iter().find_map(|t| live.iter().position(|l| l.0 == t)).unwrap_or_default();
        let mut fields: Vec<Arc<Field>> = plan.schema().as_arrow().fields().iter().cloned().collect();
        fields.retain(|f| !f.name().starts_with("__fg_") && f.name() != POS);
        fields.push(Arc::new(Field::new(POS, fg_model::ids::pos_type(), false)));
        let stored = Arc::new(Schema::new(fields));
        let class = fg_store::classify::classify(&plan);
        let is_fixed = |c: &fg_store::classify::ViewClass| {
            matches!(
                c,
                fg_store::classify::ViewClass::RowLocal { driving, .. }
                    if fixed.iter().any(|(k, _)| driving.contains(&inputs[*k].0))
            )
        };
        let fixed_driving = is_fixed(&class);
        let row_agg = crate::zset::aggregate(&plan).is_some_and(|a| {
            let inner = fg_store::classify::classify(&a.input);
            matches!(inner, fg_store::classify::ViewClass::RowLocal { .. }) && !is_fixed(&inner)
        });
        let shape = if row_agg && !fixed_driving {
            Shape::Set(Box::new(Aggregate::new(&ctx, plan, &inputs, (block, driving), spill)?))
        } else if matches!(class, fg_store::classify::ViewClass::SetBased { .. }) || fixed_driving {
            Shape::Batch(vec![vec![]; live.len()])
        } else {
            Shape::Linear(Joined::new(plan, &inputs, driving, spill)?)
        };
        let planned = (sql.to_string(), block, given);
        let mut view = View { ctx, stored, inputs, live: live.len(), shape, source: None, planned };
        if !matches!(view.shape, Shape::Batch(_)) {
            for (k, provider) in fixed {
                let mut rows =
                    view.ctx.read_table(provider).map_err(df)?.execute_stream().await.map_err(df)?;
                while let Some(b) = rows.next().await {
                    let ctx = view.ctx.clone();
                    let b = conform(&b.map_err(df)?, &view.inputs[k].1)?;
                    view.joined().load(&ctx, k, &b).await?;
                }
            }
        }
        Ok(view)
    }

    pub(crate) fn positions_of(&self, k: usize) -> Option<bool> {
        match &self.shape {
            Shape::Linear(j) => j.positions_of(k),
            Shape::Set(_) | Shape::Batch(_) => None,
        }
    }

    pub(crate) fn row_local(&self) -> bool {
        matches!(self.shape, Shape::Linear(_))
    }

    pub(crate) fn defer_agg(&mut self) {
        if matches!(self.shape, Shape::Set(_)) {
            self.shape = Shape::Batch(vec![vec![]; self.live]);
        }
    }

    pub(crate) fn void(&mut self, k: usize, ranges: &[PosRange]) -> Result<()> {
        let Shape::Batch(bufs) = &mut self.shape else { return Ok(()) };
        let Some(buf) = bufs.get_mut(k) else { return Ok(()) };
        for batch in buf.iter_mut() {
            let keep: Vec<bool> =
                positions(batch)?.iter().map(|p| !ranges.iter().any(|r| r.contains(p))).collect();
            if keep.iter().any(|&k| !k) {
                *batch = filter_record_batch(batch, &BooleanArray::from(keep))?;
            }
        }
        buf.retain(|b| b.num_rows() > 0);
        Ok(())
    }

    pub(crate) fn fixed_count(&self) -> usize {
        self.inputs.len().saturating_sub(self.live)
    }

    pub(crate) fn id_join(&self, driving: usize, lookup: usize) -> Option<&str> {
        match &self.shape {
            Shape::Linear(j) => j.id_join(driving, lookup),
            Shape::Set(_) | Shape::Batch(_) => None,
        }
    }

    fn joined(&mut self) -> &mut Joined {
        match &mut self.shape {
            Shape::Linear(j) => j,
            Shape::Set(a) => a.prefix(),
            Shape::Batch(_) => unreachable!("batch view has no join state"),
        }
    }

    #[allow(dead_code)] // N-cell's follow feed calls it (requests/N-cell.md)
    pub(crate) fn source(&mut self, source: Box<dyn Source>) {
        self.source = Some(source);
    }

    #[allow(dead_code)] // N-cell's follow feed calls it (requests/N-cell.md)
    pub(crate) fn input(&self, name: &str) -> Option<usize> {
        self.inputs.iter().position(|i| i.0 == name)
    }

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
            Shape::Batch(bufs) => {
                let keep: Vec<usize> = (0..rows.num_columns())
                    .filter(|&i| rows.schema().field(i).name() != crate::zset::WEIGHT)
                    .collect();
                let w = weights(rows)?;
                let gone: Vec<PosRange> = positions(rows)?
                    .into_iter()
                    .zip(&w)
                    .filter(|(_, w)| **w < 0)
                    .map(|(p, _)| PosRange { hi: p.successor(), lo: p })
                    .collect();
                let pos = filter_record_batch(
                    &rows.project(&keep)?,
                    &BooleanArray::from_iter(w.iter().map(|w| Some(*w > 0))),
                )?;
                if pos.num_rows() > 0 {
                    bufs[k].push(pos);
                }
                if !gone.is_empty() {
                    self.void(k, &gone)?;
                }
                Ok(None)
            }
        }
    }

    pub(crate) async fn finish(
        &mut self,
    ) -> Result<Option<futures::stream::BoxStream<'static, Result<RecordBatch>>>> {
        let bufs = match &mut self.shape {
            Shape::Linear(_) => return Ok(None),
            Shape::Set(agg) => {
                let batches = agg.finish(&self.ctx).await?;
                return Ok(
                    (!batches.is_empty()).then(|| futures::stream::iter(batches.into_iter().map(Ok)).boxed())
                );
            }
            Shape::Batch(bufs) => std::mem::take(bufs),
        };
        for (k, batches) in bufs.into_iter().enumerate() {
            let (name, schema) = (&self.inputs[k].0, &self.inputs[k].1);
            let cols: Vec<usize> = (0..schema.fields().len())
                .filter(|&i| schema.field(i).name() != crate::zset::WEIGHT)
                .collect();
            let clean = Arc::new(Schema::new(
                cols.iter()
                    .map(|&i| Arc::new(schema.field(i).as_ref().clone().with_nullable(true)))
                    .collect::<Vec<_>>(),
            ));
            let parts = batches
                .into_iter()
                .map(|b| {
                    let cols = clean
                        .fields()
                        .iter()
                        .map(|f| {
                            let c = b
                                .column_by_name(f.name())
                                .ok_or_else(|| df(format!("missing {}", f.name())))?;
                            Ok(lance::deps::datafusion::arrow::compute::cast(c, f.data_type())?)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Ok(RecordBatch::try_new(clean.clone(), cols)?)
                })
                .collect::<Result<Vec<_>>>()?;
            let mem =
                lance::deps::datafusion::datasource::MemTable::try_new(clean, vec![parts]).map_err(df)?;
            let named = crate::zset::reference(name);
            let _ = self.ctx.deregister_table(named.clone());
            self.ctx.register_table(named, Arc::new(mem)).map_err(df)?;
        }
        Ok(Some(crate::finite::whole(&self.ctx, &self.planned.0, self.planned.1).await?))
    }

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
                    return Err(Error::Gone(format!(
                        "view input column {name} widens from {was} to {ty}: relet from the store"
                    )));
                }
                let tag = if f.metadata().is_empty() { new.metadata() } else { f.metadata() }.clone();
                *f = Arc::new(f.as_ref().clone().with_data_type(ty).with_metadata(tag));
            }
        }
        let new = rows
            .fields()
            .iter()
            .filter(|f| !f.name().starts_with('_') && had.field_with_name(f.name()).is_err());
        if self.row_local() && self.live == 1 {
            fields.extend(new.map(|f| Arc::new(f.as_ref().clone().with_nullable(true))));
            for f in fields.iter_mut().filter(|f| !f.is_nullable() && rows.field_with_name(f.name()).is_err())
            {
                *f = Arc::new(f.as_ref().clone().with_nullable(true));
            }
        }
        if fields.len() == had.fields().len() && fields.iter().zip(had.fields()).all(|(a, b)| a == b) {
            return Ok(());
        }
        let live = vec![(
            self.inputs[k].0.clone(),
            Arc::new(Schema::new_with_metadata(fields, had.metadata().clone())) as SchemaRef,
        )];
        let ((sql, block, spill), source) = (self.planned.clone(), self.source.take());
        *self = View::new(self.ctx.clone(), &sql, live, block, &spill).await?;
        (self.source = source, Ok(())).1
    }

    pub(crate) async fn advanced(&mut self, k: usize, pos: &Pos) -> Result<()> {
        if !matches!(self.shape, Shape::Batch(_)) {
            self.joined().advanced(k, pos).await?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn held(&mut self, k: usize) -> usize {
        self.joined().held(k)
    }

    #[cfg(test)]
    pub(crate) fn bound(&mut self) -> usize {
        self.joined().bound()
    }

    #[cfg(test)]
    pub(crate) fn runs(&mut self) -> usize {
        self.joined().runs()
    }

    pub(crate) async fn event(&mut self, k: usize, msg: Msg) -> Result<Vec<Msg>> {
        Ok(match msg {
            Msg::Rows { batch, file } => {
                let as_msg = |batch| Msg::Rows { batch, file };
                let split = if self.positions_of(k) == Some(false) { retracted(&batch)? } else { None };
                let Some((minus, plus)) = split else {
                    return Ok(self.rows(k, &batch).await?.map(as_msg).into_iter().collect());
                };
                let out = self.rows(k, &minus).await?;
                let kept: HashSet<Pos> =
                    out.as_ref().map(positions).transpose()?.unwrap_or_default().into_iter().collect();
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

fn retracted(batch: &RecordBatch) -> Result<Option<(RecordBatch, RecordBatch)>> {
    let w = weights(batch)?;
    if w.iter().all(|w| *w > 0) {
        return Ok(None);
    }
    let side = |plus: bool| BooleanArray::from_iter(w.iter().map(|w| Some((*w > 0) == plus)));
    Ok(Some((filter_record_batch(batch, &side(false))?, filter_record_batch(batch, &side(true))?)))
}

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

#[cfg(test)]
#[path = "tests/view.rs"]
mod tests;
