//! Incremental set-based view aggregates with per-group state and spilling (core-model §5).

use crate::groups::{Acc, Cold, Group, new_acc, pick};
use crate::join::Joined;
use crate::spill::Spill;
use crate::zset::{Chunk, Linear, POS, df, swap_aggregate, weighted};
use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::{DFSchemaRef, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, lit};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::{AggregateFunctionExpr, LoweredAggregateBuilder};
use datafusion::prelude::SessionContext;
use fg_model::Result;
use fg_model::ids::{Pos, pos_type};
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion;
use std::collections::HashMap;
use std::sync::Arc;

const GROUPS: &str = "__fg_groups";
const GROUP: usize = 256;

pub(crate) trait Source: Send + Sync {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>>;
}

pub(crate) struct Aggregate {
    prefix: Joined,
    input: DFSchemaRef,
    groups: Vec<Arc<dyn PhysicalExpr>>,
    keyed: usize,
    aggs: Vec<Arc<AggregateFunctionExpr>>,
    rows: RowConverter,
    state: HashMap<OwnedRow, Group>,
    cold: Cold,
    cap: usize,
    out: SchemaRef,
    suffix: Linear,
    block: i64,
    next: i64,
    driving: usize,
    pub(crate) defer: bool,
}

impl Aggregate {
    pub(crate) fn new(
        ctx: &SessionContext,
        plan: LogicalPlan,
        inputs: &[(String, SchemaRef)],
        (block, driving): (i64, usize),
        spill: &Spill,
    ) -> Result<Aggregate> {
        let a = crate::zset::aggregate(&plan).ok_or_else(|| df("no aggregate"))?.clone();
        let (input, mut group_exprs) = (a.input.schema().clone(), a.group_expr.clone());
        let keyed = group_exprs.len();
        if keyed == 0 {
            group_exprs.push(lit(0i8));
        }
        let groups: Vec<_> = group_exprs
            .into_iter()
            .map(|e| ctx.create_physical_expr(e, &input).map_err(df))
            .collect::<Result<_>>()?;
        let (props, planning) = (ExecutionProps::new(), PhysicalPlanningContext::default());
        let mut aggs = vec![];
        for e in &a.aggr_expr {
            let lowered = LoweredAggregateBuilder::new(e, &input, input.as_arrow(), &props, &planning)
                .build()
                .map_err(df)?;
            if lowered.filter.is_some() {
                return Err(df("FILTER on an aggregate of a set-based view"));
            }
            aggs.push(lowered.aggregate);
        }
        let types = groups
            .iter()
            .map(|g| g.data_type(input.as_arrow()).map(SortField::new))
            .collect::<std::result::Result<_, _>>();
        let rows = RowConverter::new(types.map_err(df)?)?;
        let mut fields: Vec<Field> = a
            .schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| f.as_ref().clone().with_name(format!("c{i}")))
            .collect();
        fields.push(Field::new(POS, pos_type(), false));
        let out = Arc::new(Schema::new(fields));
        let suffix = Linear::new(
            swap_aggregate(plan.clone(), &a, GROUPS, &out)?,
            &[(GROUPS.to_owned(), out.clone())],
        )?;
        let prefix = Joined::new(Arc::unwrap_or_clone(a.input), inputs, driving, spill)?;
        let (state, cold, cap, next) = (HashMap::new(), Cold::new(spill), spill.budget / GROUP, 0);
        Ok(Aggregate {
            prefix,
            input,
            groups,
            keyed,
            aggs,
            rows,
            state,
            cold,
            cap,
            out,
            suffix,
            block,
            next,
            driving,
            defer: false,
        })
    }

    pub(crate) fn prefix(&mut self) -> &mut Joined {
        &mut self.prefix
    }

    pub(crate) async fn apply(
        &mut self,
        ctx: &SessionContext,
        k: usize,
        delta: &RecordBatch,
        source: Option<&dyn Source>,
    ) -> Result<Option<RecordBatch>> {
        let Some(b) = self.prefix.apply(ctx, k, delta, true).await? else { return Ok(None) };
        let (w, (keys, rows)) = (crate::zset::weights(&b)?, self.keys(&b)?);
        let mut touched: Vec<OwnedRow> = vec![];
        let mut split: HashMap<_, (Vec<u32>, Vec<u32>)> = HashMap::new();
        for (i, row) in rows.into_iter().enumerate() {
            let entry = split.entry(row.clone()).or_insert_with(|| (touched.push(row), Default::default()).1);
            if w[i] > 0 { entry.0.push(i as u32) } else { entry.1.push(i as u32) }
        }
        let args: Vec<Vec<ArrayRef>> = self.args(&b)?;
        let away: Vec<&OwnedRow> = touched.iter().filter(|r| !self.state.contains_key(*r)).collect();
        if !away.is_empty() {
            self.state.extend(self.cold.take(&away, &self.rows.parser(), &self.aggs).await?);
        }
        for row in &touched {
            let (plus, minus) = &split[row];
            if !self.state.contains_key(row) {
                let first = plus.first().or(minus.first()).copied().unwrap_or_default() as usize;
                let key = keys
                    .iter()
                    .map(|k| ScalarValue::try_from_array(k, first))
                    .collect::<std::result::Result<_, _>>();
                let accs = self.aggs.iter().map(new_acc).collect::<Result<_>>()?;
                let (i, last) = (self.next, None);
                self.next += 1;
                self.state.insert(row.clone(), Group { key: key.map_err(df)?, i, n: 0, accs, last });
            }
            let g = self.state.get_mut(row).expect("inserted above");
            g.n += plus.len() as i64 - minus.len() as i64;
            let (plus, minus) = (UInt32Array::from(plus.clone()), UInt32Array::from(minus.clone()));
            for (acc, args) in g.accs.iter_mut().zip(&args) {
                acc.apply(&pick(args, &plus)?, &pick(args, &minus)?)?;
            }
        }
        let stale: Vec<OwnedRow> =
            touched.iter().filter(|r| self.state[*r].accs.iter().any(Acc::stale)).cloned().collect();
        if !stale.is_empty() {
            self.recompute(ctx, &stale, source.ok_or_else(|| df("a recompute needs the input's rows"))?)
                .await?;
        }
        if self.defer {
            for row in &touched {
                if self.state.get(row).is_some_and(|g| g.n <= 0) {
                    self.state.remove(row);
                }
            }
            if self.state.len() > self.cap {
                self.cold.put(self.state.drain().collect(), self.keyed).await?;
            }
            return Ok(None);
        }
        let out = self.emit(ctx, &touched).await?;
        if self.state.len() > self.cap {
            self.cold.put(self.state.drain().collect(), self.keyed).await?;
        }
        Ok(out)
    }

    pub(crate) async fn finish(&mut self, ctx: &SessionContext) -> Result<Vec<RecordBatch>> {
        if !self.defer {
            return Ok(vec![]);
        }
        let mut out = vec![];
        if !self.state.is_empty() {
            let mut touched: Vec<OwnedRow> = self.state.keys().cloned().collect();
            touched.sort_by_key(|r| self.state[r].i);
            if let Some(b) = self.emit(ctx, &touched).await? {
                out.push(b);
            }
            self.state.clear();
        }
        let keys = self.cold.keys().await?;
        for chunk in keys.chunks(4096) {
            let groups = self.cold.drain(chunk, &self.rows.parser(), &self.aggs).await?;
            if groups.is_empty() {
                continue;
            }
            let mut touched: Vec<OwnedRow> = groups.iter().map(|(r, _)| r.clone()).collect();
            self.state.extend(groups);
            touched.sort_by_key(|r| self.state[r].i);
            if let Some(b) = self.emit(ctx, &touched).await? {
                out.push(b);
            }
            self.state.clear();
        }
        Ok(out)
    }

    async fn emit(&mut self, ctx: &SessionContext, touched: &[OwnedRow]) -> Result<Option<RecordBatch>> {
        let upserts = self.upserts(touched)?;
        if upserts.num_rows() == 0 {
            return Ok(None);
        }
        let w = crate::zset::weights(&upserts)?;
        self.suffix.run(ctx, &[Some(Chunk { rows: &upserts, weights: &w })]).await
    }

    fn keys(&self, b: &RecordBatch) -> Result<(Vec<ArrayRef>, Vec<OwnedRow>)> {
        let b = self.input_batch(b)?;
        let keys = self
            .groups
            .iter()
            .map(|g| g.evaluate(&b)?.into_array(b.num_rows()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(df)?;
        let rows = self.rows.convert_columns(&keys)?;
        Ok((keys, rows.iter().map(|r| r.owned()).collect()))
    }

    fn args(&self, b: &RecordBatch) -> Result<Vec<Vec<ArrayRef>>> {
        let b = self.input_batch(b)?;
        let arg = |e: &Arc<dyn PhysicalExpr>| e.evaluate(&b).and_then(|v| v.into_array(b.num_rows()));
        self.aggs
            .iter()
            .map(|a| a.expressions().iter().map(arg).collect::<std::result::Result<Vec<_>, _>>())
            .collect::<std::result::Result<_, _>>()
            .map_err(df)
    }

    fn input_batch(&self, b: &RecordBatch) -> Result<RecordBatch> {
        let schema = Arc::new(self.input.as_arrow().clone());
        let column = |f: &Arc<Field>| {
            b.column_by_name(f.name()).cloned().ok_or_else(|| df(format!("no column {}", f.name())))
        };
        Ok(RecordBatch::try_new(schema.clone(), schema.fields().iter().map(column).collect::<Result<_>>()?)?)
    }

    async fn recompute(
        &mut self,
        ctx: &SessionContext,
        stale: &[OwnedRow],
        source: &dyn Source,
    ) -> Result<()> {
        for row in stale {
            for (acc, agg) in self.state.get_mut(row).expect("touched").accs.iter_mut().zip(&self.aggs) {
                if acc.stale() {
                    *acc = new_acc(agg)?.reset();
                }
            }
        }
        let mut scan = source.scan().await?;
        while let Some(rows) = scan.next().await {
            let Some(b) = self.prefix.apply(ctx, self.driving, &rows?, false).await? else { continue };
            let ((_, keys), args) = (self.keys(&b)?, self.args(&b)?);
            for row in stale {
                let idx: UInt32Array =
                    keys.iter().enumerate().filter(|(_, k)| *k == row).map(|(i, _)| i as u32).collect();
                for (acc, args) in self.state.get_mut(row).expect("touched").accs.iter_mut().zip(&args) {
                    if let Acc::Extreme { stale: true, .. } | Acc::Recompute { stale: true, .. } = acc {
                        acc.apply(&pick(args, &idx)?, &[])?;
                    }
                }
            }
        }
        stale
            .iter()
            .for_each(|r| self.state.get_mut(r).expect("touched").accs.iter_mut().for_each(Acc::fresh));
        Ok(())
    }

    fn upserts(&mut self, touched: &[OwnedRow]) -> Result<RecordBatch> {
        let (mut values, mut pos, mut w) = (vec![], vec![], vec![]);
        for row in touched {
            let g = self.state.get_mut(row).expect("touched");
            let new = (g.n > 0)
                .then(|| g.accs.iter_mut().map(Acc::value).collect::<Result<Vec<_>>>())
                .transpose()?;
            if new != g.last {
                let (at, key) = (Pos(vec![self.block, g.i]), &g.key[..self.keyed]);
                for (v, weight) in [(&g.last, -1), (&new, 1)] {
                    if let Some(v) = v {
                        values.push([key, v].concat());
                        pos.push(at.clone());
                        w.push(weight);
                    }
                }
                g.last = new;
            }
            if g.n <= 0 {
                self.state.remove(row);
            }
        }
        let mut columns = vec![];
        for (j, f) in self.out.fields().iter().take(self.out.fields().len() - 1).enumerate() {
            let col = match values.is_empty() {
                true => arrow_array::new_empty_array(f.data_type()),
                false => ScalarValue::iter_to_array(values.iter().map(|v| v[j].clone())).map_err(df)?,
            };
            columns.push(cast(&col, f.data_type())?);
        }
        columns.push(Arc::new(Pos::to_arrow(&pos)));
        weighted(&RecordBatch::try_new(self.out.clone(), columns)?, &w)
    }
}
