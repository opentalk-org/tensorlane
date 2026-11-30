//! Aggregates of set-based views (core-model §5 "Set-based views"). A view with a GROUP BY splits
//! at its aggregate: a linear prefix (the aggregate's input), per-group state, and a linear suffix
//! (projection, HAVING) over the group rows. Each chunk updates only the groups it touches, and
//! each touched group whose row changed becomes one upsert, sent on as −old/+new, so a chain of
//! views streams with no commit wait and each hop is O(change).
//!
//! The state of a group is DataFusion's own accumulators. Those that retract (COUNT, SUM, AVG,
//! VAR, STDDEV, BIT_XOR, …) take +1 rows through `update_batch` and −1 rows through
//! `retract_batch`. MIN and MAX keep the running extreme and how often it occurs, and recompute the
//! group only when a −1 removes its last occurrence. The others (MEDIAN, ARRAY_AGG, UDAFs)
//! recompute each touched group. A recompute reads the input's current rows from a `Source` once
//! per chunk. A group whose rows all go becomes a delete. Group rows sit at `[block, i]`, `i` in
//! order of first emission. Group state stays in memory; spilling it to key-map runs is not done.

#![allow(dead_code)] // until N-cell's `engine::build` runs `view::View`

use crate::zset::{Bound, Chunk, Linear, POS, df, swap_aggregate, weighted};
use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::{DFSchemaRef, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Accumulator, LogicalPlan, lit};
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

/// The table the suffix reads group rows from.
const GROUPS: &str = "__fg_groups";

/// The live input's current rows (stored rows, then the live tail, this chunk applied), for
/// recomputes.
pub(crate) trait Source: Send + Sync {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>>;
}

enum Acc {
    Retract(Box<dyn Accumulator>),
    /// MIN (`max` false) or MAX: the extreme and how many rows hold it.
    Extreme {
        max: bool,
        value: ScalarValue,
        count: i64,
        stale: bool,
    },
    Recompute {
        acc: Box<dyn Accumulator>,
        stale: bool,
    },
}

struct Group {
    key: Vec<ScalarValue>,
    i: i64,
    /// The sum of its rows' weights.
    n: i64,
    accs: Vec<Acc>,
    /// The values last sent; `None` before the first.
    last: Option<Vec<ScalarValue>>,
}

pub(crate) struct Aggregate {
    prefix: Linear,
    /// The aggregate's input schema: what its expressions read.
    input: DFSchemaRef,
    groups: Vec<Arc<dyn PhysicalExpr>>,
    keyed: usize,
    aggs: Vec<Arc<AggregateFunctionExpr>>,
    rows: RowConverter,
    state: HashMap<OwnedRow, Group>,
    /// Group rows as the suffix reads them: `c0, c1, …`, then `_pos`.
    out: SchemaRef,
    suffix: Linear,
    block: i64,
    next: i64,
}

impl Aggregate {
    /// `plan` (from `Linear::plan`, holding an aggregate) over live `inputs`; group rows at `[block, i]`.
    pub(crate) fn new(
        ctx: &SessionContext,
        plan: LogicalPlan,
        inputs: &[(String, SchemaRef)],
        block: i64,
    ) -> Result<Aggregate> {
        let a = crate::zset::aggregate(&plan).ok_or_else(|| df("no aggregate"))?.clone();
        let input = a.input.schema().clone();
        let mut group_exprs = a.group_expr.clone();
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
            let lowered =
                LoweredAggregateBuilder::new(e, &input, input.as_arrow(), &props, &planning).build();
            let lowered = lowered.map_err(df)?;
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
        let groups_input = [(GROUPS.to_owned(), out.clone())];
        let suffix = Linear::new(swap_aggregate(plan.clone(), &a, GROUPS, &out)?, &groups_input)?;
        let prefix = Linear::new(Arc::unwrap_or_clone(a.input), inputs)?;
        let state = HashMap::new();
        Ok(Aggregate { prefix, input, groups, keyed, aggs, rows, state, out, suffix, block, next: 0 })
    }

    /// Applies one chunk of input `k` (of `inputs`): the view's −old/+new rows, if any changed.
    pub(crate) async fn apply(
        &mut self,
        ctx: &SessionContext,
        chunks: &[Option<Chunk<'_>>],
        fixed: &Bound,
        source: Option<&dyn Source>,
    ) -> Result<Option<RecordBatch>> {
        let Some(b) = self.prefix.run(ctx, chunks, fixed).await? else { return Ok(None) };
        let w = crate::zset::weights(&b)?;
        let (keys, rows) = self.keys(&b)?;
        let mut touched: Vec<OwnedRow> = vec![];
        let mut split: HashMap<OwnedRow, (Vec<u32>, Vec<u32>)> = HashMap::new();
        for (i, row) in rows.into_iter().enumerate() {
            let entry = split.entry(row.clone()).or_insert_with(|| (touched.push(row), Default::default()).1);
            match w[i] > 0 {
                true => entry.0.push(i as u32),
                false => entry.1.push(i as u32),
            }
        }
        let args: Vec<Vec<ArrayRef>> = self.args(&b)?;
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
        if !stale.is_empty() && !fixed.is_empty() {
            return Err(df("recomputing an aggregate over a fixed-side join is not supported"));
        }
        if !stale.is_empty() {
            self.recompute(ctx, &stale, source.ok_or_else(|| df("a recompute needs the input's rows"))?)
                .await?;
        }
        let upserts = self.upserts(&touched)?;
        if upserts.num_rows() == 0 {
            return Ok(None);
        }
        let w = crate::zset::weights(&upserts)?;
        self.suffix.run(ctx, &[Some(Chunk { rows: &upserts, weights: &w })], &HashMap::new()).await
    }

    /// The group columns of the prefix's rows, and their group keys.
    fn keys(&self, b: &RecordBatch) -> Result<(Vec<ArrayRef>, Vec<OwnedRow>)> {
        let b = self.input_batch(b)?;
        let keys = self
            .groups
            .iter()
            .map(|g| g.evaluate(&b)?.into_array(b.num_rows()))
            .collect::<std::result::Result<Vec<_>, _>>();
        let keys = keys.map_err(df)?;
        let rows = self.rows.convert_columns(&keys)?;
        Ok((keys, rows.iter().map(|r| r.owned()).collect()))
    }

    fn args(&self, b: &RecordBatch) -> Result<Vec<Vec<ArrayRef>>> {
        let b = self.input_batch(b)?;
        let arg = |e: &Arc<dyn PhysicalExpr>| e.evaluate(&b).and_then(|v| v.into_array(b.num_rows()));
        let all = self
            .aggs
            .iter()
            .map(|a| a.expressions().iter().map(arg).collect::<std::result::Result<Vec<_>, _>>());
        all.collect::<std::result::Result<_, _>>().map_err(df)
    }

    /// The prefix's rows in the aggregate's input schema.
    fn input_batch(&self, b: &RecordBatch) -> Result<RecordBatch> {
        let schema = Arc::new(self.input.as_arrow().clone());
        let column = |f: &Arc<Field>| {
            b.column_by_name(f.name()).cloned().ok_or_else(|| df(format!("no column {}", f.name())))
        };
        let columns = schema.fields().iter().map(column).collect::<Result<_>>()?;
        Ok(RecordBatch::try_new(schema, columns)?)
    }

    /// Rebuilds the stale accumulators of `stale` from the input's current rows.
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
            let rows = rows?;
            let w = vec![1; rows.num_rows()];
            let Some(b) =
                self.prefix.run(ctx, &[Some(Chunk { rows: &rows, weights: &w })], &HashMap::new()).await?
            else {
                continue;
            };
            let (_, keys) = self.keys(&b)?;
            let args = self.args(&b)?;
            for row in stale {
                let idx: UInt32Array =
                    keys.iter().enumerate().filter(|(_, k)| *k == row).map(|(i, _)| i as u32).collect();
                let g = self.state.get_mut(row).expect("touched");
                for (acc, args) in g.accs.iter_mut().zip(&args) {
                    if let Acc::Extreme { stale: true, .. } | Acc::Recompute { stale: true, .. } = acc {
                        acc.apply(&pick(args, &idx)?, &[])?;
                    }
                }
            }
        }
        for row in stale {
            self.state.get_mut(row).expect("touched").accs.iter_mut().for_each(Acc::fresh);
        }
        Ok(())
    }

    /// The −old/+new rows of the touched groups whose values changed.
    fn upserts(&mut self, touched: &[OwnedRow]) -> Result<RecordBatch> {
        let (mut values, mut pos, mut w) = (vec![], vec![], vec![]);
        for row in touched {
            let g = self.state.get_mut(row).expect("touched");
            let new = match g.n > 0 {
                true => Some(g.accs.iter_mut().map(Acc::value).collect::<Result<Vec<_>>>()?),
                false => None,
            };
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

/// Rows `idx` of each argument column.
fn pick(args: &[ArrayRef], idx: &UInt32Array) -> Result<Vec<ArrayRef>> {
    Ok(args.iter().map(|a| take(a, idx, None)).collect::<std::result::Result<_, _>>()?)
}

fn new_acc(agg: &Arc<AggregateFunctionExpr>) -> Result<Acc> {
    let name = agg.fun().name().to_ascii_lowercase();
    if !agg.is_distinct() && (name == "min" || name == "max") {
        let value = ScalarValue::try_from(agg.field().data_type()).map_err(df)?;
        return Ok(Acc::Extreme { max: name == "max", value, count: 0, stale: false });
    }
    let sliding = agg.create_sliding_accumulator().map_err(df)?;
    Ok(match sliding.supports_retract_batch() {
        true => Acc::Retract(sliding),
        false => Acc::Recompute { acc: agg.create_accumulator().map_err(df)?, stale: false },
    })
}

impl Acc {
    fn stale(&self) -> bool {
        matches!(self, Acc::Extreme { stale: true, .. } | Acc::Recompute { stale: true, .. })
    }

    /// Marked stale, so a recompute feeds it every row of its group.
    fn reset(mut self) -> Acc {
        match &mut self {
            Acc::Extreme { stale, .. } | Acc::Recompute { stale, .. } => *stale = true,
            Acc::Retract(_) => {}
        }
        self
    }

    fn fresh(&mut self) {
        if let Acc::Extreme { stale, .. } | Acc::Recompute { stale, .. } = self {
            *stale = false;
        }
    }

    fn apply(&mut self, plus: &[ArrayRef], minus: &[ArrayRef]) -> Result<()> {
        let n = |a: &[ArrayRef]| a.first().map_or(0, |a| a.len());
        match self {
            Acc::Retract(acc) => {
                acc.update_batch(plus).map_err(df)?;
                if n(minus) > 0 {
                    acc.retract_batch(minus).map_err(df)?;
                }
            }
            Acc::Recompute { acc, stale } => match *stale {
                true => acc.update_batch(plus).map_err(df)?,
                false => *stale = n(plus) + n(minus) > 0,
            },
            Acc::Extreme { max, value, count, stale } => {
                for (arrays, sign) in [(plus, 1), (minus, -1)] {
                    let Some(a) = arrays.first() else { continue };
                    for i in 0..a.len() {
                        let v = ScalarValue::try_from_array(a, i).map_err(df)?;
                        if v.is_null() {
                            continue;
                        }
                        let order = v.partial_cmp(value).filter(|_| !value.is_null());
                        let better = order.is_none_or(|o| {
                            o == if *max { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less }
                        });
                        match (sign, better, order == Some(std::cmp::Ordering::Equal)) {
                            (1, true, false) => (*value, *count) = (v, 1),
                            (1, _, true) => *count += 1,
                            (-1, _, true) => {
                                *count -= 1;
                                *stale |= *count == 0;
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn value(&mut self) -> Result<ScalarValue> {
        match self {
            Acc::Retract(acc) | Acc::Recompute { acc, .. } => acc.evaluate().map_err(df),
            Acc::Extreme { value, .. } => Ok(value.clone()),
        }
    }
}
