//! Z-sets and linear DataFusion plans over weighted deltas (core-model §5).

use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, UInt32Type};
use arrow_array::{ArrayRef, Int8Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Column;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, TableScanBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use fg_model::ids::{Key, Pos, PosRange, pos_type};
use fg_model::{Error, Result};
use lance::deps::datafusion;
use lance::deps::datafusion::arrow::compute::{concat_batches, take, take_record_batch};
use lance::deps::datafusion::arrow::row::{RowConverter, SortField};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) const WEIGHT: &str = "__fg_weight";
pub(crate) const POS: &str = "_pos";
const ROW: &str = "__fg_row";
const UNSEEN: [&str; 4] = ["_rowaddr", "__fg_h", WEIGHT, "__fg_row"];

pub(crate) type Bound = HashMap<String, (SchemaRef, Vec<RecordBatch>)>;

pub(crate) fn df(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("view: {e}"))
}

pub(crate) fn session() -> SessionContext {
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    SessionContext::new_with_config(config)
}

fn row_col(k: usize) -> String {
    format!("{ROW}{k}")
}

fn is_row(name: &str) -> bool {
    name.strip_prefix(ROW).is_some_and(|k| k.parse::<usize>().is_ok())
}

pub(crate) fn weights(chunk: &RecordBatch) -> Result<Vec<i8>> {
    match chunk.column_by_name(WEIGHT) {
        Some(w) => {
            Ok(w.as_primitive_opt::<Int8Type>().ok_or_else(|| df("weights are int8"))?.values().to_vec())
        }
        None => Ok(vec![1; chunk.num_rows()]),
    }
}

pub(crate) fn weighted(batch: &RecordBatch, w: &[i8]) -> Result<RecordBatch> {
    let keep: Vec<usize> =
        (0..batch.num_columns()).filter(|&i| batch.schema().field(i).name() != WEIGHT).collect();
    let batch = batch.project(&keep)?;
    let (mut fields, mut cols) = (batch.schema().fields().to_vec(), batch.columns().to_vec());
    fields.push(Arc::new(Field::new(WEIGHT, DataType::Int8, false)));
    cols.push(Arc::new(Int8Array::from(w.to_vec())));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

pub(crate) fn positions(chunk: &RecordBatch) -> Result<Vec<Pos>> {
    let pos = chunk.column_by_name(POS).ok_or_else(|| df("rows without _pos"))?;
    Pos::from_arrow(pos.as_list::<i32>())
}

pub(crate) fn sql_schema(edge: &Schema, k: usize) -> SchemaRef {
    let mut fields: Vec<_> =
        edge.fields().iter().filter(|f| !UNSEEN.contains(&f.name().as_str())).cloned().collect();
    fields.push(Arc::new(Field::new(row_col(k), DataType::UInt32, false)));
    Arc::new(Schema::new(fields))
}

fn sql_batch(chunk: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let rows: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..chunk.num_rows() as u32));
    let column = |f: &Arc<Field>| match is_row(f.name()) {
        true => Ok(rows.clone()),
        false => chunk.column_by_name(f.name()).cloned().ok_or_else(|| df(format!("no column {}", f.name()))),
    };
    let columns = schema.fields().iter().map(column).collect::<Result<_>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

pub(crate) fn carry(plan: LogicalPlan) -> Result<LogicalPlan> {
    let up = |node: LogicalPlan| -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let node = node.recompute_schema()?;
        Ok(match node {
            LogicalPlan::TableScan(s) if s.projection.is_some() => {
                let (schema, mut proj) = (s.source.schema(), s.projection.clone().unwrap_or_default());
                let rows = (0..schema.fields().len()).filter(|&i| is_row(schema.field(i).name()));
                let missing: Vec<usize> = rows.filter(|i| !proj.contains(i)).collect();
                if missing.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::TableScan(s)));
                }
                proj.extend(missing);
                let scan = TableScanBuilder::new(s.table_name, s.source).with_projection(Some(proj));
                Transformed::yes(LogicalPlan::TableScan(
                    scan.with_filters(s.filters).with_fetch(s.fetch).build()?,
                ))
            }
            LogicalPlan::Projection(p) => {
                let have = |n: &str| p.schema.fields().iter().any(|f| f.name() == n);
                let missing: Vec<_> = p
                    .input
                    .schema()
                    .columns()
                    .into_iter()
                    .filter(|c| is_row(&c.name) && !have(&c.name))
                    .collect();
                if missing.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::Projection(p)));
                }
                let mut expr = p.expr.clone();
                expr.extend(missing.into_iter().map(Expr::Column));
                Transformed::yes(LogicalPlan::Projection(Projection::try_new(expr, p.input)?))
            }
            node => Transformed::no(node),
        })
    };
    Ok(plan.transform_up(up).map_err(df)?.data)
}

fn bind(plan: &LogicalPlan, rows: &Bound) -> Result<LogicalPlan> {
    let swap = |node: LogicalPlan| -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let LogicalPlan::TableScan(s) = node else { return Ok(Transformed::no(node)) };
        let Some((schema, batches)) = rows.get(&crate::join::named(&s.table_name)) else {
            return Ok(Transformed::no(LogicalPlan::TableScan(s)));
        };
        let source = provider_as_source(Arc::new(MemTable::try_new(schema.clone(), vec![batches.clone()])?));
        let scan = TableScanBuilder::new(s.table_name, source).with_projection(s.projection);
        Ok(Transformed::yes(LogicalPlan::TableScan(
            scan.with_filters(s.filters).with_fetch(s.fetch).build()?,
        )))
    };
    Ok(plan.clone().transform_up(swap).map_err(df)?.data)
}

pub(crate) struct Chunk<'a> {
    pub rows: &'a RecordBatch,
    pub weights: &'a [i8],
}

pub(crate) fn reference(name: &str) -> datafusion::common::TableReference {
    match name.split_once('.') {
        Some(("fg", table)) => datafusion::common::TableReference::partial("fg", table),
        _ => datafusion::common::TableReference::bare(name),
    }
}

pub(crate) struct Linear {
    arms: Vec<LogicalPlan>,
    inputs: Vec<(String, SchemaRef)>,
    union: bool,
    driving: usize,
}

impl Linear {
    pub(crate) async fn plan(
        ctx: &SessionContext,
        sql: &str,
        inputs: &[(String, SchemaRef)],
    ) -> datafusion::error::Result<LogicalPlan> {
        for (k, (name, edge)) in inputs.iter().enumerate() {
            let empty = MemTable::try_new(sql_schema(edge, k), vec![vec![]])?;
            let named = reference(name);
            ctx.deregister_table(named.clone())?;
            ctx.register_table(named, Arc::new(empty))?;
        }
        let plan = ctx.state().optimize(&ctx.state().create_logical_plan(sql).await?)?;
        Ok(match plan {
            LogicalPlan::Sort(s) => Arc::unwrap_or_clone(s.input),
            plan => plan,
        })
    }

    pub(crate) fn new(plan: LogicalPlan, inputs: &[(String, SchemaRef)]) -> Result<Linear> {
        let inputs: Vec<_> =
            inputs.iter().enumerate().map(|(k, (n, e))| (n.clone(), sql_schema(e, k))).collect();
        let (arms, union) = match plan {
            LogicalPlan::Union(u) => (u.inputs.into_iter().map(Arc::unwrap_or_clone).collect(), true),
            plan => (vec![plan], false),
        };
        let arms = arms.into_iter().map(carry).collect::<Result<_>>()?;
        Ok(Linear { arms, inputs, union, driving: 0 })
    }

    pub(crate) fn positions_of(&self, k: usize) -> Option<bool> {
        (k == self.driving).then_some(self.union)
    }

    pub(crate) fn driving(mut self, k: usize) -> Linear {
        (self.driving = k, self).1
    }

    async fn raw(
        &self,
        ctx: &SessionContext,
        chunks: &[Option<Chunk<'_>>],
    ) -> Result<Vec<(i64, RecordBatch)>> {
        let mut rows = Bound::new();
        for ((name, schema), chunk) in self.inputs.iter().zip(chunks) {
            let batches = match chunk {
                Some(c) => vec![sql_batch(c.rows, schema)?],
                None => vec![],
            };
            rows.insert(name.clone(), (schema.clone(), batches));
        }
        let mut out = vec![];
        for (arm, plan) in self.arms.iter().enumerate() {
            let batches = ctx
                .execute_logical_plan(bind(plan, &rows)?)
                .await
                .map_err(df)?
                .collect()
                .await
                .map_err(df)?;
            out.extend(batches.into_iter().filter(|b| b.num_rows() > 0).map(|b| (arm as i64, b)));
        }
        Ok(out)
    }

    pub(crate) async fn run(
        &self,
        ctx: &SessionContext,
        chunks: &[Option<Chunk<'_>>],
    ) -> Result<Option<RecordBatch>> {
        let mut out = vec![];
        for (arm, b) in self.raw(ctx, chunks).await? {
            out.push(self.finish(&b, chunks, self.union.then_some(arm))?);
        }
        let Some(first) = out.first() else { return Ok(None) };
        let all = concat_batches(&first.schema(), &out)?;
        if !self.union || out.len() < 2 {
            return Ok(Some(all));
        }
        let pos = all.column_by_name(POS).ok_or_else(|| df("a view row with no _pos"))?;
        let keys = RowConverter::new(vec![SortField::new(pos.data_type().clone())])?
            .convert_columns(std::slice::from_ref(pos))?;
        let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
        order.sort_by_key(|&i| keys.row(i as usize));
        Ok(Some(take_record_batch(&all, &UInt32Array::from(order))?))
    }

    pub(crate) async fn keyed(
        &self,
        ctx: &SessionContext,
        chunks: &[Option<Chunk<'_>>],
        k: usize,
    ) -> Result<Vec<(ArrayRef, UInt32Array)>> {
        let mut out = vec![];
        for (_, b) in self.raw(ctx, chunks).await? {
            let rows = b.column_by_name(&row_col(k)).ok_or_else(|| df("a key that reads no driving row"))?;
            out.push((b.column(0).clone(), rows.as_primitive::<UInt32Type>().clone()));
        }
        Ok(out)
    }

    fn finish(&self, b: &RecordBatch, chunks: &[Option<Chunk<'_>>], arm: Option<i64>) -> Result<RecordBatch> {
        let schema = b.schema();
        let rows: Vec<(usize, &UInt32Array)> = (0..b.num_columns())
            .filter(|&i| is_row(schema.field(i).name()))
            .map(|i| {
                (
                    schema.field(i).name()[ROW.len()..].parse().unwrap(),
                    b.column(i).as_primitive::<UInt32Type>(),
                )
            })
            .collect();
        let mut w = vec![1i8; b.num_rows()];
        for (k, idx) in &rows {
            let Some(chunk) = &chunks[*k] else { continue };
            for (i, r) in idx.iter().enumerate() {
                w[i] *= r.map_or(1, |r| chunk.weights[r as usize]);
            }
        }
        let driving = rows.iter().find(|r| r.0 == self.driving).or(rows.first());
        let (k, idx) = driving.ok_or_else(|| df("an output row reads no live input"))?;
        let chunk = chunks[*k].as_ref().ok_or_else(|| df("the driving input sent no rows"))?;
        let driving = chunk.rows.column_by_name(POS).ok_or_else(|| df("rows without _pos"))?;
        let mut pos = Pos::from_arrow(take(driving, idx, None)?.as_list::<i32>())?;
        if let Some(arm) = arm {
            pos = pos.into_iter().map(|p| p.child(arm)).collect();
        }
        let keep: Vec<usize> = (0..b.num_columns())
            .filter(|&i| !is_row(schema.field(i).name()) && schema.field(i).name() != POS)
            .collect();
        let b = b.project(&keep)?;
        let (mut fields, mut cols) = (b.schema().fields().to_vec(), b.columns().to_vec());
        fields.push(Arc::new(Field::new(POS, pos_type(), false)));
        cols.push(Arc::new(Pos::to_arrow(&pos)));
        weighted(&RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?, &w)
    }
}

pub(crate) fn aggregate(plan: &LogicalPlan) -> Option<&datafusion::logical_expr::Aggregate> {
    match plan {
        LogicalPlan::Aggregate(a) => Some(a),
        p => p.inputs().into_iter().find_map(aggregate),
    }
}

pub(crate) fn swap_aggregate(
    plan: LogicalPlan,
    a: &datafusion::logical_expr::Aggregate,
    table: &str,
    out: &SchemaRef,
) -> Result<LogicalPlan> {
    let source =
        provider_as_source(Arc::new(MemTable::try_new(sql_schema(out, 0), vec![vec![]]).map_err(df)?));
    let scan = LogicalPlanBuilder::scan(table, source, None).map_err(df)?;
    let names = a.schema.iter().enumerate().map(|(i, (q, f))| {
        Expr::Column(Column::new(Some(table), format!("c{i}"))).alias_qualified(q.cloned(), f.name())
    });
    let mut groups = Some(scan.project(names).map_err(df)?.build().map_err(df)?);
    let swap = |node: LogicalPlan| -> datafusion::common::Result<Transformed<LogicalPlan>> {
        match (&node, groups.take()) {
            (LogicalPlan::Aggregate(_), Some(g)) => Ok(Transformed::new(g, true, TreeNodeRecursion::Jump)),
            (_, g) => (groups = g, Ok(Transformed::no(node))).1,
        }
    };
    plan.transform_down(swap).map_err(df)?.data.recompute_schema().map_err(df)
}

pub(crate) fn voided(
    placed: &[(ArrayRef, Vec<Pos>)],
    ranges: &[PosRange],
    arms: bool,
) -> Result<Vec<Option<Key>>> {
    let driving = |p: &Pos| Pos(p.0[..p.0.len() - usize::from(arms && !p.0.is_empty())].to_vec());
    let mut ids = std::collections::BTreeSet::new();
    for (column, pos) in placed {
        let keys = crate::spill::keys_of(column.as_ref())?.into_iter().zip(pos);
        ids.extend(keys.filter(|(_, p)| ranges.iter().any(|r| r.contains(&driving(p)))).map(|k| k.0));
    }
    Ok(ids.into_iter().collect())
}

pub(crate) fn without_addr(schema: SchemaRef) -> SchemaRef {
    if schema.index_of(crate::cell::ADDR).is_err() {
        return schema;
    }
    let fs: Vec<_> = schema.fields().iter().filter(|f| f.name() != crate::cell::ADDR).cloned().collect();
    Arc::new(Schema::new_with_metadata(fs, schema.metadata().clone()))
}

pub(crate) fn typed(rows: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let rs = rows.schema();
    let null = |f: &Field| crate::feed::live::untyped(f.data_type());
    let fast = rs.index_of(crate::cell::ADDR).is_err()
        && rs.fields().len() >= schema.fields().len()
        && schema.fields().iter().zip(rs.fields()).all(|(a, b)| a.name() == b.name() && !null(b));
    if fast {
        return Ok(rows.clone());
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for f in schema.fields() {
        match rs.index_of(f.name()) {
            Ok(i) if null(rs.field(i)) => {
                fields.push(Arc::new(f.as_ref().clone().with_nullable(true)));
                columns.push(fg_store::schema::cast(f.name(), rows.column(i), f.data_type())?);
            }
            Ok(i) => (fields.push(rs.fields()[i].clone()), columns.push(rows.column(i).clone())).1,
            Err(_) => {
                fields.push(Arc::new(f.as_ref().clone().with_nullable(true)));
                columns.push(arrow_array::new_null_array(f.data_type(), rows.num_rows()));
            }
        }
    }
    for (f, c) in rs.fields().iter().zip(rows.columns()) {
        if f.name() != crate::cell::ADDR && schema.index_of(f.name()).is_err() {
            fields.push(f.clone());
            columns.push(c.clone());
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

#[cfg(test)]
#[path = "tests/zset.rs"]
mod tests;
