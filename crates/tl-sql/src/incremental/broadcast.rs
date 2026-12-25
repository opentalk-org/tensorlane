//! Maintain `$in0 CROSS JOIN $in1` when `$in1` is a tiny broadcast table.
//!
//! DataFusion's cross and nested-loop joins collect the left side and then
//! emit, for each right page, every left row against that page. With the
//! broadcast side delivered as exactly one page the result is therefore left
//! order × broadcast order, and concatenating the results of contiguous left
//! ranges, each joined with the whole broadcast page, reproduces it exactly.
//! Each range is keyed by its exact bytes plus the broadcast page's exact
//! bytes, so any broadcast change misses every range and recomputes all of
//! them. Every other shape, a multi-page or over-bound broadcast side, an
//! over-budget left side or an estimated product above `OUTPUT` (which the
//! partition index could never retain) evaluates the full snapshot with the
//! plain plan.
use super::{
    Batches, Cache, DataFusion, INPUT, KEYS, OUTPUT, Policy, Runner, Sources, buckets::Partition, carried,
    complete, types,
};
use crate::{input::Table, schema};
use arrow_array::RecordBatch;
use datafusion::{
    arrow::compute::concat_batches,
    catalog::TableProvider,
    common::{
        JoinType, TableReference,
        hash_utils::{RandomState, create_hashes},
    },
    physical_plan::{
        ExecutionPlan,
        coop::CooperativeExec,
        filter::FilterExec,
        joins::{CrossJoinExec, NestedLoopJoinExec},
        projection::ProjectionExec,
        streaming::StreamingTableExec,
    },
    sql::sqlparser::ast::*,
};
use futures::{StreamExt, TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result, runtime};
use tl_graph::{Schema, SqlSpec};

/// The broadcast bound. Dimension tables of seeds, models or hyperparameters
/// are far smaller. Every range digests and gathers the whole broadcast page,
/// so its bytes multiply by the range count (at most `KEYS`). 4,096 rows also
/// stays below DataFusion's 8,192-row batch size, so the page is never split
/// before it reaches the join.
const BROADCAST_ROWS: usize = 4096;
const BROADCAST_BYTES: usize = 256 << 10;
/// Target product bytes per left range, well below the 1 MiB that a worker's
/// disk partition cache retains per entry.
const RANGE_BYTES: usize = 256 << 10;

/// The syntactic precondition: one SELECT over `$in0 CROSS JOIN $in1` with
/// no global clause. The physical plan is checked again before execution.
pub(crate) fn candidate(spec: &SqlSpec) -> Result<bool> {
    if spec.columns.len() != 2
        || spec.volatile
        || spec.aligned
        || spec.filtered()
        || !spec.system_inputs.is_empty()
        || !spec.provenance.is_empty()
    {
        return Ok(false);
    }
    let request = tl_api::Query { statement: spec.query.clone(), parameters: Default::default() };
    let parsed = crate::bind::statement(&request, true)?;
    let Statement::Query(q) = &parsed.statement else { return Ok(false) };
    let SetExpr::Select(s) = &*q.body else { return Ok(false) };
    let ([from], GroupByExpr::Expressions(by, options)) = (s.from.as_slice(), &s.group_by) else {
        return Ok(false);
    };
    let [join] = from.joins.as_slice() else { return Ok(false) };
    Ok(q.with.is_none()
        && q.order_by.is_none()
        && q.limit_clause.is_none()
        && q.fetch.is_none()
        && s.distinct.is_none()
        && s.top.is_none()
        && s.into.is_none()
        && s.prewhere.is_none()
        && s.having.is_none()
        && s.qualify.is_none()
        && by.is_empty()
        && options.is_empty()
        && s.lateral_views.is_empty()
        && s.named_window.is_empty()
        && s.connect_by.is_empty()
        && s.sort_by.is_empty()
        && s.cluster_by.is_empty()
        && s.distribute_by.is_empty()
        && slot(&from.relation, 0)
        && slot(&join.relation, 1)
        && matches!(join.join_operator, JoinOperator::CrossJoin(JoinConstraint::None)))
}

fn slot(factor: &TableFactor, i: usize) -> bool {
    matches!(factor, TableFactor::Table { name, args: None, sample: None, with_ordinality: false, .. }
        if matches!(name.0.as_slice(), [ObjectNamePart::Identifier(t)] if t.value == format!("$in{i}")))
}

/// Accept only order-preserving row-local operators around exactly one
/// cross or inner nested-loop join of the two scans. Pipeline scans report
/// unknown statistics, so join selection never swaps the sides. Optimizer
/// rewrites such as a cross-side equality becoming a hash join, aggregates,
/// windows, sorts, limits and subquery joins all fail this check.
fn row_local(plan: &Arc<dyn ExecutionPlan>, joins: &mut usize) -> Option<usize> {
    if plan.fetch().is_some() {
        return None;
    }
    if plan.is::<StreamingTableExec>() {
        return plan.children().is_empty().then_some(1);
    }
    let join = plan.is::<CrossJoinExec>()
        || plan.downcast_ref::<NestedLoopJoinExec>().is_some_and(|j| *j.join_type() == JoinType::Inner);
    if !join && !plan.is::<ProjectionExec>() && !plan.is::<FilterExec>() && !plan.is::<CooperativeExec>() {
        return None;
    }
    *joins += usize::from(join);
    let mut scans = 0;
    for child in plan.children() {
        let found = row_local(child, joins)?;
        if join && found != 1 {
            return None;
        }
        scans += found;
    }
    Some(scans)
}

async fn planned(engine: &DataFusion, spec: &SqlSpec, fields: &[Schema]) -> Result<bool> {
    let mut tables: Map<TableReference, Arc<dyn TableProvider>> = Map::new();
    for (i, schema) in fields.iter().enumerate() {
        let table = Table::pipeline(schema.clone().into(), stream::empty().boxed(), &Default::default())?;
        tables.insert(TableReference::bare(format!("$in{i}")), Arc::new(table));
    }
    let request = tl_api::Query { statement: spec.query.clone(), parameters: Default::default() };
    let state = engine.state();
    let plan =
        schema::plan(&state, crate::bind::statement(&request, true)?, &schema::Tables::Ready(tables), false)?;
    let optimized = state.optimize(&plan).map_err(schema::sql_error)?;
    let physical =
        state.query_planner().create_physical_plan(&optimized, &state).await.map_err(schema::sql_error)?;
    let mut joins = 0;
    Ok(row_local(&physical, &mut joins) == Some(2) && joins == 1)
}

pub(crate) fn view(engine: &DataFusion, spec: &SqlSpec, policy: Policy, inputs: Sources) -> Result<Batches> {
    if inputs.len() != 2
        || inputs.iter().any(|(schema, _)| {
            schema.physical.is_some()
                || schema.fields.is_empty()
                || schema.fields.len() > 64
                || schema.fields.iter().any(|f| !carried(&f.ty))
        })
    {
        return engine.pipeline(spec, inputs, types::Mode::View);
    }
    let inputs = super::typed(inputs)?;
    let fields = inputs.iter().map(|(f, _)| f.fields.clone()).collect::<Vec<_>>();
    let empty = fields.iter().cloned().map(|s| (s, stream::empty::<Result<RecordBatch>>())).collect();
    let schema = engine.pipeline(spec, empty, types::Mode::View)?.schema().clone();
    let schema_key = serde_json::to_vec(&(&fields, schema.as_ref())).map_err(runtime)?;
    let scope = tl_core::digest(
        "sql-broadcast-query-v1",
        [policy.scope.as_bytes(), spec.query.as_bytes(), &schema_key],
    );
    let engine = engine.clone();
    let spec = spec.clone();
    let run = stream::once(async move {
        let mut inputs = inputs;
        if !planned(&engine, &spec, &fields).await? {
            return complete(&engine, &spec, inputs, vec![Vec::new(); 2]);
        }
        let mut right = Vec::new();
        let (mut rows, mut bytes) = (0, 0);
        while let Some(page) = inputs[1].1.try_next().await? {
            rows += page.num_rows();
            bytes += page.get_array_memory_size();
            right.push(page);
            if right.len() > 1 || rows > BROADCAST_ROWS || bytes > BROADCAST_BYTES {
                return complete(&engine, &spec, inputs, vec![Vec::new(), right]);
            }
        }
        // A drained stream is never polled again by the fallback.
        inputs[1].1 = stream::empty().boxed();
        let mut left = Vec::new();
        let mut budget = INPUT.saturating_sub(bytes);
        while let Some(page) = inputs[0].1.try_next().await? {
            let size = page.get_array_memory_size().saturating_add(128);
            left.push(page);
            if size > budget || left.len() > 128 {
                return complete(&engine, &spec, inputs, vec![left, right]);
            }
            budget -= size;
        }
        let dense = fields
            .iter()
            .zip([left, right])
            .map(|(schema, pages)| concat_batches(&crate::arrow_schema(schema)?, &pages).map_err(runtime))
            .collect::<Result<Vec<_>>>()?;
        let (left_bytes, right_bytes) = (dense[0].get_array_memory_size(), dense[1].get_array_memory_size());
        let product = left_bytes
            .saturating_mul(dense[1].num_rows())
            .saturating_add(right_bytes.saturating_mul(dense[0].num_rows()));
        if product > OUTPUT {
            let [left, right] = dense.try_into().map_err(|_| tl_core::Error::PlanStale)?;
            return complete(&engine, &spec, inputs, vec![vec![left], vec![right]]);
        }
        // Estimated product bytes per left row decide the finest range size.
        let per_row = product / dense[0].num_rows().max(1);
        let parts = ranges(&dense[0], dense[1].num_rows(), RANGE_BYTES / per_row.max(1))?;
        let run = Runner {
            engine,
            spec,
            scope,
            policy,
            fields,
            dense,
            parts: parts.into_iter(),
            current: None,
            pending: Cache::default(),
        };
        Ok(stream::try_unfold(run, Runner::next).boxed())
    })
    .try_flatten();
    Ok(Batches::new(schema, run))
}

/// Split the left side into contiguous ranges ending after rows whose content
/// hash has its low bits clear. Boundaries depend only on row content, so an
/// insert, update or delete changes only the ranges around it. Coarser masks
/// keep a subset of the finer boundaries and bound the range count. Range
/// placement affects only reuse, never results: each key binds exact bytes.
fn ranges(left: &RecordBatch, broadcast: usize, target_rows: usize) -> Result<Vec<Partition>> {
    let mut hashes = vec![0; left.num_rows()];
    create_hashes(left.columns(), &RandomState::with_seed(0), &mut hashes).map_err(runtime)?;
    // Column hashes are combined linearly, so their low bits are not uniform.
    // A 64-bit finalizer (MurmurHash3 fmix64) spreads every input bit.
    for hash in &mut hashes {
        *hash ^= *hash >> 33;
        *hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
        *hash ^= *hash >> 33;
        *hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        *hash ^= *hash >> 33;
    }
    let mut mask = 15u64;
    // Average ranges hold `mask + 1` rows: take the coarsest level not above the target.
    while mask >> 62 == 0 && (((mask << 2) | 3) as usize) < target_rows {
        mask = (mask << 2) | 3;
    }
    while mask != u64::MAX && hashes.iter().filter(|h| *h & mask == 0).count() >= KEYS {
        mask = (mask << 2) | 3;
    }
    let all = (0..u32::try_from(broadcast).map_err(runtime)?).collect::<Vec<_>>();
    let mut parts = Vec::new();
    let mut start = 0u32;
    for (row, hash) in hashes.iter().enumerate() {
        let row = u32::try_from(row).map_err(runtime)?;
        // The cap bounds skewed runs without boundaries. A forced cut moves
        // only until the next content boundary, which resynchronizes ranges.
        let capped = u64::from(row - start) + 1 >= 2 * (mask.saturating_add(1));
        if hash & mask == 0 || capped || row as usize + 1 == hashes.len() {
            let mut part = Partition::new(2);
            part.sides = vec![(start..=row).collect(), all.clone()];
            parts.push(part);
            start = row + 1;
        }
    }
    Ok(parts)
}

#[cfg(test)]
#[path = "tests/broadcast.rs"]
mod tests;
