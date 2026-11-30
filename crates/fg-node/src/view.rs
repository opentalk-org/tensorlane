//! Views on nodes (core-model §5, "Set-based views"). One `View` runs one view's SQL over its live
//! inputs' edge chunks and gives back the view's weighted rows at once, without waiting for a
//! commit (`zset`). The shape decides the state:
//!
//! - **Row-local** (filter, project, `UNION ALL`, fixed-side joins): no state. Output rows take the
//!   driving row's `_pos`; arm `k` of a `UNION ALL` takes `_pos ++ [k]`.
//! - **Set-based** (GROUP BY, DISTINCT): per-group state, upserts as −old/+new (`aggregate`).
//! - **Live join** of two live inputs: each input's rows so far, bounded for `_parent` joins
//!   (`join::Live`).
//!
//! Fixed-side joins probe the fixed side per chunk (`join::Fixed`). A void of a row-local view's
//! input is resolved to the view's own rows by position (`resolve`).

#![allow(dead_code)] // until N-cell's `engine::build` runs `View` as a `Driver`

use crate::aggregate::{Aggregate, Source};
use crate::join::{Fixed, Live, fixed_joins, joins, parent_join, scans};
use crate::zset::{Chunk, Linear, df, weights};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use fg_model::Result;
use fg_model::ids::{Pos, PosRange};
use fg_model::wire::{Mark, Msg};
use fg_store::objstore::Store;
use futures::stream::{StreamExt, TryStreamExt};
use lance::deps::datafusion::logical_expr::{JoinType, LogicalPlan};
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::HashMap;

/// Bytes of a fixed side a view holds in memory before it spills.
pub(crate) const FIXED_BUDGET: usize = 64 << 20;

/// Where fixed sides spill: a node-local store, a directory in it, and the in-memory budget.
pub(crate) struct Spill {
    pub store: Store,
    pub dir: String,
    pub budget: usize,
}

enum Shape {
    Linear(Linear),
    Set(Box<Aggregate>),
    Live(Linear, Live),
}

/// A probed fixed side: the plan of its live key, and the side.
struct Probe {
    table: String,
    key: Linear,
    fixed: Fixed,
}

pub(crate) struct View {
    ctx: SessionContext,
    inputs: Vec<(String, SchemaRef)>,
    shape: Shape,
    probes: Vec<Probe>,
    source: Option<Box<dyn Source>>,
}

impl View {
    /// Plans `sql` over live `inputs` (table name, edge schema). Tables `ctx` holds are fixed sides;
    /// they are read once here. Group rows of a set-based view sit at `[block, i]`.
    pub(crate) async fn new(
        ctx: SessionContext,
        sql: &str,
        inputs: Vec<(String, SchemaRef)>,
        block: i64,
        spill: &Spill,
    ) -> Result<View> {
        let plan = Linear::plan(&ctx, sql, &inputs).await?;
        let live: Vec<String> = inputs.iter().map(|i| i.0.clone()).collect();
        let mut probes = vec![];
        for (n, j) in fixed_joins(&plan, &live)?.into_iter().enumerate() {
            let table = ctx.table(j.table.as_str()).await.map_err(df)?;
            let schema = table.schema().inner().clone();
            let rows = table.execute_stream().await.map_err(df)?.map_err(df).boxed();
            let dir = format!("{}/{n}", spill.dir);
            let fixed = Fixed::build(schema, rows, &j.key, spill.budget, &spill.store, &dir).await?;
            probes.push(Probe { table: j.table, key: Linear::new(j.probe, &inputs)?, fixed });
        }
        let is_live = |p: &LogicalPlan| scans(p).iter().any(|t| live.contains(t));
        let live_live: Vec<_> =
            joins(&plan).into_iter().filter(|j| is_live(&j.left) && is_live(&j.right)).collect();
        for j in &live_live {
            let (l, r) = (scans(&j.left), scans(&j.right));
            if let Some(t) = l.iter().find(|t| live.contains(t) && r.contains(t)) {
                return Err(df(format!("a join of live table {t} with itself")));
            }
            if j.join_type != JoinType::Inner {
                return Err(df(format!("a {} join of two live inputs", j.join_type)));
            }
        }
        let shape = match (crate::zset::aggregate(&plan).is_some(), live_live.is_empty()) {
            (true, false) => return Err(df("an aggregate over a join of two live inputs")),
            (true, true) => Shape::Set(Box::new(Aggregate::new(&ctx, plan, &inputs, block)?)),
            (false, true) => Shape::Linear(Linear::new(plan, &inputs)?),
            (false, false) => {
                let parent = parent_join(&plan, &live);
                Shape::Live(Linear::new(plan, &inputs)?, Live::new(inputs.len(), parent))
            }
        };
        Ok(View { ctx, inputs, shape, probes, source: None })
    }

    /// Where a set-based view reads the current rows of its input for recomputes.
    pub(crate) fn source(&mut self, source: Box<dyn Source>) {
        self.source = Some(source);
    }

    /// The view's weighted rows for a chunk of input `k`'s edge rows.
    pub(crate) async fn rows(&mut self, k: usize, rows: &RecordBatch) -> Result<Option<RecordBatch>> {
        let w = weights(rows)?;
        let mut chunks: Vec<Option<Chunk>> = self.inputs.iter().map(|_| None).collect();
        chunks[k] = Some(Chunk { rows, weights: &w });
        let mut fixed = HashMap::new();
        for p in &self.probes {
            let probed = match p.key.run(&self.ctx, &chunks, &HashMap::new()).await? {
                Some(keys) => p.fixed.probe(keys.column(0).as_ref()).await?,
                None => RecordBatch::new_empty(p.fixed.schema().clone()),
            };
            fixed.insert(p.table.clone(), (p.fixed.schema().clone(), vec![probed]));
        }
        match &mut self.shape {
            Shape::Linear(linear) => linear.run(&self.ctx, &chunks, &fixed).await,
            Shape::Set(agg) => agg.apply(&self.ctx, &chunks, &fixed, self.source.as_deref()).await,
            Shape::Live(linear, live) => {
                let others: Vec<_> =
                    (0..self.inputs.len()).map(|j| live.held(j).filter(|_| j != k)).collect();
                for (j, held) in others.into_iter().enumerate() {
                    if let Some((rows, weights)) = held {
                        chunks[j] = Some(Chunk { rows, weights });
                    }
                }
                let out = linear.run(&self.ctx, &chunks, &fixed).await?;
                live.add(k, rows)?;
                Ok(out)
            }
        }
    }

    /// Input `k` has sent every row below `pos`.
    pub(crate) fn advanced(&mut self, k: usize, pos: &Pos) -> Result<()> {
        match &mut self.shape {
            Shape::Live(_, live) => live.advanced(k, pos),
            _ => Ok(()),
        }
    }

    /// Rows held for live joins, per input.
    pub(crate) fn held(&self, k: usize) -> usize {
        match &self.shape {
            Shape::Live(_, live) => live.held(k).map_or(0, |h| h.0.num_rows()),
            _ => 0,
        }
    }

    pub(crate) fn spilled(&self) -> bool {
        self.probes.iter().any(|p| p.fixed.spilled())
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
