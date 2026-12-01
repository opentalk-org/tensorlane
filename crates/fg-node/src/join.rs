//! Joins in views (core-model §5, O3): symmetric hash joins on Z-set deltas. Each side of each
//! equi-join keeps its input's rows keyed by that side's join key (`spill::Keyed`, bounded memory);
//! a key may read one input only. A delta of input `k` walks the joins out from `k`: the rows known
//! so far give keys, which probe the next side's state. The view's plan then runs over the delta and
//! the rows found only, never over a side whole (Δa⋈b, then a'⋈Δb), and the delta joins its own
//! sides' state. A fixed table is a side loaded once; an edit of it arrives as a delta of −old/+new
//! rows (`edits`) and rejoins only the keys it touches. NULL keys never match.
//!
//! A join that keeps unmatched rows of one side (LEFT, semi, anti) takes a delta of its other side
//! over the rows its keys reach through every join (`rejoin`): the plan after it less the plan
//! before, so a first match retracts the NULL-padded row and the last match's delete brings it back. For a `_parent` = `_id` join the state
//! stays small: a child sits at `P ++ [i]` below its parent `P`, so a parent leaves memory once the
//! children's `Advanced` passes `P`'s last child, and a child once the parents' `Advanced` passes `P`.

use crate::spill::{Keyed, Spill, consolidate, keys_of};
use crate::zset::{Chunk, Linear, WEIGHT, df, weighted, weights};
use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::SessionContext;
use fg_model::Result;
use fg_model::ids::{Key, Pos, PosRange};
use lance::deps::datafusion;
use std::collections::HashSet;

/// The tables `plan` scans, as named: `t`, or `fg.errors` for a system dataset.
pub(crate) fn scans(plan: &LogicalPlan) -> Vec<String> {
    match plan {
        LogicalPlan::TableScan(s) => vec![named(&s.table_name)],
        p => p.inputs().into_iter().flat_map(scans).collect(),
    }
}

/// A scanned table's name as the SQL wrote it: `t`, `t@3`, `fg.calls`.
pub(crate) fn named(t: &datafusion::common::TableReference) -> String {
    t.schema().map_or(t.table().to_owned(), |d| format!("{d}.{}", t.table()))
}

/// The joins of `plan`, inner ones first.
pub(crate) fn joins(plan: &LogicalPlan) -> Vec<&datafusion::logical_expr::Join> {
    let mut out: Vec<_> = plan.inputs().into_iter().flat_map(joins).collect();
    if let LogicalPlan::Join(j) = plan {
        out.push(j);
    }
    out
}

/// One side of a join: its input, its key as the first column of a plan over that input alone,
/// the input's rows keyed by it, and whether the side's rows are parents or children.
struct Side {
    input: usize,
    key: Linear,
    rows: Keyed,
    /// The key column is `_id` (parents) or `_parent` (children).
    family: Option<bool>,
}

/// A join: its two sides, and the side whose unmatched rows it keeps.
struct Edge {
    sides: [Side; 2],
    kept: Option<usize>,
}

/// A view's linear plan with its joins.
pub(crate) struct Joined {
    linear: Linear,
    inputs: usize,
    edges: Vec<Edge>,
    /// Rows the plan ran over at the last delta.
    bound: usize,
}

type Rows = Vec<Option<(RecordBatch, Vec<i8>)>>;

fn chunks(rows: &Rows) -> Vec<Option<Chunk<'_>>> {
    rows.iter().map(|r| r.as_ref().map(|(rows, weights)| Chunk { rows, weights })).collect()
}

/// The highest node of `plan` that scans `table` only and holds every column of `key`.
fn alone<'a>(plan: &'a LogicalPlan, key: &Expr, names: &[&str]) -> Option<(&'a LogicalPlan, usize)> {
    let s = scans(plan);
    let holds = key.column_refs().iter().all(|c| plan.schema().has_column(c));
    match s.as_slice() {
        [t] if holds => Some((plan, names.iter().position(|n| n == t)?)),
        _ => plan.inputs().into_iter().find_map(|p| alone(p, key, names)),
    }
}

impl Joined {
    /// `plan` over `inputs` (name, edge schema); output rows take input `driving`'s `_pos`.
    pub(crate) fn new(
        plan: LogicalPlan,
        inputs: &[(String, SchemaRef)],
        driving: usize,
        spill: &Spill,
    ) -> Result<Joined> {
        let names: Vec<&str> = inputs.iter().map(|i| i.0.as_str()).collect();
        let mut edges = vec![];
        for (n, j) in joins(&plan).into_iter().enumerate() {
            let right = scans(&j.right);
            if let Some(t) = scans(&j.left).into_iter().find(|t| right.contains(t)) {
                return Err(df(format!("a join of {t} with itself")));
            }
            let (le, re) =
                j.on.first().ok_or_else(|| df(format!("a {} join without an equality", j.join_type)))?;
            let mut sides = vec![];
            for (s, (side, key)) in [(&j.left, le), (&j.right, re)].into_iter().enumerate() {
                let (node, input) = alone(side, key, &names)
                    .ok_or_else(|| df(format!("join key {key} reads more than one table")))?;
                let plan = LogicalPlanBuilder::from(node.clone()).project([key.clone().alias("__fg_key")]);
                let key_plan = Linear::new(plan.and_then(LogicalPlanBuilder::build).map_err(df)?, inputs)?;
                let family = match key {
                    Expr::Column(c) if c.name == "_id" => Some(true),
                    Expr::Column(c) if c.name == "_parent" => Some(false),
                    _ => None,
                };
                let rows = Keyed::new(spill, &format!("j{n}s{s}"));
                sides.push(Side { input, key: key_plan, rows, family });
            }
            let kept = match j.join_type {
                JoinType::Inner => None,
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => Some(0),
                JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => Some(1),
                t => return Err(df(format!("a {t} join"))),
            };
            let sides: [Side; 2] = sides.try_into().map_err(|_| df("two sides"))?;
            edges.push(Edge { sides, kept });
        }
        Ok(Joined {
            linear: Linear::new(plan, inputs)?.driving(driving),
            inputs: inputs.len(),
            edges,
            bound: 0,
        })
    }

    /// The keys of `rows` (input `k`'s) under `side`'s key, with the row each comes from.
    async fn keys(
        ctx: &SessionContext,
        side: &Side,
        n: usize,
        k: usize,
        rows: &(RecordBatch, Vec<i8>),
    ) -> Result<(Vec<Option<Key>>, UInt32Array)> {
        let mut bound: Rows = (0..n).map(|_| None).collect();
        bound[k] = Some(rows.clone());
        let (mut keys, mut idx) = (vec![], vec![]);
        for (column, rows) in side.key.keyed(ctx, &chunks(&bound), k).await? {
            keys.extend(keys_of(column.as_ref())?);
            idx.extend(rows.values().iter().copied());
        }
        Ok((keys, idx.into()))
    }

    /// Adds rows of input `k` to its sides' state: a fixed table's rows, before any delta.
    pub(crate) async fn load(&mut self, ctx: &SessionContext, k: usize, rows: &RecordBatch) -> Result<()> {
        let own = (rows.clone(), weights(rows)?);
        for side in self.edges.iter_mut().flat_map(|e| e.sides.iter_mut()).filter(|s| s.input == k) {
            let (keys, idx) = Self::keys(ctx, side, self.inputs, k, &own).await?;
            side.rows.insert(&keys, &take_record_batch(rows, &idx)?).await?;
        }
        Ok(())
    }

    /// The view's rows for a delta of input `k`; with `keep`, the delta joins the state after.
    pub(crate) async fn apply(
        &mut self,
        ctx: &SessionContext,
        k: usize,
        delta: &RecordBatch,
        keep: bool,
    ) -> Result<Option<RecordBatch>> {
        let n = self.inputs;
        if self.edges.iter().any(|e| e.kept.is_some_and(|s| e.sides[1 - s].input == k)) {
            self.bound = 0;
            let out = self.rejoin(ctx, k, delta).await?;
            if keep {
                self.load(ctx, k, delta).await?;
            }
            return Ok(out);
        }
        let mut rows: Rows = (0..n).map(|_| None).collect();
        rows[k] = Some((delta.clone(), weights(delta)?));
        let mut done = vec![false; self.edges.len()];
        while let Some(e) = (0..self.edges.len())
            .find(|&e| !done[e] && self.edges[e].sides.iter().any(|s| rows[s.input].is_some()))
        {
            done[e] = true;
            let edge = &self.edges[e];
            let near = (rows[edge.sides[1].input].is_some()) as usize;
            let (from, to) = (&edge.sides[near], &edge.sides[1 - near]);
            if rows[to.input].is_some() {
                continue;
            }
            let (keys, _) =
                Self::keys(ctx, from, n, from.input, rows[from.input].as_ref().expect("known")).await?;
            if let Some(found) = to.rows.probe(&keys).await? {
                let w = weights(&found)?;
                rows[to.input] = Some((found, w));
            }
        }
        self.bound = rows.iter().flatten().map(|r| r.0.num_rows()).sum();
        let out = self.linear.run(ctx, &chunks(&rows)).await?;
        if keep {
            self.load(ctx, k, delta).await?;
        }
        Ok(out)
    }

    /// The rows for a delta of input `k` that changes which rows a join keeps unmatched: over the
    /// state rows the delta's keys reach through the joins, both ways and in turn until no new key
    /// (closed under every join), the plan with input `k` after the delta less the plan before it.
    async fn rejoin(
        &mut self,
        ctx: &SessionContext,
        k: usize,
        delta: &RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        let (n, delta) = (self.inputs, weighted(delta, &weights(delta)?)?);
        let (mut held, mut seen): (Vec<Vec<RecordBatch>>, Vec<HashSet<Vec<u8>>>) =
            ((0..n).map(|_| vec![]).collect(), (0..n).map(|_| HashSet::new()).collect());
        let mut probed: Vec<[HashSet<Key>; 2]> = self.edges.iter().map(|_| Default::default()).collect();
        let mut grown = true;
        while std::mem::take(&mut grown) {
            for (e, edge) in self.edges.iter().enumerate() {
                for s in [0, 1] {
                    let (from, to) = (&edge.sides[s], &edge.sides[1 - s]);
                    let mut keys = vec![];
                    for b in held[from.input].iter().chain((from.input == k).then_some(&delta)) {
                        let (found, _) =
                            Self::keys(ctx, from, n, from.input, &(b.clone(), weights(b)?)).await?;
                        let new = found.into_iter().flatten().filter(|key| probed[e][s].insert(*key));
                        keys.extend(new.map(Some));
                    }
                    let found = if keys.is_empty() { None } else { to.rows.probe(&keys).await? };
                    if let Some(fresh) = found.map(|f| fresh(&f, &mut seen[to.input])).transpose()?.flatten()
                    {
                        held[to.input].push(fresh);
                        grown = true;
                    }
                }
            }
        }
        let mut rows: Rows = held.iter().map(|h| stack(h)).collect::<Result<_>>()?;
        let before = rows[k].take();
        let after = stack(&before.iter().map(|b| b.0.clone()).chain([delta]).collect::<Vec<_>>())?;
        let mut out = vec![];
        for (side, sign) in [(after, 1i8), (before, -1)] {
            rows[k] = side;
            self.bound += rows.iter().flatten().map(|r| r.0.num_rows()).sum::<usize>();
            if let Some(b) = self.linear.run(ctx, &chunks(&rows)).await? {
                out.push(weighted(&b, &weights(&b)?.iter().map(|w| w * sign).collect::<Vec<_>>())?);
            }
        }
        let Some(first) = out.first() else { return Ok(None) };
        let out = consolidate(&concat_batches(&first.schema(), &out)?)?;
        Ok(Some(out).filter(|b| b.num_rows() > 0))
    }

    /// Input `k` has sent every row below `pos`: drops the rows of `_parent` joins that can match
    /// nothing more.
    pub(crate) async fn advanced(&mut self, k: usize, pos: &Pos) -> Result<()> {
        for e in &mut self.edges {
            for s in 0..2 {
                let (this, other) = (e.sides[s].family, e.sides[1 - s].family);
                if e.sides[s].input != k {
                    continue;
                }
                let (rows, pos) = (&mut e.sides[1 - s].rows, pos.clone());
                match (this, other) {
                    // A child of P leaves once P has come.
                    (Some(true), Some(false)) => {
                        rows.retain(move |c| c.0.len() < 2 || Pos(c.0[..c.0.len() - 1].to_vec()) >= pos)
                            .await?
                    }
                    // A parent at P leaves once every child below P has come.
                    (Some(false), Some(true)) => {
                        rows.retain(move |p| PosRange::children(p.clone()).hi.is_none_or(|hi| hi > pos))
                            .await?
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    pub(crate) fn positions_of(&self, k: usize) -> Option<bool> {
        self.linear.positions_of(k)
    }

    #[cfg(test)]
    /// Rows of input `k` held in memory.
    pub(crate) fn held(&self, k: usize) -> usize {
        self.edges.iter().flat_map(|e| &e.sides).filter(|s| s.input == k).map(|s| s.rows.held()).sum()
    }

    #[cfg(test)]
    /// Rows the plan ran over at the last delta: the delta and the rows its joins found.
    pub(crate) fn bound(&self) -> usize {
        self.bound
    }

    #[cfg(test)]
    /// Spilled runs of every side.
    pub(crate) fn runs(&self) -> usize {
        self.edges.iter().flat_map(|e| &e.sides).map(|s| s.rows.runs()).sum()
    }
}

/// `parts` (rows of one input) as one weighted chunk; `None` when there are none.
fn stack(parts: &[RecordBatch]) -> Result<Option<(RecordBatch, Vec<i8>)>> {
    let Some(first) = parts.first() else { return Ok(None) };
    let rows = consolidate(&concat_batches(&first.schema(), parts)?)?;
    let w = weights(&rows)?;
    Ok(Some((rows, w)))
}

/// The rows of `rows` not in `seen` (by value, weight aside), which then holds them.
fn fresh(rows: &RecordBatch, seen: &mut HashSet<Vec<u8>>) -> Result<Option<RecordBatch>> {
    let data: Vec<usize> =
        (0..rows.num_columns()).filter(|&i| rows.schema().field(i).name() != WEIGHT).collect();
    let data = rows.project(&data)?;
    let fields = data.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let encoded = RowConverter::new(fields)?.convert_columns(data.columns())?;
    let new: Vec<bool> =
        (0..rows.num_rows()).map(|i| seen.insert(encoded.row(i).as_ref().to_vec())).collect();
    let rows = filter_record_batch(rows, &new.into())?;
    Ok(Some(rows).filter(|r| r.num_rows() > 0))
}
