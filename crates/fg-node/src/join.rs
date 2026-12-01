//! Joins in views (core-model §5, O3): symmetric hash joins on Z-set deltas. Each side of each
//! equi-join keeps its input's rows keyed by that side's join key (`spill::Keyed`, bounded memory);
//! a key may read one input only. A delta of input `k` walks the joins out from `k`: the rows known
//! so far give keys, which probe the next side's state. The view's plan then runs over the delta and
//! the rows found only, never over a side whole (Δa⋈b, then a'⋈Δb), and the delta joins its own
//! sides' state. A fixed table is a side loaded once; an edit of it arrives as a delta of −old/+new
//! rows (`edits`) and rejoins only the keys it touches. NULL keys never match.
//!
//! A join that keeps unmatched rows of one side (LEFT, semi, anti) is linear only while its other
//! side never changes, so a delta of that side is refused. For a `_parent` = `_id` join the state
//! stays small: a child sits at `P ++ [i]` below its parent `P`, so a parent leaves memory once the
//! children's `Advanced` passes `P`'s last child, and a child once the parents' `Advanced` passes `P`.

use crate::aggregate::Source;
use crate::spill::{Keyed, Spill, consolidate, keys_of};
use crate::zset::{Chunk, Linear, df, weighted, weights};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{BooleanArray, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::SessionContext;
use fg_model::Result;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_store::objstore::Store;
use fg_store::tables;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use lance::deps::datafusion;
use std::collections::HashSet;

/// The tables `plan` scans, as named: `t`, or `fg.errors` for a system dataset.
pub(crate) fn scans(plan: &LogicalPlan) -> Vec<String> {
    match plan {
        LogicalPlan::TableScan(s) => vec![
            s.table_name
                .schema()
                .map_or(s.table_name.table().to_owned(), |d| format!("{d}.{}", s.table_name.table())),
        ],
        p => p.inputs().into_iter().flat_map(scans).collect(),
    }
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
        if self.edges.iter().any(|e| e.kept.is_some_and(|s| e.sides[1 - s].input == k)) {
            return Err(df("a change to a table a view joins keeping unmatched rows"));
        }
        self.bound = rows.iter().flatten().map(|r| r.0.num_rows()).sum();
        let out = self.linear.run(ctx, &chunks(&rows)).await?;
        if keep {
            self.load(ctx, k, delta).await?;
        }
        Ok(out)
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

    /// Inputs whose changes a join keeping unmatched rows of its other side cannot take.
    pub(crate) fn changing(&self) -> Vec<usize> {
        self.edges.iter().filter_map(|e| e.kept.map(|s| e.sides[1 - s].input)).collect()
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

/// A version of a stored table as a view reads it: its id, Lance version, and the catalog files
/// and recipes of its computed columns at that version.
#[derive(Clone)]
pub(crate) struct Version {
    pub table: TableId,
    pub lance: u64,
    pub files: Vec<File>,
    pub recipes: Vec<Recipe>,
}

impl Version {
    /// The visible rows of fragment `f`, columns `columns` (none: all; computed ones overlaid), and
    /// `_rowaddr`.
    async fn fragment(&self, store: &Store, f: FileId, columns: &[&str]) -> Result<Vec<RecordBatch>> {
        let (files, recipes) = (self.files.clone(), self.recipes.clone());
        let rows = tables::fragment_rows(
            store,
            self.table,
            self.lance,
            f,
            files,
            (recipes, &Default::default()),
            None,
        )
        .await?;
        let pick = |b: RecordBatch| -> Result<RecordBatch> {
            let schema = b.schema();
            let all = schema.fields().iter().map(|f| f.name().as_str()).filter(|c| *c != "_rowaddr");
            let named: Vec<&str> = if columns.is_empty() { all.collect() } else { columns.to_vec() };
            let idx = named.iter().chain(&["_rowaddr"]).map(|c| b.schema().index_of(c));
            Ok(b.project(&idx.collect::<std::result::Result<Vec<_>, _>>()?)?)
        };
        rows.try_collect::<Vec<_>>().await?.into_iter().map(pick).collect()
    }
}

/// The edits of a table from `old` to `new`, columns `columns`, as one consolidated delta: rows
/// deleted or replaced at −1 with their old values, added rows at +1, and the rows of fragments
/// `cells` (whose computed columns changed) as −old/+new, so that only rows that changed remain.
/// Rows are read per touched fragment.
pub(crate) async fn edits(
    store: &Store,
    old: &Version,
    new: &Version,
    cells: &[FileId],
    columns: &[&str],
) -> Result<Option<RecordBatch>> {
    let diff = tables::version_diff(store, old.table, old.lance, new.lance).await?;
    let gone: HashSet<u64> = diff.deleted.iter().map(|d| u64::from(d.0)).collect();
    let mut from_old: Vec<FileId> =
        diff.deleted.iter().map(|d| d.0.file()).chain(cells.iter().copied()).collect();
    from_old.sort();
    from_old.dedup();
    let mut parts = vec![];
    for f in &from_old {
        for b in old.fragment(store, *f, columns).await? {
            let addrs = b.column(b.num_columns() - 1).as_primitive::<UInt64Type>();
            let keep: BooleanArray = addrs
                .iter()
                .map(|a| Some(cells.contains(f) || gone.contains(&a.unwrap_or_default())))
                .collect();
            let b = filter_record_batch(&b, &keep)?;
            parts.push(weighted(
                &b.project(&(0..b.num_columns() - 1).collect::<Vec<_>>())?,
                &vec![-1; b.num_rows()],
            )?);
        }
    }
    for f in diff.added.iter().chain(cells.iter().filter(|f| !diff.added.contains(f))) {
        for b in new.fragment(store, *f, columns).await? {
            parts.push(weighted(
                &b.project(&(0..b.num_columns() - 1).collect::<Vec<_>>())?,
                &vec![1; b.num_rows()],
            )?);
        }
    }
    let Some(first) = parts.first() else { return Ok(None) };
    let delta = consolidate(&concat_batches(&first.schema(), &parts)?)?;
    Ok(Some(delta).filter(|d| d.num_rows() > 0))
}

#[allow(dead_code)] // N-cell's follow feed calls it (requests/N-cell.md)
/// A recompute's source: the stored rows of a table at a version (`scan_after`), then the rows a
/// live tail holds.
pub(crate) struct Stored {
    pub store: Store,
    pub version: Version,
    pub columns: Vec<String>,
    pub tail: Option<Box<dyn Source>>,
}

impl Source for Stored {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>> {
        Box::pin(async move {
            let columns: Vec<&str> = self.columns.iter().map(String::as_str).collect();
            let (v, t) = (&self.version, self.version.table);
            let stored = tables::scan_after(&self.store, t, v.lance, None, &columns).await?;
            Ok(match &self.tail {
                Some(tail) => stored.chain(tail.scan().await?).boxed(),
                None => stored,
            })
        })
    }
}
