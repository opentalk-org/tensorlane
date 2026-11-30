//! Joins in views (core-model §5, O3). A join with a fixed side is linear: per chunk, the live
//! rows' join keys probe the fixed side, and the view's plan runs with the fixed table bound to the
//! rows found, never to the whole table. The fixed side is read once, as a stream, into sorted
//! chunks of at most `budget` bytes. One chunk stays in memory; more spill to the node's store as
//! Arrow IPC files with a key-map run each (`value_keys` of the join key → `Loc`, rows of equal keys
//! adjacent), so memory stays bounded whatever the fixed side's size. NULL keys never match.
//!
//! A join of two live inputs keeps each input's rows: a chunk of one joins the other's rows so far
//! (Δa⋈b, then a'⋈Δb). For a `_parent` = `_id` join the state stays bounded: a child sits at
//! `P ++ [i]` below its parent `P`, so a parent leaves once the children's `Advanced` passes
//! `P`'s last child, and a child once the parents' `Advanced` passes `P`.

#![allow(dead_code)] // until N-cell's `engine::build` runs `view::View`

use crate::zset::{df, positions, weights};
use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use datafusion::arrow::compute::{concat_batches, filter_record_batch, take_record_batch};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan, LogicalPlanBuilder};
use fg_logic::keys::value_keys;
use fg_model::Result;
use fg_model::formats::{Loc, encode};
use fg_model::ids::{FileId, Key, Pos, PosRange};
use fg_store::keymap::{Run, lookup};
use fg_store::objstore::Store;
use futures::stream::{BoxStream, StreamExt};
use lance::deps::datafusion;
use object_store::path::Path;

/// The tables `plan` scans.
pub(crate) fn scans(plan: &LogicalPlan) -> Vec<String> {
    match plan {
        LogicalPlan::TableScan(s) => vec![s.table_name.table().to_owned()],
        p => p.inputs().into_iter().flat_map(scans).collect(),
    }
}

pub(crate) fn joins(plan: &LogicalPlan) -> Vec<&datafusion::logical_expr::Join> {
    let mut out: Vec<_> = plan.inputs().into_iter().flat_map(joins).collect();
    if let LogicalPlan::Join(j) = plan {
        out.push(j);
    }
    out
}

/// A join of a live side with a fixed table.
pub(crate) struct FixedJoin {
    pub table: String,
    /// The fixed side's key column.
    pub key: String,
    /// The live side's key, as the one column of a plan over the live side.
    pub probe: LogicalPlan,
}

/// The fixed-side joins of `plan`, whose live tables are `live`. A fixed side that must keep its
/// unmatched rows (a right or full join to it) cannot be probed, and is refused.
pub(crate) fn fixed_joins(plan: &LogicalPlan, live: &[String]) -> Result<Vec<FixedJoin>> {
    let mut out = vec![];
    for j in joins(plan) {
        let (l, r) = (scans(&j.left), scans(&j.right));
        let is_live = |s: &[String]| s.iter().any(|t| live.contains(t));
        let fixed_right = match (is_live(&l), is_live(&r), r.len(), l.len()) {
            (true, false, 1, _) => true,
            (false, true, _, 1) => false,
            _ => continue,
        };
        let kept = match fixed_right {
            true => matches!(
                j.join_type,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            ),
            false => matches!(
                j.join_type,
                JoinType::Inner | JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
            ),
        };
        let Some((le, re)) = j.on.first().filter(|_| kept) else {
            return Err(df(format!(
                "a {} join keeps unmatched rows of a fixed table, or has no equality",
                j.join_type
            )));
        };
        let (live_key, fixed_key, side, table) = match fixed_right {
            true => (le, re, &j.left, &r[0]),
            false => (re, le, &j.right, &l[0]),
        };
        let Expr::Column(key) = fixed_key else { return Err(df("a fixed-side join key must be a column")) };
        let probe =
            LogicalPlanBuilder::from(side.as_ref().clone()).project([live_key.clone().alias("__fg_key")]);
        let probe = probe.and_then(LogicalPlanBuilder::build).map_err(df)?;
        out.push(FixedJoin { table: table.clone(), key: key.name.clone(), probe });
    }
    Ok(out)
}

/// The inputs `(parent, child)` of a `_parent` = `_id` join between two live inputs.
pub(crate) fn parent_join(plan: &LogicalPlan, live: &[String]) -> Option<(usize, usize)> {
    let input = |p: &LogicalPlan| scans(p).iter().find_map(|t| live.iter().position(|l| l == t));
    joins(plan).into_iter().find_map(|j| {
        let (l, r) = (input(&j.left)?, input(&j.right)?);
        j.on.iter().find_map(|pair| match pair {
            (Expr::Column(a), Expr::Column(b)) if a.name == "_parent" && b.name == "_id" => Some((r, l)),
            (Expr::Column(a), Expr::Column(b)) if a.name == "_id" && b.name == "_parent" => Some((l, r)),
            _ => None,
        })
    })
}

/// A fixed side, sorted by key: in memory, or spilled.
pub(crate) struct Fixed {
    schema: SchemaRef,
    side: Side,
}

enum Side {
    Memory { rows: RecordBatch, index: Vec<(Key, Loc)> },
    Spilled { store: Store, runs: Vec<(Run, Path)> },
}

/// `batches` sorted by the value keys of `key`, rows with a NULL key dropped, and the rows of
/// each key as `Loc`s into file `file`.
fn sorted(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    key: &str,
    file: u64,
) -> Result<(RecordBatch, Vec<(Key, Loc)>)> {
    let all = concat_batches(schema, batches)?;
    let column = all.column_by_name(key).ok_or_else(|| df(format!("no join key {key}")))?;
    let keys = value_keys(column.as_ref())?;
    let mut order: Vec<u32> = (0..all.num_rows() as u32).filter(|&i| column.is_valid(i as usize)).collect();
    order.sort_by_key(|&i| keys[i as usize]);
    let rows = take_record_batch(&all, &UInt32Array::from(order.clone()))?;
    let mut index: Vec<(Key, Loc)> = vec![];
    for (at, i) in order.iter().enumerate() {
        match index.last_mut() {
            Some((k, loc)) if *k == keys[*i as usize] => loc.n += 1,
            _ => index.push((keys[*i as usize], Loc { file: FileId(file), row: at as u32, n: 1 })),
        }
    }
    Ok((rows, index))
}

impl Fixed {
    /// Reads `rows` (the fixed table, streamed) keyed by column `key`; past `budget` bytes it spills
    /// to `store` under `dir`.
    pub(crate) async fn build(
        schema: SchemaRef,
        mut rows: BoxStream<'_, Result<RecordBatch>>,
        key: &str,
        budget: usize,
        store: &Store,
        dir: &str,
    ) -> Result<Fixed> {
        let (mut pending, mut bytes, mut runs) = (vec![], 0, vec![]);
        loop {
            let next = rows.next().await.transpose()?;
            let end = next.is_none();
            if let Some(b) = next {
                bytes += b.get_array_memory_size();
                pending.push(b);
            }
            if end && runs.is_empty() {
                let (rows, index) = sorted(&schema, &pending, key, 0)?;
                return Ok(Fixed { schema, side: Side::Memory { rows, index } });
            }
            if (bytes > budget || end) && !pending.is_empty() {
                let n = runs.len() as u64;
                let (rows, index) = sorted(&schema, &std::mem::take(&mut pending), key, n)?;
                let mut w = StreamWriter::try_new(vec![], &schema)?;
                w.write(&rows)?;
                let data = Path::from(format!("{dir}/s{n}.arrow"));
                store.put(&data, w.into_inner()?.into()).await?;
                let run = encode(&index)?;
                let (path, tail) = (Path::from(format!("{dir}/s{n}.km")), 0..run.len() as u64);
                store.put(&path, run.into()).await?;
                runs.push((Run { path, tail }, data));
                bytes = 0;
            }
            if end {
                return Ok(Fixed { schema, side: Side::Spilled { store: store.clone(), runs } });
            }
        }
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn spilled(&self) -> bool {
        matches!(self.side, Side::Spilled { .. })
    }

    /// The fixed rows whose key is among the value keys of `keys` (NULLs match nothing).
    pub(crate) async fn probe(&self, keys: &dyn Array) -> Result<RecordBatch> {
        let mut want: Vec<Key> = value_keys(keys)?
            .into_iter()
            .enumerate()
            .filter(|(i, _)| keys.is_valid(*i))
            .map(|e| e.1)
            .collect();
        want.sort();
        want.dedup();
        let pick = |rows: &RecordBatch, locs: &mut dyn Iterator<Item = Loc>| -> Result<RecordBatch> {
            let idx: UInt32Array = locs.flat_map(|l| l.row..l.row + l.n).collect();
            Ok(take_record_batch(rows, &idx)?)
        };
        let mut found = vec![];
        match &self.side {
            Side::Memory { rows, index } => {
                let mut locs = want
                    .iter()
                    .filter_map(|k| index.binary_search_by_key(k, |e| e.0).ok().map(|i| index[i].1));
                found.push(pick(rows, &mut locs)?);
            }
            Side::Spilled { store, runs } => {
                for (run, data) in runs {
                    let locs: Vec<Loc> = lookup::<Loc>(store, std::slice::from_ref(run), &want)
                        .await?
                        .into_iter()
                        .flatten()
                        .collect();
                    if locs.is_empty() {
                        continue;
                    }
                    let bytes = store.get(data, 0..store.head(data).await?.unwrap_or_default()).await?;
                    let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
                    let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
                    let rows = concat_batches(&self.schema, &batches)?;
                    found.push(pick(&rows, &mut locs.into_iter())?);
                }
            }
        }
        Ok(concat_batches(&self.schema, &found)?)
    }
}

/// The rows each live input of a live join has sent so far, with their weights.
pub(crate) struct Live {
    held: Vec<Option<(RecordBatch, Vec<i8>)>>,
    /// `(parent, child)` inputs of a `_parent` join.
    parent: Option<(usize, usize)>,
}

impl Live {
    pub(crate) fn new(inputs: usize, parent: Option<(usize, usize)>) -> Live {
        Live { held: (0..inputs).map(|_| None).collect(), parent }
    }

    /// What every input holds.
    pub(crate) fn held(&self, k: usize) -> Option<(&RecordBatch, &[i8])> {
        self.held[k].as_ref().map(|(b, w)| (b, w.as_slice()))
    }

    /// Adds a chunk of input `k`, after it was joined with the others.
    pub(crate) fn add(&mut self, k: usize, rows: &RecordBatch) -> Result<()> {
        let w = weights(rows)?;
        self.held[k] = Some(match self.held[k].take() {
            None => (rows.clone(), w),
            Some((held, mut hw)) => {
                hw.extend(w);
                (concat_batches(&held.schema(), [&held, rows])?, hw)
            }
        });
        Ok(())
    }

    /// Input `k` has sent every row below `pos`: drops the rows that can match nothing more.
    pub(crate) fn advanced(&mut self, k: usize, pos: &Pos) -> Result<()> {
        let Some((parent, child)) = self.parent else { return Ok(()) };
        // A parent at P leaves once every child below P has come; a child of P once P has.
        let drop_from = match k {
            k if k == child => parent,
            k if k == parent => child,
            _ => return Ok(()),
        };
        let gone = |p: &Pos| match k == child {
            true => PosRange::children(p.clone()).hi.is_some_and(|hi| hi <= *pos),
            false => p.0.len() > 1 && Pos(p.0[..p.0.len() - 1].to_vec()) < *pos,
        };
        let Some((rows, w)) = self.held[drop_from].take() else { return Ok(()) };
        let keep: Vec<bool> = positions(&rows)?.iter().map(|p| !gone(p)).collect();
        let w = w.into_iter().zip(&keep).filter(|e| *e.1).map(|e| e.0).collect();
        let rows = filter_record_batch(&rows, &keep.into())?;
        self.held[drop_from] = (rows.num_rows() > 0).then_some((rows, w));
        Ok(())
    }
}
