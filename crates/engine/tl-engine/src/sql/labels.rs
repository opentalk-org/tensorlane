//! Where rows come from: the evidence behind the system columns `_id`, `_job`, `_call`, `_source`, `_parent` and
//! `_cursor`. It is only read for a query that names one of them.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use serde::{Deserialize, Serialize};
use tl_columns::{dense_ids, render_ids};
use tl_core::{Result, invalid, runtime};
use tl_graph::{LineageId, NodeId, ROW_COLUMNS};
use tl_sql::{RowParents, RowProvenance, Writer};
use tl_tables::{RowRun, TableStore};
use tl_types::{NodeState, RowOrigin, RowSource, TableRoot};

use crate::rows::read_integers;

/// Parents whose IDs one query holds in memory.
const MAX_PARENTS: u64 = 4 << 20;

/// Names the rows of one table version. Serializable, since any peer may need it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RowLabels {
    ids: RowIds,
    pub provenance: Arc<RowProvenance>,
}

impl RowLabels {
    /// Name rows by their position, for a table that never loses one.
    pub(crate) fn by_position(node: &NodeId) -> Self {
        let ids = RowIds { node: node.clone(), runs: None };
        Self { ids, provenance: Arc::new(RowProvenance { writers: Vec::new(), parents: None }) }
    }

    /// The columns `_pos` and `_id` of these rows, as `tl_graph::ROW_COLUMNS` declares them.
    pub fn page(&self, rows: Range<u64>) -> Result<RecordBatch> {
        let positions: Vec<_> = rows.collect();
        let place: ArrayRef = Arc::new(Int64Array::from_iter_values(positions.iter().map(|row| *row as i64)));
        let [(pos, _), (id, _)] = ROW_COLUMNS;
        RecordBatch::try_from_iter([(pos, place), (id, self.ids.render(&positions)?)]).map_err(runtime)
    }
}

/// IDs by position. Without runs, IDs are positions.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RowIds {
    node: NodeId,
    runs: Option<Vec<RowRun>>,
}

impl RowIds {
    pub async fn read(tables: &TableStore, source: &RowSource) -> Result<Self> {
        let runs = match &source.index {
            Some(index) => Some(tables.row_index(index).await?.runs),
            None => None,
        };
        Ok(Self { node: source.node.clone(), runs })
    }

    fn render(&self, positions: &[u64]) -> Result<ArrayRef> {
        let Some(runs) = &self.runs else { return Ok(render_ids(dense_ids(&self.node, positions))) };
        let id = |position: &u64| {
            let at = runs.partition_point(|run| run.end <= *position);
            let run = runs.get(at).ok_or_else(|| invalid(format!("the table has no row {position}")))?;
            let start = at.checked_sub(1).map_or(0, |before| runs[before].end);
            Ok(run.row_id + (position - start))
        };
        Ok(render_ids(dense_ids(&self.node, &positions.iter().map(id).collect::<Result<Vec<_>>>()?)))
    }

    pub fn names(&self, positions: &[u64]) -> Result<Vec<String>> {
        let ids = self.render(positions)?;
        Ok(ids.as_string::<i32>().iter().flatten().map(str::to_owned).collect())
    }
}

/// Which of the evidence a query needs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Wanted {
    pub writers: bool,
    pub parents: bool,
}

/// One table version and what its commit or its run knows about it.
pub(crate) struct Labelled<'a> {
    pub root: &'a TableRoot,
    pub port: &'a str,
    /// Its own rows, if no result says whose they are.
    pub own: RowSource,
    pub node: Option<&'a NodeState>,
}

/// Whose rows a table has: those of another one, if it only adds values to them.
pub(crate) fn identity<'a>(own: &'a RowSource, node: Option<&'a NodeState>) -> &'a RowSource {
    match node.map(|node| &node.origin) {
        Some(RowOrigin::Same(source)) if source.rows == own.rows => source,
        _ => own,
    }
}

/// Who writes rows, as `RowBlock::writer_lineage` keeps it: the operation, the run, and the unit if only one
/// wrote the block.
pub(crate) fn lineage(node: &NodeId, run: Option<(&str, Option<u32>)>) -> String {
    match run {
        None => node.0.clone(),
        Some((run, None)) => format!("{} {run}", node.0),
        Some((run, Some(partition))) => format!("{} {run} {partition}", node.0),
    }
}

/// ID of a call in the table `calls`.
pub(crate) fn call_id(run: &str, node: &str, partition: impl std::fmt::Display) -> String {
    format!("{run}/{node}/{partition}")
}

fn writer(end: u64, lineage: &str, own: &NodeId, name: impl Fn(&NodeId) -> Option<String>) -> Writer {
    let mut parts = lineage.split(' ');
    // Edits of a user carry no writer. They belong to the table itself.
    let node =
        parts.next().filter(|node| !node.is_empty()).map_or_else(|| own.clone(), |n| LineageId(n.to_owned()));
    let run = parts.next().map(str::to_owned);
    let call = run.as_ref().zip(parts.next()).map(|(run, partition)| call_id(run, &node.0, partition));
    (end, name(&node).unwrap_or_else(|| node.0.clone()), run, call)
}

impl Labelled<'_> {
    /// Read the evidence. `name` tells how the source calls an operation.
    pub async fn labels(
        &self,
        tables: &TableStore,
        wanted: Wanted,
        name: impl Fn(&NodeId) -> Option<String>,
    ) -> Result<RowLabels> {
        let ids = RowIds::read(tables, identity(&self.own, self.node)).await?;
        let mut writers = Vec::new();
        if wanted.writers {
            let index = tables.row_index(self.root).await?;
            writers.extend(index.writers.iter().map(|(end, text)| writer(*end, text, &self.own.node, &name)));
        }
        let parents = if wanted.parents { Some(self.parents(tables).await?) } else { None };
        Ok(RowLabels { ids, provenance: Arc::new(RowProvenance { writers, parents }) })
    }

    async fn parents(&self, tables: &TableStore) -> Result<RowParents> {
        let Some(node) = self.node else { return Ok(RowParents::Independent) };
        let few = |rows: u64| {
            let message =
                || format!("_parent and _cursor are limited to tables with {MAX_PARENTS} parent rows");
            if rows > MAX_PARENTS { Err(invalid(message())) } else { Ok(()) }
        };
        match &node.origin {
            RowOrigin::Own => Ok(RowParents::Independent),
            RowOrigin::Same(_) => Ok(RowParents::Inherited),
            RowOrigin::Each(source) => {
                few(source.rows)?;
                let counts = match node.result.counts.get(self.port) {
                    Some(counts) => read_integers(tables, counts).await?,
                    None => vec![1; usize::try_from(source.rows).map_err(runtime)?],
                };
                let rows: Vec<_> = (0..).zip(&counts).filter(|(_, count)| **count > 0).collect();
                let positions: Vec<u64> = rows.iter().map(|(row, _)| *row).collect();
                let ids = RowIds::read(tables, source).await?.names(&positions)?;
                let mut end = 0;
                let ends = rows.iter().map(|(_, count)| {
                    end += count.unsigned_abs();
                    end
                });
                Ok(RowParents::Emitted(ends.zip(ids).collect()))
            }
            RowOrigin::Joined(sources) => {
                few(sources.iter().map(|source| source.rows).sum())?;
                let mut all = Vec::new();
                for source in sources {
                    let positions: Vec<_> = (0..source.rows).collect();
                    all.extend(RowIds::read(tables, source).await?.names(&positions)?);
                }
                Ok(RowParents::Union(all))
            }
        }
    }
}
