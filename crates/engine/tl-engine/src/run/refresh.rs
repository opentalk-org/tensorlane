//! Which calls the statements of a cache program select, and drawing new rows over old ones.
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures_util::TryStreamExt;
use tl_columns::{column_id, concat_pages};
use tl_core::{Hash, Result, digest, invalid, runtime};
use tl_graph::{NodeId, OpNode, Schema, SourceMap};
use tl_plan::{CacheStatement, parse_cache};
use tl_run::CommitId;
use tl_tables::{BlockRows, OverlayRequest, Replacement, ScanRequest, TableStore, Tables};
use tl_types::{Commit, NodeResult, NodeState, SliceAction, TableHandle, TableRoot};

use super::collect::Port;
use super::merge::{Source, aligned};
use super::units::driver;
use crate::engine::LocalEngine;
use crate::plan::{SCOPE, key};
use crate::rows::{Cursor, hex, scan};

/// What a query calls the result of one call of a spread.
const CALL: &str = "spread:call";

/// The rows that a call keeps, computes again, or gets back.
pub(crate) const KEEP: usize = 0;
pub(crate) const COMPUTE: usize = 1;
pub(crate) const RESTORE: usize = 2;

/// The branch as a cache program sees it.
pub(crate) struct Before {
    pub branch: String,
    pub id: Option<CommitId>,
    pub commit: Commit,
    pub names: SourceMap,
    pub statements: Vec<Slice>,
}

/// `REFRESH table WHERE predicate`.
pub(crate) struct Slice {
    target: String,
    predicate: String,
    undo: bool,
}

pub(crate) fn slices(cache: Option<&str>) -> Result<Vec<Slice>> {
    let statements = cache.map(parse_cache).transpose()?.unwrap_or_default();
    let slice = |statement| match statement {
        CacheStatement::Refresh { undo, target, predicate: Some(predicate) } => {
            Some(Slice { target: target.to_owned(), predicate: predicate.to_owned(), undo })
        }
        _ => None,
    };
    Ok(statements.into_iter().filter_map(slice).collect())
}

/// How a statement names an operation.
enum Named<'a> {
    Itself,
    /// As the call at this place among those whose rows the table spreads.
    Call(&'a [NodeId], usize),
}

fn named<'a>(names: &'a SourceMap, slice: &Slice, id: &NodeId) -> Option<Named<'a>> {
    let inputs = names.target(&slice.target).into_iter().flatten();
    inputs.map(|input| &input.node).find_map(|node| {
        if node == id {
            return Some(Named::Itself);
        }
        let calls = names.spreads.get(node)?;
        Some(Named::Call(calls, calls.iter().position(|call| call == id)?))
    })
}

impl Before {
    /// What happens to each call of `op`. The last statement that matches one wins.
    pub async fn select(
        &self,
        engine: &LocalEngine,
        op: &OpNode,
        actions: &[SliceAction],
        current: &Source,
        calls: usize,
    ) -> Result<Vec<usize>> {
        let mut choice = vec![KEEP; calls];
        for action in actions {
            let act = if action.undo() { RESTORE } else { COMPUTE };
            let Some((output, predicate)) = action.predicate() else {
                choice.fill(act);
                continue;
            };
            let same = |slice: &&Slice| slice.predicate == predicate && slice.undo == action.undo();
            let mut own = self.statements.iter().filter(same);
            let own = own.find_map(|slice| Some((slice, named(&self.names, slice, &op.id)?)));
            let (slice, named) =
                own.ok_or_else(|| invalid("a cache statement names no table of this operation"))?;
            let rows = self.matching(engine, slice, named, output).await?;
            // Without a call for each row, any row stands for all of them.
            if driver(op).is_none() {
                if !rows.is_empty() {
                    choice.fill(act);
                }
                continue;
            }
            if aligned(op) {
                for row in rows {
                    *choice
                        .get_mut(row as usize)
                        .ok_or_else(|| invalid("a selected row does not exist"))? = act;
                }
                continue;
            }
            // Rows of an expansion select the call that wrote them.
            let counts =
                current.counts.get(output).ok_or_else(|| invalid("the selected port does not exist"))?;
            let mut rows = rows.into_iter().peekable();
            let mut end = 0;
            for (call, count) in counts.values().enumerate() {
                end += count.max(0) as u64;
                while rows.next_if(|row| *row < end).is_some() {
                    choice[call] = act;
                }
            }
        }
        Ok(choice)
    }

    /// Positions of the matching rows in the result of the operation, in order.
    async fn matching(
        &self,
        engine: &LocalEngine,
        slice: &Slice,
        named: Named<'_>,
        port: &str,
    ) -> Result<Vec<u64>> {
        let id = self.id.as_ref().ok_or_else(|| invalid("the branch has no rows to refresh yet"))?;
        let table = if self.names.tables.contains_key(&slice.target) {
            slice.target.as_str()
        } else {
            slice.target.rsplit_once('.').map_or(slice.target.as_str(), |(table, _)| table)
        };
        let table = table.replace('"', "\"\"");
        let branch = self.branch.replace('"', "\"\"");
        let mut commit = self.commit.clone();
        let (from, first) = match named {
            Named::Itself => (format!("\"{branch}\".\"{table}\""), 0),
            Named::Call(calls, place) => {
                // The spread itself may never have been computed, since its readers go to the calls.
                let gone = || invalid(format!("the branch has no rows of {} to refresh yet", slice.target));
                let rows = calls[..place].iter().map(|call| Some(commit.tables.get(&key(call, port))?.rows));
                let first = rows.sum::<Option<u64>>().ok_or_else(gone)?;
                commit.names.insert(CALL.to_owned(), key(&calls[place], port));
                let rows = format!("SELECT c.*, c._pos + {first} AS _pos FROM \"{branch}\".\"{CALL}\" AS c");
                (format!("({rows})"), first)
            }
        };
        let sql =
            format!("SELECT _pos FROM {from} AS \"{table}\" WHERE ({}\n) ORDER BY _pos", slice.predicate);
        let mut pages = engine.select(&self.branch, id, &commit, sql).await?;
        let mut rows = Vec::new();
        while let Some(page) = pages.try_next().await? {
            let page = page.column(0).as_primitive::<Int64Type>();
            rows.extend(page.values().iter().map(|row| *row as u64 - first));
        }
        Ok(rows)
    }
}

/// Whether new values can be drawn over the stored rows of a map without writing the others again.
pub(crate) fn can_overlay(op: &OpNode, choice: &[usize]) -> bool {
    let plain = |schema: &Schema| schema.iter().all(|field| !field.key && !field.ty.contains_blob());
    aligned(op) && op.outputs.len() == 1 && op.outputs.values().all(plain) && !choice.contains(&RESTORE)
}

/// The result before the first active REFRESH. Tables with an overlay still hold it. One that an edit has outdated
/// has no rows anywhere, and only says that there was a REFRESH.
pub(crate) fn original(tables: &TableStore, node: &NodeState) -> Result<NodeResult> {
    let Some(before) = node.original.as_deref() else { return Ok(node.result.clone()) };
    let mut result = before.clone();
    if before.proof.dependencies != node.result.proof.dependencies {
        return Ok(result);
    }
    for (port, table) in &node.result.tables {
        if !result.tables.contains_key(port) {
            result.tables.insert(port.clone(), tables.rollback_overlay(table)?);
        }
    }
    Ok(result)
}

/// Put the rows of `patch` in the place of the selected ones. The table keeps what was there before.
pub(crate) async fn overlay(
    tables: &TableStore,
    schema: &Schema,
    (root, before): (&TableRoot, &TableHandle),
    patch: &Port,
    choice: &[usize],
) -> Result<(TableRoot, TableHandle)> {
    let mut pages = Cursor::new(scan(tables, &patch.written.root, schema, None).await?);
    let blocks = tables.blocks(root).await?;
    let mut replacements = Vec::new();
    for BlockRows { block, rows, shown, .. } in &blocks {
        // Overlays count the rows that the block stores, whether readers see them or not.
        let place =
            |row: u64| shown.as_ref().map_or(row - rows.start, |shown| shown[(row - rows.start) as usize]);
        let selected = rows.clone().filter(|row| choice.get(*row as usize) == Some(&COMPUTE)).map(place);
        let selected: Vec<u64> = selected.collect();
        for places in selected.chunk_by(|a, b| a + 1 == *b) {
            let (mut start_row, mut left) = (places[0], places.len() as u64);
            while left > 0 {
                let rows = pages.next(left).await?;
                let len = rows.num_rows() as u64;
                if len > 0 {
                    let columns = (0..schema.len()).collect();
                    replacements.push(Replacement { block: *block, start_row, columns, rows });
                }
                (start_row, left) = (start_row + len, left - len);
            }
        }
    }
    let slices = tables.write_overlays(SCOPE, root, schema, replacements).await?;
    let request = OverlayRequest { base: root.clone(), slices, keep_refresh_base: true };
    let patched = tables.apply_overlay(request).await?;
    let (old, new) = futures_util::try_join!(values(tables, root, schema), values(tables, &patched, schema))?;
    let version = |(i, known): (usize, &Hash)| {
        // A column that got its old values again keeps its version.
        if old[i] == new[i] { known.clone() } else { digest("table-column-v1", &new[i]) }
    };
    let columns: Vec<_> = before.columns.iter().enumerate().map(version).collect();
    let content = digest("table-content-v1", columns.iter().chain([&root.rows.to_string()]));
    Ok((patched, TableHandle { content, columns, ..before.clone() }))
}

/// Hashes of what readers see of each column, block by block. Only blocks with overlays or hidden rows have to
/// be read for them.
async fn values(tables: &TableStore, root: &TableRoot, schema: &Schema) -> Result<Vec<Vec<Hash>>> {
    let columns = (0..schema.len()).map(|column| tables.chunk_ids(root, column));
    let mut ids: Vec<Vec<Hash>> = futures_util::future::try_join_all(columns)
        .await?
        .iter()
        .map(|column| column.iter().map(hex).collect())
        .collect();
    let blocks = tables.blocks(root).await?;
    for (place, block) in blocks.into_iter().enumerate().filter(|(_, b)| b.overlaid || b.shown.is_some()) {
        let request = ScanRequest {
            table: root.clone(),
            schema: schema.clone(),
            projection: None,
            row_range: Some(block.rows),
            filter_hint: None,
        };
        let pages: Vec<RecordBatch> = tables.scan(request).await?.try_collect().await?;
        let page = concat_pages(&pages)?;
        for (ids, column) in ids.iter_mut().zip(page.columns()) {
            let id = ids.get_mut(place).ok_or_else(|| runtime("a column has too few blocks"))?;
            *id = column_id(column)?.0;
        }
    }
    Ok(ids)
}
