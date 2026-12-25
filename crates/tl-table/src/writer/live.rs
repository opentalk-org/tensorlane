//! Binding a live output to its parent's final block layout.
//!
//! A live child streams while its parent is still open, so its block cuts
//! are chosen before the parent's are known. Deletions and allocation gaps
//! leave the parent with partial or empty blocks, and an unfiltered live
//! output is recorded as aligned, which requires equal rows and blocks.
use crate::{
    filter::Filter,
    table::Block,
    tables::tables,
    writer::{Alignment, Buffer, Layout, Table, TableRoot, WriteUnit},
};
use tl_core::{Error, Result, invalid};
use tl_owner::Owner;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

impl Layout {
    /// A stored table with the blocks this output will have, if one is known
    /// before the output is complete. `WriteUnit::cuts` also covers spreads.
    pub fn cuts(&self) -> Option<&TableRoot> {
        match self {
            Layout::Aligned(root) | Layout::Transient(Some(root)) => Some(root),
            Layout::Live { cuts, filtered: false, .. } => cuts.as_ref(),
            _ => None,
        }
    }
}

/// Bind a complete live output to the closed parent `root`. An unfiltered
/// output with the parent's row count but other cuts is rewritten to the
/// parent's layout. An output written through an `Alignment` (`aligned`, or
/// rewritten here) already carries the parent's block identities, so it must
/// not be remapped from ordinals again. It still needs the parent's exact
/// rows and blocks. Every other mismatch stays a strict `bind_live` error.
pub async fn bind_live<S: ObjectStore>(
    unit: &WriteUnit,
    store: &Owner<S>,
    root: &TableRoot,
    mut table: Table,
    filter: Option<Filter>,
    mut aligned: bool,
) -> Result<Table> {
    if !aligned && filter.is_none() && table.root.rows == root.rows && table.root.blocks != root.blocks {
        table = match splice(unit, store, &table, root).await? {
            Some(spliced) => spliced,
            None if unit.is_transient() => recut(unit, store, &table, root).await?,
            None => relayout(unit, store, &table, root).await?,
        };
        aligned = true;
    }
    if !aligned {
        Filter::bind_live(store, root, &mut table, filter)?;
    } else if filter.is_some() || table.root.rows != root.rows || table.root.blocks != root.blocks {
        return Err(invalid(format!(
            "incomplete live row projection: {} rows in {} blocks, parent {} rows in {} blocks",
            table.root.rows, table.root.blocks, root.rows, root.blocks
        )));
    }
    Ok(table)
}

/// Without payload I/O, reuse each written block for the parent block of
/// equal width and write zero-row tombstones for the empty parent blocks.
/// This applies only when the written widths equal the parent's non-empty
/// widths in order. Keyed schemas are excluded because their key index is
/// addressed by block ordinal.
pub(super) async fn splice<S: ObjectStore>(
    unit: &WriteUnit,
    store: &Owner<S>,
    written: &Table,
    root: &TableRoot,
) -> Result<Option<Table>> {
    if written.schema.iter().any(|field| field.key) {
        return Ok(None);
    }
    let parent = store.read(|tx, _| crate::table::Table::open(tx, &root.content))?;
    // Compare widths in one pass with two cursors; headers are not retained.
    let matches = store.read(|tx, _| {
        let mut source = 0;
        for index in 0..root.blocks {
            let rows = parent.block(tx, index)?.rows;
            if rows == 0 {
                continue;
            }
            if source == written.root.blocks || written.block(tx, source)?.rows != rows {
                return Ok(false);
            }
            source += 1;
        }
        Ok(source == written.root.blocks)
    })?;
    if !matches {
        return Ok(None);
    }
    let mut table = Table::new(&written.namespace, &written.schema)?;
    let mut alignment = Alignment::open(store, &mut table, root, unit.is_transient())?;
    let mut next = 0;
    for index in 0..root.blocks {
        unit.check()?;
        let mut block = alignment.take(store, index)?;
        if block.rows == 0 {
            block.columns = vec![ArtifactId::default(); written.schema.len()];
            block.slices.clear();
            block.bounds.clear();
        } else {
            let source = store.read(|tx, _| written.block(tx, next))?;
            if source.rows != block.rows {
                return Err(Error::PlanStale);
            }
            block.columns = source.columns;
            block.slices = source.slices;
            block.bounds = source.bounds;
            next += 1;
        }
        store.write(|tx, _| table.set_block(tx, index, &block))?;
        table.root.blocks += 1;
        table.root.rows += block.rows;
    }
    table.inline_rows = written.inline_rows.clone();
    unit.live(store)?;
    alignment.finish(store, &mut table, unit.is_transient()).await?;
    Ok(Some(table))
}

/// `relayout` for a temporary output, which has fingerprints and no payload to
/// read back. A block over other cuts is named by the ranges it covers, so
/// equal rows cut the same way still compare equal.
async fn recut<S: ObjectStore>(
    unit: &WriteUnit,
    store: &Owner<S>,
    written: &Table,
    root: &TableRoot,
) -> Result<Table> {
    if written.schema.iter().any(|field| field.key) {
        return Err(invalid("a temporary keyed output must follow its parent's blocks"));
    }
    let mut table = Table::new(&written.namespace, &written.schema)?;
    let mut alignment = Alignment::open(store, &mut table, root, true)?;
    let (mut source, mut next, mut used) = (Block::default(), 0, 0);
    for index in 0..root.blocks {
        unit.check()?;
        let mut block = alignment.take(store, index)?;
        let mut parts = Vec::new();
        let mut covered = 0;
        while covered < block.rows {
            if used == source.rows {
                source = store.read(|tx, _| written.block(tx, next))?;
                (next, used) = (next + 1, 0);
                continue;
            }
            let rows = (block.rows - covered).min(source.rows - used);
            parts.push((source.columns.clone(), used, rows, source.rows));
            covered += rows;
            used += rows;
        }
        block.slices.clear();
        block.bounds.clear();
        block.columns = (0..written.schema.len())
            .map(|column| match parts.as_slice() {
                [] => Ok(ArtifactId::default()),
                [(ids, 0, rows, all)] if rows == all => Ok(ids[column].clone()),
                parts => {
                    let ranges = parts.iter().map(|(ids, start, rows, _)| (&ids[column], start, rows));
                    let ranges = tl_db::encode(&ranges.collect::<Vec<_>>())?;
                    Ok(ArtifactId(tl_core::digest("recut-column-v1", [ranges])))
                }
            })
            .collect::<Result<_>>()?;
        store.write(|tx, _| table.set_block(tx, index, &block))?;
        table.root.blocks += 1;
        table.root.rows += block.rows;
    }
    table.inline_rows = written.inline_rows.clone();
    unit.live(store)?;
    alignment.finish(store, &mut table, true).await?;
    Ok(table)
}

/// Re-cut `written` at the parent's blocks. Rows keep their order and
/// payload; empty parent blocks get empty column payloads.
pub(super) async fn relayout<S: ObjectStore>(
    unit: &WriteUnit,
    store: &Owner<S>,
    written: &Table,
    root: &TableRoot,
) -> Result<Table> {
    let mut buffer = Buffer::aligned(unit, store, written, root)?;
    let projection: Vec<usize> = (0..written.schema.len()).collect();
    for index in 0..written.root.blocks {
        unit.check()?;
        let block = store.read(|tx, _| written.block(tx, index))?;
        let arrays = tables(store).arrays(&block, &projection).await?;
        let frame = tl_columns::project_batch(&written.schema, &projection, arrays)?;
        buffer.push(unit, store, frame, Some(root.rows)).await?;
    }
    if written.root.blocks == 0 {
        // A parent of only empty blocks still needs each of them written.
        let frame = tl_columns::decode_literal(&written.schema, &[])?;
        buffer.push(unit, store, frame, Some(root.rows)).await?;
    }
    let table = buffer.close(unit, store).await?;
    if table.root.rows != root.rows || table.root.blocks != root.blocks {
        return Err(invalid("unaligned result"));
    }
    Ok(table)
}
