//! A rollback or a shifted suffix may bridge two physical cuts. Describe
//! those logical columns as flat slices of already sealed artifacts. Never
//! follow another overlay on read or give physical cuts a new logical ID.
use crate::{reader, table::*};
use arrow_array::{ArrayRef, RecordBatch};
use std::ops::Range;
use tl_core::{Error, Result, invalid};
use tl_db::Transaction;
use tl_owner::{Owner, payload_location};
use tl_pack::Location;
pub(crate) use tl_pack::{ColumnBounds, OverlayColumns, OverlaySlices};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

mod carry;

/// Selects `rows` of a block's column after the rows `slices` already holds.
fn extend(slices: &mut OverlaySlices, block: &Block, column: usize, rows: Range<usize>) -> Result<()> {
    if rows.end > BLOCK_ROWS || rows.end as u64 > block.rows || rows.is_empty() {
        return Err(Error::PlanStale);
    }
    let mut start = rows.start as u16;
    let end = rows.end as u16;
    let Some(old) = block.slices.get(&column) else {
        return slices.append(block.columns.get(column).ok_or(Error::PlanStale)?, start, end - start);
    };
    let mut index = old.spans.partition_point(|s| s.2 <= start);
    let mut before = if index == 0 { 0 } else { old.spans[index - 1].2 };
    while start < end {
        let &(n, offset, through) = old.spans.get(index).ok_or(Error::PlanStale)?;
        let id = old.parts.get(n as usize).ok_or(Error::PlanStale)?;
        let stop = end.min(through);
        slices.append(id, offset.checked_add(start - before).ok_or(Error::PlanStale)?, stop - start)?;
        start = stop;
        before = through;
        index += 1;
    }
    Ok(())
}

pub(super) async fn select<S: ObjectStore>(
    slices: &OverlaySlices,
    store: &Owner<S>,
    data: &mut reader::Projected,
    rows: u64,
) -> Result<ArrayRef> {
    let compact = matches!(data, reader::Projected::Deferred(_));
    let input = futures::stream::try_unfold(data, |cursor| async move {
        let array = cursor.next(store).await?;
        Ok(Some((array, cursor)))
    });
    slices.assemble(rows, compact, input).await
}

impl Block {
    pub(super) fn sources(&self, column: usize) -> &[ArtifactId] {
        self.slices.get(&column).map_or_else(|| std::slice::from_ref(&self.columns[column]), |s| &s.parts)
    }
    pub(super) fn artifacts(&self) -> impl Iterator<Item = &ArtifactId> {
        (0..self.columns.len()).flat_map(|i| self.sources(i))
    }
    pub(super) fn locations(&self, tx: &dyn Transaction, projection: &[usize]) -> Result<Vec<Location>> {
        let mut result = Vec::with_capacity(projection.len());
        for &i in projection {
            if i >= self.columns.len() {
                return Err(invalid("invalid projection"));
            }
            for id in self.sources(i) {
                result.push(payload_location(tx, id)?);
            }
        }
        Ok(result)
    }
    pub(super) fn copy(&self, rows: Range<usize>, output: &mut OverlayColumns) -> Result<()> {
        for column in 0..self.columns.len() {
            extend(output.entry(column).or_default(), self, column, rows.clone())?;
        }
        Ok(())
    }
    // A surviving whole artifact needs no selector.
    fn normalize(&mut self) {
        self.slices.retain(|i, parts| !parts.parts.contains(&self.columns[*i]));
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    pub async fn undo_block(self, table: &mut Table, base: &Table, index: u64, rows: &[u64]) -> Result<()> {
        let (current, original) =
            self.owner.read(|tx, _| Ok((table.block(tx, index)?, base.block(tx, index)?)))?;
        let before = current.columns.clone();
        let restored = self.restore_rows(current, &original, rows, |_| true).await?;
        if restored.columns == before {
            return Ok(());
        }
        self.owner.write(|tx, _| table.set_block(tx, index, &restored))
    }

    /// `current` with the chosen columns of `rows` taken from `original`.
    async fn restore_rows(
        self,
        mut current: Block,
        original: &Block,
        rows: &[u64],
        column: impl Fn(usize) -> bool,
    ) -> Result<Block> {
        if current.rows != original.rows || current.columns.len() != original.columns.len() {
            return Err(Error::PlanStale);
        }
        let mut changed = Vec::new();
        for (i, id) in original.columns.iter().enumerate() {
            if rows.is_empty() || id == &current.columns[i] || !column(i) {
                continue;
            }
            let mut slices = OverlaySlices::default();
            let mut next = 0;
            for &row in rows {
                let row = row as usize;
                if row > next {
                    extend(&mut slices, &current, i, next..row)?;
                }
                extend(&mut slices, original, i, row..row + 1)?;
                next = row + 1;
            }
            if next < current.rows as usize {
                extend(&mut slices, &current, i, next..current.rows as usize)?;
            }
            current.slices.insert(i, slices);
            changed.push(i);
        }
        if changed.is_empty() {
            return Ok(current);
        }
        let arrays = self.arrays(&current, &changed).await?;
        for (i, array) in changed.into_iter().zip(arrays) {
            current.columns[i] = tl_columns::column_id(&array)?;
        }
        current.normalize();
        Ok(current)
    }

    /// The rows of one block whose values differ between two tables of equal
    /// membership. Columns with equal IDs are never read.
    pub async fn changed_rows(self, old: &Table, new: &Table, index: u64, rows: &[u64]) -> Result<Vec<u64>> {
        let (before, after) = self.owner.read(|tx, _| Ok((old.block(tx, index)?, new.block(tx, index)?)))?;
        if before.rows != after.rows || before.columns.len() != after.columns.len() {
            return Err(Error::PlanStale);
        }
        let columns =
            (0..after.columns.len()).filter(|&i| before.columns[i] != after.columns[i]).collect::<Vec<_>>();
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let left = self.arrays(&before, &columns).await?;
        let right = self.arrays(&after, &columns).await?;
        let mut changed = vec![false; rows.len()];
        for (left, right) in left.iter().zip(&right) {
            if left.data_type() == right.data_type() {
                tl_columns::mark_changes(left, &tl_columns::take_rows(right, rows)?, rows, &mut changed);
            } else {
                // One side stores large values elsewhere. Equal values cost a
                // rerun here, never a stale result.
                changed.fill(true);
            }
        }
        Ok(rows.iter().zip(changed).filter_map(|(&row, changed)| changed.then_some(row)).collect())
    }

    pub(super) fn copy_block(
        self,
        table: &mut Table,
        batch: &RecordBatch,
        slices: OverlayColumns,
    ) -> Result<()> {
        let rows = batch.num_rows() as u64;
        if slices.len() != batch.num_columns()
            || batch.num_columns() != table.schema.len()
            || rows == 0
            || !table.keys.0.is_empty()
        {
            return Err(Error::PlanStale);
        }
        if tl_columns::visible_bytes(batch) > 64 * MIB {
            return Err(invalid("use external blobs for oversized blocks"));
        }
        let columns = batch.columns().iter().map(tl_columns::column_id).collect::<Result<_>>()?;
        let mut block = Block { start: table.next_id, rows, columns, slices, ..Default::default() };
        block.normalize();
        self.owner.write(|tx, _| table.set_block(tx, table.root.blocks, &block))?;
        table.next_id += rows;
        table.root.blocks += 1;
        table.root.rows += rows;
        Ok(())
    }
}

impl Block {
    pub(super) fn extrema(&self, index: usize) -> Option<(i64, i64)> {
        let sources = if self.slices.contains_key(&index) {
            self.sources(index)
        } else {
            std::slice::from_ref(self.columns.get(index)?)
        };
        if sources.is_empty() {
            return None;
        }
        let mut merged: Option<(i64, i64)> = None;
        for part in sources {
            let (lo, hi) = self.bounds.iter().find_map(|ColumnBounds(i, id, lo, hi)| {
                (*i == index && id == part && lo <= hi).then_some((*lo, *hi))
            })?;
            merged = Some(match merged {
                Some((cur_lo, cur_hi)) => (cur_lo.min(lo), cur_hi.max(hi)),
                None => (lo, hi),
            });
        }
        merged
    }
}

impl Table {
    /// Storage accounting: each column ordinal's artifacts in `blocks`,
    /// slices included, exactly as reads and reclamation traverse them.
    pub fn column_artifacts(
        &self,
        tx: &dyn Transaction,
        blocks: Range<u64>,
    ) -> Result<Vec<(usize, ArtifactId)>> {
        let mut out = Vec::new();
        for i in blocks.start..blocks.end.min(self.root.blocks) {
            let block = self.block(tx, i)?;
            for column in 0..block.columns.len() {
                out.extend(
                    block.sources(column).iter().filter(|id| !id.0.is_empty()).map(|id| (column, id.clone())),
                );
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
#[path = "tests/overlay.rs"]
mod tests;
