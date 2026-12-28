//! SQL selects positions in an assigned input page. Translate those
//! ordinals to permanent identities before consulting the old result.
use crate::{
    filter::{Table, TableRoot, filter_ordinals},
    patch::{Patch, TableDelta},
    table::BLOCK_ROWS,
    tables::tables,
    writer::WriteUnit,
};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_select::take::take_record_batch;
use tl_core::{Error, Hash, Map, Result, runtime};
use tl_db::Transaction;
use tl_owner::Owner;
use tl_storage::ObjectStore;
use tl_work::UnitKey;

pub struct SelectedRows {
    pub parent: TableRoot,
    pub domain: Hash,
}

struct Span {
    start: u64,
    live: Vec<u64>,
    offsets: Map<u64, Vec<u64>>,
}

impl Span {
    /// Filtered results use dense blocks ordered by permanent position.
    /// Search for the first affected block without walking the prefix.
    fn locate(tx: &dyn Transaction, prior: &Table, selected: &[u64]) -> Result<Self> {
        let first = selected.first().ok_or(Error::PlanStale)?;
        let last = selected.last().ok_or(Error::PlanStale)?;
        let mut lo = 0;
        let mut hi = prior.root.blocks;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if prior.block(tx, mid)?.start <= *first {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let start = lo.saturating_sub(1);
        let mut span = Self { start, live: Vec::new(), offsets: Map::new() };
        for index in start..prior.root.blocks {
            let block = prior.block(tx, index)?;
            if block.start > *last {
                break;
            }
            for (slot, id) in block.row_ids(tx)?.into_iter().enumerate() {
                if id > *last {
                    break;
                }
                if selected.binary_search(&id).is_ok() {
                    span.live.push(id);
                    span.offsets.entry(index).or_default().push(slot as u64);
                }
            }
        }
        Ok(span)
    }
}

impl SelectedRows {
    pub fn suffix(
        &self,
        tx: &dyn Transaction,
        prior: &Table,
        block: u64,
        rows: &[u64],
    ) -> Result<(Vec<u64>, u64, u64)> {
        let (selected, next_id) = self.selected(tx, prior, block, rows)?;
        let start = if prior.inline_rows.is_empty() && prior.keys.0.is_empty() {
            Span::locate(tx, prior, &selected)?.start
        } else {
            0
        };
        Ok((selected, start, next_id))
    }

    fn selected(
        &self,
        tx: &dyn Transaction,
        prior: &Table,
        block: u64,
        rows: &[u64],
    ) -> Result<(Vec<u64>, u64)> {
        let parent = Table::open(tx, &self.parent.content)?;
        if parent.root != self.parent
            || prior.namespace != parent.namespace
            || prior.next_id > parent.next_id
            || prior.identities.as_ref().map(|t| &t.0) != parent.identities.as_ref().map(|t| &t.0)
            || prior.root.blocks != prior.root.rows.div_ceil(BLOCK_ROWS as u64)
        {
            return Err(Error::PlanStale);
        }
        let inputs = parent.block(tx, block)?.row_ids(tx)?;
        let selected = rows
            .iter()
            .map(|&row| inputs.get(row as usize).copied().ok_or(Error::PlanStale))
            .collect::<Result<Vec<_>>>()?;
        Ok((selected, parent.next_id))
    }

    pub(crate) async fn apply<S: ObjectStore>(
        &self,
        store: &Owner<S>,
        unit: &WriteUnit,
        patch: &Patch,
        result: &mut Table,
        parts: Vec<RecordBatch>,
    ) -> Result<TableDelta> {
        unit.live(store)?;
        let rows = patch.rows(store)?;
        let (selected, next_id, span) = store.read(|tx, _| {
            let (selected, next_id) = self.selected(tx, result, patch.block, &rows)?;
            let span = Span::locate(tx, result, &selected)?;
            Ok((selected, next_id, span))
        })?;
        let grew = result.next_id < next_id;
        result.next_id = next_id;
        let mut parts = parts;
        tl_pack::unify_blob_layout(store, &result.schema, &mut parts, unit.is_transient()).await?;
        let mut values = combine(parts)?;
        let mut live = Vec::new();
        if let Some(batch) = &mut values {
            let width = result.schema.len();
            live = tl_columns::surviving_positions(&selected, filter_ordinals(batch, width)?.values())?;
            batch.remove_column(width);
        }
        let emitted = live.len() as u64;
        let mut pages = Vec::new();
        if span.live == live {
            // A predicate-only edit often leaves the same survivors. Patch
            // by old output offsets, which may span two different blocks.
            let mut first = 0;
            for (index, slots) in span.offsets {
                let page = values.as_ref().ok_or(Error::PlanStale)?.slice(first, slots.len());
                let changes = tables(store).merge_output(result, index, &slots, &page).await?;
                pages.push((UnitKey::Chunk(tl_owner::ordinal_key(index)), changes));
                first += slots.len();
            }
        } else {
            let updates = Updates { selected, live, values };
            updates.rebuild(store, unit, result, span).await?;
        }
        Ok(TableDelta::Filtered { emitted, pages, grew })
    }
}

fn combine(mut parts: Vec<RecordBatch>) -> Result<Option<RecordBatch>> {
    if parts.len() <= 1 {
        return Ok(parts.pop());
    }
    // The input can be a spread of written and computed rows.
    tl_columns::concat_pages(&parts).map(Some)
}

struct Updates {
    selected: Vec<u64>,
    live: Vec<u64>,
    values: Option<RecordBatch>,
}

impl Updates {
    /// Rebuild the shifted suffix with one pending fragment. If the total
    /// size is unchanged we can stop at the last affected block.
    async fn rebuild<S: ObjectStore>(
        &self,
        store: &Owner<S>,
        unit: &WriteUnit,
        t: &mut Table,
        span: Span,
    ) -> Result<()> {
        let old = t.clone();
        let rows = old
            .root
            .rows
            .checked_sub(span.live.len() as u64)
            .and_then(|n| n.checked_add(self.live.len() as u64))
            .ok_or(Error::PlanStale)?;
        let blocks = rows.div_ceil(BLOCK_ROWS as u64);
        if blocks < old.root.blocks {
            // One selected input page can remove at most one block.
            if blocks + 1 != old.root.blocks {
                return Err(Error::PlanStale);
            }
            store.write(|tx, _| t.trim_blocks(tx, blocks..old.root.blocks))?;
        }
        t.root.blocks = span.start;
        t.root.rows = span.start * BLOCK_ROWS as u64;
        let columns = (0..old.schema.len()).collect::<Vec<_>>();
        let mut tail = None;
        let mut ids_left = Vec::new();
        let mut next = 0;
        for i in span.start..old.root.blocks.max(1) {
            unit.live(store)?;
            let mut parts = Vec::new();
            if let Some(batch) = tail.take() {
                parts.push(batch);
            }
            let mut order =
                ids_left.drain(..).enumerate().map(|(slot, id)| (id, slot as u64)).collect::<Vec<_>>();
            let mut at = order.len();
            let mut end = self.live.len();
            if i < old.root.blocks {
                let (block, members) = store.read(|tx, _| {
                    let b = old.block(tx, i)?;
                    let members = b.row_ids(tx)?;
                    Ok((b, members))
                })?;
                let last = members.last().ok_or(Error::PlanStale)?;
                if i + 1 < old.root.blocks {
                    end = self.live.partition_point(|id| id <= last);
                }
                let arrays = tables(store).arrays(&block, &columns).await?;
                t.count_inline(&arrays, block.rows, true)?;
                parts.push(tl_columns::project_batch(&old.schema, &columns, arrays)?);
                for (offset, id) in members.iter().enumerate() {
                    if self.selected.binary_search(id).is_err() {
                        order.push((*id, (at + offset) as u64));
                    }
                }
                at += members.len();
            }
            if next < end {
                let batch = self.values.as_ref().ok_or(Error::PlanStale)?.slice(next, end - next);
                parts.push(batch);
                for (offset, id) in self.live[next..end].iter().enumerate() {
                    order.push((*id, (at + offset) as u64));
                }
                next = end;
            }
            if !order.is_empty() {
                order.sort_unstable();
                let (members, indices): (Vec<_>, Vec<_>) = order.into_iter().unzip();
                // An inline block can meet rows that need a descriptor.
                tl_pack::unify_blob_layout(store, &old.schema, &mut parts, unit.is_transient()).await?;
                let batch = combine(parts)?.ok_or(Error::PlanStale)?;
                let batch = take_record_batch(&batch, &UInt64Array::from(indices)).map_err(runtime)?;
                let mut start = 0;
                while start + BLOCK_ROWS <= members.len() {
                    tables(store)
                        .pack_survivors(
                            t,
                            batch.slice(start, BLOCK_ROWS),
                            &members[start..start + BLOCK_ROWS],
                            false,
                        )
                        .await?;
                    start += BLOCK_ROWS;
                }
                if start < members.len() {
                    tail = Some(batch.slice(start, members.len() - start));
                    ids_left.extend_from_slice(&members[start..]);
                }
            }
            if tail.is_none()
                && rows == old.root.rows
                && next == self.live.len()
                && span.offsets.last_key_value().is_none_or(|(&last, _)| i >= last)
            {
                t.root.rows = rows;
                t.root.blocks = blocks;
                break;
            }
        }
        if let Some(batch) = tail {
            tables(store).pack_survivors(t, batch, &ids_left, false).await?;
        }
        if t.root.rows != rows || t.root.blocks != blocks {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
}
