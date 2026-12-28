//! Joined incremental WHERE. The worker merges the new survivors into
//! signed prior pages. The owner verifies the entire unchanged subsequence
//! using permanent IDs independently of worker-supplied payloads.
use crate::{assignment::refresh::*, edits::block_reads};
use std::collections::VecDeque;
use tl_core::runtime;
use tl_stream::FilteredInput;
use tl_table::{BLOCK_ROWS, ChangedPage, Table, TableDelta};

fn scope<S>(store: &Owner<S>, patch: &Patch, t: &Table) -> Result<(Vec<u64>, u64, u64)> {
    let filter = patch.filter.as_ref().ok_or(Error::PlanStale)?;
    let rows = patch.rows(store)?;
    let (selected, start, next_id) = store.read(|tx, _| filter.suffix(tx, t, patch.block, &rows))?;
    if t.root.rows.saturating_sub(start * BLOCK_ROWS as u64) > 65536
        || t.root.blocks.saturating_sub(start).saturating_mul(t.schema.len() as u64) > 512
    {
        return Err(invalid("joined incremental filter exceeds signed suffix budget"));
    }
    Ok((selected, start, next_id))
}

/// Grants for the prior output suffix that new survivors merge into.
pub(crate) fn grant<S: ObjectStore>(store: &Owner<S>, patch: &Patch, schema: &Schema) -> Result<Selection> {
    let t = patch.open(store, schema, "")?;
    let (selected, start, _) = scope(store, patch, &t)?;
    let mut input = Selection::default();
    input.plain.rows.push(patch.rows(store)?.to_vec());
    input.blocks.insert(patch.block);
    let mut pages = Vec::new();
    for index in start..t.root.blocks {
        let (block, members) = store.read(|tx, _| {
            let b = t.block(tx, index)?;
            let members = b.row_ids(tx)?;
            Ok((b, members))
        })?;
        if !block.slices.is_empty() || members.len() as u64 != block.rows {
            return Err(Error::PlanStale);
        }
        for (id, field) in block.columns.iter().zip(schema) {
            if field.ty.holds_descriptors() {
                input.approved.insert(id.0.clone());
            }
        }
        pages.push((members, block_reads(store, &block)?));
    }
    input.plain.filtered = Some(FilteredInput { selected, pages });
    Ok(input)
}

pub(crate) struct Check {
    selected: Vec<u64>,
    retained: VecDeque<u64>,
    previous: Option<u64>,
    pages: Vec<(UnitKey, ChangedPage)>,
    emitted: u64,
    grew: bool,
}

impl Check {
    pub(crate) fn begin<S>(store: &Owner<S>, patch: &Patch, t: &mut Table) -> Result<Self> {
        let (selected, start, next_id) = scope(store, patch, t)?;
        let grew = t.next_id < next_id;
        t.next_id = next_id;
        let mut retained = VecDeque::new();
        for index in start..t.root.blocks {
            let ids = store.read(|tx, _| t.block(tx, index)?.row_ids(tx))?;
            retained.extend(ids.into_iter().filter(|id| selected.binary_search(id).is_err()));
        }
        if start == 0 {
            t.keys = Default::default();
            t.inline_rows.clear();
        }
        store.write(|tx, _| t.trim_blocks(tx, start..t.root.blocks))?;
        t.root.blocks = start;
        t.root.rows = start * BLOCK_ROWS as u64;
        Ok(Self { selected, retained, previous: None, pages: Vec::new(), emitted: 0, grew })
    }

    pub(crate) fn accept(&mut self, block: u64, members: Vec<i64>) -> Result<Vec<u64>> {
        let mut ids = Vec::new();
        let mut changed = ChangedPage::default();
        for raw in members {
            let id = u64::try_from(raw).map_err(runtime)?;
            if self.previous.is_some_and(|last| last >= id) {
                return Err(Error::PlanStale);
            }
            self.previous = Some(id);
            if self.selected.binary_search(&id).is_ok() {
                changed.rows.push(ids.len() as u64);
                self.emitted += 1;
            } else if self.retained.pop_front() != Some(id) {
                return Err(Error::PlanStale);
            }
            ids.push(id);
        }
        if !changed.rows.is_empty() {
            self.pages.push((UnitKey::Chunk(tl_owner::ordinal_key(block)), changed));
        }
        Ok(ids)
    }

    pub(crate) fn finish(self) -> Result<TableDelta> {
        if !self.retained.is_empty() {
            return Err(invalid("incomplete joined filter suffix"));
        }
        Ok(TableDelta::Filtered { emitted: self.emitted, pages: self.pages, grew: self.grew })
    }
}
