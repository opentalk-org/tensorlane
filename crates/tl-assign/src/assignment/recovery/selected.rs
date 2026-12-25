//! Rows kept of an edit or a refresh. Their positions count the selected rows
//! only, so what is kept stays proportional to the change.
use crate::assignment::*;
use tl_catalog::{SavedPart, SavedPrefix, SavedRows};
use tl_table::{Patch, Table};

impl<S> JobAccess<S> {
    /// The selection of a patch whose successful rows can be kept.
    pub(super) fn selected_rows(&self) -> Option<&Patch> {
        let Layout::Patch(patch) = &self.write.layout else { return None };
        // An undo that restores rows as well writes more than it selects.
        let same = patch.refresh.as_ref().is_none_or(|rows| rows.rows == patch.change.rows);
        (same
            && patch.filter.is_none()
            && self.isolated()
            && self.plain()
            && patch.change.rows <= tl_pack::RETAINED_ROWS as u64)
            .then_some(patch)
    }

    pub(super) fn saved_part(&self) -> Result<Option<SavedPart>> {
        let Some(patch) = self.selected_rows() else { return Ok(None) };
        let table = &self.slots.get("row").ok_or(Error::PlanStale)?.root;
        Ok(Some(SavedPart {
            change: patch.change.clone(),
            base: self.recovery.base.clone().ok_or(Error::PlanStale)?,
            others: table.rows.checked_sub(patch.selected).ok_or(Error::PlanStale)?,
        }))
    }

    pub(super) fn same_part(&self, saved: &SavedRows) -> Result<bool> {
        Ok(self.saved_part()? == saved.part)
    }

    /// Whether this assignment only keeps its rows for a retry.
    pub fn holds_rows(&self) -> bool {
        self.recovery.held
    }

    /// The blocks of the same edit that were finished before this one.
    pub fn finished_blocks(&self) -> Option<SavedPrefix> {
        self.selected_rows().filter(|_| !self.recovery.held)?.finished()
    }

    /// Where the edit goes on after this block.
    pub fn next_block(&self) -> Option<u64> {
        self.selected_rows()?.consumed()
    }
}

impl<S: ObjectStore> JobAccess<S> {
    pub(super) fn selected_ids(&self, patch: &Patch, missing: &[u32]) -> Result<Vec<String>> {
        let parent = &self.slots.get("row").ok_or(Error::PlanStale)?.root;
        let mut found = Vec::with_capacity(missing.len());
        let (mut page, mut start) = (0, 0u32);
        while found.len() < missing.len() {
            let (block, rows) = patch.joined_page(&self.store, page)?.ok_or(Error::PlanStale)?;
            let end = start.checked_add(rows.len() as u32).ok_or(Error::PlanStale)?;
            for &i in missing[found.len()..].iter().take_while(|&&i| i < end) {
                found.push((block, rows[(i - start) as usize] as usize));
            }
            (page, start) = (page + 1, end);
        }
        self.store.read(|tx, _| {
            let input = Table::open(tx, &parent.content)?;
            if input.root != *parent {
                return Err(Error::PlanStale);
            }
            let mut positions = Vec::with_capacity(found.len());
            for rows in found.chunk_by(|a, b| a.0 == b.0) {
                let ordinals = input.block(tx, rows[0].0)?.row_ids(tx)?;
                for (_, row) in rows {
                    positions.push(*ordinals.get(*row).ok_or(Error::PlanStale)?);
                }
            }
            let names = tl_table::display_ids(tx, &input, &positions)?;
            let names = names.as_any().downcast_ref::<arrow_array::StringArray>().ok_or(Error::PlanStale)?;
            Ok((0..positions.len()).map(|i| names.value(i).to_owned()).collect())
        })
    }
}
