//! An edit of the inputs recomputes some rows of a refreshed table. Its
//! originals must stay restorable for every other row, so the same edit is
//! applied to them. Only blocks of the edit are opened.
use crate::{table::*, tables::Tables};
use tl_catalog::TableRoot;
use tl_core::{Error, Result};
use tl_owner::ordinal_key;
use tl_storage::ObjectStore;
use tl_work::{UnitKey, WorkIndex};

impl<S: ObjectStore> Tables<'_, S> {
    /// The original of `current`, which replaced or appended the rows of
    /// `edit` in `published`, a refreshed version of `original`.
    pub async fn carry_original(
        self,
        published: &TableRoot,
        original: &TableRoot,
        current: &TableRoot,
        edit: &WorkIndex,
    ) -> Result<TableRoot> {
        let open = |root: &TableRoot| {
            let table = self.owner.read(|tx, _| Table::open(tx, &root.content))?;
            if table.root == *root { Ok(table) } else { Err(Error::PlanStale) }
        };
        let (before, base, after) = (open(published)?, open(original)?, open(current)?);
        if before.root.blocks != base.root.blocks || after.root.blocks < base.root.blocks {
            return Err(Error::PlanStale);
        }
        let mut table = after.clone();
        table.blocks = base.blocks.clone();
        table.columns.clone_from(&base.columns);
        table.inline_rows.clone_from(&base.inline_rows);
        let mut blocks = base.root.blocks;
        for start in (0..edit.units).step_by(128) {
            for change in self.owner.changes(edit, start, 128)? {
                let UnitKey::Chunk(key) = &change.unit else { return Err(Error::PlanStale) };
                let index = u64::from_str_radix(key, 16).map_err(|_| Error::PlanStale)?;
                if *key != ordinal_key(index) || index >= after.root.blocks || index > blocks {
                    return Err(Error::PlanStale);
                }
                let new = self.owner.read(|tx, _| after.block(tx, index))?;
                let old = if index == blocks {
                    blocks += 1;
                    None
                } else {
                    Some(self.owner.read(|tx, _| Ok((before.block(tx, index)?, base.block(tx, index)?)))?)
                };
                let edited = self.owner.read(|tx, _| tl_owner::selected_positions(tx, &change, 0))?;
                let block = match &old {
                    Some((published, original)) => {
                        let kept: Vec<_> =
                            (0..new.rows).filter(|row| edited.binary_search(row).is_err()).collect();
                        let refreshed = |i: usize| published.columns.get(i) != original.columns.get(i);
                        self.restore_rows(new, original, &kept, refreshed).await?
                    }
                    None => new,
                };
                self.count_inline(&mut table, old.as_ref().map(|(_, original)| original), &block).await?;
                self.owner.write(|tx, _| table.set_block(tx, index, &block))?;
            }
        }
        if blocks != after.root.blocks {
            return Err(Error::PlanStale);
        }
        self.owner.write(|tx, _| table.save(tx, Some(current)))
    }

    /// Replacing a block can change how a column stores its large values.
    async fn count_inline(self, table: &mut Table, old: Option<&Block>, new: &Block) -> Result<()> {
        let columns: Vec<_> = (0..new.columns.len())
            .filter(|&i| table.schema[i].ty.holds_descriptors())
            .filter(|&i| old.is_none_or(|old| old.columns[i] != new.columns[i]))
            .collect();
        if columns.is_empty() {
            return Ok(());
        }
        for (block, remove) in old.map(|old| (old, true)).into_iter().chain([(new, false)]) {
            for (&i, array) in columns.iter().zip(self.arrays(block, &columns).await?) {
                table.count_column(i, &array, block.rows, remove)?;
            }
        }
        Ok(())
    }
}
