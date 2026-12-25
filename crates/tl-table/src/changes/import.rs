//! Preserve permanent row IDs when rebuilding an editable source from an
//! offline SQL copy. SQL omits tombstone blocks and carries two extra columns.
use crate::table::{Block, Table, TableRoot};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result};
use tl_db::Transaction;
use tl_graph::{LineageId, Schema};

#[derive(Serialize, Deserialize)]
pub struct Membership {
    next_id: u64,
    pages: Vec<Vec<u64>>,
}

impl Table {
    pub fn sparse_membership(&self, tx: &dyn Transaction) -> Result<Option<Membership>> {
        if self.root.rows == self.next_id {
            return Ok(None);
        }
        if self.root.rows > 8192 || self.root.blocks > 128 {
            return Err(Error::VersionGone("sparse seed exceeds preview budget".into()));
        }
        let pages = (0..self.root.blocks).map(|i| self.block(tx, i)?.row_ids(tx)).collect::<Result<_>>()?;
        Ok(Some(Membership { next_id: self.next_id, pages }))
    }

    pub fn imported_source(
        self,
        tx: &dyn Transaction,
        id: &LineageId,
        schema: &Schema,
        expected: &str,
    ) -> Result<Option<TableRoot>> {
        let n = schema.len();
        if self.schema.len() != n + 2
            || self.schema[..n] != schema[..]
            || self.schema[n].name != "_pos"
            || self.schema[n + 1].name != "_id"
        {
            return Ok(None);
        }
        let sparse = tx.get::<Membership>(tl_db::Relation::Authority, &format!("membership/{expected}"))?;
        let count = sparse.as_ref().map_or(self.root.blocks, |s| s.pages.len() as u64);
        if count > 128 || n.saturating_mul(count.max(1) as usize) > 2048 {
            return Ok(None);
        }
        let mut table = Table::new(id, schema)?;
        let mut slots = Vec::new();
        let mut blocks = Vec::new();
        for index in 0..count {
            let positions = sparse.as_ref().map(|s| &s.pages[index as usize]);
            let mut block = if positions.is_some_and(Vec::is_empty) {
                Block { columns: vec![tl_run::ArtifactId::default(); n], ..Default::default() }
            } else {
                if slots.len() as u64 >= self.root.blocks {
                    return Ok(None);
                }
                let mut block = self.block(tx, slots.len() as u64)?;
                slots.push(index);
                block.columns.truncate(n);
                block
            };
            if let Some(rows) = positions {
                if rows.len() as u64 != block.rows {
                    return Ok(None);
                }
                block.set_ids(tx, rows)?;
            }
            blocks.push(block);
        }
        if slots.len() as u64 != self.root.blocks {
            return Ok(None);
        }
        table.replace_blocks(tx, 0, &blocks)?;
        table.next_id = sparse.as_ref().map_or(self.root.rows, |s| s.next_id);
        table.root.blocks = count;
        table.root.rows = self.root.rows;
        table.inline_rows = self.inline_rows;
        table.identify(None)?;
        if table.root.content != expected {
            return Ok(None);
        }
        if count == self.root.blocks {
            table.keys = self.keys;
        } else {
            let mut keys = Map::new();
            self.keys.visit(tx, &mut |key, pos| {
                let (block, row) = pos.split_once(':').ok_or(Error::PlanStale)?;
                let slot: usize = block.parse().map_err(|_| Error::PlanStale)?;
                let index = slots.get(slot).ok_or(Error::PlanStale)?;
                keys.insert(key.to_owned(), format!("{index}:{row}"));
                Ok(())
            })?;
            table.keys.insert_unique(tx, keys)?;
        }
        Ok(Some(table.save_root(tx)?))
    }
}
