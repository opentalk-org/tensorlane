//! A worker's block as the owner holds it, with the checks that precede
//! every grant and catalog write.
use crate::assignment::block::*;
use serde::{Deserialize, Serialize};
use tl_pack::ColumnBounds;
use tl_stream::{BlockInfo, changed_rows, inline_columns};

/// The bytes are exactly the worker's `BlockInfo`. Authorization is never
/// decoded: only `BlobScope::authorize` sets it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReceivedBlock {
    pub(crate) block: BlockInfo,
    #[serde(skip)]
    pub(crate) authorized: bool,
}

impl From<BlockInfo> for ReceivedBlock {
    fn from(block: BlockInfo) -> Self {
        Self { block, authorized: false }
    }
}

impl ReceivedBlock {
    pub fn block(&self) -> &BlockInfo {
        &self.block
    }

    pub(super) fn replaced(&mut self, table: &mut Table, positions: &[u64]) -> Result<ChangedPage> {
        let (inline, fields) = self.block.replacement.take().ok_or(Error::PlanStale)?;
        for (&i, changed) in &fields {
            if table.schema.get(i).is_none_or(|f| f.key)
                || changed.is_empty()
                || changed.windows(2).any(|p| p[0] >= p[1])
                || changed.iter().any(|p| positions.binary_search(p).is_err())
            {
                return Err(Error::PlanStale);
            }
        }
        table.subtract_inline(&inline, self.block.rows)?;
        let rows = changed_rows(&fields);
        Ok(ChangedPage { rows, fields })
    }

    pub(crate) fn validate(&self, schema: &Schema, filter: bool) -> Result<u64> {
        let info = &self.block;
        let keyed = schema.iter().any(|f| f.key);
        if tl_graph::schema_hash(schema) != info.schema
            || info.rows == 0
            || info.rows > TableRoot::BLOCK_ROWS as u64
            || (!info.links.is_empty() && !self.authorized)
            || info.links.iter().any(|(i, _)| schema.get(*i).is_none_or(|f| !f.ty.holds_descriptors()))
            || info
                .inline
                .iter()
                .copied()
                .ne(inline_columns(schema).filter(|i| !info.links.iter().any(|(j, _)| j == i)))
            || info.positions.len() as u64 != if filter { info.rows } else { 0 }
            || info.columns.len() != schema.len()
            || info.bounds.len() > ColumnBounds::WIDTH
            || !info.bounds.windows(2).all(|p| p[0].0 < p[1].0)
            || info.bounds.iter().any(|ColumnBounds(i, id, lo, hi)| {
                *i >= ColumnBounds::WIDTH || lo > hi || info.columns.get(*i).is_none_or(|c| &c.0 != id)
            })
            || info.keys.len() as u64 != if keyed { info.rows } else { 0 }
            || info.columns.iter().any(|(id, size, _)| *size == 0 || blake3::Hash::from_hex(&id.0).is_err())
            || info.keys.iter().any(|k| blake3::Hash::from_hex(k).is_err())
        {
            return Err(invalid("invalid remote block metadata"));
        }
        let len = info.columns.iter().fold(0u64, |n, (_, size, _)| n.saturating_add(*size));
        if len > 64 << 20 {
            return Err(invalid("encoded output exceeds 64 MiB"));
        }
        Ok(len)
    }

    pub(crate) fn attach_links(&self, tx: &dyn tl_db::Transaction) -> Result<()> {
        for (i, refs) in &self.block.links {
            for page in refs.chunks(4096) {
                let keys = page.iter().map(|(id, _)| id.0.as_str()).collect::<Vec<_>>();
                tx.attach(&self.block.columns[*i].0.0, &keys)?;
            }
        }
        Ok(())
    }

    pub(crate) fn check_keys(
        &self,
        tx: &dyn tl_db::Transaction,
        table: &Table,
        index: u64,
        removed: Option<&[u64]>,
    ) -> Result<()> {
        let mut row = 0;
        for chunk in self.block.keys.chunks(tl_owner::LOOKUP_BATCH) {
            for prior in table.keys.get_many(tx, chunk)? {
                let position = removed.map_or(row as u64, |positions| positions[row]);
                if prior != Some(format!("{index}:{position}")) {
                    return Err(invalid("edit changed a primary key"));
                }
                row += 1;
            }
        }
        Ok(())
    }
}
