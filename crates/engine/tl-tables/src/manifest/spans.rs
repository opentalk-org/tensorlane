//! Finding single blocks of a table by the row IDs they got, without reading the whole row index.
use std::ops::Range;

use futures_util::TryStreamExt;
use tl_core::Result;
use tl_types::TableRoot;

use super::entry::{Place, RowBlock, block_key, block_number, decode};
use super::{Index, Manifest};
use crate::blocks::BLOCK_ROWS;
use crate::store::TableStore;

/// The rows that a block stores: its number, its first row ID, and how many there are.
#[derive(Clone, Copy)]
pub(crate) struct Span {
    pub block: u64,
    pub first: u64,
    pub rows: u64,
}

impl Span {
    pub fn new(block: u64, entry: &[u8]) -> Result<Self> {
        let row: RowBlock = decode(entry)?;
        Ok(Self { block, first: row.start_row_id, rows: row.rows })
    }

    pub fn place(&self, id: u64) -> Option<Place> {
        let row = id.checked_sub(self.first).filter(|&row| row < self.rows)?;
        Some(Place { block: self.block, row: row as u32 })
    }
}

/// One block of a table among all that show rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockPage {
    pub blocks: u64,
    /// Place of the block among them.
    pub block: u64,
    /// Positions of its rows in the table.
    pub rows: Range<u64>,
}

impl TableStore {
    /// The stored block that got this row ID. Later blocks have higher IDs, and none has more than `BLOCK_ROWS`
    /// rows, which often makes the first guess right. `end` is the number that the next block will get.
    pub(crate) async fn span(&self, manifest: &Manifest, end: u64, id: u64) -> Result<Option<Span>> {
        let (mut low, mut high) = (id / BLOCK_ROWS as u64, id.saturating_add(1).min(end));
        let mut probe = low;
        while low < high {
            let range = block_key(probe)..block_key(high);
            let next = manifest.scan(self, Index::Rows, range).try_next().await?;
            match next.map(|(key, entry)| Span::new(block_number(&key)?, &entry)).transpose()? {
                Some(span) if span.place(id).is_some() => return Ok(Some(span)),
                Some(span) if span.first <= id => low = span.block + 1,
                _ => high = probe,
            }
            probe = low + high.saturating_sub(low) / 2;
        }
        Ok(None)
    }

    /// The block at a place among those of the table, or the one that has the row at `position`. No payload is
    /// read. A table that never lost a row needs a few lookups, any other one its row index.
    pub async fn block_page(
        &self,
        table: &TableRoot,
        block: u64,
        position: Option<u64>,
    ) -> Result<Option<BlockPage>> {
        if table.rows == 0 {
            let whole = block == 0 && position.is_none();
            return Ok(whole.then_some(BlockPage { blocks: 0, block: 0, rows: 0..0 }));
        }
        let manifest = Manifest::open(table)?;
        let header = manifest.header(self).await?;
        if header.next_row_id == table.rows {
            // Positions are row IDs, and every block is still there.
            let span = match position {
                Some(position) => self.span(&manifest, header.next_block, position).await?,
                None => {
                    let entry = manifest.get(self, Index::Rows, &block_key(block)).await?;
                    entry.map(|entry| Span::new(block, &entry)).transpose()?
                }
            };
            return Ok(span.map(|span| BlockPage {
                blocks: header.next_block,
                block: span.block,
                rows: span.first..span.first + span.rows,
            }));
        }
        let all = self.blocks(table).await?;
        let at = match position {
            Some(position) => all.partition_point(|block| block.rows.end <= position) as u64,
            None => block,
        };
        let found = usize::try_from(at).ok().and_then(|at| all.get(at));
        Ok(found.map(|one| BlockPage { blocks: all.len() as u64, block: at, rows: one.rows.clone() }))
    }
}
