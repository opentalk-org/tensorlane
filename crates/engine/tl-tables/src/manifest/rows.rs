//! Which rows a table shows and who wrote them, from its row index alone.
use std::ops::Range;

use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Result, digest};
use tl_types::{RawHash, TableRoot};

use super::entry::{ColBlock, RowBlock, block_number, decode};
use super::visible::positions;
use super::{Index, Manifest, tree};
use crate::store::TableStore;
use crate::table_version;

/// Consecutive visible rows with consecutive row IDs. A row keeps its ID when others go.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowRun {
    /// Position behind the last row of the run.
    pub end: u64,
    /// Row ID of the first row.
    pub row_id: u64,
}

/// The visible rows of a table in order. Neighbours that belong together are one entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowIndex {
    pub runs: Vec<RowRun>,
    /// The writer lineage of rows, with the position behind the last one.
    pub writers: Vec<(u64, String)>,
}

impl RowIndex {
    fn add(&mut self, block: RowBlock) -> Result<()> {
        let start = self.runs.last().map_or(0, |run| run.end);
        let live = positions(&block.visibility, block.rows)?;
        let pieces = match &live {
            None => vec![(0, block.rows)],
            Some(live) => {
                live.chunk_by(|a, b| a + 1 == *b).map(|rows| (rows[0], rows.len() as u64)).collect()
            }
        };
        let mut end = start;
        for (first, rows) in pieces {
            let row_id = block.start_row_id + first;
            let before = self.runs.len().checked_sub(2).map_or(0, |i| self.runs[i].end);
            end += rows;
            match self.runs.last_mut() {
                Some(run) if run.row_id + (run.end - before) == row_id => run.end = end,
                _ => self.runs.push(RowRun { end, row_id }),
            }
        }
        match self.writers.last_mut() {
            _ if end == start => {}
            Some((last, writer)) if *writer == block.writer_lineage => *last = end,
            _ => self.writers.push((end, block.writer_lineage)),
        }
        Ok(())
    }
}

/// A stored block as readers see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRows {
    pub block: u64,
    /// Positions of its visible rows in the table.
    pub rows: Range<u64>,
    /// Places of these rows in the block, unless it shows all it has.
    pub shown: Option<Vec<u64>>,
    /// Some of its values are not those of its chunks.
    pub overlaid: bool,
}

impl TableStore {
    /// The blocks of a table in order. No payload is read.
    pub async fn blocks(&self, table: &TableRoot) -> Result<Vec<BlockRows>> {
        let mut entries = Manifest::open(table)?.scan(self, Index::Rows, Vec::new()..Vec::new());
        let (mut blocks, mut start) = (Vec::new(), 0);
        while let Some((key, value)) = entries.try_next().await? {
            if key.is_empty() {
                continue;
            }
            let row: RowBlock = decode(&value)?;
            let shown = positions(&row.visibility, row.rows)?;
            let end = start + shown.as_ref().map_or(row.rows, |shown| shown.len() as u64);
            let overlaid = !row.overlays.is_empty();
            blocks.push(BlockRows { block: block_number(&key)?, rows: start..end, shown, overlaid });
            start = end;
        }
        Ok(blocks)
    }

    /// `tl_columns::column_id` of the chunks behind a column, block by block. Overlays and hidden rows do not
    /// count.
    pub async fn chunk_ids(&self, table: &TableRoot, column: usize) -> Result<Vec<RawHash>> {
        let entries = Manifest::open(table)?.scan(self, Index::Column(column), Vec::new()..Vec::new());
        entries
            .and_then(|(_, value)| async move { Ok(decode::<ColBlock>(&value)?.col_id) })
            .try_collect()
            .await
    }

    /// Read the row index of a table. No payload is read.
    pub async fn row_index(&self, table: &TableRoot) -> Result<RowIndex> {
        let mut entries = Manifest::open(table)?.scan(self, Index::Rows, Vec::new()..Vec::new());
        let mut index = RowIndex::default();
        while let Some((key, value)) = entries.try_next().await? {
            // The empty key holds the header.
            if !key.is_empty() {
                index.add(decode(&value)?)?;
            }
        }
        Ok(index)
    }
}

/// Versions of the first `width` columns of a table, which other columns do not affect.
pub fn column_roots(table: &TableRoot, width: usize) -> Result<Vec<Hash>> {
    let manifest = Manifest::open(table)?;
    let version = |column: usize| {
        let indexes = [Index::Rows, Index::Column(column), Index::Blobs(column)];
        let parts = indexes.map(|index| match &manifest {
            Manifest::Trees(root) => tl_types::encode_cbor(&tree(root, index)),
            Manifest::Inline(maps) => tl_types::encode_cbor(&maps.get(&index)),
        });
        Ok(digest("table-column-root-v1", parts.into_iter().collect::<Result<Vec<_>>>()?))
    };
    if table.inline_manifest.is_none() && table.row_tree_root.is_none() {
        return Ok(vec![table_version(table)?; width]);
    }
    (0..width).map(version).collect()
}
