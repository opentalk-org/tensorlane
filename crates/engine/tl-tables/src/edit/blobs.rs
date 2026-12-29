//! Stored blobs of rows that an edit hides or leaves as they are.
use arrow_array::{ArrayRef, RecordBatch};
use bytes::Bytes;
use futures_util::TryStreamExt;
use tl_columns::{common_layout, describe_blobs, has_blob_descriptors, mark_changes, take_rows};
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_storage::{SlabTier, TreeEdit};
use tl_types::{BlobKey, RawHash, TableRoot};

use super::Editor;
use super::upsert::Known;
use crate::blobs::hashes;
use crate::manifest::entry::{ColBlock, RowBlock, blob_key, block_key, decode};
use crate::manifest::visible::{mask, positions};
use crate::manifest::{Edits, Index, Manifest};
use crate::scan::Unit;
use crate::store::TableStore;

/// Blocks read together. A blob column takes at most 52 bytes for each row of one.
const BLOCKS: usize = 32;

/// Rows of a block, with the numbers of the columns that the unit has.
pub(super) type Hidden = (Vec<usize>, Unit);

/// Only these rows of a block, which are sorted.
fn some_rows(block: u64, row: RowBlock, columns: Vec<ColBlock>, rows: &[u64]) -> Unit {
    let visibility = mask(rows, row.rows);
    Unit { block, row: RowBlock { visibility, ..row }, columns, keep: 0..rows.len() as u64 }
}

/// Whether two columns have the same values, wherever their blobs are stored.
fn equal(old: &ArrayRef, new: &ArrayRef) -> Result<bool> {
    let layout = common_layout(old.data_type(), new.data_type());
    // Comparing needs the descriptors of inline values and not the values.
    let bound = |array| describe_blobs(array, &layout, &mut |_, _| Ok(()));
    let rows: Vec<_> = (0..old.len() as u64).collect();
    Ok(!mark_changes(&bound(old)?, &bound(new)?, &rows, &mut vec![false; rows.len()]))
}

impl Editor<'_> {
    fn has_stored(&self, column: usize) -> bool {
        let index = Index::Blobs(column);
        self.manifest.contains(index) || self.pending.contains_key(&index)
    }

    /// Leave out columns with stored blobs, whose values in `batch` have to be those that the rows have already: a
    /// chunk holds all of its blobs inline or none, and only its data tells which.
    pub(super) async fn without_stored(
        &mut self,
        columns: Vec<usize>,
        batch: &RecordBatch,
        known: &Known,
    ) -> Result<Vec<usize>> {
        let (stored, others): (Vec<_>, Vec<_>) = columns.into_iter().partition(|&column| {
            self.has_stored(column) || has_blob_descriptors(batch.column(column).data_type())
        });
        if stored.is_empty() {
            return Ok(others);
        }
        // The rows can come from this edit.
        std::mem::take(&mut self.uploads).finish().await?;
        let known: Vec<_> = known.iter().collect();
        for blocks in known.chunks(BLOCKS) {
            let lookups = blocks.iter().flat_map(|&(&block, _)| {
                let indexes = [Index::Rows].into_iter().chain(stored.iter().map(|&i| Index::Column(i)));
                indexes.map(move |index| (index, block_key(block)))
            });
            let entries = self.get_all(lookups.collect()).await?;
            let (mut units, mut picks) = (Vec::new(), Vec::new());
            for (&(&block, rows), entries) in blocks.iter().zip(entries.chunks(1 + stored.len())) {
                let mut rows = rows.clone();
                rows.sort_unstable();
                let (places, from): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
                let entries: Option<Vec<_>> = entries.iter().map(Option::as_ref).collect();
                let entries = entries.ok_or_else(|| runtime("an edit names a block that does not exist"))?;
                let chunks = entries[1..].iter().map(|entry| decode(entry)).collect::<Result<_>>()?;
                units.push(some_rows(block, decode(entries[0])?, chunks, &places));
                picks.push(from);
            }
            for ((_, old), from) in self.store.load(units, SlabTier::Demand).await?.iter().zip(picks) {
                for (old, &column) in old.iter().zip(&stored) {
                    if !equal(old, &take_rows(batch.column(column), &from)?)? {
                        let name = &self.schema[column].name;
                        return Err(invalid(format!(
                            "an upsert cannot replace values of {name}, which are stored blobs"
                        )));
                    }
                }
            }
        }
        Ok(others)
    }

    /// Remember the stored blobs of rows that are about to be hidden. `row` still shows them.
    pub(super) async fn note_hidden(&mut self, block: u64, row: &RowBlock, gone: &[u64]) -> Result<()> {
        let columns: Vec<_> = (0..self.schema.len()).filter(|&column| self.has_stored(column)).collect();
        if columns.is_empty() {
            return Ok(());
        }
        let shown = positions(&row.visibility, row.rows)?.unwrap_or_else(|| (0..row.rows).collect());
        let rows: Vec<_> = shown.into_iter().filter(|row| gone.binary_search(row).is_ok()).collect();
        let lookups = columns.iter().map(|&column| (Index::Column(column), block_key(block))).collect();
        let chunk =
            |entry: Option<Bytes>| decode(&entry.ok_or_else(|| runtime("a block lacks one of its columns"))?);
        let chunks = self.get_all(lookups).await?.into_iter().map(chunk).collect::<Result<_>>()?;
        self.hidden.push((columns, some_rows(block, row.clone(), chunks, &rows)));
        Ok(())
    }
}

impl TableStore {
    /// Take the blobs that only hidden rows had out of the indexes, so that nobody finds them and collection can
    /// have them. Only the other rows of a column tell whether one of them has the same blob, so this reads the
    /// descriptors of the column until every blob in question was found.
    pub(super) async fn forget_blobs(&self, table: TableRoot, hidden: &[Hidden]) -> Result<TableRoot> {
        let mut gone: Map<usize, Set<RawHash>> = Map::new();
        for part in hidden.chunks(BLOCKS) {
            let units = part.iter().map(|(_, unit)| unit.clone()).collect();
            for ((columns, _), (_, arrays)) in part.iter().zip(self.load(units, SlabTier::Demand).await?) {
                for (&column, array) in columns.iter().zip(&arrays) {
                    gone.entry(column).or_default().extend(hashes(array));
                }
            }
        }
        let manifest = Manifest::open(&table)?;
        let mut edits = Edits::new();
        for (column, mut hashes) in gone {
            self.discard_shown(&table, column, &mut hashes).await?;
            let index = Index::Blobs(column);
            for blake3 in hashes {
                // Every copy of the content goes.
                let [start, end] = [0, u64::MAX].map(|gen_or_0| blob_key(&BlobKey { blake3, gen_or_0 }));
                let mut copies = manifest.scan(self, index, start..end);
                while let Some((key, _)) = copies.try_next().await? {
                    edits.entry(index).or_default().push(TreeEdit { key: key.to_vec(), value: None });
                }
            }
        }
        if edits.is_empty() {
            return Ok(table);
        }
        manifest.edit(self, edits).await?.seal(self, table.rows).await
    }
}
