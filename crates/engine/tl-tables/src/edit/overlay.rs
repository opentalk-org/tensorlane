//! Overlays: slices of rows drawn over immutable chunks, and their rollback.
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use bytes::Bytes;
use futures_util::future::try_join_all;
use tl_columns::{decode_column, has_blob_descriptors};
use tl_core::{Map, Result, Set, invalid, raw_hash};
use tl_graph::Field;
use tl_storage::{SlabTier, Storage};
use tl_types::{Extent, OverlaySlice, RawHash, TableRoot, VisibilityMask};

use super::keys::key_column;
use crate::OverlayRequest;
use crate::blobs::BlobRefs;
use crate::blocks::pack_bytes;
use crate::filter::stats::{column_stats, widen};
use crate::layers::{patch, tag_name};
use crate::manifest::entry::{ColBlock, RowBlock, block_key, decode};
use crate::manifest::visible::live;
use crate::manifest::{Edits, Index, Manifest, put};
use crate::store::{TableStore, spawned};

/// Replacement chunks read together.
const READS: usize = 64;

/// New values for a run of stored rows. `columns[i]` of the table takes column `i` of `rows`.
#[derive(Clone, Debug)]
pub struct Replacement {
    pub block: u64,
    pub start_row: u64,
    pub columns: Vec<usize>,
    pub rows: RecordBatch,
}

fn no_block(block: u64) -> tl_core::Error {
    invalid(format!("the table has no block {block}"))
}

/// Encode chunks on all cores.
pub(super) async fn encoded(values: Vec<ArrayRef>) -> Result<Vec<(Bytes, RawHash)>> {
    let encode = |values| {
        spawned(async move {
            let data = tl_columns::encode_column(values).await?;
            let hash = raw_hash(&data);
            Ok((data, hash))
        })
    };
    try_join_all(values.into_iter().map(encode)).await
}

impl TableStore {
    /// Store overlay values and return their slices for `apply_overlay`. A primary key cannot change this
    /// way, since its index would not follow. Use an upsert for that.
    pub async fn write_overlays(
        &self,
        scope: &str,
        base: &TableRoot,
        schema: &[Field],
        replacements: Vec<Replacement>,
    ) -> Result<Vec<OverlaySlice>> {
        let manifest = Manifest::open(base)?;
        let blocks: Set<u64> = replacements.iter().map(|change| change.block).collect();
        let columns: Vec<_> = (0..schema.len()).collect();
        let chunks = self.chunks(&manifest, &blocks, &columns).await?;
        let mut values = Vec::with_capacity(replacements.len());
        let mut slices = Vec::with_capacity(replacements.len());
        for Replacement { block, start_row, columns, rows } in replacements {
            if rows.num_columns() != columns.len() || rows.num_rows() == 0 {
                return Err(invalid("an overlay needs rows with one value for each of its columns"));
            }
            if columns.iter().collect::<Set<_>>().len() != columns.len() {
                return Err(invalid("an overlay names a column twice"));
            }
            let entries = &chunks[&block];
            let mut fields = Vec::with_capacity(columns.len());
            for (&column, array) in columns.iter().zip(rows.columns()) {
                let field = schema.get(column).ok_or_else(|| invalid(format!("no column {column}")))?;
                if key_column(schema) == Some(column) {
                    return Err(invalid(format!("overlays cannot change the primary key {}", field.name)));
                }
                tl_columns::validate_values(&field.ty, array)?;
                let tag = entries[column].tag;
                let same = |(i, entry): (usize, &ColBlock)| entry.tag == tag && i != column;
                if entries.iter().enumerate().any(same) {
                    return Err(invalid(format!("column {} is shared with another column", field.name)));
                }
                fields.push((tag, array.clone()));
            }
            slices.push(OverlaySlice {
                base_block: block,
                start_row,
                len: rows.num_rows() as u64,
                rows: VisibilityMask::Dense,
                replacement: None,
                columns: fields.iter().map(|(tag, _)| *tag).collect(),
            });
            values.push(patch(fields)?);
        }
        let bodies = encoded(values).await?;
        for (slice, (_, extent)) in slices.iter_mut().zip(pack_bytes(self, scope, bodies).await?) {
            slice.replacement = Some(extent);
        }
        Ok(slices)
    }

    /// Entries of `columns`, in that order, for each of `blocks`.
    async fn chunks(
        &self,
        manifest: &Manifest,
        blocks: &Set<u64>,
        columns: &[usize],
    ) -> Result<Map<u64, Vec<ColBlock>>> {
        let lookups = blocks
            .iter()
            .flat_map(|&block| columns.iter().map(move |&column| (Index::Column(column), block_key(block))));
        let mut entries = manifest.get_all(self, &lookups.collect::<Vec<_>>()).await?.into_iter();
        let mut of_block = |&block: &u64| {
            let entries = entries.by_ref().take(columns.len());
            let entries = entries.map(|entry| decode(&entry.ok_or_else(|| no_block(block))?));
            Ok((block, entries.collect::<Result<_>>()?))
        };
        blocks.iter().map(&mut of_block).collect()
    }

    pub(crate) async fn overlay(&self, req: OverlayRequest) -> Result<TableRoot> {
        let OverlayRequest { base, slices, keep_refresh_base } = req;
        let mut manifest = Manifest::open(&base)?;
        let mut refresh_base_root = None;
        if keep_refresh_base {
            // A rollback restores a row tree, so the table needs one.
            let trees = manifest.into_trees(self, base.rows).await?;
            refresh_base_root = base.refresh_base_root.or(trees.row_tree_root);
            manifest = Manifest::open(&trees)?;
        }
        let blocks: Set<u64> = slices.iter().map(|slice| slice.base_block).collect();
        let lookups: Vec<_> = blocks.iter().map(|&block| (Index::Rows, block_key(block))).collect();
        let mut rows: Map<u64, RowBlock> = Map::new();
        for (&block, entry) in blocks.iter().zip(manifest.get_all(self, &lookups).await?) {
            rows.insert(block, decode(&entry.ok_or_else(|| no_block(block))?)?);
        }
        for slice in &slices {
            let end = slice.start_row.checked_add(slice.len);
            let inside = end.is_some_and(|end| slice.len > 0 && end <= rows[&slice.base_block].rows);
            if !inside {
                return Err(invalid(format!("overlay rows are outside block {}", slice.base_block)));
            }
        }
        let mut edits = Edits::new();
        self.widen(&manifest, &rows, &slices, &mut edits).await?;
        for slice in slices {
            rows.entry(slice.base_block).and_modify(|row| row.overlays.push(slice));
        }
        for (block, mut row) in rows {
            // A slice under a later one that covers all columns of its rows is never seen again.
            let reset = row.overlays.iter().rposition(|s| s.replacement.is_none() && s.len == row.rows);
            row.overlays.drain(..reset.map_or(0, |i| i + 1));
            edits.entry(Index::Rows).or_default().push(put(block_key(block), &row)?);
        }
        let root = manifest.edit(self, edits).await?.seal(self, base.rows).await?;
        Ok(TableRoot { refresh_base_root, ..root })
    }

    /// Check the replacements and extend the statistics of the chunks they change.
    async fn widen(
        &self,
        manifest: &Manifest,
        rows: &Map<u64, RowBlock>,
        slices: &[OverlaySlice],
        edits: &mut Edits,
    ) -> Result<()> {
        let patches: Vec<_> = slices.iter().filter(|slice| slice.replacement.is_some()).collect();
        let (blocks, columns) = (patches.iter().map(|slice| slice.base_block).collect(), manifest.columns());
        let mut chunks = self.chunks(manifest, &blocks, &columns).await?;
        let mut changed = Set::new();
        for patches in patches.chunks(READS) {
            let extents: Vec<_> = patches.iter().filter_map(|slice| slice.replacement.clone()).collect();
            for (slice, values) in patches.iter().zip(self.patches(&extents).await?) {
                let count = live(&slice.rows, slice.len);
                if values.len() as u64 != count {
                    return Err(invalid("an overlay chunk does not have the rows of its slice"));
                }
                if !slice.columns.iter().map(|&tag| tag_name(tag)).eq(values.column_names()) {
                    return Err(invalid("an overlay chunk does not have the columns of its slice"));
                }
                let block = slice.base_block;
                let entries = chunks.get_mut(&block).ok_or_else(|| no_block(block))?;
                for (&tag, values) in slice.columns.iter().zip(values.columns()) {
                    let mut known = false;
                    for (&column, entry) in columns.iter().zip(&mut *entries).filter(|(_, e)| e.tag == tag) {
                        known = true;
                        changed.insert((block, column));
                        entry.stats = widen(&entry.stats, rows[&block].rows, &column_stats(values), count);
                        if has_blob_descriptors(values.data_type()) {
                            self.lookup(manifest, column, &BlobRefs::new(), values).await?;
                        }
                    }
                    if !known {
                        let message = format!("an overlay is for a chunk that block {block} does not have");
                        return Err(invalid(message));
                    }
                }
            }
        }
        for (block, entries) in &chunks {
            for (&column, entry) in columns.iter().zip(entries) {
                if changed.contains(&(*block, column)) {
                    edits.entry(Index::Column(column)).or_default().push(put(block_key(*block), entry)?);
                }
            }
        }
        Ok(())
    }

    /// Decoded overlay chunks.
    pub(super) async fn patches(&self, extents: &[Extent]) -> Result<Vec<arrow_array::StructArray>> {
        let extents: Vec<_> = extents.iter().map(|extent| self.place(extent)).collect();
        let data = self.storage.read_with_tier(&extents, SlabTier::Demand).await?;
        let arrays = try_join_all(data.into_iter().map(decode_column)).await?;
        let record = |array: arrow_array::ArrayRef| {
            array.as_struct_opt().cloned().ok_or_else(|| invalid("an overlay chunk is not a record"))
        };
        arrays.into_iter().map(record).collect()
    }
}

/// Show the rows as they were before the first overlay that kept a base. Reads and writes nothing.
pub(crate) fn rollback(table: &TableRoot) -> Result<TableRoot> {
    let base = table.refresh_base_root.ok_or_else(|| invalid("the table has no overlay to roll back"))?;
    // Columns keep their wider statistics, which hold for the base values as well but are not exact.
    Ok(TableRoot { row_tree_root: Some(base), refresh_base_root: None, ..table.clone() })
}
