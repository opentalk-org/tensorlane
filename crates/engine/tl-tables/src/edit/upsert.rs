//! Upserts. Rows with a known key keep their place and their ID: a slice with their new values lies over each
//! block that has some. The other rows are added.
use std::collections::{HashMap, HashSet};

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use tl_columns::{has_blob_descriptors, take_rows};
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_types::{OverlaySlice, RawHash};

use super::keys::key_bytes;
use super::overlay::encoded;
use super::{Editor, picked};
use crate::blocks::{split, start_bytes};
use crate::filter::stats::{column_stats, widen};
use crate::layers::{changed_rows, patch, patched, slice};
use crate::manifest::entry::{ColBlock, Place, RowBlock, block_key, decode};
use crate::manifest::{Edits, Index, put};

/// Size of a row index entry above which its older slices are joined. One slice takes up to 9 KiB, and a tree
/// page holds 64 KiB.
const MAX_ENTRY: usize = 32 << 10;

/// Rows by block: their place there, and the row of the batch that replaces them.
type Known = Map<u64, Vec<(u64, u64)>>;

/// Rows that earlier steps of an edit drew over, with the batch and the row that they show now.
#[derive(Default)]
pub(super) struct Drawn {
    batches: Vec<RecordBatch>,
    rows: Map<Place, (usize, u64)>,
}

impl Drawn {
    fn add(&mut self, batch: &RecordBatch, known: &Known) {
        let number = self.batches.len();
        self.batches.push(batch.clone());
        for (&block, rows) in known {
            let place = |row: u64| Place { block, row: row as u32 };
            self.rows.extend(rows.iter().map(|&(row, from)| (place(row), (number, from))));
        }
    }

    /// Take rows by their new values in `column` instead of the stored ones.
    pub fn correct(
        &self,
        column: usize,
        keys: &HashSet<Vec<u8>>,
        found: &mut Vec<(Vec<u8>, Place)>,
    ) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        found.retain(|(_, place)| !self.rows.contains_key(place));
        let values = self.batches.iter().map(|batch| key_bytes(batch.column(column)));
        let values = values.collect::<Result<Vec<_>>>()?;
        for (&place, &(batch, row)) in &self.rows {
            let key = &values[batch][row as usize];
            if keys.contains(key) {
                found.push((key.clone(), place));
            }
        }
        found.sort_by_key(|(_, place)| *place);
        Ok(())
    }
}

/// Leave out slices that later ones hide in all of their rows.
fn prune(row: &mut RowBlock) -> Result<()> {
    let mut hidden: Map<Vec<u64>, Vec<bool>> = Map::new();
    let mut kept = Vec::with_capacity(row.overlays.len());
    for slice in std::mem::take(&mut row.overlays).into_iter().rev() {
        if slice.replacement.is_some() {
            let hidden =
                hidden.entry(slice.columns.clone()).or_insert_with(|| vec![false; row.rows as usize]);
            let mut seen = false;
            for row in changed_rows(&slice)? {
                let hidden = hidden.get_mut(row as usize);
                let hidden = hidden.ok_or_else(|| runtime("an overlay is longer than its block"))?;
                seen |= !std::mem::replace(hidden, true);
            }
            if !seen {
                continue;
            }
        }
        kept.push(slice);
    }
    kept.reverse();
    row.overlays = kept;
    Ok(())
}

impl Editor<'_> {
    /// Replace the rows that have the keys of these ones, whose keys differ, and add the others.
    pub(super) async fn upsert(&mut self, batches: Vec<RecordBatch>, column: usize) -> Result<()> {
        let mut new = Vec::new();
        for batch in split(batches)? {
            let (places, repeated) = self.places(column, key_bytes(batch.column(column))?).await?;
            self.hide(repeated).await?;
            let (mut known, mut unknown) = (Known::new(), Vec::new());
            for (row, place) in (0..).zip(places) {
                match place {
                    Some(place) => known.entry(place.block).or_default().push((place.row.into(), row)),
                    None => unknown.push(row),
                }
            }
            if self.indexed.is_none() {
                self.drawn.add(&batch, &known);
            }
            self.draw(column, &batch, known).await?;
            if unknown.len() == batch.num_rows() {
                new.push(batch);
            } else if !unknown.is_empty() {
                new.push(picked(&batch, &unknown)?);
            }
        }
        if new.is_empty() { Ok(()) } else { self.append(new).await }
    }

    /// Where the first row with each key is, and all further rows with one of them. Only tables without a key
    /// index have those.
    async fn places(&self, column: usize, keys: Vec<Vec<u8>>) -> Result<(Vec<Option<Place>>, Vec<Place>)> {
        if self.indexed.is_some() {
            let lookups = keys.into_iter().map(|key| (Index::Keys(column), key)).collect();
            let places = self.get_all(lookups).await?.into_iter();
            let places = places.map(|place| place.map(|place| decode(&place)).transpose());
            return Ok((places.collect::<Result<_>>()?, Vec::new()));
        }
        let numbers: HashMap<_, _> = keys.iter().zip(0..).collect();
        let (mut first, mut repeated) = (vec![None; keys.len()], Vec::new());
        for (key, place) in self.find(column, keys.iter().cloned().collect()).await? {
            let first: &mut Option<Place> = &mut first[numbers[&key]];
            if first.is_none() { *first = Some(place) } else { repeated.push(place) }
        }
        Ok((first, repeated))
    }

    /// Lay the values of `batch` over the rows that they replace, in all columns but the key.
    async fn draw(&mut self, key: usize, batch: &RecordBatch, known: Known) -> Result<()> {
        let columns: Vec<_> = (0..self.schema.len()).filter(|&column| column != key).collect();
        if columns.is_empty() || known.is_empty() {
            return Ok(());
        }
        for &column in &columns {
            let index = Index::Blobs(column);
            let stored = self.manifest.contains(index) || self.pending.contains_key(&index);
            if stored || has_blob_descriptors(batch.column(column).data_type()) {
                // A chunk holds all of its blobs inline or none, and only its data tells which.
                let name = &self.schema[column].name;
                return Err(invalid(format!(
                    "an upsert cannot replace values of {name}, which are stored blobs"
                )));
            }
        }
        let lookups = known.keys().flat_map(|&block| {
            let indexes =
                [Index::Rows].into_iter().chain(columns.iter().map(|&column| Index::Column(column)));
            indexes.map(move |index| (index, block_key(block)))
        });
        let mut entries = self.get_all(lookups.collect()).await?.into_iter();
        let mut entry = || {
            let entry = entries.next().flatten();
            entry.ok_or_else(|| runtime("the key index names a block that does not exist"))
        };
        let (mut edits, mut blocks, mut values) = (Edits::new(), Vec::new(), Vec::new());
        for (block, mut rows) in known {
            rows.sort_unstable();
            let (places, picks): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
            let row: RowBlock = decode(&entry()?)?;
            let mut fields = Vec::with_capacity(columns.len());
            for &column in &columns {
                let mut chunk: ColBlock = decode(&entry()?)?;
                let values = take_rows(batch.column(column), &picks)?;
                chunk.stats = widen(&chunk.stats, row.rows, &column_stats(&values), places.len() as u64);
                edits.entry(Index::Column(column)).or_default().push(put(block_key(block), &chunk)?);
                fields.push((chunk.tag, values));
            }
            let tags: Vec<_> = fields.iter().map(|(tag, _)| *tag).collect();
            if tags.iter().collect::<Set<_>>().len() != tags.len() {
                return Err(invalid("an upsert cannot change a table that shows one column twice"));
            }
            blocks.push((row, slice(block, &places, tags)));
            values.push(patch(fields)?);
        }
        let slices = self.store_slices(blocks, values).await?;
        for (mut row, slice) in slices {
            let block = slice.base_block;
            row.overlays.push(slice);
            prune(&mut row)?;
            let mut edit = put(block_key(block), &row)?;
            if edit.value.as_ref().is_some_and(|value| value.len() > MAX_ENTRY) {
                self.join(block, &mut row).await?;
                edit = put(block_key(block), &row)?;
            }
            edits.entry(Index::Rows).or_default().push(edit);
        }
        self.stage(edits);
        Ok(())
    }

    /// Start to store the values of slices, and tell the slices where those are.
    async fn store_slices<T>(
        &mut self,
        slices: Vec<(T, OverlaySlice)>,
        values: Vec<ArrayRef>,
    ) -> Result<Vec<(T, OverlaySlice)>> {
        let bodies: Vec<(_, RawHash)> = encoded(values).await?;
        let places = start_bytes(self.store, &self.header.scope_id, bodies, &mut self.uploads).await?;
        let placed = slices.into_iter().zip(places).map(|((label, slice), (_, extent))| {
            self.fresh.insert((extent.key.clone(), extent.offset));
            (label, OverlaySlice { replacement: Some(extent), ..slice })
        });
        Ok(placed.collect())
    }

    /// Join the slices that earlier edits left on a block. Readers of its joined rows take all of them for
    /// changed, which costs time but is never wrong.
    async fn join(&mut self, block: u64, row: &mut RowBlock) -> Result<()> {
        // What this edit stores may still be on its way, so it cannot be read back.
        let stored = row.overlays.iter().position(|slice| {
            let place = slice.replacement.as_ref().map(|extent| (extent.key.clone(), extent.offset));
            place.is_some_and(|place| self.fresh.contains(&place))
        });
        let later = row.overlays.split_off(stored.unwrap_or(row.overlays.len()));
        let old = std::mem::take(&mut row.overlays);
        let same = |a: &OverlaySlice, b: &OverlaySlice| {
            a.replacement.is_some() && b.replacement.is_some() && a.columns == b.columns
        };
        for group in old.chunk_by(same) {
            if group.len() < 2 {
                row.overlays.extend_from_slice(group);
                continue;
            }
            let extents: Vec<_> = group.iter().filter_map(|slice| slice.replacement.clone()).collect();
            let patches = self.store.patches(&extents).await?;
            let mut rows = Set::new();
            for slice in group {
                rows.extend(changed_rows(slice)?);
            }
            let rows: Vec<_> = rows.into_iter().collect();
            let mut fields = Vec::new();
            for (i, &tag) in group[0].columns.iter().enumerate() {
                let layers = group.iter().zip(&patches);
                let layers: Vec<_> = layers
                    .map(|(slice, patch)| (slice, Some(std::sync::Arc::new(patch.clone()) as ArrayRef)))
                    .collect();
                // Only rows with a value from some slice are taken, so the base never shows.
                let base = new_null_array(patches[0].column(i).data_type(), row.rows as usize);
                fields.push((tag, take_rows(&patched(tag, base, &layers)?, &rows)?));
            }
            let joined = slice(block, &rows, group[0].columns.clone());
            let joined = self.store_slices(vec![((), joined)], vec![patch(fields)?]).await?;
            row.overlays.extend(joined.into_iter().map(|(_, slice)| slice));
        }
        row.overlays.extend(later);
        Ok(())
    }
}
