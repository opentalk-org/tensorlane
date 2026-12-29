//! Overlay slices laid over the chunk of a column.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_select::concat::concat;
use tl_columns::{common_layout, describe_blobs};
use tl_core::{Error, Result, invalid, runtime};
use tl_types::{OverlaySlice, VisibilityMask};

use crate::manifest::visible::{mask, positions};

/// Column name of a chunk inside overlay replacements.
pub(crate) fn tag_name(tag: u64) -> String {
    format!("{tag:016x}")
}

/// Rows of the block that a slice changes, in the order of its values.
pub(crate) fn changed_rows(slice: &OverlaySlice) -> Result<Vec<u64>> {
    let rows = positions(&slice.rows, slice.len)?.unwrap_or_else(|| (0..slice.len).collect());
    Ok(rows.into_iter().map(|row| slice.start_row + row).collect())
}

/// The slice that changes these rows of a block, which are sorted. It still lacks its values.
pub(crate) fn slice(base_block: u64, rows: &[u64], columns: Vec<u64>) -> OverlaySlice {
    let (start_row, end) = (rows.first().copied().unwrap_or(0), rows.last().map_or(0, |last| last + 1));
    let len = end - start_row;
    let inside: Vec<_> = rows.iter().map(|row| row - start_row).collect();
    let rows = if len == 0 { VisibilityMask::Dense } else { mask(&inside, len) };
    OverlaySlice { base_block, start_row, len, rows, replacement: None, columns }
}

/// Lay overlay slices over the chunk with this tag in order. A slice without a replacement shows the base
/// again.
pub(crate) fn patched(
    tag: u64,
    base: ArrayRef,
    slices: &[(&OverlaySlice, Option<ArrayRef>)],
) -> Result<ArrayRef> {
    let name = tag_name(tag);
    let mut layers: Vec<(&OverlaySlice, Option<ArrayRef>)> = Vec::new();
    for (slice, patch) in slices {
        let Some(patch) = patch else {
            layers.push((slice, None));
            continue;
        };
        if slice.columns.contains(&tag) {
            let values = patch.as_struct_opt().and_then(|patch| patch.column_by_name(&name));
            let values = values.ok_or_else(|| runtime("an overlay chunk lacks a column of its slice"))?;
            layers.push((slice, Some(values.clone())));
        }
    }
    let values = || layers.iter().filter_map(|(_, values)| values.as_ref());
    if values().next().is_none() {
        return Ok(base);
    }
    let layout = values().fold(base.data_type().clone(), |a, b| common_layout(&a, b.data_type()));
    let base = aligned(&base, &layout)?;
    for values in layers.iter_mut().filter_map(|(_, values)| values.as_mut()) {
        *values = aligned(values, &layout)?;
    }
    // The layer that owns each row, where 0 is the base, and the place of its value there.
    let mut owner: Vec<(usize, usize)> = (0..base.len()).map(|row| (0, row)).collect();
    for (layer, (slice, values)) in (1..).zip(&layers) {
        let rows = changed_rows(slice)?;
        if values.as_ref().is_some_and(|values| values.len() < rows.len()) {
            return Err(runtime("an overlay chunk has too few rows"));
        }
        for (i, row) in rows.into_iter().enumerate() {
            let row = row as usize;
            let owner = owner.get_mut(row).ok_or_else(|| runtime("an overlay is longer than its block"))?;
            *owner = if values.is_some() { (layer, i) } else { (0, row) };
        }
    }
    let mut pieces = Vec::new();
    for run in owner.chunk_by(|a, b| a.0 == b.0 && a.1 + 1 == b.1) {
        let (layer, start) = run[0];
        let values = layer.checked_sub(1).and_then(|layer| layers[layer].1.as_ref());
        pieces.push(values.unwrap_or(&base).slice(start, run.len()));
    }
    if pieces.is_empty() {
        return Ok(base);
    }
    let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| &**piece).collect();
    concat(&pieces).map_err(|e| Error::Schema(e.to_string()))
}

/// The same values in another layout, such as a timestamp that names its zone.
fn aligned(array: &ArrayRef, layout: &arrow_schema::DataType) -> Result<ArrayRef> {
    if array.data_type() == layout {
        return Ok(array.clone());
    }
    let inline = |_, _: &[u8]| Err(Error::Schema("an overlay mixes inline and stored blobs".into()));
    describe_blobs(array, layout, &mut { inline })
}

/// The struct stored for an overlay slice.
pub(crate) fn patch(columns: Vec<(u64, ArrayRef)>) -> Result<ArrayRef> {
    let fields = columns.into_iter().map(|(tag, array)| {
        (Arc::new(arrow_schema::Field::new(tag_name(tag), array.data_type().clone(), true)), array)
    });
    let fields: Vec<_> = fields.collect();
    if fields.is_empty() {
        return Err(invalid("an overlay needs at least one column"));
    }
    Ok(Arc::new(StructArray::from(fields)))
}
