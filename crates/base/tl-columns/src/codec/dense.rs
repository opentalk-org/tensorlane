//! Dense float tensors are stored as one raw little-endian Lance page. Lance
//! copies such a page while decoding it, so borrow it from the file instead.
use super::*;
use arrow_array::{FixedSizeListArray, Float16Array, Float32Array, Float64Array};
use arrow_buffer::{Buffer, ScalarBuffer};
use lance_encoding::{
    constants::{COMPRESSION_META_KEY, STRUCTURAL_ENCODING_FULLZIP, STRUCTURAL_ENCODING_META_KEY},
    decoder::PageEncoding,
    format::metadata::{
        CompressiveEncoding, PageLayout, RepDefLayer, compressive_encoding::Compression,
        full_zip_layout::Details, page_layout::Layout,
    },
};

/// Field metadata that keeps values uncompressed and contiguous. Without
/// levels, a full-zip page is exactly the Arrow values buffer.
pub(super) const RAW: [(&str, &str); 2] =
    [(COMPRESSION_META_KEY, "none"), (STRUCTURAL_ENCODING_META_KEY, STRUCTURAL_ENCODING_FULLZIP)];

/// A float tensor of any rank without a null row or element. Nulls interleave
/// levels with the values, which leaves nothing to borrow.
pub(super) fn is_dense(array: &ArrayRef) -> bool {
    let mut values = array;
    while let Some(list) = values.as_fixed_size_list_opt() {
        if list.null_count() > 0 {
            return false;
        }
        values = list.values();
    }
    matches!(array.data_type(), D::FixedSizeList(..))
        && matches!(values.data_type(), D::Float16 | D::Float32 | D::Float64)
        && values.null_count() == 0
}

/// Borrow the tensor in a file with a single raw page. Returns `None` for any
/// other layout or an unaligned file, which Lance decodes with a copy.
pub(super) fn decode(encoded: &EncodedBatch, ty: &D) -> Result<Option<ArrayRef>> {
    let D::FixedSizeList(..) = ty else { return Ok(None) };
    let [column] = encoded.page_table.as_slice() else { return Ok(None) };
    if !column.buffer_offsets_and_sizes.is_empty() {
        return Ok(None);
    }
    let [page] = column.page_infos.as_ref() else { return Ok(None) };
    if page.num_rows != encoded.num_rows {
        return Ok(None);
    }
    let PageEncoding::Structural(PageLayout { layout: Some(Layout::FullZipLayout(layout)) }) = &page.encoding
    else {
        return Ok(None);
    };
    let [(offset, size)] = *page.buffer_offsets_and_sizes else { return Ok(None) };
    let Some(row_bits) = raw_row_bits(layout.value_compression.as_ref(), ty) else {
        return Ok(None);
    };
    if (layout.bits_rep, layout.bits_def) != (0, 0)
        || layout.details != Some(Details::BitsPerValue(row_bits))
        || u64::from(layout.num_items) != page.num_rows
        || layout.num_visible_items != layout.num_items
        || !layout.layers.iter().all(|&l| l == RepDefLayer::RepdefAllValidItem as i32)
    {
        return Ok(None);
    }
    let outside = || invalid("tensor page outside its file");
    let start = usize::try_from(offset).map_err(|_| outside())?;
    let end = usize::try_from(size).ok().and_then(|n| start.checked_add(n)).ok_or_else(outside)?;
    if end > encoded.data.len() {
        return Err(outside());
    }
    let values = Buffer::from(encoded.data.slice(start..end));
    let rows = usize::try_from(page.num_rows).map_err(failure)?;
    borrow(values, ty, rows)
}

// Returns total uncompressed bits per outer row when the encoding nests
// strictly like a positive-width float tensor without validity or compression.
fn raw_row_bits(encoding: Option<&CompressiveEncoding>, ty: &D) -> Option<u32> {
    match (encoding.and_then(|e| e.compression.as_ref()), ty) {
        (Some(Compression::FixedSizeList(list)), D::FixedSizeList(item, width)) if *width > 0 => {
            if list.has_validity || u64::try_from(*width) != Ok(list.items_per_value) {
                return None;
            }
            let inner = raw_row_bits(list.values.as_deref(), item.data_type())?;
            inner.checked_mul(u32::try_from(*width).ok()?)
        }
        (Some(Compression::Flat(flat)), D::Float16 | D::Float32 | D::Float64) => {
            let bits = ty.primitive_width()? as u64 * 8;
            (flat.data.is_none() && flat.bits_per_value == bits).then_some(bits as u32)
        }
        _ => None,
    }
}

fn borrow(values: Buffer, ty: &D, count: usize) -> Result<Option<ArrayRef>> {
    if let D::FixedSizeList(item, width) = ty {
        let items = usize::try_from(*width).ok().and_then(|n| n.checked_mul(count));
        let items = items.ok_or_else(|| invalid("tensor page is too large"))?;
        let Some(items) = borrow(values, item.data_type(), items)? else { return Ok(None) };
        let list = FixedSizeListArray::try_new(item.clone(), *width, items, None).map_err(failure)?;
        return Ok(Some(Arc::new(list)));
    }
    let Some(width) = ty.primitive_width() else { return Ok(None) };
    // Fall back to Lance decoder if page size differs (e.g. legacy padded control words).
    if count.checked_mul(width) != Some(values.len()) || values.as_ptr().align_offset(width) != 0 {
        return Ok(None);
    }
    Ok(match ty {
        D::Float16 => Some(Arc::new(Float16Array::new(ScalarBuffer::new(values, 0, count), None))),
        D::Float32 => Some(Arc::new(Float32Array::new(ScalarBuffer::new(values, 0, count), None))),
        D::Float64 => Some(Arc::new(Float64Array::new(ScalarBuffer::new(values, 0, count), None))),
        _ => None,
    })
}
