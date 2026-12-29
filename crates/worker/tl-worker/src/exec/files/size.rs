//! How much memory the parts of a Parquet file may take, and how many rows fit in a batch.
use std::sync::Arc;

use arrow_schema::DataType as D;
use parquet::basic::Type;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::serialized_reader::SerializedPageReader;
use tl_core::{Error, Result, invalid};

use super::fetch::Group;

const MIB: u64 = 1 << 20;
const BATCH_ROWS: u64 = 8192;

/// Shares of the memory of the stage. No minimum exceeds a small reservation, so what does not fit is an error.
#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    /// The end of the file that is read first. It has the footer, and all of a small file.
    pub tail: u64,
    pub footer: u64,
    /// Compressed bytes of a row group. The current and the next one are in RAM.
    pub group: u64,
    /// One page, as it is stored and as it is decoded.
    pub page: u64,
    /// The decoded pages that all columns read at the same time.
    pub pages: u64,
    /// Bytes of a batch, by the average size of its rows.
    pub batch: u64,
    /// Bytes of a batch in any case.
    pub decoded: u64,
}

impl Limits {
    pub fn new(ram: u64) -> Self {
        let quarter = ram / 4;
        Self {
            tail: quarter.min(MIB),
            footer: quarter.min(16 * MIB),
            group: quarter.min(64 * MIB),
            page: quarter,
            pages: ram,
            batch: (ram / 16).min(16 * MIB),
            decoded: ram / 2,
        }
    }
}

/// Fails if `bytes` do not fit. A reservation is the only thing that a user can change about it.
pub(super) fn fits(what: impl std::fmt::Display, bytes: u64, limit: u64) -> Result<()> {
    if bytes <= limit {
        return Ok(());
    }
    Err(too_large(what, bytes, limit))
}

fn too_large(what: impl std::fmt::Display, bytes: u64, limit: u64) -> Error {
    invalid(format!(
        "{what} takes {bytes} bytes, but the memory of this stage allows {limit}, so reserve more"
    ))
}

/// Bytes of `len` values that do not depend on their content. Null values take them too.
pub(super) fn fixed_bytes(len: usize, ty: &D) -> u64 {
    (len as u64).saturating_mul(bits(ty)).div_ceil(8)
}

fn bits(ty: &D) -> u64 {
    match ty {
        D::Boolean => 1,
        D::Utf8 | D::Binary | D::List(_) => 32,
        D::FixedSizeBinary(width) => u64::from(width.unsigned_abs()) * 8,
        D::FixedSizeList(item, width) => {
            bits(item.data_type()).saturating_mul(u64::from(width.unsigned_abs()))
        }
        D::Struct(fields) => fields.iter().map(|field| bits(field.data_type())).fold(0, u64::saturating_add),
        ty => ty.primitive_width().unwrap_or_default() as u64 * 8,
    }
}

/// How many rows fill a batch, if each has `fixed` bytes besides what the file says about `leaves`.
pub(super) fn batch_rows(
    group: &Group,
    row_group: &RowGroupMetaData,
    leaves: &[usize],
    fixed: u64,
    limits: &Limits,
) -> Result<usize> {
    let rows = positive(row_group.num_rows()).max(1);
    let (mut size, mut largest) = (0_u64, 0_u64);
    for leaf in leaves {
        let chunk = row_group.column(*leaf);
        // A dictionary hides how large the values are.
        let text = positive(chunk.unencoded_byte_array_data_bytes().unwrap_or_default());
        let width = positive(chunk.column_descr().type_length().max(8).into());
        let values = positive(chunk.num_values());
        let stored = positive(chunk.uncompressed_size()).max(text);
        size = size.saturating_add(stored).saturating_add(values.saturating_mul(width));
        let repeated = longest_entry(group, chunk)?.saturating_mul(values.div_ceil(rows));
        largest = largest.saturating_add(repeated);
    }
    let average = (size / rows).saturating_add(fixed).max(1);
    // Buffers that grow may be twice as large as their content.
    let most = limits.decoded / 2 / largest.max(1);
    Ok((limits.batch / average).min(most).clamp(1, BATCH_ROWS) as usize)
}

/// Counts in a footer are signed, but only a damaged one has negative ones.
fn positive(count: i64) -> u64 {
    u64::try_from(count).unwrap_or_default()
}

/// The longest text in the dictionary of a column. A few bytes of the file can repeat it in every row.
fn longest_entry(group: &Group, chunk: &ColumnChunkMetaData) -> Result<u64> {
    if chunk.column_type() != Type::BYTE_ARRAY {
        return Ok(0);
    }
    let dictionary = || {
        let mut pages = SerializedPageReader::new(Arc::new(group.clone()), chunk, 0, None)?;
        let first = pages.peek_next_page()?;
        if first.is_some_and(|page| page.is_dict) { pages.get_next_page() } else { Ok(None) }
    };
    let page = dictionary().map_err(|error| group.cause(error))?;
    let Some(Page::DictionaryPage { buf, .. }) = page else { return Ok(0) };
    // Each entry is its length and then its bytes.
    let (mut rest, mut longest) = (buf.as_ref(), 0);
    while let Some((len, after)) = rest.split_first_chunk::<4>() {
        let len = u32::from_le_bytes(*len);
        longest = longest.max(len);
        rest = after.get(len as usize..).unwrap_or_default();
    }
    Ok(longest.into())
}

#[cfg(test)]
mod tests {
    use arrow_schema::Field;

    use super::*;

    #[test]
    fn no_share_exceeds_a_small_reservation() {
        for ram in [0, 1, 3 << 10, 1 << 20, 256 << 20, u64::MAX] {
            let limits = Limits::new(ram);
            let Limits { tail, footer, group, page, pages, batch, decoded } = limits;
            assert!([tail, footer, group, page].iter().all(|share| *share <= ram / 4), "{limits:?}");
            assert!(batch <= ram / 16 && decoded <= ram / 2 && pages <= ram, "{limits:?}");
        }
        assert_eq!(Limits::new(1 << 30).footer, 16 << 20);
        assert_eq!(positive(-1), 0);
    }

    #[test]
    fn dense_values_have_their_size_without_content() {
        let tensor = |ty, width| D::FixedSizeList(Arc::new(Field::new("item", ty, false)), width);
        assert_eq!(fixed_bytes(3, &tensor(D::Float32, 1000)), 12_000);
        assert_eq!(fixed_bytes(2, &tensor(D::Boolean, 12)), 3);
        let record = D::Struct(vec![Field::new("x", tensor(D::Int64, 4), true)].into());
        assert_eq!(fixed_bytes(2, &record), 64);
        assert_eq!(fixed_bytes(usize::MAX, &tensor(D::Int64, i32::MAX)), u64::MAX.div_ceil(8));
    }
}
