//! Split dense inputs into at most `KEYS` contiguous key ranges.
//!
//! Boundaries are the distinct keys with the smallest stable content hash.
//! Positional quantiles would shift every later boundary on one insert. With
//! hash-selected boundaries an insert or delete moves at most one boundary,
//! so only the ranges around the changed keys replay. Equal keys always share
//! one range, and ranges follow key order, so concatenated outputs match the
//! leading ORDER BY.
use super::{Keys, Sources};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, GenericByteArray, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray, UInt32Array, types::ByteArrayType,
};
use datafusion::arrow::{
    array::ArrayData,
    compute::{concat, take_record_batch},
};
use futures::{StreamExt, stream};
use tl_core::{Digest, Error, Hash, Result, runtime};
use tl_graph::Schema;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Key<'a> {
    Number(i64),
    Bytes(&'a [u8]),
}

impl Key<'_> {
    /// Stable across processes and releases: boundaries feed disk caches.
    pub(super) fn rank(&self) -> u64 {
        let mixed = match self {
            Key::Number(n) => *n as u64 ^ 0x9e37_79b9_7f4a_7c15,
            Key::Bytes(b) => {
                b.iter().fold(0xcbf2_9ce4_8422_2325, |h, &c| (h ^ u64::from(c)).wrapping_mul(0x100_0000_01b3))
            }
        };
        // SplitMix64 finalizer spreads sequential integers and short strings.
        let mut z = mixed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

pub(super) type Extractor<'a> = Box<dyn Fn(usize) -> Key<'a> + 'a>;

pub(super) fn extractor(array: &dyn Array) -> Result<Extractor<'_>> {
    let ty = array.as_any();
    let key: Extractor<'_> = if let Some(column) = ty.downcast_ref::<Int64Array>() {
        Box::new(move |row| Key::Number(column.value(row)))
    } else if let Some(column) = ty.downcast_ref::<TimestampMicrosecondArray>() {
        Box::new(move |row| Key::Number(column.value(row)))
    } else if let Some(column) = ty.downcast_ref::<BooleanArray>() {
        Box::new(move |row| Key::Number(i64::from(column.value(row))))
    } else if let Some(column) = ty.downcast_ref::<BinaryArray>() {
        Box::new(move |row| Key::Bytes(column.value(row)))
    } else if let Some(column) = ty.downcast_ref::<StringArray>() {
        Box::new(move |row| Key::Bytes(column.value(row).as_bytes()))
    } else {
        return Err(Error::PlanStale);
    };
    Ok(key)
}

/// The reuse key binds the scope and the exact rows, never range bounds. A
/// range's output depends only on its rows, so boundaries decide what is
/// reused but can never change a result. Binding bounds as well would also
/// replay the unchanged neighbour of every newly inserted boundary key.
pub(super) struct Partition {
    // Relative positions, including repeated values, in encounter order.
    pub sides: Vec<Vec<u32>>,
}

impl Partition {
    pub(super) fn new(sides: usize) -> Self {
        Self { sides: vec![Vec::new(); sides] }
    }

    pub fn bind(self, scope: &str, fields: &[Schema], dense: &[RecordBatch]) -> Result<(Hash, Sources)> {
        let mut digest = Digest::new("sql-key-inputs-v2");
        digest.add(scope.as_bytes());
        let mut inputs = Vec::new();
        for ((indices, schema), page) in self.sides.into_iter().zip(fields).zip(dense) {
            let batch = take_record_batch(page, &UInt32Array::from(indices)).map_err(runtime)?;
            digest.add(&(batch.num_rows() as u64).to_le_bytes());
            for column in batch.columns() {
                add_data(&mut digest, &column.to_data());
            }
            inputs.push((schema.clone().into(), stream::iter([Ok(batch)]).boxed()));
        }
        Ok((digest.finish(), inputs))
    }
}

/// Frame length, offset, validity, buffers and children. With the data type
/// fixed by the scoped schema, equal framing implies equal logical values.
pub(super) fn add_data(digest: &mut Digest, data: &ArrayData) {
    digest.add(&(data.len() as u64).to_le_bytes());
    digest.add(&(data.offset() as u64).to_le_bytes());
    match data.nulls() {
        Some(nulls) => {
            digest.add(&[1]);
            digest.add(&(nulls.offset() as u64).to_le_bytes());
            digest.add(nulls.validity());
        }
        None => digest.add(&[0]),
    }
    digest.add(&(data.buffers().len() as u64).to_le_bytes());
    for buffer in data.buffers() {
        digest.add(buffer.as_slice());
    }
    digest.add(&(data.child_data().len() as u64).to_le_bytes());
    for child in data.child_data() {
        add_data(digest, child);
    }
}

/// Fast O(1) logical byte estimate for a slice of a sorted page.
pub(super) fn slice_bytes(batch: &RecordBatch, start: usize, end: usize) -> Result<usize> {
    let len = end - start;
    let mut bytes = len;
    for column in batch.columns() {
        let ty = column.as_any();
        bytes += if ty.is::<Int64Array>() || ty.is::<Float64Array>() || ty.is::<TimestampMicrosecondArray>() {
            len * 8
        } else if ty.is::<BooleanArray>() {
            len.div_ceil(8)
        } else if let Some(s) = ty.downcast_ref::<StringArray>() {
            let o = s.value_offsets();
            (o[end] - o[start]) as usize + len * 4
        } else if let Some(b) = ty.downcast_ref::<BinaryArray>() {
            let o = b.value_offsets();
            (o[end] - o[start]) as usize + len * 4
        } else {
            column.slice(start, len).to_data().get_slice_memory_size().map_err(runtime)?
        };
    }
    Ok(bytes)
}

fn add_bytes_slices<T: ByteArrayType<Offset = i32>>(digest: &mut Digest, slices: &[&GenericByteArray<T>]) {
    let total: usize = slices.iter().map(|a| a.len()).sum();
    digest.add(&(total as u64).to_le_bytes());
    if slices.iter().all(|a| a.null_count() == 0) {
        digest.add(&[0]);
        let mut lengths = [0u8; 256];
        let mut pos = 0;
        for a in slices {
            let offsets = a.value_offsets();
            for pair in offsets.windows(2) {
                let n = (pair[1] - pair[0]) as u32;
                lengths[pos..pos + 4].copy_from_slice(&n.to_le_bytes());
                pos += 4;
                if pos == lengths.len() {
                    digest.add(&lengths);
                    pos = 0;
                }
            }
        }
        if pos > 0 {
            digest.add(&lengths[..pos]);
        }
        for a in slices {
            let offsets = a.value_offsets();
            let base = offsets[0] as usize;
            let end = offsets[a.len()] as usize;
            digest.add(&a.value_data()[base..end]);
        }
    } else {
        digest.add(&[1]);
        for a in slices {
            for i in 0..a.len() {
                if a.is_valid(i) {
                    let b: &[u8] = a.value(i).as_ref();
                    digest.add(&[1]);
                    digest.add(&(b.len() as u32).to_le_bytes());
                    digest.add(b);
                } else {
                    digest.add(&[0]);
                }
            }
        }
    }
}

fn add_nulls(digest: &mut Digest, array: &dyn Array) {
    if array.null_count() == 0 {
        digest.add(&[0]);
    } else {
        digest.add(&[1]);
        let chunks = array.nulls().unwrap().inner().bit_chunks();
        for word in chunks.iter() {
            digest.add(&word.to_le_bytes());
        }
        if chunks.remainder_len() > 0 {
            digest.add(&chunks.remainder_bits().to_le_bytes());
        }
    }
}

/// Canonical, slice- and boundary-independent BLAKE3 digest across one or
/// more zero-copy slices of the same column. Never copies non-nullable
/// primitive, string or binary columns.
pub(super) fn add_column_slices(digest: &mut Digest, pages: &[RecordBatch], col: usize) -> Result<()> {
    let total: usize = pages.iter().map(|p| p.num_rows()).sum();
    if pages.is_empty() || total == 0 {
        digest.add(&0u64.to_le_bytes());
        return Ok(());
    }
    let first = pages[0].column(col).as_any();
    if first.is::<Int64Array>() || first.is::<Float64Array>() || first.is::<TimestampMicrosecondArray>() {
        let non_null = pages.iter().all(|p| p.column(col).null_count() == 0);
        if non_null {
            digest.add(&(total as u64).to_le_bytes());
            digest.add(&[0]);
            for p in pages {
                let data = p.column(col).to_data();
                let start = data.offset() * 8;
                let end = start + data.len() * 8;
                digest.add(&data.buffers()[0].as_slice()[start..end]);
            }
            return Ok(());
        }
    } else if first.is::<StringArray>() {
        let slices: Vec<&StringArray> =
            pages.iter().map(|p| p.column(col).as_any().downcast_ref::<StringArray>().unwrap()).collect();
        add_bytes_slices(digest, &slices);
        return Ok(());
    } else if first.is::<BinaryArray>() {
        let slices: Vec<&BinaryArray> =
            pages.iter().map(|p| p.column(col).as_any().downcast_ref::<BinaryArray>().unwrap()).collect();
        add_bytes_slices(digest, &slices);
        return Ok(());
    }
    if pages.len() == 1 {
        return add_single_array(digest, pages[0].column(col).as_ref());
    }
    let refs: Vec<&dyn Array> = pages.iter().map(|p| p.column(col).as_ref()).collect();
    let merged = concat(&refs).map_err(runtime)?;
    add_single_array(digest, merged.as_ref())
}

fn add_single_array(digest: &mut Digest, array: &dyn Array) -> Result<()> {
    let len = array.len();
    digest.add(&(len as u64).to_le_bytes());
    let ty = array.as_any();
    if let Some(a) = ty.downcast_ref::<Int64Array>() {
        add_nulls(digest, a);
        for i in 0..len {
            let v = if a.is_valid(i) { a.value(i) } else { 0 };
            digest.add(&v.to_le_bytes());
        }
    } else if let Some(a) = ty.downcast_ref::<TimestampMicrosecondArray>() {
        add_nulls(digest, a);
        for i in 0..len {
            let v = if a.is_valid(i) { a.value(i) } else { 0 };
            digest.add(&v.to_le_bytes());
        }
    } else if let Some(a) = ty.downcast_ref::<Float64Array>() {
        add_nulls(digest, a);
        for i in 0..len {
            let v = if a.is_valid(i) { a.value(i).to_bits() } else { 0 };
            digest.add(&v.to_le_bytes());
        }
    } else if let Some(a) = ty.downcast_ref::<BooleanArray>() {
        add_nulls(digest, a);
        let vals = a.values().bit_chunks();
        if a.null_count() == 0 {
            for w in vals.iter() {
                digest.add(&w.to_le_bytes());
            }
            if vals.remainder_len() > 0 {
                digest.add(&vals.remainder_bits().to_le_bytes());
            }
        } else {
            let nulls = a.nulls().unwrap().inner().bit_chunks();
            for (v, m) in vals.iter().zip(nulls.iter()) {
                digest.add(&(v & m).to_le_bytes());
            }
            if vals.remainder_len() > 0 {
                digest.add(&(vals.remainder_bits() & nulls.remainder_bits()).to_le_bytes());
            }
        }
    } else if let Some(a) = ty.downcast_ref::<StringArray>() {
        add_bytes_slices(digest, &[a]);
    } else if let Some(a) = ty.downcast_ref::<BinaryArray>() {
        add_bytes_slices(digest, &[a]);
    } else if let Some(a) = ty.downcast_ref::<ListArray>() {
        add_nulls(digest, a);
        let offsets = a.value_offsets();
        if a.null_count() == 0 {
            for pair in offsets.windows(2) {
                digest.add(&((pair[1] - pair[0]) as u32).to_le_bytes());
            }
            let base = offsets[0] as usize;
            let end = offsets[len] as usize;
            add_single_array(digest, a.values().slice(base, end - base).as_ref())?;
        } else {
            for i in 0..len {
                if a.is_valid(i) {
                    digest.add(&[1]);
                    add_single_array(digest, a.value(i).as_ref())?;
                } else {
                    digest.add(&[0]);
                }
            }
        }
    } else if let Some(a) = ty.downcast_ref::<StructArray>() {
        add_nulls(digest, a);
        if a.null_count() == 0 {
            for child in a.columns() {
                add_single_array(digest, child.as_ref())?;
            }
        } else {
            let valid: Vec<u32> = (0..len as u32).filter(|&i| a.is_valid(i as usize)).collect();
            let indices = UInt32Array::from(valid);
            for child in a.columns() {
                let compact =
                    datafusion::arrow::compute::take(child.as_ref(), &indices, None).map_err(runtime)?;
                add_single_array(digest, compact.as_ref())?;
            }
        }
    } else {
        add_data(digest, &array.to_data());
    }
    Ok(())
}

pub(super) fn split(dense: &[RecordBatch], keys: &Keys, limit: usize) -> Result<Vec<Partition>> {
    let extractors = dense
        .iter()
        .zip(&keys.columns)
        .map(|(page, &k)| extractor(page.column(k).as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let columns = dense.iter().zip(&keys.columns).map(|(p, &k)| p.column(k)).collect::<Vec<_>>();
    let mut distinct = Vec::new();
    let mut nulls = false;
    for (column, key) in columns.iter().zip(&extractors) {
        for row in 0..column.len() {
            if column.is_valid(row) {
                distinct.push(key(row));
            } else {
                nulls = true;
            }
        }
    }
    distinct.sort_unstable();
    distinct.dedup();
    let boundaries = boundaries(distinct, limit.saturating_sub(1 + usize::from(nulls)).max(1));
    // Range i holds keys in [boundaries[i-1], boundaries[i]).
    let mut ranges = (0..=boundaries.len()).map(|_| Partition::new(dense.len())).collect::<Vec<_>>();
    let mut null = Partition::new(dense.len());
    for (side, (column, key)) in columns.iter().zip(&extractors).enumerate() {
        for row in 0..column.len() {
            let target = if column.is_valid(row) {
                let value = key(row);
                &mut ranges[boundaries.partition_point(|b| *b <= value)]
            } else {
                &mut null
            };
            target.sides[side].push(row as u32);
        }
    }
    let mut parts = ranges.into_iter().filter(|p| p.sides.iter().any(|s| !s.is_empty())).collect::<Vec<_>>();
    if keys.descending {
        parts.reverse();
    }
    if nulls {
        if keys.nulls_first.ok_or(Error::PlanStale)? {
            parts.insert(0, null);
        } else {
            parts.push(null);
        }
    }
    Ok(parts)
}

/// The `count` distinct keys with the smallest (rank, key), in key order.
fn boundaries(distinct: Vec<Key<'_>>, count: usize) -> Vec<Key<'_>> {
    let mut ranked = distinct.into_iter().map(|k| (k.rank(), k)).collect::<Vec<_>>();
    if ranked.len() > count {
        ranked.select_nth_unstable(count);
        ranked.truncate(count);
    }
    let mut keys = ranked.into_iter().map(|(_, k)| k).collect::<Vec<_>>();
    keys.sort_unstable();
    keys
}
