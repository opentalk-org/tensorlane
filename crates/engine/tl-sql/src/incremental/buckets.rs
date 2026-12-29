//! Split dense inputs into at most `KEYS` contiguous key ranges.
//!
//! Boundaries are the distinct keys with the smallest stable content hash.
//! Positional quantiles would shift every later boundary on one insert. With
//! hash-selected boundaries an insert or delete moves at most one boundary,
//! so only the ranges around the changed keys replay. Equal keys always share
//! one range, and ranges follow key order, so concatenated outputs match the
//! leading ORDER BY.
use super::{Keys, Sources, fingerprint::prove};
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray, UInt32Array,
};
use datafusion::arrow::compute::take_record_batch;
use futures::{StreamExt, stream};
use tl_core::{Error, Hash, Result, runtime};
use tl_graph::Schema;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Key<'a> {
    Number(i64),
    Bytes(&'a [u8]),
}

/// Bytes that `split` holds for each row beside the row itself: its key, and
/// its index in a list that doubles as it grows. A page of packed booleans is
/// far smaller than this.
pub(super) const ROW: usize = size_of::<Key<'_>>() + 2 * size_of::<u32>();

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
        let gather = |(indices, page)| {
            let page = take_record_batch(page, &UInt32Array::from(indices)).map_err(runtime)?;
            Ok(vec![page])
        };
        let sides = self.sides.into_iter().zip(dense).map(gather).collect::<Result<Vec<_>>>()?;
        let key = prove(scope, &sides)?;
        let inputs = fields
            .iter()
            .zip(sides)
            .map(|(schema, pages)| (schema.clone().into(), stream::iter(pages.into_iter().map(Ok)).boxed()));
        Ok((key, inputs.collect()))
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

pub(super) fn split(dense: &[RecordBatch], keys: &Keys, limit: usize) -> Result<Vec<Partition>> {
    let extractors = dense
        .iter()
        .zip(&keys.columns)
        .map(|(page, &k)| extractor(page.column(k).as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let columns = dense.iter().zip(&keys.columns).map(|(p, &k)| p.column(k)).collect::<Vec<_>>();
    let mut distinct = Vec::with_capacity(columns.iter().map(|c| c.len() - c.null_count()).sum());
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
fn boundaries(mut keys: Vec<Key<'_>>, count: usize) -> Vec<Key<'_>> {
    if keys.len() > count {
        keys.select_nth_unstable_by_key(count, |key| (key.rank(), *key));
        keys.truncate(count);
    }
    keys.sort_unstable();
    keys
}
