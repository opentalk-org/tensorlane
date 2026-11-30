//! `index=` key-map runs. Each row's key is an 8-byte order-preserving prefix of its value, then
//! the first 8 bytes of its value key (`fg_logic::keys::value_keys`). Keys sort like the values up
//! to their prefix, so one run answers `=` and `IN` (probe the whole key) and ranges (the keys
//! between two prefixes); values that share a prefix are re-checked against the row read. The run
//! travels in the tail of the file it indexes, like every key map.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{Array, BooleanArray};
use arrow_schema::DataType;
use fg_model::ids::Key;
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::cast;
use std::ops::RangeInclusive;

/// The prefix of each value: integers (and dates and times, as their integers) sign-flipped
/// big-endian, floats in IEEE total order big-endian, strings and bytes zero-padded, booleans one
/// byte. A null's prefix is all zeros.
fn prefixes(col: &dyn Array) -> Result<Vec<[u8; 8]>> {
    let n = col.len();
    let pad = |b: &[u8]| {
        let mut p = [0u8; 8];
        let k = b.len().min(8);
        p[..k].copy_from_slice(&b[..k]);
        p
    };
    let t = col.data_type();
    let out: Vec<Option<[u8; 8]>> = match t {
        DataType::Boolean => col.as_boolean().iter().map(|v| v.map(|v| pad(&[1 + v as u8]))).collect(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let text = cast(col, &DataType::Utf8)?;
            text.as_string::<i32>().iter().map(|v| v.map(|v| pad(v.as_bytes()))).collect()
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let bytes = cast(col, &DataType::Binary)?;
            bytes.as_binary::<i32>().iter().map(|v| v.map(pad)).collect()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            let v = cast(col, &DataType::UInt64)?;
            v.as_primitive::<UInt64Type>().iter().map(|v| v.map(u64::to_be_bytes)).collect()
        }
        t if t.is_floating() => {
            let v = cast(col, &DataType::Float64)?;
            let order = |f: f64| {
                let b = f.to_bits();
                if b >> 63 == 1 { !b } else { b ^ 1 << 63 }
            };
            v.as_primitive::<Float64Type>().iter().map(|v| v.map(|f| order(f).to_be_bytes())).collect()
        }
        t if t.is_integer() || t.is_temporal() => {
            let v = cast(col, &DataType::Int64)?;
            let flip = |i: i64| ((i as u64) ^ 1 << 63).to_be_bytes();
            v.as_primitive::<Int64Type>().iter().map(|v| v.map(flip)).collect()
        }
        t => return Err(Error::Invalid(format!("index= over a {t} column"))),
    };
    debug_assert_eq!(out.len(), n);
    Ok(out.into_iter().map(|p| p.unwrap_or([0; 8])).collect())
}

/// 8-byte order-preserving prefix ‖ first 8 bytes of the value key, per row.
pub fn index_keys(col: &dyn Array) -> Result<Vec<Key>> {
    let hashes = fg_logic::keys::value_keys(col)?;
    let key = |(p, h): ([u8; 8], Key)| Key([p, h.0[..8].try_into().unwrap()].concat().try_into().unwrap());
    Ok(prefixes(col)?.into_iter().zip(hashes).map(key).collect())
}

/// The keys of every value from `lo` to `hi` (one-row arrays of the column's type), inclusive:
/// a superset, since values sharing a prefix with a bound are inside it.
pub fn range(lo: &dyn Array, hi: &dyn Array) -> Result<RangeInclusive<Key>> {
    let (lo, hi) = (prefixes(lo)?, prefixes(hi)?);
    let (Some(lo), Some(hi)) = (lo.first(), hi.first()) else {
        return Err(Error::Invalid("index range bounds are one value each".into()));
    };
    let bound = |p: &[u8; 8], fill: u8| Key([*p, [fill; 8]].concat().try_into().unwrap());
    Ok(bound(lo, 0)..=bound(hi, 0xff))
}

/// Which of `values` equal `want` (one value): the re-check of rows a prefix matched.
pub fn matches(values: &dyn Array, want: &dyn Array) -> Result<BooleanArray> {
    let (keys, want) = (fg_logic::keys::value_keys(values)?, fg_logic::keys::value_keys(want)?);
    Ok(keys.iter().map(|k| Some(Some(k) == want.first())).collect())
}

#[cfg(test)]
#[path = "tests/index.rs"]
mod tests;
