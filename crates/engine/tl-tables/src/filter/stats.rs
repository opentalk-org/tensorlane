//! Sound minimum and maximum of a column chunk, small enough for a manifest leaf.
use std::cmp::Ordering;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, TimeUnit};
use serde::{Deserialize, Serialize};

const MAX_BYTES: usize = 64;

/// Bound of an orderable column. Booleans and timestamps count as integers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Stat {
    Int(i64),
    Float(f64),
    Bytes(#[serde(serialize_with = "as_bytes")] Vec<u8>),
}

/// Encode as a byte string even when empty.
pub(crate) fn as_bytes<S: serde::Serializer>(value: &[u8], to: S) -> Result<S::Ok, S::Error> {
    to.serialize_bytes(value)
}

impl Stat {
    /// Order of values as filters see them, in which -0.0 is below 0.0. `None` for different types.
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Float(a), Self::Float(b)) => Some(a.total_cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// Range of the values that are not null. A missing bound says nothing about the values.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Stats {
    pub min: Option<Stat>,
    pub max: Option<Stat>,
    /// Number of nulls, or an upper bound of it if not `exact`.
    pub nulls: u64,
    /// Whether these describe one state of a chunk. Once it was overlaid they cover several, even after a
    /// rollback, and can no longer prove that every value is null.
    pub exact: bool,
}

fn range<T: Copy + PartialOrd>(mut values: impl Iterator<Item = T>) -> Option<(T, T)> {
    let first = values.next()?;
    Some(values.fold((first, first), |(min, max), value| {
        (if value < min { value } else { min }, if value > max { value } else { max })
    }))
}

/// Shortest form of an upper bound: cut, then rounded up. `None` if every kept byte is 0xff.
fn round_up(value: &[u8], text: bool) -> Option<Vec<u8>> {
    if value.len() <= MAX_BYTES {
        return Some(value.to_vec());
    }
    let mut bound = cut(value, text).to_vec();
    if text {
        // Raise the last character that has a successor, so that the bound stays valid UTF-8.
        let text = std::str::from_utf8(&bound).ok()?;
        for (at, last) in text.char_indices().rev() {
            let next = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32);
            if let Some(next) = next.filter(|next| at + next.len_utf8() <= MAX_BYTES) {
                return Some(format!("{}{next}", &text[..at]).into_bytes());
            }
        }
        return None;
    }
    while let Some(last) = bound.pop() {
        if last < u8::MAX {
            bound.push(last + 1);
            return Some(bound);
        }
    }
    None
}

fn cut(value: &[u8], text: bool) -> &[u8] {
    let mut end = value.len().min(MAX_BYTES);
    while text && end < value.len() && value[end] & 0xc0 == 0x80 {
        end -= 1;
    }
    &value[..end]
}

fn byte_range<'a>(values: impl Iterator<Item = &'a [u8]>, text: bool) -> (Option<Stat>, Option<Stat>) {
    let Some((min, max)) = range(values) else { return (None, None) };
    (Some(Stat::Bytes(cut(min, text).to_vec())), round_up(max, text).map(Stat::Bytes))
}

pub(crate) fn column_stats(array: &ArrayRef) -> Stats {
    let int = |bounds: Option<(i64, i64)>| bounds.map(|(a, b)| (Some(Stat::Int(a)), Some(Stat::Int(b))));
    let bounds = match array.data_type() {
        DataType::Int64 => int(range(array.as_primitive::<Int64Type>().iter().flatten())),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            int(range(array.as_primitive::<TimestampMicrosecondType>().iter().flatten()))
        }
        DataType::Boolean => int(range(array.as_boolean().iter().flatten().map(i64::from))),
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>();
            // NaN has no place in the order that comparisons use, so its chunk is never skipped.
            let ordered = values.iter().flatten().all(|v| !v.is_nan());
            let bounds = range(values.iter().flatten()).filter(|_| ordered);
            // Widen a zero to cover both of its signs.
            bounds.map(|(min, max)| {
                let max = if max == 0.0 { 0.0 } else { max };
                (Some(Stat::Float(if min == 0.0 { -0.0 } else { min })), Some(Stat::Float(max)))
            })
        }
        DataType::Utf8 => {
            Some(byte_range(array.as_string::<i32>().iter().flatten().map(str::as_bytes), true))
        }
        DataType::Binary => Some(byte_range(array.as_binary::<i32>().iter().flatten(), false)),
        _ => None,
    };
    let (min, max) = bounds.unwrap_or_default();
    Stats { min, max, nulls: array.null_count() as u64, exact: true }
}

/// Bounds that hold for the values behind either argument, of which `a` holds `a_rows`.
pub(crate) fn widen(a: &Stats, a_rows: u64, b: &Stats, b_rows: u64) -> Stats {
    // A side that holds only nulls has no bounds and constrains nothing.
    let nulls = a.nulls.saturating_add(b.nulls);
    if a.exact && a.nulls == a_rows {
        return Stats { nulls, exact: false, ..b.clone() };
    }
    if b.exact && b.nulls == b_rows {
        return Stats { nulls, exact: false, ..a.clone() };
    }
    let pick = |a: &Option<Stat>, b: &Option<Stat>, want: Ordering| {
        let (a, b) = (a.as_ref()?, b.as_ref()?);
        Some(if a.compare(b)? == want { a } else { b }.clone())
    };
    Stats {
        min: pick(&a.min, &b.min, Ordering::Less),
        max: pick(&a.max, &b.max, Ordering::Greater),
        nulls,
        exact: false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray};

    use super::*;

    #[test]
    fn long_text_bounds_are_short_and_sound() {
        let long = |c: char, n: usize| c.to_string().repeat(n);
        let values = [long('ż', 60), long('a', 70), long('\u{10ffff}', 30)];
        let stats = column_stats(&(Arc::new(StringArray::from(values.to_vec())) as ArrayRef));
        let Some(Stat::Bytes(min)) = stats.min else { panic!("no lower bound") };
        assert!(min.as_slice() <= values[1].as_bytes() && min.len() == 64);
        assert_eq!(stats.max, None, "no text is above the last character");
        let stats = column_stats(&(Arc::new(StringArray::from(values[..2].to_vec())) as ArrayRef));
        let Some(Stat::Bytes(max)) = stats.max else { panic!("no upper bound") };
        assert!(max.as_slice() > values[0].as_bytes() && max.len() <= 64 && String::from_utf8(max).is_ok());
        let raw = Arc::new(BinaryArray::from(vec![Some(&[0xff_u8; 65][..]), None])) as ArrayRef;
        assert_eq!((column_stats(&raw).max, column_stats(&raw).nulls), (None, 1));
        let raw =
            Arc::new(BinaryArray::from(vec![&[[1_u8; 63].as_slice(), &[0xff; 9]].concat()[..]])) as ArrayRef;
        assert_eq!(column_stats(&raw).max, Some(Stat::Bytes([[1_u8; 62].as_slice(), &[2]].concat())));
    }

    fn ints_of(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    #[test]
    fn numbers_nan_and_nulls() {
        let floats = |values: Vec<f64>| column_stats(&(Arc::new(Float64Array::from(values)) as ArrayRef));
        assert_eq!(floats(vec![1.0, f64::NAN]).min, None);
        let zero = floats(vec![0.0, -0.0]);
        assert!(matches!((zero.min, zero.max), (Some(Stat::Float(a)), Some(Stat::Float(b)))
            if a.is_sign_negative() && b.is_sign_positive()));
        let flags = column_stats(&(Arc::new(BooleanArray::from(vec![true, true])) as ArrayRef));
        assert_eq!(flags.min, Some(Stat::Int(1)));
        let ints = column_stats(&(Arc::new(Int64Array::from(vec![Some(4), None, Some(-2)])) as ArrayRef));
        let nulls = column_stats(&(Arc::new(Int64Array::from(vec![None; 2])) as ArrayRef));
        assert_eq!(widen(&ints, 3, &nulls, 2), Stats { nulls: 3, exact: false, ..ints.clone() });
        assert_eq!(widen(&ints, 3, &floats(vec![f64::NAN]), 1).min, None);
        // Once overlaid, as many nulls as rows prove nothing.
        let mixed = Stats { nulls: 2, exact: false, ..ints.clone() };
        let five = column_stats(&ints_of(&[5]));
        assert_eq!(widen(&mixed, 2, &five, 1).min, Some(Stat::Int(-2)));
        let more = Stats { min: Some(Stat::Int(0)), max: Some(Stat::Int(9)), nulls: 0, exact: true };
        assert_eq!(
            widen(&ints, 3, &more, 2),
            Stats { min: Some(Stat::Int(-2)), max: Some(Stat::Int(9)), nulls: 1, exact: false }
        );
    }
}
