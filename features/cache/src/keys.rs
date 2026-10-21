use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use fg_core::Key;

/// Feed one value's canonical, type-tagged encoding. The encoding depends on the logical
/// value only (an `Int32` 5 and an `Int64` 5 hash the same), never on which table it came
/// from, so a cell computed through a view is a hit for the full table.
fn feed(h: &mut blake3::Hasher, a: &dyn Array, i: usize) {
    if a.is_null(i) {
        h.update(b"n");
        return;
    }
    macro_rules! int {
        ($t:ty) => {{
            h.update(b"i");
            h.update(&(a.as_primitive::<$t>().value(i) as i128).to_le_bytes());
        }};
    }
    macro_rules! float {
        ($t:ty) => {{
            h.update(b"f");
            h.update(
                &(f64::from(a.as_primitive::<$t>().value(i)))
                    .to_bits()
                    .to_le_bytes(),
            );
        }};
    }
    match a.data_type() {
        DataType::Boolean => {
            h.update(if a.as_boolean().value(i) { b"T" } else { b"F" });
        }
        DataType::Int8 => int!(Int8Type),
        DataType::Int16 => int!(Int16Type),
        DataType::Int32 => int!(Int32Type),
        DataType::Int64 => int!(Int64Type),
        DataType::UInt8 => int!(UInt8Type),
        DataType::UInt16 => int!(UInt16Type),
        DataType::UInt32 => int!(UInt32Type),
        DataType::UInt64 => int!(UInt64Type),
        DataType::Float16 => float!(Float16Type),
        DataType::Float32 => float!(Float32Type),
        DataType::Float64 => float!(Float64Type),
        DataType::Utf8 => bytes(h, b"s", a.as_string::<i32>().value(i).as_bytes()),
        DataType::LargeUtf8 => bytes(h, b"s", a.as_string::<i64>().value(i).as_bytes()),
        DataType::Utf8View => bytes(h, b"s", a.as_string_view().value(i).as_bytes()),
        DataType::Binary => bytes(h, b"b", a.as_binary::<i32>().value(i)),
        DataType::LargeBinary => bytes(h, b"b", a.as_binary::<i64>().value(i)),
        DataType::FixedSizeBinary(_) => bytes(h, b"b", a.as_fixed_size_binary().value(i)),
        DataType::List(_) => list(h, a.as_list::<i32>().value(i)),
        DataType::LargeList(_) => list(h, a.as_list::<i64>().value(i)),
        DataType::FixedSizeList(_, _) => list(h, a.as_fixed_size_list().value(i)),
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let mut order: Vec<usize> = (0..fields.len()).collect();
            order.sort_by(|x, y| fields[*x].name().cmp(fields[*y].name()));
            h.update(b"r");
            h.update(&(order.len() as u64).to_le_bytes());
            for k in order {
                bytes(h, b"k", fields[k].name().as_bytes());
                feed(h, s.column(k).as_ref(), i);
            }
        }
        DataType::Dictionary(_, value) => {
            let cast = arrow::compute::cast(&a.slice(i, 1), value).expect("dictionary values cast");
            feed(h, cast.as_ref(), 0);
        }
        other => {
            // Temporal and decimal types: their canonical string form.
            let s = arrow::util::display::array_value_to_string(a, i).unwrap_or_default();
            bytes(h, format!("x{other}").as_bytes(), s.as_bytes());
        }
    }
}

fn bytes(h: &mut blake3::Hasher, tag: &[u8], b: &[u8]) {
    h.update(tag);
    h.update(&(b.len() as u64).to_le_bytes());
    h.update(b);
}

fn list(h: &mut blake3::Hasher, values: ArrayRef) {
    h.update(b"l");
    h.update(&(values.len() as u64).to_le_bytes());
    for j in 0..values.len() {
        feed(h, values.as_ref(), j);
    }
}

/// Cell keys of `rows` rows: hash(key_base, each argument value of the row, extra keys
/// such as stream-parameter versions). Arguments are in parameter order.
pub fn cell_keys(key_base: &Key, args: &[ArrayRef], extra: &[Key], rows: usize) -> Vec<Key> {
    let mut base = blake3::Hasher::new();
    base.update(b"fg-cell");
    base.update(&key_base.0);
    for e in extra {
        base.update(&e.0);
    }
    // Each row is a keyed hash under the digest of the shared prefix: starting a keyed
    // hasher is cheap, where cloning a hasher holding the prefix copies ~2 KB per row.
    let base = *base.finalize().as_bytes();
    (0..rows)
        .map(|i| {
            let mut h = blake3::Hasher::new_keyed(&base);
            for a in args {
                feed(&mut h, a.as_ref(), i);
            }
            Key(*h.finalize().as_bytes())
        })
        .collect()
}

/// Content hash of each row over the given columns (for version diffs).
pub fn hash_row_values(columns: &[ArrayRef], rows: usize) -> Vec<Key> {
    cell_keys(&Key([0; 32]), columns, &[], rows)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, Int64Array, StringArray};

    use super::*;

    #[test]
    fn logical_values_hash_alike() {
        let base = Key::of(b"op");
        let a = cell_keys(&base, &[Arc::new(Int32Array::from(vec![5, 6]))], &[], 2);
        let b = cell_keys(&base, &[Arc::new(Int64Array::from(vec![5, 7]))], &[], 2);
        assert_eq!(a[0], b[0]);
        assert_ne!(a[1], b[1]);
        let other = cell_keys(
            &Key::of(b"op2"),
            &[Arc::new(Int32Array::from(vec![5]))],
            &[],
            1,
        );
        assert_ne!(a[0], other[0]);
    }

    #[test]
    fn argument_boundaries_matter() {
        let base = Key::of(b"op");
        let a = cell_keys(
            &base,
            &[
                Arc::new(StringArray::from(vec!["ab"])),
                Arc::new(StringArray::from(vec!["c"])),
            ],
            &[],
            1,
        );
        let b = cell_keys(
            &base,
            &[
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(StringArray::from(vec!["bc"])),
            ],
            &[],
            1,
        );
        assert_ne!(a, b);
    }
}
