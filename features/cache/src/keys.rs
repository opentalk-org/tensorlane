use arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray, StringArray};
use arrow::datatypes::{
    DataType, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use fg_core::Key;

/// Feed one value's canonical, type-tagged encoding. The encoding depends on the logical
/// value only (an `Int32` 5 and an `Int64` 5 hash the same), never on which table it came
/// from, so a cell computed through a view is a hit for the full table.
fn feed(h: &mut Vec<u8>, a: &dyn Array, i: usize) {
    if a.is_null(i) {
        h.extend_from_slice(b"n");
        return;
    }
    macro_rules! int {
        ($t:ty) => {{
            h.extend_from_slice(b"i");
            h.extend_from_slice(&(a.as_primitive::<$t>().value(i) as i128).to_le_bytes());
        }};
    }
    macro_rules! float {
        ($t:ty) => {{
            h.extend_from_slice(b"f");
            h.extend_from_slice(
                &(f64::from(a.as_primitive::<$t>().value(i)))
                    .to_bits()
                    .to_le_bytes(),
            );
        }};
    }
    match a.data_type() {
        DataType::Boolean => {
            h.extend_from_slice(if a.as_boolean().value(i) { b"T" } else { b"F" });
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
            h.extend_from_slice(b"r");
            h.extend_from_slice(&(order.len() as u64).to_le_bytes());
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

fn bytes(h: &mut Vec<u8>, tag: &[u8], b: &[u8]) {
    h.extend_from_slice(tag);
    h.extend_from_slice(&(b.len() as u64).to_le_bytes());
    h.extend_from_slice(b);
}

fn list(h: &mut Vec<u8>, values: ArrayRef) {
    h.extend_from_slice(b"l");
    h.extend_from_slice(&(values.len() as u64).to_le_bytes());
    for j in 0..values.len() {
        feed(h, values.as_ref(), j);
    }
}

/// An argument column with its type resolved once, so keying a row costs no downcast.
enum Arg<'a> {
    Int64(&'a PrimitiveArray<Int64Type>),
    Float64(&'a PrimitiveArray<Float64Type>),
    Utf8(&'a StringArray),
    Other(&'a dyn Array),
}

impl<'a> Arg<'a> {
    fn of(a: &'a dyn Array) -> Arg<'a> {
        match a.data_type() {
            DataType::Int64 => Arg::Int64(a.as_primitive()),
            DataType::Float64 => Arg::Float64(a.as_primitive()),
            DataType::Utf8 => Arg::Utf8(a.as_string()),
            _ => Arg::Other(a),
        }
    }

    /// The same bytes `feed` writes for this value.
    fn put(&self, h: &mut Vec<u8>, i: usize) {
        match self {
            Arg::Int64(a) if a.is_valid(i) => {
                h.push(b'i');
                h.extend_from_slice(&(a.value(i) as i128).to_le_bytes());
            }
            Arg::Float64(a) if a.is_valid(i) => {
                h.push(b'f');
                h.extend_from_slice(&a.value(i).to_bits().to_le_bytes());
            }
            Arg::Utf8(a) if a.is_valid(i) => bytes(h, b"s", a.value(i).as_bytes()),
            Arg::Int64(_) | Arg::Float64(_) | Arg::Utf8(_) => h.push(b'n'),
            Arg::Other(a) => feed(h, *a, i),
        }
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
    // Each row is a keyed hash under the digest of the shared prefix, over the row's
    // encoding built in one reused buffer: a one-shot hash of a short input is a single
    // compression, where a streaming hasher per row moves ~2 KB of state.
    let base = *base.finalize().as_bytes();
    let args: Vec<Arg<'_>> = args.iter().map(|a| Arg::of(a.as_ref())).collect();
    let mut buf = Vec::with_capacity(64);
    (0..rows)
        .map(|i| {
            buf.clear();
            for a in &args {
                a.put(&mut buf, i);
            }
            Key(*blake3::keyed_hash(&base, &buf).as_bytes())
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
    fn resolved_columns_hash_like_the_generic_encoding() {
        use arrow::array::{Float32Array, Float64Array, LargeStringArray};
        let base = Key::of(b"op");
        let f64s = cell_keys(
            &base,
            &[Arc::new(Float64Array::from(vec![Some(1.5), None]))],
            &[],
            2,
        );
        let f32s = cell_keys(
            &base,
            &[Arc::new(Float32Array::from(vec![Some(1.5), None]))],
            &[],
            2,
        );
        assert_eq!(f64s, f32s);
        let utf8 = cell_keys(
            &base,
            &[Arc::new(StringArray::from(vec![Some("a"), None]))],
            &[],
            2,
        );
        let large = cell_keys(
            &base,
            &[Arc::new(LargeStringArray::from(vec![Some("a"), None]))],
            &[],
            2,
        );
        assert_eq!(utf8, large);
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
