use arrow_array::{
    Array,
    cast::AsArray,
    types::{Float64Type, Int64Type, TimestampMicrosecondType},
};
use arrow_schema::{DataType, Field};
use tl_core::{Result, invalid};
// Position is fixed by the task, and types by the scope (`signature`). Include validity and lengths
// so e.g. ("ab", b"c") cannot alias ("a", b"bc"). Every width is little-endian.
// Floats keep their exact bits, NaN payloads and signed zeros included:
// arguments are observable values (docs/storage.md, key encodings). Unify
// inline Binary and 52-byte blob descriptors via raw BLAKE3 + length.
#[cfg(not(target_endian = "little"))]
compile_error!("packed tensor keys copy little-endian Arrow buffers");

pub(crate) fn append(array: &dyn Array, i: usize, key: &mut Vec<u8>, limit: usize) -> Result<bool> {
    if limit - key.len() < 9 {
        return Ok(false);
    }
    key.push(u8::from(array.is_valid(i)));
    if array.is_null(i) {
        return Ok(true);
    }
    match array.data_type() {
        DataType::Int64 => key.extend_from_slice(&array.as_primitive::<Int64Type>().value(i).to_le_bytes()),
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            key.extend_from_slice(&array.as_primitive::<TimestampMicrosecondType>().value(i).to_le_bytes());
        }
        DataType::Float64 => {
            key.extend_from_slice(&array.as_primitive::<Float64Type>().value(i).to_bits().to_le_bytes());
        }
        DataType::Boolean => key.push(u8::from(array.as_boolean().value(i))),
        DataType::Utf8 => {
            let bytes = array.as_string::<i32>().value(i).as_bytes();
            if bytes.len() > limit - key.len() - 8 {
                return Ok(false);
            }
            key.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            key.extend_from_slice(bytes);
        }
        DataType::Binary => {
            if limit - key.len() < 40 {
                return Ok(false);
            }
            // Share tag 2 with 52-byte blob descriptors so inline and stored
            // copies of identical content hash identically.
            let bytes = array.as_binary::<i32>().value(i);
            *key.last_mut().unwrap() = 2;
            key.extend_from_slice(&tl_core::raw_hash(bytes));
            key.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        }
        DataType::FixedSizeBinary(52) => {
            if limit - key.len() < 40 {
                return Ok(false);
            }
            // Descriptor layout (docs/storage.md):
            // [0..32] raw BLAKE3 content hash, [32..44] location hint,
            // [44..52] LE u64 byte length. Equal content has one key.
            *key.last_mut().unwrap() = 2;
            let value = array.as_fixed_size_binary().value(i);
            key.extend_from_slice(&value[..32]);
            key.extend_from_slice(&value[44..]);
        }
        DataType::Struct(_) => {
            for field in array.as_struct().columns() {
                if !append(field.as_ref(), i, key, limit)? {
                    return Ok(false);
                }
            }
        }
        DataType::List(_) | DataType::FixedSizeList(_, _) => {
            let child = match array.data_type() {
                DataType::List(_) => array.as_list::<i32>().value(i),
                _ => array.as_fixed_size_list().value(i),
            };
            key.extend_from_slice(&(child.len() as u64).to_le_bytes());
            // Copy contiguous tensor buffers in one step; their bits are the
            // values. Mark packed values to distinguish nullable children.
            if let Some(width) = child.data_type().primitive_width().filter(|_| child.null_count() == 0) {
                let size = child.len().saturating_mul(width);
                if limit - key.len() <= size {
                    return Ok(false);
                }
                let data = child.to_data();
                let first = data.offset() * width;
                key.push(3);
                key.extend_from_slice(&data.buffers()[0][first..first + size]);
            } else {
                for j in 0..child.len() {
                    if !append(child.as_ref(), j, key, limit)? {
                        return Ok(false);
                    }
                }
            }
        }
        _ => return Err(invalid("unsupported value reuse input")),
    }
    Ok(true)
}

/// The logical type of a key column. Layouts with equal keys share it: inline
/// and stored bytes, and timestamps with and without the UTC label. A tensor
/// is stored flat, and only its field names the dimensions.
pub(super) fn signature(field: &Field) -> String {
    let dims = field.metadata().get("tl.tensor").map_or("", String::as_str);
    let ty = match field.data_type() {
        DataType::Binary | DataType::FixedSizeBinary(52) => "bytes".into(),
        DataType::Timestamp(unit, _) => format!("timestamp({unit:?})"),
        DataType::List(item) => format!("[{}]", signature(item)),
        DataType::FixedSizeList(item, n) => format!("[{};{n}]", signature(item)),
        DataType::Struct(fields) => {
            let fields = fields.iter().map(|f| format!("{:?}:{}", f.name(), signature(f)));
            format!("{{{}}}", fields.collect::<Vec<_>>().join(","))
        }
        other => format!("{other:?}"),
    };
    ty + dims
}

/// One page's distinct argument keys in first-occurrence order.
pub(super) struct PageKeys {
    pub(super) unique: Vec<Box<[u8]>>,
    /// Page row of each key's first occurrence, ascending.
    pub(super) first: Vec<usize>,
    /// Distinct key of each covered row. Shorter than the page when the key
    /// budget ran out: the caller then shortens the page to these rows.
    pub(super) rows: Vec<usize>,
}

pub(super) fn dedup(columns: &[&arrow_array::ArrayRef], count: usize, budget: usize) -> Result<PageKeys> {
    let mut seen: std::collections::HashMap<Box<[u8]>, usize> =
        std::collections::HashMap::with_capacity(count);
    let mut keys = PageKeys { unique: Vec::new(), first: Vec::new(), rows: Vec::with_capacity(count) };
    let mut remaining = budget;
    let mut buffer = Vec::with_capacity(columns.len() * 9);
    'rows: for row in 0..count {
        buffer.clear();
        for array in columns {
            if !append(array.as_ref(), row, &mut buffer, remaining)? {
                break 'rows;
            }
        }
        remaining -= buffer.len();
        if let Some(&uid) = seen.get(buffer.as_slice()) {
            keys.rows.push(uid);
        } else {
            let uid = keys.unique.len();
            let boxed: Box<[u8]> = buffer.as_slice().into();
            seen.insert(boxed.clone(), uid);
            keys.unique.push(boxed);
            keys.first.push(row);
            keys.rows.push(uid);
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::append;
    use arrow_array::{
        Array, BinaryArray, FixedSizeBinaryArray, Float64Array, ListArray, types::Float64Type,
    };

    fn encode(arr: &dyn Array, i: usize) -> Vec<u8> {
        let mut out = Vec::new();
        assert!(append(arr, i, &mut out, 256).unwrap());
        out
    }

    #[test]
    fn unifies_inline_binary_and_descriptor_and_preserves_float_bits() {
        let payload = b"hello blob payload";
        let mut desc = [0u8; 52];
        desc[..32].copy_from_slice(&tl_core::raw_hash(payload));
        desc[32..40].copy_from_slice(&42u64.to_le_bytes()); // pack hint
        desc[44..52].copy_from_slice(&(payload.len() as u64).to_le_bytes());
        let inline = BinaryArray::from_iter_values([payload.as_slice()]);
        let stored = FixedSizeBinaryArray::try_from_iter([desc].into_iter()).unwrap();
        assert_eq!(encode(&inline, 0), encode(&stored, 0));

        let nan1 = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan2 = f64::from_bits(0x7ff8_0000_0000_00ff);
        let floats = Float64Array::from(vec![nan1, nan2, -0.0, 0.0]);
        assert_ne!(encode(&floats, 0), encode(&floats, 1));
        assert_ne!(encode(&floats, 2), encode(&floats, 3));
        assert_eq!(encode(&floats, 0), encode(&Float64Array::from(vec![nan1]), 0));

        let lists = ListArray::from_iter_primitive::<Float64Type, _, _>([
            Some(vec![Some(nan1)]),
            Some(vec![Some(nan2)]),
        ]);
        assert_ne!(encode(&lists, 0), encode(&lists, 1));
    }
}
