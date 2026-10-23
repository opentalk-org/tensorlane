//! Blob references inside Arrow values: fields with `fg.blob` metadata hold blob hashes,
//! at any depth of structs and lists.

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field};
use fg_core::Key;

pub fn is_blob(f: &Field) -> bool {
    f.metadata().get("fg.blob").is_some_and(|v| v == "1")
}

/// Blob hashes in a column: values of blob fields, inside structs and lists too.
pub fn blob_hashes(a: &ArrayRef, f: &Field, out: &mut Vec<Key>) {
    if is_blob(f) {
        if let Some(s) = a.as_string_opt::<i32>() {
            for i in 0..s.len() {
                if s.is_valid(i)
                    && let Some(k) = Key::from_hex(s.value(i))
                {
                    out.push(k);
                }
            }
        }
        return;
    }
    match f.data_type() {
        DataType::Struct(fields) => {
            let s = a.as_struct();
            for (child, cf) in s.columns().iter().zip(fields.iter()) {
                blob_hashes(child, cf, out);
            }
        }
        DataType::List(inner) => blob_hashes(a.as_list::<i32>().values(), inner, out),
        DataType::LargeList(inner) => blob_hashes(a.as_list::<i64>().values(), inner, out),
        _ => {}
    }
}

pub fn has_blob_fields(f: &Field) -> bool {
    is_blob(f)
        || match f.data_type() {
            DataType::Struct(fields) => fields.iter().any(|c| has_blob_fields(c)),
            DataType::List(inner) | DataType::LargeList(inner) => has_blob_fields(inner),
            _ => false,
        }
}

pub fn batch_blobs(b: &RecordBatch, out: &mut Vec<Key>) {
    let schema = b.schema();
    for (i, f) in schema.fields().iter().enumerate() {
        blob_hashes(b.column(i), f, out);
    }
}
