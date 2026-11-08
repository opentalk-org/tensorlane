use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeBinaryArray, Int64Builder, ListBuilder, RecordBatch,
    StringArray, new_null_array,
};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Result, StoredKey};

/// Cell key of a computed column `c` is stored in `__fg_key_c`.
pub fn internal_key_column(column: &str) -> String {
    format!("__fg_key_{column}")
}

/// Recipe version under which a cell of `c` was computed, in `__fg_recipe_c`.
pub fn internal_recipe_column(column: &str) -> String {
    format!("__fg_recipe_{column}")
}

/// Per-row content hash used to diff two versions.
pub const HASH_COLUMN: &str = "__fg_hash";
/// Row address (Lance `_rowaddr`) of a row read from storage, carried with it through a
/// table stage so its cells are written without a lookup.
pub const ROWADDR_COLUMN: &str = "__fg_rowaddr";
/// Cell key of the producing call (1→N children: the parent's cell key).
pub const KEY_COLUMN: &str = "__fg_key";

/// Type of the internal key columns (`__fg_key*`, `__fg_recipe_*`, `__fg_hash`): a
/// [`StoredKey`].
pub fn key_type() -> DataType {
    DataType::FixedSizeBinary(16)
}

pub fn key_array<K: Into<StoredKey>, I: IntoIterator<Item = Option<K>>>(keys: I) -> ArrayRef {
    let keys: Vec<Option<StoredKey>> = keys.into_iter().map(|k| k.map(Into::into)).collect();
    if keys.iter().all(Option::is_none) {
        return new_null_array(&key_type(), keys.len());
    }
    Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            keys.iter().map(|k| k.map(|k| k.0)),
            16,
        )
        .expect("16-byte keys"),
    )
}

/// The key in row `i` of an internal key column (`None` for NULL or a column of another type).
pub fn key_at(a: &dyn Array, i: usize) -> Option<StoredKey> {
    if a.is_null(i) {
        return None;
    }
    match a.data_type() {
        DataType::FixedSizeBinary(16) => Some(StoredKey(
            a.as_fixed_size_binary().value(i).try_into().unwrap(),
        )),
        _ => None,
    }
}

pub fn is_internal(name: &str) -> bool {
    name.starts_with("__fg_")
}

/// `_pos`: a lexicographically ordered list of positions. Signed, as readers without
/// unsigned types (Spark) need; positions are never negative.
pub fn pos_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
}

/// The positions in one `_pos` cell.
pub fn pos_values(cell: &dyn Array) -> Vec<u64> {
    cell.as_primitive::<arrow::datatypes::Int64Type>()
        .values()
        .iter()
        .map(|v| *v as u64)
        .collect()
}

/// `_cursor`: the read position of each stream parameter.
pub fn cursor_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(Fields::from(vec![
            Field::new("param", DataType::Utf8, true),
            Field::new("table", DataType::Utf8, true),
            Field::new("version", DataType::Int64, true),
            Field::new("pass", DataType::Int64, true),
            Field::new("offset", DataType::Int64, true),
        ])),
        true,
    )))
}

/// The columns of the table of `op`, whose yielded type declares its fields (`hex`, an
/// Arrow IPC schema from the client): the system columns, `type`, then those fields.
pub fn declared_schema(op: &str, hex: &str) -> Result<Schema> {
    let mut fields = system_fields();
    fields.push(Field::new("type", DataType::Utf8, true));
    with_declared(fields, &format!("op {op}"), hex)
}

/// The columns of a `t.of(T)` table, `hex` being the fields `T` declares: the system
/// columns, then those fields.
pub fn of_schema(table: &str, hex: &str) -> Result<Schema> {
    with_declared(system_fields(), &format!("table {table}"), hex)
}

fn with_declared(mut fields: Vec<Field>, what: &str, hex: &str) -> Result<Schema> {
    let bad = |e: String| Error::Planning(format!("{what}: bad declared schema: {e}"));
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2).unwrap_or(""), 16))
        .collect::<std::result::Result<Vec<u8>, _>>()
        .map_err(|e| bad(e.to_string()))?;
    let declared =
        arrow::ipc::convert::try_schema_from_ipc_buffer(&bytes).map_err(|e| bad(e.to_string()))?;
    let user: Vec<Field> = declared
        .fields()
        .iter()
        .filter(|f| !fields.iter().any(|s| s.name() == f.name()))
        .map(|f| f.as_ref().clone())
        .collect();
    fields.extend(user);
    Ok(Schema::new(fields))
}

/// The six system columns with their fixed types.
pub fn system_fields() -> Vec<Field> {
    vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("_pos", pos_type(), false),
        Field::new("_job", DataType::Utf8, true),
        Field::new("_parent", DataType::Utf8, true),
        Field::new("_call", DataType::Utf8, true),
        Field::new("_cursor", cursor_type(), true),
    ]
}

pub fn pos_array<I: IntoIterator<Item = Vec<u64>>>(positions: I) -> ArrayRef {
    let mut b = ListBuilder::new(Int64Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Int64,
        true,
    )));
    for p in positions {
        for v in p {
            b.values().append_value(v as i64);
        }
        b.append(true);
    }
    Arc::new(b.finish())
}

/// System column values for a batch of rows.
pub struct SystemColumns {
    pub ids: Vec<String>,
    pub positions: Vec<Vec<u64>>,
    pub job: Option<String>,
    pub parents: Option<Vec<Option<String>>>,
    pub call: Option<String>,
}

/// Prefix `user` (and internal) columns with the system columns.
pub fn with_system_columns(sys: SystemColumns, user: &RecordBatch) -> Result<RecordBatch> {
    let n = sys.ids.len();
    if n != user.num_rows() {
        return Err(Error::Storage(format!(
            "{} ids for {} rows",
            n,
            user.num_rows()
        )));
    }
    let mut fields = system_fields();
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(sys.ids)),
        pos_array(sys.positions),
        Arc::new(StringArray::from(vec![sys.job.as_deref(); n])),
        match sys.parents {
            Some(p) => Arc::new(StringArray::from(p)),
            None => new_null_array(&DataType::Utf8, n),
        },
        Arc::new(StringArray::from(vec![sys.call.as_deref(); n])),
        new_null_array(&cursor_type(), n),
    ];
    for (f, c) in user.schema().fields().iter().zip(user.columns()) {
        if fields.iter().any(|x| x.name() == f.name()) {
            continue;
        }
        fields.push(f.as_ref().clone().with_nullable(true));
        cols.push(c.clone());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)
}

pub(crate) fn null_column(dt: &DataType, n: usize) -> ArrayRef {
    new_null_array(dt, n)
}

#[cfg(test)]
mod tests {
    use fg_core::Key;

    use super::*;

    #[test]
    fn key_columns_store_16_bytes_per_key() {
        let k = Key::of(b"cell");
        let a = key_array([Some(k), None]);
        assert_eq!(a.as_fixed_size_binary().value_length(), 16);
        assert_eq!(key_at(a.as_ref(), 0), Some(k.stored()));
        assert_eq!(key_at(a.as_ref(), 1), None);
    }
}
