//! Column names and the system columns (spec 5.5).

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeBinaryArray, Int64Builder, ListBuilder, RecordBatch,
    StringArray, new_null_array,
};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Result, StoredKey};

pub const ID: &str = "_id";
pub const POS: &str = "_pos";
pub const JOB: &str = "_job";
pub const PARENT: &str = "_parent";
pub const CALL: &str = "_call";
pub const CURSOR: &str = "_cursor";
pub const SOURCE: &str = "_source";
/// Cell key of the producing call (1→N children: the parent's cell key).
pub const KEY_COLUMN: &str = "__fg_key";
/// Row address (Lance `_rowaddr`) of a row read from storage, carried with it through a
/// table stage so its cells are written without a lookup.
pub const ROWADDR_COLUMN: &str = "__fg_rowaddr";
/// Yields-table columns (§4.2 "Yields tables").
pub const YIELD_ROW: &str = "__fg_row";
pub const YIELD_INDEX: &str = "__fg_index";
pub const YIELD_IDVAL: &str = "__fg_idval";

/// Cell key of a computed column `c` is stored in `__fg_key_c`.
pub fn internal_key_column(column: &str) -> String {
    format!("__fg_key_{column}")
}

/// Recipe version under which a cell of `c` was computed, in `__fg_recipe_c`.
pub fn internal_recipe_column(column: &str) -> String {
    format!("__fg_recipe_{column}")
}

/// Type of the internal key columns (`__fg_key*`, `__fg_recipe_*`): a [`StoredKey`].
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

/// Non-null key column built straight into one contiguous `16 * n` byte buffer.
pub fn key_array_values(keys: &[StoredKey]) -> ArrayRef {
    let mut buf = Vec::with_capacity(keys.len() * 16);
    for k in keys {
        buf.extend_from_slice(&k.0);
    }
    Arc::new(
        FixedSizeBinaryArray::try_new(16, arrow::buffer::Buffer::from_vec(buf), None)
            .expect("16-byte keys"),
    )
}

/// Constant key column repeated `n` times (e.g. a batch's recipe key when no row failed).
pub fn repeat_key(key: Option<StoredKey>, n: usize) -> ArrayRef {
    let Some(k) = key else {
        return new_null_array(&key_type(), n);
    };
    let mut buf = Vec::with_capacity(n * 16);
    for _ in 0..n {
        buf.extend_from_slice(&k.0);
    }
    Arc::new(
        FixedSizeBinaryArray::try_new(16, arrow::buffer::Buffer::from_vec(buf), None)
            .expect("16-byte keys"),
    )
}

/// The key in row `i` of an internal key column (`None` for NULL or a column of another type).
pub fn key_at(a: &dyn Array, i: usize) -> Option<StoredKey> {
    if a.is_null(i) {
        return None;
    }
    match a.data_type() {
        DataType::FixedSizeBinary(16) => a
            .as_fixed_size_binary()
            .value(i)
            .try_into()
            .ok()
            .map(StoredKey),
        _ => None,
    }
}

pub fn is_internal(name: &str) -> bool {
    name.starts_with("__fg_")
}

/// `_pos`: a lexicographically ordered list of positions (spec 3.35).
pub fn pos_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
}

/// The positions in one `_pos` cell.
pub fn pos_values(cell: &dyn Array) -> Vec<i64> {
    cell.as_primitive::<arrow::datatypes::Int64Type>()
        .values()
        .to_vec()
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

/// The columns of a `t.of(T)` table, `hex` being the fields `T` declares.
pub fn of_schema(table: &str, hex: &str) -> Result<Schema> {
    with_declared(system_fields(), &format!("table {table}"), hex)
}

fn with_declared(mut fields: Vec<Field>, what: &str, hex: &str) -> Result<Schema> {
    let bad = |e: String| Error::Definition(format!("{what}: bad declared schema: {e}"));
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

/// The seven system columns with their types (§4.2 "Columns").
pub fn system_fields() -> Vec<Field> {
    vec![
        Field::new(ID, DataType::Utf8, false),
        Field::new(POS, pos_type(), false),
        Field::new(JOB, DataType::Utf8, true),
        Field::new(PARENT, DataType::Utf8, true),
        Field::new(CALL, DataType::Utf8, true),
        Field::new(CURSOR, cursor_type(), true),
        Field::new(SOURCE, DataType::Utf8, true),
    ]
}

pub fn pos_array<I: IntoIterator<Item = Vec<i64>>>(positions: I) -> ArrayRef {
    let mut b = ListBuilder::new(Int64Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Int64,
        true,
    )));
    for p in positions {
        b.values().append_slice(&p);
        b.append(true);
    }
    Arc::new(b.finish())
}

/// System column values for a batch of rows.
pub struct SystemColumns {
    pub ids: Vec<String>,
    pub positions: Vec<Vec<i64>>,
    pub job: Option<String>,
    pub parents: Option<Vec<Option<String>>>,
    pub call: Option<String>,
    /// `_source` (UD041).
    pub source: Option<String>,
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
        Arc::new(StringArray::from(vec![sys.source.as_deref(); n])),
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

/// The `_pos` range end P⁺ of a parent at P: P with its last element + 1 (R10-B2).
pub fn pos_after(p: &[i64]) -> Vec<i64> {
    let mut out = p.to_vec();
    if let Some(last) = out.last_mut() {
        *last += 1;
    }
    out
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
        // fg_core has no `Key::stored()` (signatures-base names it); the `From` impl is it.
        assert_eq!(key_at(a.as_ref(), 0), Some(StoredKey::from(k)));
        assert_eq!(key_at(a.as_ref(), 1), None);
    }

    #[test]
    fn pos_after_raises_the_last_element() {
        assert_eq!(pos_after(&[3, 7]), vec![3, 8]);
        let a = pos_array([vec![1, 2]]);
        assert_eq!(pos_values(a.as_list::<i32>().value(0).as_ref()), vec![1, 2]);
    }
}
