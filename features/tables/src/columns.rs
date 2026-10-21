use std::sync::Arc;

use arrow::array::{
    ArrayRef, ListBuilder, RecordBatch, StringArray, UInt64Builder, new_null_array,
};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Result};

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
/// Cell key of the producing call (1→N children: the parent's cell key).
pub const KEY_COLUMN: &str = "__fg_key";

pub fn is_internal(name: &str) -> bool {
    name.starts_with("__fg_")
}

/// `_pos`: a lexicographically ordered list of positions.
pub fn pos_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::UInt64, true)))
}

/// `_cursor`: the read position of each stream parameter.
pub fn cursor_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(Fields::from(vec![
            Field::new("param", DataType::Utf8, true),
            Field::new("table", DataType::Utf8, true),
            Field::new("version", DataType::UInt64, true),
            Field::new("pass", DataType::UInt64, true),
            Field::new("offset", DataType::UInt64, true),
        ])),
        true,
    )))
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
    let mut b = ListBuilder::new(UInt64Builder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::UInt64,
        true,
    )));
    for p in positions {
        for v in p {
            b.values().append_value(v);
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
