//! Convert a bounded page of checked, JSON-encoded cells in projection order.
use arrow_array::RecordBatch;
use arrow_schema::{DataType as D, Field, Schema as ArrowSchema, TimeUnit};
use std::sync::Arc;
use tl_core::{Result, invalid};
use tl_graph::{Schema, TypeSpec};

fn field(name: &str, ty: &TypeSpec, key: bool) -> Result<Field> {
    let data = match ty {
        TypeSpec::Nullable(inner) => return Ok(field(name, inner, key)?.with_nullable(true)),
        TypeSpec::Int => D::Int64,
        TypeSpec::Float => D::Float64,
        TypeSpec::Str => D::Utf8,
        TypeSpec::Bool => D::Boolean,
        TypeSpec::Blob | TypeSpec::Bytes => D::Binary,
        TypeSpec::Timestamp => D::Timestamp(TimeUnit::Microsecond, None),
        TypeSpec::List(item) => D::List(Arc::new(field("item", item, false)?)),
        TypeSpec::Record(_, fields) => D::Struct(columns(fields)?.into()),
        TypeSpec::Tensor(args) => crate::codec::tensor_type(args)?,
        _ => return Err(invalid("unsupported inline data type")),
    };
    let mut field = Field::new(name, data, false);
    if matches!(ty, TypeSpec::Tensor(_)) {
        field
            .metadata_mut()
            .insert("tensorlane.type".into(), serde_json::to_string(ty).map_err(tl_core::runtime)?);
    }
    if key {
        field.metadata_mut().insert("tl.key".into(), "true".into());
    }
    Ok(field)
}

fn columns(schema: &Schema) -> Result<Vec<Field>> {
    schema.iter().map(|f| field(&f.name, &f.ty, f.key)).collect()
}

pub fn literal_pages<'a>(
    schema: &'a Schema,
    rows: &'a [Vec<String>],
) -> impl Iterator<Item = Result<RecordBatch>> + 'a {
    rows.chunks(1024).map(|page| decode_literal(schema, page))
}

pub fn decode_literal(schema: &Schema, rows: &[Vec<String>]) -> Result<RecordBatch> {
    if rows.iter().any(|row| row.len() != schema.len()) {
        return Err(invalid("inline row width does not match schema"));
    }
    crate::json::cells(Arc::new(ArrowSchema::new(columns(schema)?)), rows)
}

/// Rows of a JSONL file, one object per line. `offset` is the number of rows before them.
pub fn decode_jsonl(schema: &Schema, lines: &[u8], offset: u64) -> Result<RecordBatch> {
    crate::decode_json_records(Arc::new(ArrowSchema::new(columns(schema)?)), lines, offset)
}

#[cfg(test)]
#[path = "tests/literal.rs"]
mod tests;
