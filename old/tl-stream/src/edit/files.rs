//! A large SDK attachment is a private spool associated with one typed
//! row. The edit never names a server path or supplies a blob descriptor.
use arrow_array::{Array, RecordBatch, builder::FixedSizeBinaryBuilder, cast::AsArray};
use arrow_schema::Schema as ArrowSchema;
use std::sync::Arc;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{Schema, TypeSpec};

pub type Attachments = Map<usize, Map<usize, [u8; 52]>>;

pub fn attachment_column(schema: &Schema, name: &str) -> Result<usize> {
    schema
        .iter()
        .position(|f| {
            f.name == name
                && match &f.ty {
                    TypeSpec::Nullable(inner) => **inner == TypeSpec::Blob,
                    ty => *ty == TypeSpec::Blob,
                }
        })
        .ok_or_else(|| invalid("edit attachment requires a blob field"))
}

pub fn check_attachment_cell(rows: &RecordBatch, schema: &Schema, i: usize, row: usize) -> Result<()> {
    let bad = || invalid("invalid edit attachment cell");
    let field = schema.get(i).ok_or_else(bad)?;
    let cell = rows.columns().get(i).and_then(|a| a.as_binary_opt::<i32>()).ok_or_else(bad)?;
    if rows.schema_ref().field(i).name() != &field.name
        || row >= cell.len()
        || cell.is_null(row)
        || !cell.value(row).is_empty()
    {
        return Err(bad());
    }
    Ok(())
}

pub fn attachment_descriptor(hash: &[u8], len: u64) -> [u8; 52] {
    let mut id = [0; 52];
    id[..32].copy_from_slice(hash);
    id[44..].copy_from_slice(&len.to_le_bytes());
    id
}

/// Put stored files in the empty cells of the rows that name them.
pub fn place_files(
    rows: &RecordBatch,
    schema: &Schema,
    stored: &[tl_columns::StoredFile],
    values: &mut Attachments,
) -> Result<()> {
    for file in stored {
        let column = attachment_column(schema, &file.field)?;
        check_attachment_cell(rows, schema, column, file.row)?;
        values.entry(column).or_default().insert(file.row, file.descriptor);
    }
    Ok(())
}

// Each attachment replaces exactly one empty cell. Other values in that
// column need the same physical Arrow layout, including nullable cells.
pub async fn apply_attachments(
    rows: RecordBatch,
    values: Attachments,
    mut sink: impl tl_pack::Pack,
) -> Result<RecordBatch> {
    if values.is_empty() {
        return Ok(rows);
    }
    let mut fields = rows.schema_ref().fields.to_vec();
    let mut columns = rows.columns().to_vec();
    for (i, cells) in values {
        let data = columns[i].as_binary::<i32>();
        let mut out = FixedSizeBinaryBuilder::with_capacity(data.len(), 52);
        for (j, cell) in data.iter().enumerate() {
            if let Some(id) = cells.get(&j) {
                out.append_value(id).map_err(runtime)?;
            } else if let Some(bytes) = cell {
                let mut packed = sink.pack(&[bytes::Bytes::copy_from_slice(bytes)]).await?;
                let Some(tl_pack::Blob::Descriptor(id)) = packed.pop() else {
                    return Err(tl_core::Error::PlanStale);
                };
                out.append_value(id).map_err(runtime)?;
            } else {
                out.append_null()
            }
        }
        columns[i] = Arc::new(out.finish());
        fields[i] = Arc::new(fields[i].as_ref().clone().with_data_type(columns[i].data_type().clone()));
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).map_err(runtime)
}
