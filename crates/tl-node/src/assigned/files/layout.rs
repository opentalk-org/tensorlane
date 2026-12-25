//! The list layout of a Parquet file is a choice of its writer.
use super::{RecordBatch, Schema};
use arrow_array::{Array, ArrayRef, ListArray, StructArray, cast::AsArray};
use arrow_schema::ArrowError;
use std::sync::Arc;
use tl_core::{Result, invalid, runtime};
use tl_graph::TypeSpec;

/// Writers of a file choose the name and nullability of list items. Give
/// lists the declared layout, and leave any other difference to validation.
pub(super) fn declared(schema: &Schema, batch: RecordBatch) -> Result<RecordBatch> {
    let (actual, mut columns, rows) = batch.into_parts();
    let mut fields = actual.fields().to_vec();
    for (field, column) in fields.iter_mut().zip(&mut columns) {
        if let Some(declared) = schema.iter().find(|f| f.name == *field.name())
            && let Some(value) = lists(column, &declared.ty)
                .map_err(|e| invalid(format!("Parquet column {}: {e}", field.name())))?
        {
            *field = Arc::new(field.as_ref().clone().with_data_type(value.data_type().clone()));
            *column = value;
        }
    }
    let schema = Arc::new(arrow_schema::Schema::new_with_metadata(fields, actual.metadata().clone()));
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(runtime)
}

/// `None` when the value has the declared layout already.
fn lists(value: &ArrayRef, ty: &TypeSpec) -> std::result::Result<Option<ArrayRef>, ArrowError> {
    match ty {
        TypeSpec::Nullable(inner) => lists(value, inner),
        TypeSpec::List(item) => {
            let Some(list) = value.as_list_opt::<i32>() else { return Ok(None) };
            let (field, offsets, values, nulls) = list.clone().into_parts();
            let changed = lists(&values, item)?;
            let nullable = matches!(**item, TypeSpec::Nullable(_));
            if changed.is_none() && field.name() == "item" && field.is_nullable() == nullable {
                return Ok(None);
            }
            let values = changed.unwrap_or(values);
            let field = field.as_ref().clone().with_name("item").with_nullable(nullable);
            let field = Arc::new(field.with_data_type(values.data_type().clone()));
            Ok(Some(Arc::new(ListArray::try_new(field, offsets, values, nulls)?)))
        }
        TypeSpec::Record(_, declared) => {
            let Some(record) = value.as_struct_opt() else { return Ok(None) };
            let mut fields = record.fields().to_vec();
            for field in &mut fields {
                let Some(declared) = declared.iter().find(|f| f.name == *field.name()) else { continue };
                let nullable = matches!(declared.ty, TypeSpec::Nullable(_));
                if field.is_nullable() != nullable {
                    *field = Arc::new(field.as_ref().clone().with_nullable(nullable));
                }
            }
            if fields == record.fields().to_vec() {
                return Ok(None);
            }
            let (columns, nulls) = (record.columns().to_vec(), record.nulls().cloned());
            Ok(Some(Arc::new(StructArray::try_new(fields.into(), columns, nulls)?)))
        }
        _ => Ok(None),
    }
}
