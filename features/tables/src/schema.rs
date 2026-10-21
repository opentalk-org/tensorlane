use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use fg_core::{Error, Result};

use crate::columns::null_column;

/// Reorder, null-fill and cast `batch` to `target`. Columns of `batch` missing from
/// `target` are an error (add them to the dataset first). A type that cannot be cast
/// safely is an error naming the column.
pub fn align_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema().as_ref() == target.as_ref() {
        return Ok(batch.clone());
    }
    for f in batch.schema().fields() {
        if target.field_with_name(f.name()).is_err() {
            return Err(Error::Storage(format!(
                "column {} is not in the table schema",
                f.name()
            )));
        }
    }
    let n = batch.num_rows();
    let opts = CastOptions {
        safe: false,
        ..Default::default()
    };
    let cols = target
        .fields()
        .iter()
        .map(|f| -> Result<ArrayRef> {
            match batch.column_by_name(f.name()) {
                None => Ok(null_column(f.data_type(), n)),
                Some(c) if c.data_type() == f.data_type() => Ok(c.clone()),
                Some(c) if c.data_type() == &DataType::Null => Ok(null_column(f.data_type(), n)),
                Some(c) => cast_with_options(c, f.data_type(), &opts).map_err(|e| {
                    Error::Storage(format!(
                        "column {} has type {} but the table stores {}: {e}",
                        f.name(),
                        c.data_type(),
                        f.data_type()
                    ))
                }),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(target.fields().clone())), cols)
        .map_err(Error::storage)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int64Array};
    use arrow::datatypes::Field;

    use super::*;

    #[test]
    fn widens_and_null_fills() {
        let target = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let b =
            RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])
                .unwrap();
        let out = align_to_schema(&b, &target).unwrap();
        assert_eq!(
            out.column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(1),
            2.0
        );
        assert_eq!(out.column(1).null_count(), 2);
    }
}
