use super::*;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatchOptions};
use arrow_schema::Schema;
use std::sync::Arc;

#[test]
fn selected_rows_keep_counts_without_columns() -> Result<()> {
    let options = RecordBatchOptions::new().with_row_count(Some(7));
    let counts = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
    let selected = take(&counts, &[0, 1])?;
    assert_eq!((selected.num_columns(), selected.num_rows()), (0, 2));
    assert!(take(&counts, &[7]).is_err(), "a position past the block");

    let values: ArrayRef = Arc::new(Int64Array::from(vec![10, 11, 12, 13]));
    let batch = RecordBatch::try_from_iter([("x", values)]).unwrap();
    let selected = take(&batch, &[3, 1])?;
    let column = selected.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(column.values(), &[13, 11]);
    assert!(take(&batch, &[4]).is_err(), "a position past the block");
    Ok(())
}
