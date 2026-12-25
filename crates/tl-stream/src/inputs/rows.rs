//! Keep only the selected rows of one assigned block.
use arrow_array::{RecordBatch, UInt64Array};
use tl_core::Result;

/// A row-domain slot projects no columns, so only its row count survives.
/// Arrow cannot take rows from a batch without columns.
pub(crate) fn take(batch: &RecordBatch, positions: &[u64]) -> Result<RecordBatch> {
    if positions.iter().any(|&p| p >= batch.num_rows() as u64) {
        return Err(tl_core::Error::PlanStale);
    }
    if batch.num_columns() == 0 {
        return tl_columns::count_batch(positions.len());
    }
    let indices = UInt64Array::from(positions.to_vec());
    arrow_select::take::take_record_batch(batch, &indices).map_err(tl_core::runtime)
}

#[cfg(test)]
#[path = "tests/rows.rs"]
mod tests;
