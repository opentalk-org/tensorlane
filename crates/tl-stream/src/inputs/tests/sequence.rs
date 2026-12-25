use super::*;
use arrow_array::{ArrayRef, Int64Array};
use std::sync::Arc;

fn labels(rows: std::ops::Range<u64>) -> RecordBatch {
    let array: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.map(|i| i as i64)));
    RecordBatch::try_from_iter([("v", array)]).unwrap()
}

#[test]
fn rejects_duplicate_completion_before_and_after_ordered_drain() -> Result<()> {
    let mut seq = Sequence::default();
    let row = labels(0..1);
    seq.record(1, &row)?;
    assert_eq!(seq.record(1, &row).unwrap_err(), invalid("invalid completion ordinal"));
    assert_eq!(seq.record(64, &row).unwrap_err(), invalid("invalid completion ordinal"));
    seq.record(0, &row)?;
    assert_eq!(seq.pop(), Some(row.clone()));
    assert_eq!(seq.pop(), Some(row.clone()));
    assert_eq!(seq.record(0, &row).unwrap_err(), invalid("invalid completion ordinal"));
    assert_eq!(seq.record(2, &labels(0..2)).unwrap_err(), invalid("invalid completion ordinal"));
    seq.bytes = MEMORY;
    assert_eq!(seq.record(2, &row).unwrap_err(), invalid("map reorder capacity exceeded"));
    Ok(())
}

#[test]
fn rows_of_one_joined_frame_are_charged_once() -> Result<()> {
    let text = "x".repeat(60_000);
    let array: ArrayRef = Arc::new(arrow_array::StringArray::from_iter_values((0..63).map(|_| &text)));
    let joined = RecordBatch::try_from_iter([("v", array)]).unwrap();
    let mut seq = Sequence::default();
    for i in 0..63 {
        seq.record(i as u64 + 1, &joined.slice(i, 1))?;
    }
    assert!(seq.bytes < 2 * joined.get_array_memory_size(), "{}", seq.bytes);
    Ok(())
}
