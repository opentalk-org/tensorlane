//! One sequence of rows has one identity, however its pages are cut.
use super::*;
use arrow_array::{
    BinaryArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, types::Int64Type,
};
use datafusion::arrow::{buffer::NullBuffer, datatypes::Field};
use std::sync::Arc;

fn page(column: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable([("x", column, true)]).unwrap()
}

fn key(pages: Vec<RecordBatch>) -> Hash {
    prove("scope", &[pages]).unwrap()
}

/// The rows at `lengths`, as slices of one buffer or as copies of their own.
fn cut(column: &ArrayRef, lengths: &[usize], copied: bool) -> Vec<RecordBatch> {
    let mut start = 0;
    let pages = lengths.iter().map(|&length| {
        let slice = column.slice(start, length);
        start += length;
        let rows = UInt32Array::from_iter_values(0..length as u32);
        page(if copied { take(&slice, &rows, None).unwrap() } else { slice })
    });
    pages.collect()
}

fn columns() -> Vec<(&'static str, ArrayRef)> {
    let lists = vec![Some(vec![Some(1), None]), None, Some(vec![]), Some(vec![Some(3)])];
    let words = StringArray::from(vec![Some("a"), None, Some("bc"), Some("")]);
    let record = StructArray::new(
        vec![Field::new("w", DataType::Utf8, true)].into(),
        vec![Arc::new(words.clone())],
        Some(NullBuffer::from(vec![true, true, false, true])),
    );
    vec![
        ("int", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
        ("int?", Arc::new(Int64Array::from(vec![Some(1), None, Some(3), None]))),
        ("float", Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, 1.5]))),
        ("timestamp", Arc::new(TimestampMicrosecondArray::from(vec![1, 2, 3, 4]))),
        ("bool?", Arc::new(BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]))),
        ("string", Arc::new(StringArray::from(vec!["ab", "", "c", "def"]))),
        ("string?", Arc::new(words)),
        ("binary", Arc::new(BinaryArray::from(vec![b"ab".as_slice(), b"", b"c", b"def"]))),
        ("list?", Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists))),
        ("record?", Arc::new(record)),
    ]
}

#[test]
fn page_boundaries_leave_no_trace() {
    for (name, column) in columns() {
        let whole = key(cut(&column, &[4], false));
        for lengths in [&[2, 2][..], &[1, 3], &[1, 1, 1, 1], &[0, 4], &[4, 0], &[3, 0, 1]] {
            for copied in [false, true] {
                assert_eq!(key(cut(&column, lengths, copied)), whole, "{name} cut at {lengths:?}");
            }
        }
        assert_ne!(key(cut(&column, &[3], false)), whole, "{name} without its last row");
        assert_eq!(key(vec![]), key(cut(&column, &[0], false)), "{name} without rows");
    }
    // Long values cross the buffer of small updates.
    let long: ArrayRef = Arc::new(StringArray::from_iter_values((0..4).map(|i| "x".repeat(3000 * i + 1))));
    assert_eq!(key(cut(&long, &[2, 2], false)), key(cut(&long, &[4], true)));
}

#[test]
fn different_rows_differ() {
    let strings = |values: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let floats = |value: f64| -> ArrayRef { Arc::new(Float64Array::from(vec![value])) };
    let lists = |values: Vec<Option<Vec<Option<i64>>>>| -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(values))
    };
    for (left, right) in [
        (strings(vec![Some("ab"), Some("c")]), strings(vec![Some("a"), Some("bc")])),
        (strings(vec![Some("")]), strings(vec![None])),
        (floats(0.0), floats(-0.0)),
        (floats(f64::NAN), floats(-f64::NAN)),
        (lists(vec![Some(vec![Some(1)]), Some(vec![])]), lists(vec![Some(vec![]), Some(vec![Some(1)])])),
        (lists(vec![Some(vec![])]), lists(vec![None])),
        (lists(vec![Some(vec![None])]), lists(vec![Some(vec![Some(0)])])),
    ] {
        assert_ne!(key(vec![page(left.clone())]), key(vec![page(right.clone())]), "{left:?} {right:?}");
    }
    let row = || cut(&strings(vec![Some("a")]), &[1], false);
    assert_ne!(prove("scope", &[row(), vec![]]).unwrap(), prove("scope", &[vec![], row()]).unwrap());
    assert_ne!(prove("scope", &[row()]).unwrap(), prove("other", &[row()]).unwrap());
}

/// What lies behind a null is no part of the rows.
#[test]
fn hidden_values_do_not_count() {
    let nulls = || Some(NullBuffer::from(vec![true, false]));
    let ints = |hidden| page(Arc::new(Int64Array::new(vec![1, hidden].into(), nulls())));
    assert_eq!(key(vec![ints(7)]), key(vec![ints(8)]));
    let words = |hidden: &str| {
        let (offsets, values, _) = StringArray::from(vec!["a", hidden]).into_parts();
        page(Arc::new(StringArray::new(offsets, values, nulls())))
    };
    assert_eq!(key(vec![words("")]), key(vec![words("hidden")]));
    let records = |hidden| {
        let fields = vec![Field::new("n", DataType::Int64, false)];
        let values = Arc::new(Int64Array::from(vec![1, hidden]));
        page(Arc::new(StructArray::new(fields.into(), vec![values], nulls())))
    };
    assert_eq!(key(vec![records(7)]), key(vec![records(8)]));
}
