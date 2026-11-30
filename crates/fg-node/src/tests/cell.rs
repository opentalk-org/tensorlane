use super::*;
use crate::engine::tests::{double, worker};
use arrow_array::{ArrayRef, Int64Array, StringArray, UInt64Array, cast::AsArray, types::Int64Type};
use fg_link::Faults;
use fg_model::ids::{RowAddr, TableId};

/// Rows `(fragment, offset, x)` with `_id` `r<x>`, and the stage `y = double(x)` under `Key([7; 16])`.
pub(crate) fn rows(rows: &[(u64, u32, i64)]) -> (Stage, RecordBatch) {
    let op = OpSpec { name: "f".into(), op_key: Key([7; 16]), lang: "t".into(), entry: "f".into() };
    let addr = rows.iter().map(|r| u64::from(RowAddr::new(FileId(r.0), r.1)));
    let addr: ArrayRef = Arc::new(UInt64Array::from_iter_values(addr));
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| format!("r{}", r.2))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2)));
    let batch = RecordBatch::try_from_iter([(ADDR, addr), ("_id", id), ("x", x)]).unwrap();
    (Stage::new("y", op, vec!["x".into()]), batch)
}

#[tokio::test]
async fn one_to_one_is_one_to_n_with_n_1() {
    let (s, (st, input)) = (fg_testkit::TempStore::default(), rows(&[(5, 3, 1), (5, 7, 2), (6, 0, 3)]));
    let store = Store::new(Arc::new(s.faults), &s.url).unwrap();
    let d = Driver::new(st, store, &[worker(&Faults::default(), double).await]).await.unwrap();
    let done = d.compute(input).await.unwrap();
    let mut w = CellWriter::new("y", Key([7; 16]));
    assert!(done.sink(&mut w).unwrap().is_empty(), "under 32 MiB");
    // Each cell sits at its parent row's address; a failed row is marked and has a record.
    let [f5, f6] = &w.round().unwrap()[..] else { panic!("one run per fragment") };
    assert_eq!((f5.fragment, &f5.offsets[..]), (FileId(5), &[3, 7][..]));
    assert_eq!(f5.values.as_primitive::<Int64Type>().values(), &[2, 4]);
    assert_eq!((f6.fragment, &f6.offsets[..], &f6.failed[..]), (FileId(6), &[0][..], &[0][..]));
    let text = |c: &str| done.errors.column_by_name(c).unwrap().as_string::<i32>().value(0).to_owned();
    assert_eq!(["_id", "column", "error_type", "message"].map(text), ["r3", "y", "ValueError", "x is 3"]);
}

#[tokio::test]
async fn coverage_before_probe() {
    let (s, (mut st, input)) = (fg_testkit::TempStore::default(), rows(&[(5, 0, 1), (5, 1, 2)]));
    let (t, f, k, r, y) = (TableId(1), FileId(5), Key([7; 16]), "f5".to_owned(), || "y".to_owned());
    let c = Coverage { table_id: t, fragment: f, column_name: y(), op_key: k, files_read: r, sample: None };
    st.coverage.push(c);
    // A cache run missing from the store: any probe fails.
    st.cache.push(File {
        table_id: t,
        id: FileId(9),
        fragment: FileId(6),
        column_name: Some(y()),
        op_key: Some(k),
        value_type: None,
        version: 1,
        rows: 1,
        tail_start: 0,
        tail_end: 64,
    });
    let store = Store::new(Arc::new(s.faults), &s.url).unwrap();
    let d = Driver::new(st, store, &[worker(&Faults::default(), |_| panic!("no call")).await]).await.unwrap();
    d.compute(input).await.unwrap();
    assert!(d.compute(rows(&[(6, 0, 1)]).1).await.is_err(), "an uncovered fragment is probed");
}
