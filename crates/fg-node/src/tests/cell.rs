use super::*;
use crate::cell::cell_keys;
use crate::engine::tests::{double, slots, worker};
use arrow_array::{ArrayRef, Int64Array, StringArray, UInt64Array, cast::AsArray, types::Int64Type};
use fg_link::{Fault, Faults};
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
    let slots = slots(&[worker(&Faults::default(), double).await], &st.op, None).await;
    let d = Driver::new(st, store, slots);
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
    let slots = slots(&[worker(&Faults::default(), |_| panic!("no call")).await], &st.op, None).await;
    let d = Driver::new(st, store, slots);
    d.compute(input).await.unwrap();
    assert!(d.compute(rows(&[(6, 0, 1)]).1).await.is_err(), "an uncovered fragment is probed");
}

#[tokio::test]
async fn a_dead_worker_is_respawned_for_the_rest_of_the_lease() {
    let (s, (st, input)) = (fg_testkit::TempStore::default(), rows(&[(5, 0, 1)]));
    let store = Store::new(Arc::new(s.faults), &s.url).unwrap();
    let cut = Faults::default();
    cut.inject("", Fault::Cut);
    let name = Driver::stream(&st.op);
    let spawn: crate::procs::Spawn = Box::new(move || {
        let name = name.clone();
        Box::pin(async move { Ok((worker(&Faults::default(), double).await.open(&name).await?, None)) })
    });
    let slots = slots(&[worker(&cut, double).await], &st.op, Some(spawn)).await;
    let d = Driver::new(st, store, slots);
    let lost = d.compute(input.clone()).await.unwrap();
    assert_eq!(lost.errors.num_rows(), 1, "the call on the dead worker fails");
    let y = d.compute(input).await.unwrap().batch.column_by_name("y").unwrap().clone();
    assert_eq!(y.as_primitive::<Int64Type>().values(), &[2], "the next call runs on a new worker");
}

#[tokio::test]
async fn the_hit_cache_holds_runs_within_its_budget() {
    let (s, (mut st, input)) = (fg_testkit::TempStore::default(), rows(&[(5, 0, 1), (5, 1, 2)]));
    let store = Store::new(Arc::new(s.faults), &s.url).unwrap();
    // Runs 40 and 41 each hold the cell of one row.
    let keys = cell_keys(&st, &input).unwrap();
    for (i, id) in [40, 41].into_iter().enumerate() {
        let run = CellRun {
            fragment: FileId(4),
            column: "y".into(),
            op_key: st.op.op_key,
            offsets: vec![0],
            keys: vec![keys[i]],
            failed: vec![],
            values: Arc::new(Int64Array::from(vec![2 * (i as i64 + 1)])),
        };
        let f = cellrun_io::write(&store, TableId(1), FileId(id), &run).await.unwrap();
        let (tail_start, tail_end, op_key) = (f.tail.start, f.tail.end, Some(run.op_key));
        let (table_id, fragment, column_name, value_type) = (TableId(1), FileId(4), Some("y".into()), None);
        let (id, version, rows) = (FileId(id), 1, 1);
        let file = File {
            table_id,
            id,
            fragment,
            column_name,
            op_key,
            value_type,
            version,
            rows,
            tail_start,
            tail_end,
        };
        st.cache.push(file);
    }
    let slots = slots(&[worker(&Faults::default(), |_| panic!("no call")).await], &st.op, None).await;
    let mut d = Driver::new(st, store, slots);
    d.hit_budget = 1;
    for (row, held) in [(0, 40), (1, 41)] {
        let y = d.compute(input.slice(row, 1)).await.unwrap().batch.column_by_name("y").unwrap().clone();
        assert_eq!(y.as_primitive::<Int64Type>().values(), &[2 * (row as i64 + 1)]);
        let cached: Vec<u64> = d.read.lock().unwrap().iter().map(|r| r.0.0).collect();
        assert_eq!(cached, [held], "one run fits the budget");
    }
}
