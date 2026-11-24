use arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, StructArray};
use arrow::compute::concat_batches;
use arrow::datatypes::{Fields, Float64Type, Int64Type};

use super::*;
use crate::tables::columns::{SystemColumns, with_system_columns};

fn rows(start: u64, value: ArrayRef, extra: ArrayRef) -> RecordBatch {
    let n = value.len() as u64;
    let user = RecordBatch::try_from_iter([("value", value), ("score", extra)]).unwrap();
    with_system_columns(
        SystemColumns {
            ids: (start..start + n).map(|i| format!("r{i}")).collect(),
            positions: (start..start + n).map(|i| vec![i]).collect(),
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

fn record(fields: &[(&str, ArrayRef)]) -> ArrayRef {
    Arc::new(
        StructArray::try_new(
            Fields::from(
                fields
                    .iter()
                    .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                    .collect::<Vec<_>>(),
            ),
            fields.iter().map(|(_, a)| a.clone()).collect(),
            None,
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn yields_whose_fields_grow_and_widen_across_commits() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let ints = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
    let floats = |v: Vec<f64>| Arc::new(Float64Array::from(v)) as ArrayRef;
    // Commit 1: dicts {step}; score as int.
    t.upsert_rows(
        "y",
        vec![rows(
            0,
            record(&[("step", ints(vec![0, 1]))]),
            ints(vec![1, 2]),
        )],
    )
    .await
    .unwrap();
    // Commit 2: dicts {step, lr} and a float score; commit 3: back to {step} only.
    t.upsert_rows(
        "y",
        vec![rows(
            2,
            record(&[("step", ints(vec![2])), ("lr", floats(vec![0.5]))]),
            floats(vec![2.5]),
        )],
    )
    .await
    .unwrap();
    t.append_rows(
        "y",
        vec![rows(3, record(&[("step", ints(vec![3]))]), ints(vec![4]))],
    )
    .await
    .unwrap();
    let ds = t.latest("y").await.unwrap().unwrap();
    let out = t
        .scan(&ds, Some(&["value".into(), "score".into()]), None, 100)
        .await
        .unwrap();
    let b = concat_batches(&out[0].schema(), &out).unwrap();
    assert_eq!(b.num_rows(), 4);
    let v = b.column(0).as_struct();
    let lr = v
        .column_by_name("lr")
        .unwrap()
        .as_primitive::<Float64Type>();
    let step = v
        .column_by_name("step")
        .unwrap()
        .as_primitive::<Int64Type>();
    assert_eq!(
        (0..4).map(|i| step.value(i)).collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    assert_eq!(
        (0..4).map(|i| lr.is_valid(i)).collect::<Vec<_>>(),
        [false, false, true, false]
    );
    let score = b.column(1).as_primitive::<Float64Type>();
    assert_eq!(score.values().to_vec(), [1.0, 2.0, 2.5, 4.0]);
    // A type that does not unify fails, naming the column.
    let err = t
        .append_rows(
            "y",
            vec![rows(
                9,
                record(&[("step", ints(vec![9]))]),
                Arc::new(arrow::array::StringArray::from(vec!["x"])) as ArrayRef,
            )],
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("column score"), "{err}");
}
