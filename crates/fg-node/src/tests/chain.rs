use super::*;
use arrow_array::{ArrayRef, Int64Array, cast::AsArray, types::Int64Type};
use fg_model::ids::{Pos, TableId};

#[test]
fn workers_read_column_values_and_table_records() {
    let rows = RecordBatch::try_from_iter([
        ("_id", Arc::new(arrow_array::StringArray::from(vec!["a"])) as ArrayRef),
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![1, 0])])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
        ("_rowaddr", Arc::new(arrow_array::UInt64Array::from(vec![0])) as ArrayRef),
    ])
    .unwrap();
    let stream = |columns: &[&str]| Stream {
        param: "xs".into(),
        table: "t".into(),
        id: TableId(1),
        columns: columns.iter().map(|c| c.to_string()).collect(),
    };
    let names = |b: RecordBatch| b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let values = stream(&["x"]).worker_rows(rows.clone()).unwrap();
    assert_eq!(
        (names(values.clone()), values.column(0).as_primitive::<Int64Type>().value(0)),
        (vec!["value".into()], 7)
    );
    assert_eq!(
        names(stream(&[]).worker_rows(rows).unwrap()),
        ["_id", "x"],
        "records keep _id and user columns"
    );
}
