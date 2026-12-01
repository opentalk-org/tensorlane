use super::*;
use arrow_array::{ArrayRef, Int64Array, cast::AsArray, types::Int64Type};
use fg_model::ids::{FileId, Pos, TableId};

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

#[test]
fn an_end_counts_only_once_the_worker_read_past_its_rows() {
    // A checkpoint right after the last row has not seen the end: an append must not miss its link.
    let rows = RecordBatch::try_from_iter([
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![1, 0])])) as ArrayRef),
        ("__fg_h", Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter([[7u8; 16]].iter()).unwrap())),
    ])
    .unwrap();
    let mut c = Chain::open(Key([1; 16]), ChainKind::Stream, 0, Start::default());
    let sent =
        VecDeque::from([Event::Rows { input: 0, batch: rows, file: FileId(1) }, Event::End { input: 0 }]);
    let mut taken = BTreeMap::new();
    let kept = c.consume(sent, &mut taken, &[1]).unwrap();
    let ends = |l: LinkRecord| l.reads.iter().any(|r| r.end);
    assert_eq!(
        (kept.len(), ends(c.close(Some(("a".repeat(64), [0; 16]))).link)),
        (1, false),
        "the end is unread"
    );
    assert!(
        c.consume(kept, &mut taken, &[2]).unwrap().is_empty() && ends(c.close(None).link),
        "read past it"
    );
}

#[test]
fn records_passing_input_system_columns_through_get_the_streams_own() {
    // An op yielding `{**row, ...}` passes the input's `_id` (and `_pos`) back: the part held two
    // `_id` fields and its commit failed ("Duplicate field name _id").
    let body = RecordBatch::try_from_iter([
        ("_id", Arc::new(arrow_array::StringArray::from(vec!["in"])) as ArrayRef),
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![9])])) as ArrayRef),
        ("id", Arc::new(arrow_array::StringArray::from(vec!["k0"])) as ArrayRef),
    ])
    .unwrap();
    let mut c = Chain::open(Key([1; 16]), ChainKind::Stream, 0, Start::default());
    let placed = c.place(body, None, "key").unwrap();
    let names: Vec<String> = placed.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["id", "_id", "_pos", "__fg_h"]);
    assert_ne!(placed.column_by_name("_id").unwrap().as_string::<i32>().value(0), "in");
}

#[test]
fn a_yielded_records_key_field_is_its_id() {
    // `key="id"` (model.md): a record's `id` is its `_id`; one without it (NULL) gets the call's.
    let ids = arrow_array::StringArray::from(vec![Some("r1"), None]);
    let body = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)]).unwrap();
    let mut c = Chain::open(Key([1; 16]), ChainKind::Stream, 0, Start::default());
    let placed = c.place(body, None, "id").unwrap();
    let placed = placed.column_by_name("_id").unwrap().as_string::<i32>();
    assert_eq!(placed.value(0), "r1");
    assert_eq!(placed.value(1), format!("{}/0.0.1", Key::default()), "the call key and position");
}
