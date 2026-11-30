use super::*;
use arrow_array::{Int64Array, StructArray};
use lance::deps::datafusion::arrow::ipc::writer::StreamWriter;
use std::collections::BTreeMap;

/// A one-row column `[v]` in the codec's hex IPC form.
fn hex(v: i64) -> String {
    let batch = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as ArrayRef)]).unwrap();
    let mut w = StreamWriter::try_new(vec![], &batch.schema()).unwrap();
    w.write(&batch).unwrap();
    w.into_inner().unwrap().iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn arguments_are_one_column_per_parameter_and_constants_key_the_cell() {
    let x: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_from_iter([("x", x)]).unwrap();
    let col = || Param::Column { column: "x".into(), fields: vec![] };
    let k = Param::Constant { hash: Key([5; 16]), value: hex(7) };
    let both = Param::Map(BTreeMap::from([("a".into(), col()), ("b".into(), k.clone())]));
    let params = vec![("k".into(), k), ("m".into(), both), ("v".into(), col())];
    let args = args(&params, &batch, &[0, 2]).unwrap();
    let schema = args.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["k", "m", "v"], "parameters in name order");
    assert_eq!(args.column(0).as_primitive::<arrow_array::types::Int64Type>().values(), &[7, 7]);
    let m: &StructArray = args.column(1).as_struct();
    assert_eq!(m.fields()[0].metadata()["fg.template"], "map");
    assert_eq!(m.column(0).as_primitive::<arrow_array::types::Int64Type>().values(), &[1, 3]);
    let op = Key([1; 16]);
    let (a, b) =
        (cell_keys(&op, &[1], &params, &batch).unwrap(), cell_keys(&op, &[2], &params, &batch).unwrap());
    assert!(a.iter().zip(&b).all(|(a, b)| a != b), "constants enter every cell key");
    assert_ne!(a[0], a[1], "and so do the leaves");
    let bad = Param::Constant { hash: Key([5; 16]), value: String::new() };
    assert!(super::args(&[("k".into(), bad)], &batch, &[0]).is_err(), "a constant without its value");
}

#[test]
fn children_get_ids_positions_parents_and_stamps() {
    let (parent, call) = (Pos(vec![4]), Key([3; 16]));
    let keyed: ArrayRef = Arc::new(StringArray::from(vec![Some("k"), None]));
    let cols = children(("p", &parent, &call), 2, 2, Some(keyed.as_ref())).unwrap();
    let ids: Vec<&str> = cols[0].1.as_string::<i32>().iter().flatten().collect();
    assert_eq!(ids, ["k", "p/3"], "key= else the parent _id and the index");
    let pos = Pos::from_arrow(cols[1].1.as_list::<i32>()).unwrap();
    assert_eq!(pos, [Pos(vec![4, 2]), Pos(vec![4, 3])]);
    let stamp = cols[3].1.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(0).to_vec();
    assert_eq!(stamp, keys::child_stamp(&call, 2).0);
}
