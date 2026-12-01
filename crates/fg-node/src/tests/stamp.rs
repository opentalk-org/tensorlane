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
    let (a, b) = (
        cell_keys(&op, &[1], (&params, &[]), &batch, &Default::default()).unwrap(),
        cell_keys(&op, &[2], (&params, &[]), &batch, &Default::default()).unwrap(),
    );
    assert!(a.iter().zip(&b).all(|(a, b)| a != b), "constants enter every cell key");
    assert_ne!(a[0], a[1], "and so do the leaves");
    let at = |v| [fg_logic::keys::stream_key_at(fg_model::ids::TableId(9), None, v)];
    let read = |v| cell_keys(&op, &[1], (&params, &at(v)), &batch, &Default::default()).unwrap();
    assert!(read(3).iter().zip(read(4)).all(|(x, y)| *x != y), "a stream's version keys every cell");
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

#[test]
fn a_class_op_calls_run_on_its_init_instance() {
    let mut op = fg_logic::ir::OpSpec::new("scale", Key([3; 16]), "python", "m:Scaler");
    assert_eq!(
        (
            call(&op, Key([1; 16]), RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())), &[])
                .instance,
            init(&op).unwrap()
        ),
        (None, None)
    );
    op.init = BTreeMap::from([("by".into(), Param::Constant { hash: Key([5; 16]), value: hex(7) })]);
    let init = init(&op).unwrap().expect("a class op has an Init");
    assert_eq!((init.instance, init.entry.as_str(), init.body.num_rows()), (op.op_key, "m:Scaler", 1));
    assert_eq!(init.body.schema().field(0).name(), "by");
    assert_eq!(
        call(&op, Key([1; 16]), init.body.clone(), &[]).instance,
        Some(op.op_key),
        "keyed through op_key"
    );
}

#[test]
fn arguments_keep_the_codec_tag_of_their_column() {
    let tag = HashMap::from([("fg".to_owned(), "tensor:numpy".to_owned())]);
    let field = arrow_schema::Field::new("x", arrow_schema::DataType::Int64, true).with_metadata(tag.clone());
    let x: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let batch = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field])), vec![x]).unwrap();
    let col = Param::Column { column: "x".into(), fields: vec![] };
    let args =
        args(&[("v".into(), col.clone()), ("l".into(), Param::List(vec![col]))], &batch, &[1]).unwrap();
    assert_eq!(args.schema().field(0).metadata(), &tag, "a column argument");
    assert_eq!(args.column(1).as_struct().fields()[0].metadata()["fg"], "tensor:numpy", "inside a template");
}

#[test]
fn a_generators_records_carry_their_type_for_table_of() {
    let x: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let tagged = Schema::new(vec![Field::new("step", DataType::Int64, true)])
        .with_metadata([("fg.type".to_string(), "record:m:Metric".to_string())].into());
    let body = records(RecordBatch::try_new(Arc::new(tagged), vec![x.clone()]).unwrap()).unwrap();
    let kind = body.column_by_name("__fg_type").expect("tagged").as_string::<i32>();
    assert_eq!(kind.iter().collect::<Vec<_>>(), vec![Some("record:m:Metric"); 2]);
    let plain = RecordBatch::try_from_iter([("step", x)]).unwrap();
    assert!(records(plain).unwrap().column_by_name("__fg_type").is_none(), "only a tagged yield");
}

#[test]
fn a_slice_counts_its_own_rows_bytes_not_its_batchs() {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100_000));
    let batch = RecordBatch::try_from_iter([("x", x)]).unwrap();
    let one = batch.slice(10, 1);
    assert_eq!(bytes(&one), 8, "a 1-row slice of an Int64 column is 8 bytes");
    assert!(one.get_array_memory_size() >= 800_000, "the whole-buffer size the Fill used to count");
    assert_eq!(split(batch).len(), 2, "100,000 rows of 800 KB split by rows only: 65,536 each");
}
