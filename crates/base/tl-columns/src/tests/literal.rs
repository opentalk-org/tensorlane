use super::literal_pages;
use arrow_array::{Array, Int64Array, ListArray, RecordBatch, StringArray};
use arrow_schema::DataType;
use tl_core::Result;
use tl_graph::{Field, TypeSpec};

#[test]
fn dense_inline_tensor_shape_and_padding() -> Result<()> {
    use arrow_array::{cast::AsArray, types::UInt8Type};
    let schema = |size: &str| {
        let tensor = TypeSpec::Tensor(vec!["u8".into(), "2".into(), size.into()]);
        vec![Field::new("x", TypeSpec::Nullable(Box::new(tensor)))]
    };
    let rows = [vec!["null".into()], vec!["[[1,2],[3,255]]".into()]];
    let batch = super::decode_literal(&schema("2"), &rows)?;
    let data = batch.column(0).as_fixed_size_list();
    assert!(data.is_null(0));
    assert_eq!(data.value(1).as_primitive::<UInt8Type>().values().as_ref(), [1, 2, 3, 255]);
    assert!(super::decode_literal(&schema("2"), &[vec!["[[1],[2,3,4]]".into()]]).is_err());
    assert!(super::decode_literal(&schema("70000000"), &rows[..1]).is_err());
    Ok(())
}

#[test]
fn inline_checked_json_cells_and_bounded_pages() -> Result<()> {
    let schema = vec![
        Field::new("x", TypeSpec::Int),
        Field::new("name", TypeSpec::Nullable(Box::new(TypeSpec::Str))),
        Field::new("xs", TypeSpec::List(Box::new(TypeSpec::Int))),
        Field::new("flag", TypeSpec::Bool),
        Field::new("binary", TypeSpec::Bytes),
        Field::new("time", TypeSpec::Timestamp),
        Field::new("real", TypeSpec::Float),
    ];
    let row = vec!["-5", r#""a\"b""#, "[9,17]", "true", r#""AQI=""#, r#""1970-01-01T00:00:00.001Z""#, "-0.0"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let mut rows = vec![row.clone(); 1025];
    rows[0][1] = "null".into();
    let sink = literal_pages(&schema, &rows).collect::<Result<Vec<_>>>()?;
    assert_eq!(sink.iter().map(RecordBatch::num_rows).sum::<usize>(), 1025);
    assert_eq!(sink.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [1024, 1]);
    let b = &sink[0];
    assert_eq!(b.column(0).data_type(), &DataType::Int64);
    assert_eq!(b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), -5);
    assert!(b.column(1).is_null(0));
    assert_eq!(b.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(1), "a\"b");
    let list = b.column(2).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).as_ref(), &Int64Array::from(vec![9, 17]));
    assert!(b.column(3).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap().value(0));
    assert_eq!(b.column(4).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap().value(0), [1, 2]);
    assert_eq!(
        b.column(5).as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>().unwrap().value(0),
        1000
    );
    assert!(
        b.column(6).as_any().downcast_ref::<arrow_array::Float64Array>().unwrap().value(0).is_sign_negative()
    );
    assert_eq!(literal_pages(&schema, &[]).count(), 0);
    let mut invalid = row.clone();
    invalid[0] = "false".into();
    for row in [invalid, vec![]] {
        assert!(literal_pages(&schema, &[row]).next().unwrap().is_err());
    }
    Ok(())
}

#[test]
fn inline_records_follow_declared_order_and_mask_only_absent_elements() -> Result<()> {
    use arrow_array::{cast::AsArray, types::Int64Type};
    let nullable = |ty| TypeSpec::Nullable(Box::new(ty));
    let members = vec![Field::new("id", TypeSpec::Int), Field::new("note", nullable(TypeSpec::Str))];
    let entries = nullable(TypeSpec::Record("Item".into(), members));
    let schema = vec![Field::new("entries", nullable(TypeSpec::List(Box::new(entries))))];
    let rows = [
        vec![r#"[{"note":null,"id":5},null,{"id":7,"note":"x"}]"#.into()],
        vec!["[]".into()],
        vec!["null".into()],
    ];
    let batch = super::decode_literal(&schema, &rows)?;
    let list = batch.column(0).as_list::<i32>();
    assert_eq!(list.value_offsets(), [0, 3, 3, 3]);
    assert!(list.is_valid(1) && list.is_null(2));
    let items = list.values().as_struct();
    assert_eq!(items.column_names(), ["id", "note"]);
    assert!(items.is_valid(0) && items.is_null(1));
    let ids = items.column(0).as_primitive::<Int64Type>();
    assert_eq!(ids.iter().collect::<Vec<_>>(), [Some(5), None, Some(7)]);
    assert_eq!(items.column(1).as_string::<i32>().value(2), "x");
    assert_eq!(super::decode_literal(&schema, &[])?.schema(), batch.schema());
    assert!(super::decode_literal(&schema, &[vec![r#"[{"id":null,"note":null}]"#.into()]]).is_err());
    Ok(())
}
