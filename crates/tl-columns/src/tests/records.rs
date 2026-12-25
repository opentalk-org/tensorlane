use super::{
    check::{validate_batch, validate_values},
    *,
};
use arrow_array::{BinaryArray, Int64Array, StructArray};
use tl_graph::Field as Logical;

fn child(values: ArrayRef, null_record: bool) -> ArrayRef {
    let field = Arc::new(Field::new("data", values.data_type().clone(), true));
    let valid = arrow_buffer::NullBuffer::from(vec![true, !null_record]);
    Arc::new(StructArray::new(vec![field].into(), vec![values], Some(valid)))
}

fn record(ty: TypeSpec) -> TypeSpec {
    TypeSpec::Nullable(Box::new(TypeSpec::Record("Item".into(), vec![Logical::new("data", ty)])))
}

#[test]
fn required_children_and_inline_blob_limits_apply_to_visible_records() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
    let ty = record(TypeSpec::Int);
    assert!(validate_values(&ty, &child(values.clone(), false)).is_err());
    validate_values(&ty, &child(values.clone(), true)).unwrap();
    let wrong = TypeSpec::Record("Item".into(), vec![Logical::new("other", TypeSpec::Int)]);
    assert!(!compatible(&wrong, child(values, false).data_type()));
    let large = vec![1; 65537];
    let bytes: ArrayRef = Arc::new(BinaryArray::from_iter_values([b"x".as_slice(), &large]));
    let ty = record(TypeSpec::Blob);
    validate_values(&ty, &child(bytes.clone(), true)).unwrap();
    assert!(validate_values(&ty, &child(bytes, false)).is_err());
}

#[tokio::test]
async fn sliced_record_lists_align_every_child_page_and_schema() -> Result<()> {
    let entry = TypeSpec::Record(
        "Item".into(),
        vec![
            Logical::new("id", TypeSpec::Int),
            Logical::new("label", TypeSpec::Str),
            Logical::new("ok", TypeSpec::Bool),
        ],
    );
    let schema = vec![Logical::new("items", TypeSpec::List(Box::new(TypeSpec::Nullable(Box::new(entry)))))];
    let rows = [
        vec![r#"[{"id":0,"label":"outside","ok":false}]"#.into()],
        vec![r#"[null,{"id":7,"label":"seven","ok":true}]"#.into()],
        vec![r#"[{"id":9,"label":"🦊","ok":false}]"#.into()],
    ];
    let batch = crate::literal::decode_literal(&schema, &rows)?;
    let saved = decode_column(encode_column(batch.column(0).slice(1, 2)).await?).await?;
    let list = saved.as_list::<i32>();
    assert_eq!(list.value_offsets(), &[0, 2, 3]);
    let cells = list.values().as_struct();
    assert!(cells.is_null(0));
    let ids = cells.column(0).as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!((ids.value(1), ids.value(2)), (7, 9));
    let labels = cells.column(1).as_string::<i32>();
    assert_eq!((labels.value(1), labels.value(2)), ("seven", "🦊"));
    let ok = cells.column(2).as_boolean();
    assert!(ok.value(1) && !ok.value(2));
    Ok(())
}

#[tokio::test]
async fn null_record_is_distinct_from_present_with_null_fields_after_storage() -> Result<()> {
    let child = StructArray::new(
        vec![Field::new("x", D::Int64, true)].into(),
        vec![Arc::new(Int64Array::from(vec![None, None, Some(99)]))],
        Some(vec![true, false, true].into()),
    );
    let input = arrow_array::ListArray::new(
        Arc::new(Field::new("item", child.data_type().clone(), true)),
        arrow_buffer::OffsetBuffer::from_lengths([2, 0, 0, 1]),
        Arc::new(child),
        Some(vec![true, false, true, true].into()),
    );
    let roundtrip = decode_column(encode_column(Arc::new(input)).await?).await?;
    let records = roundtrip.as_list::<i32>();
    assert_eq!(records.value_offsets(), &[0, 2, 2, 2, 3]);
    assert!(records.is_null(1) && records.is_valid(2));
    let members = records.values().as_struct();
    assert!(members.is_valid(0) && members.column(0).is_null(0));
    assert!(members.is_null(1), "lost null record");
    assert_eq!(members.column(0).as_primitive::<arrow_array::types::Int64Type>().value(2), 99);
    Ok(())
}

#[tokio::test]
async fn required_tensor_axis_checks_and_nullable_record_roundtrip() -> Result<()> {
    let tensor = TypeSpec::Tensor(vec!["i16".into(), "2".into(), "2".into()]);
    let ty = TypeSpec::List(Box::new(record(tensor.clone())));
    let scalar = Arc::new(Field::new("item", D::Int16, true));
    let matrix = Field::new("data", D::FixedSizeList(scalar, 4), false)
        .with_metadata([("tensorlane.type".into(), serde_json::to_string(&tensor).unwrap())].into());
    let entry = D::Struct(vec![matrix].into());
    let list = D::List(Arc::new(Field::new("item", entry, true)));
    let fields = Arc::new(Schema::new(vec![Field::new("items", list, false)]));
    for bad in ["null", "[1,2,3,4]", "[[1,2],[3,null]]"] {
        let json = format!(r#"{{"items":[null,{{"data":{bad}}}]}}"#);
        assert!(crate::json::decode_json_batch(fields.clone(), json.as_bytes()).is_err());
    }
    let bytes = br#"{"items":[null,{"data":[[1,2],[3,-4]]}]}"#;
    let (batch, _) = crate::json::decode_json_batch(fields.clone(), bytes)?;
    assert_eq!(batch, crate::json::decode_json_records(fields, bytes, 8)?);
    let list = batch.column(0);
    validate_values(&ty, list)?;
    let saved = decode_column(encode_column(list.clone()).await?).await?;
    validate_values(&ty, &saved)?;
    let records = saved.as_list::<i32>().values().as_struct();
    assert!(records.is_null(0) && records.is_valid(1));
    let value = records.column(0).as_fixed_size_list().value(1);
    assert_eq!(value.as_primitive::<arrow_array::types::Int16Type>().values().as_ref(), &[1, 2, 3, -4]);
    Ok(())
}

#[tokio::test]
async fn record_column_without_visible_members_preserves_empty_null_and_absent() -> Result<()> {
    for values in ["[]", "[null]", "null"] {
        let schema = vec![Logical::new(
            "items",
            TypeSpec::Nullable(Box::new(TypeSpec::List(Box::new(record(TypeSpec::Int))))),
        )];
        let batch = crate::literal::decode_literal(&schema, &[vec![values.into()]])?;
        let list = batch.column(0);
        let saved = decode_column(encode_column(list.clone()).await?).await?;
        validate_batch(&schema, &RecordBatch::try_from_iter([("items", saved.clone())]).unwrap())?;
        let saved = saved.as_list::<i32>();
        assert_eq!(saved.is_null(0), values == "null");
        if values == "[null]" {
            assert_eq!(saved.values().len(), 1);
            assert!(saved.values().is_null(0));
        } else {
            assert_eq!(saved.value_length(0), 0);
        }
    }
    Ok(())
}
