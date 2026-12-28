use super::*;
use arrow_array::{Array, cast::AsArray};

fn schema() -> SchemaRef {
    let entry = D::Struct(
        vec![
            Field::new("id", D::Int64, false),
            Field::new("text", D::Utf8, true),
            Field::new("body", D::FixedSizeBinary(52), true),
        ]
        .into(),
    );
    let list = D::List(Arc::new(Field::new("item", entry, true)));
    inline_schema(Arc::new(Schema::new(vec![Field::new("entries", list, true)])))
}

#[test]
fn nullable_entries_distinguish_absent_records_and_children() {
    let bytes = br#"{"entries":[{"text":"first","id":9},null,{"id":7,"body":"eA=="}]}
{"entries":[]}
{"entries":null}"#;
    let (batch, _) = decode_json_batch(schema(), bytes).unwrap();
    assert_eq!(batch, decode_json_records(schema(), bytes, 42).unwrap());
    let entries = batch.column(0).as_list::<i32>();
    assert_eq!(entries.value_offsets(), &[0, 3, 3, 3]);
    assert!(entries.is_valid(1) && entries.is_null(2));
    let entry = entries.values().as_struct();
    assert!(entry.is_null(1));
    let ids = entry.column(0).as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!((ids.value(0), ids.value(2)), (9, 7));
    assert!(entry.column(1).is_null(2));
    assert_eq!(entry.column(2).as_binary::<i32>().value(2), b"x");
}

#[test]
fn record_checks_apply_only_to_present_entries() {
    for bad in [
        r#"{"id":7,"\u0069d":8}"#,
        r#"{"id":7,"unknown":0}"#,
        r#"{"text":"alone"}"#,
        r#"{"id":null}"#,
        r#"{"id":"7"}"#,
        "[1]",
        "1",
    ] {
        let bytes = format!(r#"{{"entries":[null,{{"id":5}},{bad}]}}"#);
        assert!(decode_json_batch(schema(), bytes.as_bytes()).is_err(), "{bad}");
        let err = decode_json_records(schema(), bytes.as_bytes(), 44).unwrap_err();
        assert!(err.to_string().contains("JSON row 45"), "{bad} {err}");
    }
    assert!(decode_json_batch(schema(), b"{}").is_err());
    assert!(decode_json_records(schema(), b"{}", 0).unwrap().column(0).is_null(0));
}

#[test]
fn nullable_tensor_lists_charge_each_hidden_element() {
    let item = Field::new("item", D::Int32, false);
    let data = D::FixedSizeList(Arc::new(item.clone()), 2);
    let tensor = Field::new("item", data, true);
    let field = Field::new("tiles", D::List(Arc::new(tensor)), true);
    let budget = std::cell::Cell::new(8);
    let shape = Shape::Tensor { axes: vec![2], element: item, padding_left: &budget };
    let mut builder = make_builder(field.data_type(), 0);
    let mut input = serde_json::Deserializer::from_str("[null, null]");
    let error = Cell(&field, builder.as_mut(), Some(&shape), false).deserialize(&mut input).unwrap_err();
    assert!(error.to_string().contains("padding exceeds block budget"));
    assert_eq!(budget.get(), 0);
}

#[test]
fn sparse_and_absent_records_share_hidden_child_budget() {
    let children = ["a", "b"].map(|name| Field::new(name, D::Int64, true));
    let entry = D::Struct(children.into_iter().collect());
    let list = D::List(Arc::new(Field::new("item", entry, true)));
    let fields = Schema::new(vec![Field::new("items", list, false)]);
    for values in ["[null,{}]", "[{},null]", "[{},{}]", "[null,null]"] {
        let budget = std::cell::Cell::new(24);
        let schema = Record::new(fields.fields(), &budget).unwrap();
        let field = fields.field(0);
        let mut builder = make_builder(field.data_type(), 0);
        let mut input = serde_json::Deserializer::from_str(values);
        let cell = Cell(field, builder.as_mut(), schema.shapes[0].as_deref(), false);
        let err = cell.deserialize(&mut input).unwrap_err();
        assert!(err.to_string().contains("padding exceeds block budget"), "{values} {err}");
        let list = builder.as_any().downcast_ref::<List>().unwrap();
        assert_eq!((list.len(), list.values_ref().len()), (0, 1));
    }
}

#[test]
fn only_edits_take_text_and_only_for_numbers_json_loses() {
    let list = Arc::new(Field::new("item", D::Int64, false));
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", D::Int64, false),
        Field::new("f", D::Float64, false),
        Field::new("l", D::List(list), false),
    ]));
    let row = |i: &str, f: &str, l: &str| format!("{{\"i\":{i},\"f\":{f},\"l\":[{l}]}}");
    let large = "\"9007199254740992\"";
    let good = row("\"-9223372036854775808\"", "\"NaN\"", large);
    let (batch, _) = decode_json_batch(schema.clone(), good.as_bytes()).unwrap();
    assert_eq!(batch.column(0).as_primitive::<arrow_array::types::Int64Type>().value(0), i64::MIN);
    assert!(batch.column(1).as_primitive::<arrow_array::types::Float64Type>().value(0).is_nan());
    for bad in [
        row("\"5\"", "0.5", "1"),
        row("\"9007199254740991\"", "0.5", "1"),
        row("\"+9007199254740992\"", "0.5", "1"),
        row("\"09007199254740992\"", "0.5", "1"),
        row("\"9223372036854775808\"", "0.5", "1"),
        row("\"NaN\"", "0.5", "1"),
        row("1", "\"0.5\"", "1"),
        row("1", "\"nan\"", "1"),
    ] {
        assert!(decode_json_batch(schema.clone(), bad.as_bytes()).is_err(), "{bad}");
    }
    assert!(decode_json_records(schema, good.as_bytes(), 0).is_err(), "a file quotes no numbers");
}
