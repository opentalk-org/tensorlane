use super::*;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Int32Array, Int64Array, UInt64Array, cast::AsArray};
use arrow_schema::DataType::*;

fn st(fields: &[(&str, DataType)]) -> DataType {
    Struct(fields.iter().map(|(n, t)| Field::new(*n, t.clone(), true)).collect())
}

#[test]
fn widening_rules() {
    let (a, ab) = (st(&[("a", Int64)]), st(&[("a", Int64), ("b", Utf8)]));
    let ok = [
        (Int32, Int64, Int64),
        (Int64, Float64, Float64),
        (Float64, Int64, Float64), // once widened, it stays float
        (Float32, Float64, Float64),
        (Null, a.clone(), a.clone()),
        (a.clone(), ab.clone(), ab),
        (st(&[("a", Int32)]), st(&[("a", Float64)]), st(&[("a", Float64)])),
        (
            List(Arc::new(Field::new("item", Int64, true))),
            List(Arc::new(Field::new("item", Float64, true))),
            List(Arc::new(Field::new("item", Float64, true))),
        ),
    ];
    for (a, b, want) in ok {
        assert_eq!(widen("x", &a, &b).unwrap(), want, "{a} + {b}");
    }
    let conflict = widen("x", &Utf8, &Int64).unwrap_err().to_string();
    assert!(conflict.contains("column x") && conflict.contains("Utf8"), "{conflict}");
    let nested = widen("x", &st(&[("a", Utf8)]), &a).unwrap_err().to_string();
    assert!(nested.contains("x.a"), "{nested}");

    // An empty map's values are Null: they widen to the other map's.
    let map = |v: DataType| {
        let entries = Fields::from(vec![Field::new("key", Utf8, false), Field::new("value", v, true)]);
        Map(Arc::new(Field::new("entries", Struct(entries), false)), false)
    };
    assert_eq!(widen("x", &map(Int64), &map(Null)).unwrap(), map(Int64));
    let maps = arrow_array::builder::MapBuilder::new(
        None,
        arrow_array::builder::StringBuilder::new(),
        arrow_array::builder::NullBuilder::new(),
    )
    .finish();
    assert_eq!(cast("x", &maps, &map(Int64)).unwrap().data_type(), &map(Int64));

    // Cells written as ints in one call and floats in another read as floats, in pick order.
    let (ints, floats) = (Int64Array::from(vec![1, 2]), arrow_array::Float64Array::from(vec![0.5]));
    let picked = interleave("x", &[&ints, &floats], &[(1, 0), (0, 1)], None).unwrap();
    assert_eq!(picked.as_primitive::<Float64Type>().values(), &[0.5, 2.0]);

    // A struct field added later reads null before it existed.
    let values = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
    let old = StructArray::from(vec![(Arc::new(Field::new("a", Int64, true)), values)]);
    let new = cast("x", &old, &st(&[("a", Float64), ("b", Utf8)])).unwrap();
    assert_eq!(new.as_struct().column(0).as_primitive::<Float64Type>().values(), &[1.0, 2.0]);
    assert_eq!(new.as_struct().column(1).null_count(), 2);

    // Ints widen to Int64; one that does not fit fails, naming the column.
    let seven = cast("x", &Int32Array::from(vec![7]), &Int64).unwrap();
    assert_eq!(seven.as_primitive::<Int64Type>().values(), &[7]);
    let big = cast("x", &UInt64Array::from(vec![u64::MAX]), &Int64).unwrap_err().to_string();
    assert!(big.contains("column x") && big.contains("UInt64"), "{big}");
}

#[test]
fn a_type_name_parses_back_without_field_metadata() {
    let tag = std::collections::HashMap::from([("fg".to_owned(), "record:m:Point".to_owned())]);
    let point = Field::new("corner", st(&[("x", Int64)]), true).with_metadata(tag);
    let t = List(Arc::new(Field::new("item", Struct(vec![point].into()), true)));
    assert_eq!(
        type_name(&t).parse::<DataType>().unwrap(),
        List(Arc::new(Field::new("item", st(&[("corner", st(&[("x", Int64)]))]), true)))
    );
}

#[test]
fn an_empty_record_column_casts_to_its_type_keeping_its_length() {
    let empty = arrow_array::StructArray::new_empty_fields(3, None);
    let to = DataType::Struct(Fields::empty());
    let out = cast("d", &empty, &to).unwrap();
    assert_eq!((out.len(), out.data_type()), (3, &to));
}
