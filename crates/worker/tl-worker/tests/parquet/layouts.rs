//! How the types of a file become declared ones.
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Float16Type, Float32Type, Float64Type, Int32Type, Int64Type,
    TimestampMicrosecondType, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray, Float16Array,
    Float32Array, Int32Array, Int64Array, LargeListArray, LargeStringArray, ListArray, StringArray,
    StructArray, TimestampMillisecondArray, TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field as ArrowField};
use tl_core::Error;
use tl_graph::{Field, TypeSpec};

use crate::rig::*;

#[tokio::test(flavor = "multi_thread")]
async fn values_of_other_widths_and_layouts_are_converted() {
    let words: DictionaryArray<Int32Type> = vec![Some("b"), None, Some("b")].into_iter().collect();
    let data = rows(
        vec![
            ("small", Arc::new(Int32Array::from(vec![Some(-1), None, Some(3)]))),
            ("large", Arc::new(UInt64Array::from(vec![1, 2, i64::MAX as u64]))),
            ("half", Arc::new(Float32Array::from(vec![0.5, -0.0, 1.5]))),
            ("whole", Arc::new(Int32Array::from(vec![1, 2, 3]))),
            ("word", Arc::new(words)),
            ("text", Arc::new(LargeStringArray::from(vec!["x", "", "ż"]))),
            ("plain", Arc::new(BinaryArray::from_vec(vec![b"x", b"", b"y"]))),
            ("raw", Arc::new(BinaryArray::from_vec(vec![b"\xff", b"", b"y"]))),
            ("at", Arc::new(TimestampNanosecondArray::from(vec![Some(7_000), None, Some(-1_000)]))),
        ],
        100,
    );
    let schema = vec![
        Field::new("small", nullable(TypeSpec::Int)),
        Field::new("large", TypeSpec::Int),
        Field::new("half", TypeSpec::Float),
        Field::new("whole", TypeSpec::Float),
        Field::new("word", nullable(TypeSpec::Str)),
        Field::new("text", TypeSpec::Str),
        Field::new("plain", TypeSpec::Str),
        Field::new("raw", TypeSpec::Bytes),
        Field::new("at", nullable(TypeSpec::Timestamp)),
    ];
    let page = read(&data, schema).await.unwrap();
    let floats = |i: usize| page.column(i).as_primitive::<Float64Type>().values().to_vec();
    let texts = |i: usize| page.column(i).as_string::<i32>().iter().collect::<Vec<_>>();
    assert_eq!(numbers(page.column(0)), [Some(-1), None, Some(3)]);
    assert_eq!(numbers(page.column(1)), [Some(1), Some(2), Some(i64::MAX)]);
    assert_eq!((floats(2), floats(3)), (vec![0.5, -0.0, 1.5], vec![1.0, 2.0, 3.0]));
    assert_eq!(texts(4), [Some("b"), None, Some("b")]);
    assert_eq!(texts(5), [Some("x"), Some(""), Some("ż")]);
    assert_eq!(texts(6), [Some("x"), Some(""), Some("y")]);
    assert_eq!(page.column(7).as_binary::<i32>().value(0), b"\xff");
    let at: Vec<_> = page.column(8).as_primitive::<TimestampMicrosecondType>().iter().collect();
    assert_eq!(at, [Some(7), None, Some(-1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_records_and_tensors_keep_their_nulls() {
    // Another name for list items, a wide list, and a record with a field that nobody declared.
    let mut tags =
        ListBuilder::new(Int64Builder::new()).with_field(ArrowField::new("element", DataType::Int64, true));
    tags.append_value([Some(1), None]);
    tags.append_null();
    tags.append_value([]);
    let spans = LargeListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(1), Some(2)]),
        Some(vec![Some(3), Some(4)]),
        Some(vec![Some(5), Some(6)]),
    ]);
    let vectors = [Some(vec![Some(0.5), Some(1.5)]), None, Some(vec![Some(2.5), Some(3.5)])];
    let ragged = ListArray::from_iter_primitive::<Float32Type, _, _>(vectors.clone());
    let dense = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(vectors, 2);
    let place = StructArray::try_new(
        vec![ArrowField::new("extra", DataType::Utf8, true), ArrowField::new("x", DataType::Int32, true)]
            .into(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
        ],
        Some(vec![true, false, true].into()),
    );
    let data = rows(
        vec![
            ("tags", Arc::new(tags.finish())),
            ("spans", Arc::new(spans)),
            ("ragged", Arc::new(ragged)),
            ("dense", Arc::new(dense)),
            ("place", Arc::new(place.unwrap())),
        ],
        100,
    );
    let point = vec![Field::new("x", TypeSpec::Int), Field::new("y", nullable(TypeSpec::Str))];
    let schema = vec![
        Field::new("tags", nullable(list(nullable(TypeSpec::Int)))),
        Field::new("spans", tensor(&["i64", "2"])),
        Field::new("ragged", nullable(tensor(&["f32", "2"]))),
        Field::new("dense", nullable(tensor(&["f32", "2"]))),
        Field::new("place", nullable(TypeSpec::Record("Point".into(), point))),
    ];
    let page = read(&data, schema).await.unwrap();
    let tags = page.column(0).as_list::<i32>();
    assert_eq!((tags.is_null(1), tags.value(2).len()), (true, 0));
    assert_eq!(numbers(&tags.value(0)), [Some(1), None]);
    let spans = page.column(1).as_fixed_size_list();
    assert_eq!(spans.values().as_primitive::<Int64Type>().values(), &[1, 2, 3, 4, 5, 6]);
    for column in [2, 3] {
        let vectors = page.column(column).as_fixed_size_list();
        assert_eq!((vectors.null_count(), vectors.is_null(1)), (1, true));
        assert_eq!(vectors.value(2).as_primitive::<Float32Type>().values(), &[2.5, 3.5]);
    }
    let place = page.column(4).as_struct();
    assert_eq!((place.num_columns(), place.is_null(1), place.column(1).null_count()), (2, true, 3));
    assert_eq!(numbers(place.column(0))[2], Some(3));
}

#[tokio::test(flavor = "multi_thread")]
async fn half_floats_fixed_bytes_milliseconds_and_dynamic_tensors_are_read() {
    let half = <Float16Type as ArrowPrimitiveType>::Native::from_f32;
    let shape = ListArray::from_iter_primitive::<UInt64Type, _, _>([Some([Some(1), Some(2)])]);
    let values = ListArray::from_iter_primitive::<Float32Type, _, _>([Some([Some(0.5), Some(1.5)])]);
    let grid = [("shape", Arc::new(shape) as ArrayRef), ("values", Arc::new(values) as ArrayRef)];
    let data = rows(
        vec![
            ("half", Arc::new(Float16Array::from(vec![half(0.5)]))),
            ("id", Arc::new(FixedSizeBinaryArray::try_from_iter([b"\xff\x00"].into_iter()).unwrap())),
            ("at", Arc::new(TimestampMillisecondArray::from(vec![-2]))),
            ("grid", Arc::new(StructArray::try_from(grid.to_vec()).unwrap())),
        ],
        100,
    );
    let schema = vec![
        Field::new("half", TypeSpec::Float),
        Field::new("id", TypeSpec::Bytes),
        Field::new("at", TypeSpec::Timestamp),
        Field::new("grid", tensor(&["f32"])),
    ];
    let page = read(&data, schema).await.unwrap();
    assert_eq!(page.column(0).as_primitive::<Float64Type>().value(0), 0.5);
    assert_eq!(page.column(1).as_binary::<i32>().value(0), b"\xff\x00");
    assert_eq!(page.column(2).as_primitive::<TimestampMicrosecondType>().value(0), -2_000);
    let grid = page.column(3).as_struct();
    let part = |i: usize| grid.column(i).as_list::<i32>().value(0);
    assert_eq!(part(0).as_primitive::<UInt64Type>().values(), &[1, 2]);
    assert_eq!(part(1).as_primitive::<Float32Type>().values(), &[0.5, 1.5]);
}

#[tokio::test(flavor = "multi_thread")]
async fn columns_that_do_not_fit_are_refused_by_name() {
    let data = rows(
        vec![
            ("x", Arc::new(Int64Array::from(vec![Some(1), None]))),
            ("text", Arc::new(StringArray::from(vec!["a", "b"]))),
            ("big", Arc::new(UInt64Array::from(vec![1, u64::MAX]))),
            ("at", Arc::new(TimestampNanosecondArray::from(vec![1_000, 1_001]))),
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>([
                    Some(vec![Some(1.0)]),
                    Some(vec![Some(1.0), Some(2.0)]),
                ])),
            ),
        ],
        100,
    );
    let cases = [
        ("x", TypeSpec::Int, "nulls"),
        ("text", TypeSpec::Int, "Utf8"),
        ("x", nullable(TypeSpec::Str), "Int64"),
        ("big", TypeSpec::Int, "18446744073709551615"),
        ("big", TypeSpec::Float, "18446744073709551615"),
        ("at", TypeSpec::Timestamp, "microseconds"),
        ("list", tensor(&["f32", "1"]), "2 values"),
        ("list", tensor(&["f64", "2"]), "values"),
        ("absent", TypeSpec::Int, "x, text, big, at, list"),
    ];
    for (name, ty, reason) in cases {
        let error = refusal(&data, vec![Field::new(name, ty)]).await;
        assert!(error.contains(name) && error.contains(reason), "{error}");
    }
    // Types are compared even if no row has them, and a table needs at least one of its columns.
    let empty = rows(vec![("x", Arc::new(StringArray::from(Vec::<&str>::new())))], 100);
    let error = read(&empty, vec![Field::new("x", TypeSpec::Int)]).await.unwrap_err();
    assert!(matches!(error, Error::Schema(_)), "{error}");
    assert!(refusal(&empty, vec![Field::new("y", nullable(TypeSpec::Int))]).await.contains("none of"));
}
