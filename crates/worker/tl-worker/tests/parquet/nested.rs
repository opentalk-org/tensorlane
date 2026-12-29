//! Records in records, and what null ones hide.
use std::sync::Arc;

use arrow_array::builder::{Float32Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Float32Type;
use arrow_array::{Array, ArrayRef, BinaryArray, Int64Array, StructArray};
use arrow_schema::Field as ArrowField;
use tl_graph::{Field, TypeSpec};

use crate::rig::*;

fn record(name: &str, fields: Vec<Field>) -> TypeSpec {
    TypeSpec::Record(name.into(), fields)
}

/// Three records with one field, of which the second is null. The file has the field as `optional` or not.
fn outer(name: &str, field: ArrayRef, optional: bool) -> StructArray {
    let fields = vec![ArrowField::new(name, field.data_type().clone(), optional)];
    StructArray::try_new(fields.into(), vec![field], Some(vec![true, false, true].into())).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_null_record_hides_the_records_in_it() {
    let x: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
    let schema = |inner| {
        let outer = record("Outer", vec![Field::new("inner", inner)]);
        vec![Field::new("outer", nullable(outer))]
    };
    let inner = || record("Inner", vec![Field::new("x", TypeSpec::Int)]);
    // A record that the file requires has no nulls of its own, although the one around it is null.
    for inner_is_null in [false, true] {
        let nulls = inner_is_null.then(|| vec![true, false, true].into());
        let fields = vec![ArrowField::new("x", x.data_type().clone(), true)];
        let records = StructArray::try_new(fields.into(), vec![x.clone()], nulls).unwrap();
        let data = rows(vec![("outer", Arc::new(outer("inner", Arc::new(records), inner_is_null)))], 100);
        let page = read(&data, schema(inner())).await.unwrap();
        let outer = page.column(0).as_struct();
        assert_eq!((outer.null_count(), outer.is_null(1)), (1, true));
        assert_eq!(numbers(outer.column(0).as_struct().column(0)), [Some(1), None, Some(3)]);
    }
    // A null that no record hides is still refused.
    let fields = vec![ArrowField::new("x", x.data_type().clone(), true)];
    let records: ArrayRef = Arc::new(StructArray::try_new(fields.into(), vec![x], None).unwrap());
    let visible = StructArray::try_from(vec![("inner", records)]).unwrap();
    let error = refusal(&rows(vec![("outer", Arc::new(visible))], 100), schema(inner())).await;
    assert!(error.contains("field inner") && error.contains("nulls"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_null_record_hides_a_tensor_without_values() {
    let schema = || {
        let outer = record("Outer", vec![Field::new("vec", tensor(&["f32", "3"]))]);
        vec![Field::new("outer", nullable(outer))]
    };
    for optional in [false, true] {
        let mut lists = ListBuilder::new(Float32Builder::new());
        lists.append_value([1.0, 2.0, 3.0].map(Some));
        lists.append_value([]);
        lists.append_value([4.0, 5.0, 6.0].map(Some));
        let data = rows(vec![("outer", Arc::new(outer("vec", Arc::new(lists.finish()), optional)))], 100);
        let page = read(&data, schema()).await.unwrap();
        let outer = page.column(0).as_struct();
        assert_eq!((outer.null_count(), outer.is_null(1)), (1, true));
        let vectors = outer.column(0).as_fixed_size_list();
        for (row, vector) in [(0, [1.0, 2.0, 3.0]), (2, [4.0, 5.0, 6.0])] {
            assert_eq!(vectors.value(row).as_primitive::<Float32Type>().values(), &vector);
        }
    }
    let mut lists = ListBuilder::new(Float32Builder::new());
    lists.append_value([]);
    let visible = StructArray::try_from(vec![("vec", Arc::new(lists.finish()) as ArrayRef)]).unwrap();
    let error = refusal(&rows(vec![("outer", Arc::new(visible))], 100), schema()).await;
    assert!(error.contains("0 values"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn blobs_in_records_are_stored_unless_the_record_is_null() {
    let clips: ArrayRef = Arc::new(BinaryArray::from_vec(vec![b"one", b"", b"two"]));
    let data = rows(vec![("outer", Arc::new(outer("clip", clips, false)))], 100);
    let schema =
        vec![Field::new("outer", nullable(record("Outer", vec![Field::new("clip", TypeSpec::Blob)])))];
    let Read { pages, report, .. } = read_with(&data, schema, 0, None).await.unwrap();
    let outer = pages[0].column(0).as_struct();
    let clips = outer.column(0).as_fixed_size_binary();
    assert_eq!((outer.is_null(1), report.blobs.len()), (true, 2));
    assert_eq!(&clips.value(0)[..32], tl_core::raw_hash(b"one"));
    assert_eq!(&clips.value(2)[..32], tl_core::raw_hash(b"two"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_field_that_a_record_has_twice_is_ambiguous() {
    let x = || Arc::new(Int64Array::from(vec![1])) as ArrayRef;
    let fields = ["x", "x", "y"].map(|name| ArrowField::new(name, x().data_type().clone(), true));
    let place = StructArray::try_new(fields.to_vec().into(), vec![x(), x(), x()], None).unwrap();
    let data = rows(vec![("place", Arc::new(place))], 100);
    let schema =
        |field: &str| vec![Field::new("place", record("Place", vec![Field::new(field, TypeSpec::Int)]))];
    let error = refusal(&data, schema("x")).await;
    assert!(error.contains("several fields x"), "{error}");
    assert_eq!(numbers(read(&data, schema("y")).await.unwrap().column(0).as_struct().column(0)), [Some(1)]);
}
