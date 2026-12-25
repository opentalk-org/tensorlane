use rs_worker::{Blob, Record, Tensor, Timestamp, f16};

#[test]
fn shaped_tensors_validate_the_full_extent_without_copying_values() {
    let values = [0x8000, 0x3c00, 0x7d01, 0xc100].map(f16::from_bits).to_vec();
    let ptr = values.as_ptr();
    let tensor = Tensor::new(vec![2, 2], values).unwrap();
    assert_eq!(tensor.shape(), [2, 2]);
    assert_eq!(tensor.values()[1].to_bits(), 0x3c00);
    let restored = tensor.into_values();
    assert_eq!(restored.as_ptr(), ptr);
    for dims in [vec![0], vec![usize::MAX, 2], vec![2, 1]] {
        assert!(Tensor::new(dims, vec![1.0]).is_err());
    }
    assert!(Tensor::new(vec![0], Vec::<f32>::new()).is_err());
    assert!(Timestamp(-1) < Timestamp(0));
}

#[derive(Record)]
struct Entry {
    z: Option<Vec<Option<i64>>>,
    r#gen: String,
    weights: Vec<f16>,
    a: Blob,
}

#[derive(Record)]
struct Group {
    entries: Vec<Entry>,
}

#[test]
fn raw_names_and_owned_values_keep_their_declared_order() {
    assert_eq!(Entry::FIELD_NAMES, ["z", "gen", "weights", "a"]);
    assert_eq!(Group::FIELD_NAMES, ["entries"]);
    let name = String::from("amplitude");
    let ptr = name.as_ptr();
    let weights = [0x8000, 0x7d01, 0x3c00].map(f16::from_bits).to_vec();
    let input = Entry::from_fields((Some(vec![None, Some(4)]), name, weights, Blob::from(vec![1, 2, 3])));
    let (mut entries,) = Group::from_fields((vec![input],)).into_fields();
    let (values, label, numbers, file) = entries.remove(0).into_fields();
    assert_eq!(values, Some(vec![None, Some(4)]));
    assert_eq!(label.as_ptr(), ptr);
    assert_eq!(label, "amplitude");
    assert_eq!(numbers.into_iter().map(f16::to_bits).collect::<Vec<_>>(), [0x8000, 0x7d01, 0x3c00]);
    assert_eq!(file.len(), 3);
    assert_eq!(file.read_range(1..3).unwrap().as_ref(), [2, 3]);
}

#[test]
fn byte_ranges_are_checked_before_slicing_and_do_not_copy() {
    let source = b"private input".to_vec();
    let address = source.as_ptr();
    let file = Blob::from(source);
    assert_eq!(file.read_range(0..7).unwrap().as_ptr(), address);
    assert_eq!(file.clone().read_range(8..13).unwrap().as_ref(), b"input");
    assert!(file.read_range(file.len()..file.len()).unwrap().is_empty());
    assert!(file.read_range(0..u64::MAX).is_err());
    assert!(file.read_range(file.len()..0).is_err());
    assert!(!format!("{file:?}").contains("private"));
    assert!(Blob::from(Vec::new()).is_empty());
}

#[test]
#[cfg(target_os = "linux")]
fn generated_struct_elements_read_only_present_fields_and_charge_owned_bytes() {
    use arrow_array::{ArrayRef, Int64Array, StringArray, StructArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field};
    use rs_worker::Value;
    use std::sync::Arc;

    #[derive(Record, Debug, PartialEq)]
    struct Item {
        z: String,
        a: Option<i64>,
    }

    let fields = vec![Field::new("z", DataType::Utf8, false), Field::new("a", DataType::Int64, true)];
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("excluded"), None, Some("ok"), Some("alpha")])),
        Arc::new(Int64Array::from(vec![Some(4), Some(-1), None, Some(7)])),
    ];
    let mask = NullBuffer::from(vec![true, false, true, true]);
    let data = StructArray::new(fields.into(), arrays, Some(mask)).slice(1, 3);
    assert!(Item::read(&data, 0).is_err());
    let rows = Option::<Item>::read_range(&data, 0..3).unwrap();
    assert_eq!(
        rows,
        [None, Some(Item { z: "ok".into(), a: None }), Some(Item { z: "alpha".into(), a: Some(7) })]
    );
    assert_eq!(rows[0].heap_bytes(), 0);
    assert_eq!(rows[2].heap_bytes(), rows[2].as_ref().unwrap().z.capacity());
}
