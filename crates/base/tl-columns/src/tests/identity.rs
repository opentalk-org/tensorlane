//! `column_id` depends on the type and the visible values, nothing else.
use super::*;
use arrow_array::{
    BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray,
    Float32Array, Float64Array, Int32Array, Int64Array, LargeListArray, LargeStringArray, ListArray,
    NullArray, StringArray, StringViewArray, StructArray, TimestampMicrosecondArray, new_empty_array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_select::{concat::concat, take::take};

const ROWS: usize = 300;

fn mask(n: usize) -> Option<NullBuffer> {
    // Runs, single rows and whole valid bytes.
    Some(NullBuffer::from_iter((0..n).map(|i| i % 7 != 2 && !(60..75).contains(&i))))
}

// Lists of zero to three items. The last items belong to no list.
fn list(item: &dyn Array, nulls: Option<NullBuffer>) -> ArrayRef {
    let field = Arc::new(Field::new("item", item.data_type().clone(), true));
    let offsets = OffsetBuffer::from_lengths((0..ROWS).map(|i| i % 4));
    Arc::new(ListArray::new(field, offsets, concat(&[item, item]).unwrap(), nulls))
}

/// Every stored layout, with and without nulls. `fill` lands behind nulls only.
fn columns(fill: u8) -> Vec<ArrayRef> {
    let hidden = |nulls: &Option<NullBuffer>, i: usize| nulls.as_ref().is_some_and(|n| n.is_null(i));
    let mut all: Vec<ArrayRef> = vec![Arc::new(NullArray::new(ROWS))];
    for nulls in [None, mask(ROWS)] {
        let number = |i: usize| if hidden(&nulls, i) { fill as i64 } else { i as i64 * 31 };
        let text = |i: usize| {
            if hidden(&nulls, i) {
                "x".repeat(fill as usize % 9)
            } else {
                "ą".repeat(i % 5) + &i.to_string()
            }
        };
        let texts = || (0..ROWS).map(text).collect::<Vec<_>>();
        let offsets = OffsetBuffer::<i32>::from_lengths(texts().iter().map(String::len));
        let wide = OffsetBuffer::<i64>::from_lengths(texts().iter().map(String::len));
        let bytes = Buffer::from(texts().concat().into_bytes());
        let ints: ScalarBuffer<i64> = (0..ROWS).map(number).collect();
        let floats: ScalarBuffer<f64> = (0..ROWS).map(|i| number(i) as f64 / 3.0).collect();
        let flags = BooleanBuffer::from_iter((0..ROWS).map(|i| number(i) % 3 == 1));
        let fixed = Buffer::from_iter((0..ROWS * 3).map(|i| number(i / 3) as u8));
        let blobs = (0..ROWS).flat_map(|i| {
            if hidden(&nulls, i) { [fill; 52] } else { crate::blob_descriptor(&i.to_le_bytes()) }
        });
        let blobs = FixedSizeBinaryArray::new(52, Buffer::from_iter(blobs), nulls.clone());
        let elements: ArrayRef = Arc::new(Float32Array::from_iter_values(
            (0..ROWS * 4).map(|i| number(i / 4) as f32 + i as f32 % 4.0),
        ));
        let element = Arc::new(Field::new("item", D::Float32, false));
        let pairs: ArrayRef = Arc::new(FixedSizeListArray::new(element.clone(), 2, elements.clone(), None));
        let pair = Arc::new(Field::new("item", pairs.data_type().clone(), false));
        let children: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::new(ints.clone(), None)),
            Arc::new(StringArray::new(offsets.clone(), bytes.clone(), None)),
            Arc::new(Int64Array::new(ints.clone(), mask(ROWS).map(|n| NullBuffer::new(!n.inner())))),
        ];
        let names = children.iter().enumerate();
        let fields =
            names.map(|(i, c)| Field::new(i.to_string(), c.data_type().clone(), true)).collect::<Vec<_>>();
        let record: ArrayRef = Arc::new(StructArray::new(fields.into(), children, nulls.clone()));
        let strings: ArrayRef = Arc::new(StringArray::new(offsets.clone(), bytes.clone(), nulls.clone()));
        all.extend([
            Arc::new(Int64Array::new(ints.clone(), nulls.clone())) as ArrayRef,
            Arc::new(Float64Array::new(floats, nulls.clone())),
            Arc::new(BooleanArray::new(flags, nulls.clone())),
            Arc::new(TimestampMicrosecondArray::new(ints.clone(), nulls.clone()).with_timezone("UTC")),
            Arc::new(Decimal128Array::from_iter_values((0..ROWS).map(|i| i as i128 * 7))),
            Arc::new(FixedSizeBinaryArray::new(3, fixed, nulls.clone())),
            Arc::new(blobs.clone()),
            strings.clone(),
            Arc::new(LargeStringArray::new(wide, bytes.clone(), nulls.clone())),
            Arc::new(BinaryArray::new(offsets, bytes, nulls.clone())),
            Arc::new(FixedSizeListArray::new(element, 4, elements, nulls.clone())),
            Arc::new(FixedSizeListArray::new(pair, 2, pairs, nulls.clone())),
            list(&strings, None),
            list(&strings, mask(ROWS)),
            list(&blobs, nulls.clone()),
            list(&record, nulls.clone()),
            record,
            Arc::new(StringViewArray::from_iter(strings.as_string::<i32>().iter())),
            Arc::new(
                (0..ROWS)
                    .map(|i| (!hidden(&nulls, i)).then_some(["a", "b"][i % 2]))
                    .collect::<DictionaryArray<arrow_array::types::Int32Type>>(),
            ),
        ]);
    }
    all
}

#[test]
fn slices_hash_like_fresh_arrays() -> Result<()> {
    for array in columns(7) {
        for (start, len) in [(0, ROWS), (1, 299), (3, 64), (61, 13), (59, 130), (8, 1), (ROWS, 0)] {
            let slice = array.slice(start, len);
            let rows = arrow_array::UInt64Array::from_iter_values(start as u64..(start + len) as u64);
            let fresh = take(&array, &rows, None).map_err(failure)?;
            assert_eq!(column_id(&slice)?, column_id(&fresh)?, "{} [{start}; {len}]", array.data_type());
            // A slice of a slice, and rows with a neighbour in front of them.
            let padded = concat(&[&array.slice(5, 2), &fresh]).map_err(failure)?;
            assert_eq!(column_id(&padded.slice(2, len))?, column_id(&fresh)?, "{}", array.data_type());
        }
    }
    Ok(())
}

#[test]
fn bytes_behind_nulls_never_matter() -> Result<()> {
    for (a, b) in columns(0).iter().zip(columns(251)) {
        assert_eq!(column_id(a)?, column_id(&b)?, "{}", a.data_type());
        assert_eq!(column_id(&a.slice(3, 90))?, column_id(&b.slice(3, 90))?, "{}", a.data_type());
    }
    Ok(())
}

#[test]
fn absent_and_all_valid_masks_are_equal() -> Result<()> {
    let plain: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let valid = Int64Array::new(vec![1, 2, 3].into(), Some(BooleanBuffer::new_set(3).into()));
    assert_eq!(column_id(&plain)?, column_id(&(Arc::new(valid) as ArrayRef))?);
    let tail: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(1), Some(2), Some(3)]));
    assert_eq!(column_id(&plain)?, column_id(&tail.slice(1, 3))?);
    Ok(())
}

#[test]
fn nulls_hide_every_nested_child() -> Result<()> {
    let fields = |item: &ArrayRef| Arc::new(Field::new("item", item.data_type().clone(), true));
    let nested = |x: i64, spare: usize, valid: bool| -> Result<Vec<ArrayRef>> {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), valid.then_some(x), Some(3)]));
        let nulls = Some(NullBuffer::from(vec![true, false, true]));
        let record = StructArray::new(vec![fields(&ints)].into(), vec![ints.clone()], nulls.clone());
        let tensor = FixedSizeListArray::new(fields(&ints), 1, ints, nulls.clone());
        let many: ArrayRef = Arc::new(Int64Array::from([vec![1], vec![x; spare], vec![3]].concat()));
        let lengths = OffsetBuffer::from_lengths([1, spare, 1]);
        let wide = OffsetBuffer::from_lengths([1, spare, 1]);
        let list = ListArray::new(fields(&many), lengths, many.clone(), nulls.clone());
        let large = LargeListArray::new(fields(&many), wide, many, nulls);
        Ok(vec![Arc::new(record), Arc::new(tensor), Arc::new(list), Arc::new(large)])
    };
    for (a, b) in nested(5, 0, true)?.iter().zip(nested(-9, 3, false)?) {
        assert_eq!(column_id(a)?, column_id(&b)?, "{}", a.data_type());
    }
    Ok(())
}

#[test]
fn different_values_and_types_differ() -> Result<()> {
    let float = |v: f64| Arc::new(Float64Array::from(vec![v])) as ArrayRef;
    let nan = |bits| float(f64::from_bits(bits));
    let tensor = |v: f32| -> ArrayRef {
        let item = Arc::new(Field::new("item", D::Float32, false));
        Arc::new(FixedSizeListArray::new(item, 1, Arc::new(Float32Array::from(vec![v])), None))
    };
    let instant = |zone: Option<&str>| -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(vec![5]).with_timezone_opt(zone))
    };
    let text = |v: &[Option<&str>]| Arc::new(StringArray::from(v.to_vec())) as ArrayRef;
    let ints = |v: Vec<Option<i64>>| Arc::new(Int64Array::from(v)) as ArrayRef;
    let lists = |lengths: &[usize], nulls: Option<Vec<bool>>| -> ArrayRef {
        let item = Arc::new(Field::new("item", D::Int32, true));
        let values = Arc::new(Int32Array::from(vec![1, 2]));
        Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths(lengths.to_vec()),
            values,
            nulls.map(Into::into),
        ))
    };
    let distinct = vec![
        float(0.0),
        float(-0.0),
        nan(0x7ff8_0000_0000_0000),
        nan(0x7ff8_0000_0000_0001),
        nan(0xfff8_0000_0000_0000),
        tensor(0.0),
        tensor(-0.0),
        instant(None),
        instant(Some("UTC")),
        instant(Some("+00:00")),
        ints(vec![Some(5)]),
        ints(vec![]),
        ints(vec![None]),
        ints(vec![Some(0)]),
        ints(vec![None, None]),
        ints(vec![None, Some(0)]),
        ints(vec![Some(0), None]),
        text(&[Some("ab"), Some("c")]),
        text(&[Some("a"), Some("bc")]),
        text(&[Some("abc")]),
        text(&[Some("abc"), Some("")]),
        text(&[Some("abc"), None]),
        text(&[None, Some("abc")]),
        lists(&[1, 1], None),
        lists(&[2, 0], None),
        lists(&[0, 2], None),
        lists(&[2, 0], Some(vec![true, false])),
        lists(&[2], None),
        new_empty_array(&D::Utf8),
        new_empty_array(&D::Binary),
    ];
    let ids = distinct.iter().map(column_id).collect::<Result<Vec<_>>>()?;
    for (i, id) in ids.iter().enumerate() {
        assert!(!ids[..i].contains(id), "{i}: {:?}", distinct[i]);
        assert_eq!(id, &column_id(&distinct[i])?);
    }
    Ok(())
}

#[test]
fn keys_ignore_zero_signs_and_zones() -> Result<()> {
    let floats = |v: Vec<f64>| hash_rows(&[Arc::new(Float64Array::from(v)) as ArrayRef]);
    assert_eq!(floats(vec![0.0, 1.5])?, floats(vec![-0.0, 1.5])?);
    assert!(floats(vec![f64::NAN]).is_err() && floats(vec![f64::INFINITY]).is_err());
    assert!(hash_rows(&[Arc::new(Int64Array::from(vec![None]))]).is_err());
    let instants = TimestampMicrosecondArray::from(vec![5, 6]);
    let zoned: ArrayRef = Arc::new(instants.clone().with_timezone("UTC"));
    assert_eq!(hash_rows(&[zoned])?, hash_rows(&[Arc::new(instants)])?);
    Ok(())
}

// A layout without direct support must not leak location hints.
#[test]
fn descriptors_in_unsupported_layouts_are_rejected() {
    let blobs = FixedSizeBinaryArray::try_from_iter([crate::blob_descriptor(b"x")].into_iter()).unwrap();
    let array: ArrayRef = Arc::new(DictionaryArray::new(Int32Array::from(vec![0]), Arc::new(blobs)));
    assert!(column_id(&array).is_err());
}

#[test]
fn nested_field_metadata_order_is_deterministic() -> Result<()> {
    let make = |pairs: &[(&str, &str)]| -> ArrayRef {
        let meta: HashMap<String, String> =
            pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        let child = Arc::new(Field::new("x", D::Int64, false).with_metadata(meta));
        Arc::new(StructArray::from(vec![(child, Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]))
    };
    let a = make(&[("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")]);
    let b = make(&[("d", "4"), ("c", "3"), ("b", "2"), ("a", "1")]);
    assert_eq!(column_id(&a)?, column_id(&b)?);
    Ok(())
}

#[test]
fn blob_list_respects_child_field_attributes() -> Result<()> {
    let blobs: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([crate::blob_descriptor(b"x")].into_iter()).unwrap());
    let make = |name: &str, nullable: bool| -> ArrayRef {
        let item = Arc::new(Field::new(name, D::FixedSizeBinary(52), nullable));
        Arc::new(ListArray::new(item, OffsetBuffer::from_lengths([1]), blobs.clone(), None))
    };
    let a = column_id(&make("item", false))?;
    let b = column_id(&make("item", true))?;
    let c = column_id(&make("other", false))?;
    assert!(a != b && a != c && b != c);
    Ok(())
}
