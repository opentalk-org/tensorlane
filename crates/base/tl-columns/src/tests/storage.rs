//! Stored columns come back with equal values, types and identities.
use super::*;
use arrow_array::{
    BinaryArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int8Array, Int64Array, ListArray, StringArray, StructArray, TimestampMicrosecondArray,
    make_array, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use lance_encoding::decoder::PageEncoding;
use lance_file::versions::v2_0;

async fn check(array: ArrayRef) -> Result<Bytes> {
    let bytes = encode_column(array.clone()).await?;
    let encoded = EncodedBatch::try_from_self_described_lance(bytes.clone()).map_err(failure)?;
    assert!(encoded.page_table.iter().all(|column| column.is_structural()));
    let saved = decode_column(bytes.clone()).await?;
    assert_eq!(saved.data_type(), array.data_type());
    assert_eq!(&saved, &array, "{}", array.data_type());
    assert_eq!(column_id(&saved)?, column_id(&array)?, "{}", array.data_type());
    Ok(bytes)
}

fn nested(values: ArrayRef, width: i32, nulls: Option<NullBuffer>) -> ArrayRef {
    let nullable = values.null_count() > 0;
    let item = Arc::new(Field::new("item", values.data_type().clone(), nullable));
    Arc::new(FixedSizeListArray::new(item, width, values, nulls))
}

fn lists(values: ArrayRef, nulls: Option<NullBuffer>) -> ArrayRef {
    let item = Arc::new(Field::new("item", values.data_type().clone(), values.is_nullable()));
    let rows = values.len() / 2;
    let lengths = (0..rows).map(|i| if nulls.as_ref().is_some_and(|n| n.is_null(i)) { 0 } else { 1 + i % 2 });
    let offsets = OffsetBuffer::from_lengths(lengths);
    Arc::new(ListArray::new(item, offsets, values, nulls))
}

fn columns(rows: usize) -> Vec<ArrayRef> {
    let every = |n: usize| move |i: usize| i % n != 1;
    let some = |i: usize| every(5)(i).then_some(i);
    let mask = |n: usize| Some(NullBuffer::from_iter((0..n).map(every(5))));
    let text: ArrayRef =
        Arc::new(StringArray::from_iter((0..rows).map(|i| some(i).map(|i| "ż".repeat(i % 40)))));
    let ints: ArrayRef = Arc::new(Int64Array::from_iter((0..rows).map(|i| some(i).map(|i| i as i64 - 9))));
    let blobs: ArrayRef = {
        let values = (0..rows).map(|i| some(i).map(|i| crate::blob_descriptor(&i.to_le_bytes())));
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 52).unwrap())
    };
    let floats = |n: usize| Arc::new(Float32Array::from_iter_values((0..n).map(|i| -(i as f32)))) as ArrayRef;
    let halves = Float16Array::from_iter_values((0..rows * 6).map(|i| half(i as u16)));
    let fields = [("text", &text), ("n", &ints), ("blob", &blobs)];
    let fields = fields.map(|(name, a)| Field::new(name, a.data_type().clone(), true));
    let record: ArrayRef = Arc::new(StructArray::new(
        fields.to_vec().into(),
        vec![text.clone(), ints.clone(), blobs.clone()],
        mask(rows),
    ));
    vec![
        ints.clone(),
        Arc::new(Int64Array::from_iter_values(0..rows as i64)),
        Arc::new(Float64Array::from_iter(
            (0..rows).map(|i| some(i).map(|i| if i % 2 == 0 { -0.0 } else { 0.5 })),
        )),
        Arc::new(BooleanArray::from_iter((0..rows).map(|i| some(i).map(|i| i % 3 == 0)))),
        text.clone(),
        Arc::new(BinaryArray::from_iter((0..rows).map(|i| some(i).map(|i| vec![i as u8; i % 700])))),
        Arc::new(TimestampMicrosecondArray::from_iter((0..rows).map(|i| some(i).map(|i| i as i64)))),
        Arc::new(TimestampMicrosecondArray::from_iter_values(0..rows as i64).with_timezone("+00:00")),
        blobs.clone(),
        lists(text, None),
        lists(ints, mask(rows / 2)),
        lists(blobs, mask(rows / 2)),
        lists(record.clone(), mask(rows / 2)),
        lists(nested(floats(rows * 3), 3, None), mask(rows / 2)),
        record,
        nested(floats(rows * 3), 3, None),
        nested(floats(rows * 3), 3, mask(rows)),
        nested(floats(rows * 200), 200, mask(rows)),
        nested(nested(Arc::new(halves), 3, None), 2, None),
        nested(Arc::new(Float64Array::from_iter_values((0..rows * 2).map(|i| i as f64))), 2, None),
        nested(Arc::new(Int8Array::from_iter_values((0..rows * 5).map(|i| i as i8))), 5, None),
        nested(Arc::new(BooleanArray::from_iter((0..rows * 9).map(|i| Some(i % 2 == 0)))), 9, None),
        nested(
            Arc::new(Int64Array::from_iter((0..rows * 2).map(|i| every(4)(i).then_some(i as i64)))),
            2,
            None,
        ),
    ]
}

fn half(bits: u16) -> <arrow_array::types::Float16Type as arrow_array::ArrowPrimitiveType>::Native {
    <arrow_array::types::Float16Type as arrow_array::ArrowPrimitiveType>::Native::from_bits(bits & 0x7bff)
}

#[tokio::test]
async fn every_stored_type_round_trips() -> Result<()> {
    for array in columns(3000) {
        check(array.clone()).await?;
        check(array.slice(7, 1100)).await?;
        check(array.slice(7, 1)).await?;
        check(new_empty_array(array.data_type())).await?;
        if array.is_nullable() {
            check(new_null_array(array.data_type(), 3)).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn columns_written_as_v2_0_still_decode() -> Result<()> {
    for array in columns(3000) {
        // Lance 2.0 could not store null records.
        if matches!(array.data_type(), D::Struct(_)) || format!("{:?}", array.data_type()).contains("Struct")
        {
            continue;
        }
        let mut flags = String::new();
        nullability(array.data_type(), &mut flags);
        let field = Field::new("v", array.data_type().clone(), true)
            .with_metadata([(NULLABILITY.to_owned(), flags)].into());
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array.clone()]).unwrap();
        let schema = Arc::new(LanceSchema::try_from(batch.schema().as_ref()).unwrap());
        let strategy = v2_0::encoding_strategy();
        let options = EncodingOptions::default();
        let encoded = encode_batch(&batch, schema, strategy.as_ref(), &options).await.unwrap();
        let saved = decode_column(v2_0::encode_self_described_batch(&encoded).unwrap()).await?;
        assert_eq!(column_id(&saved)?, column_id(&array)?, "{}", array.data_type());
    }
    Ok(())
}

// Where the values of a tensor of any rank start.
fn values(array: &ArrayRef) -> *const u8 {
    let mut values = array;
    while let Some(list) = values.as_fixed_size_list_opt() {
        values = list.values();
    }
    values.to_data().buffers()[0].as_ptr()
}

// Repeated values would shrink under any compression or dictionary.
#[tokio::test]
async fn dense_float_tensors_stay_raw_and_are_borrowed_from_the_file() -> Result<()> {
    let zeros = |ty: &D, n: usize| {
        make_array(new_null_array(ty, n).to_data().into_builder().nulls(None).build().unwrap())
    };
    for ty in [D::Float16, D::Float32, D::Float64] {
        for shape in [vec![2], vec![768], vec![4, 3], vec![2, 3, 64]] {
            let items = shape.iter().product::<i32>() as usize * 1000;
            let mut array = zeros(&ty, items);
            for width in shape.iter().rev() {
                array = nested(array, *width, None);
            }
            let raw = items * ty.primitive_width().unwrap();
            let array = array.slice(100, 900);
            let bytes = check(array.clone()).await?;
            assert!(
                (raw / 10 * 9..raw / 10 * 9 + 2048).contains(&bytes.len()),
                "{ty} {shape:?} {}",
                bytes.len()
            );
            let saved = decode_column(bytes.clone()).await?;
            assert!(bytes.as_ptr_range().contains(&values(&saved)), "{ty} {shape:?} was copied");
            // An unaligned file cannot be borrowed and still decodes.
            let mut shifted = vec![0; bytes.len() + 1];
            shifted[1..].copy_from_slice(&bytes);
            assert_eq!(&decode_column(Bytes::from(shifted).slice(1..)).await?, &array);
        }
    }
    Ok(())
}

#[tokio::test]
async fn null_tensors_stay_uncompressed() -> Result<()> {
    let array = nested(Arc::new(Float32Array::from(vec![0.0; 1000 * 768])), 768, None);
    let nulls = Some(NullBuffer::from_iter((0..1000).map(|i| i % 10 != 0)));
    let D::FixedSizeList(item, width) = array.data_type() else { unreachable!() };
    let values = array.as_fixed_size_list().values().clone();
    let bytes = check(Arc::new(FixedSizeListArray::new(item.clone(), *width, values, nulls))).await?;
    let encoded = EncodedBatch::try_from_self_described_lance(bytes.clone()).map_err(failure)?;
    assert!(matches!(encoded.page_table[0].page_infos[0].encoding, PageEncoding::Structural(_)));
    assert!(bytes.len() >= 900 * 768 * 4, "{}", bytes.len());
    Ok(())
}

#[tokio::test]
async fn truncated_tensor_files_fail() -> Result<()> {
    let array = nested(Arc::new(Float32Array::from(vec![1.0; 64])), 8, None);
    let bytes = encode_column(array).await?;
    for cut in [1, 40, 200] {
        assert!(decode_column(bytes.slice(cut..)).await.is_err(), "{cut}");
        assert!(decode_column(bytes.slice(..bytes.len() - cut)).await.is_err(), "{cut}");
    }
    Ok(())
}

// Lance 2.1 refuses null elements of a non-null child once it has split off
// the null rows that hide them.
#[tokio::test]
async fn null_tensors_may_hide_null_elements() -> Result<()> {
    for shape in [vec!["f32".into(), "3".into()], vec!["i64".into(), "2".into(), "200".into()]] {
        let ty = tensor_type(&shape)?;
        let D::FixedSizeList(item, width) = &ty else { unreachable!() };
        let empty = new_null_array(&ty, 4);
        check(empty.clone()).await?;
        check(lists(empty, None)).await?;
        let nulls = NullBuffer::from(vec![true, false]);
        let elements = nulls.expand(*width as usize);
        let values = new_null_array(item.data_type(), elements.len()).to_data().into_builder();
        let values = make_array(values.nulls(Some(elements)).build().map_err(failure)?);
        check(Arc::new(FixedSizeListArray::new(item.clone(), *width, values, Some(nulls)))).await?;
    }
    Ok(())
}

// One row may hold more items than a Lance mini-block has levels for.
#[tokio::test]
async fn skewed_lists_and_full_blocks_round_trip() -> Result<()> {
    for array in columns(70_000) {
        let item = Arc::new(Field::new("item", array.data_type().clone(), true));
        for lengths in [vec![0, 69_998, 0, 2], vec![70_000]] {
            if matches!(array.data_type(), D::List(_)) {
                continue;
            }
            let offsets = OffsetBuffer::from_lengths(lengths);
            check(Arc::new(ListArray::new(item.clone(), offsets, array.clone(), None))).await?;
        }
        check(array.slice(0, array.len().min(65_536))).await?;
    }
    let large = (0..300).map(|i| (i % 3 != 0).then(|| vec![i as u8; 65_536 - i]));
    check(Arc::new(BinaryArray::from_iter(large))).await?;
    Ok(())
}
