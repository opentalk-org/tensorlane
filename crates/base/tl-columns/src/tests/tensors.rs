use super::{check::validate_values, *};
use arrow_array::{FixedSizeListArray, Int16Array, ListArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};

fn pairs() -> (TypeSpec, ArrayRef) {
    // Invalid dense rows on either side of valid rows and hidden padding.
    let values = Int16Array::from(vec![
        Some(1),
        None,
        None,
        None,
        Some(9),
        Some(8),
        None,
        Some(3),
        None,
        Some(11),
        Some(0),
        Some(2),
    ]);
    let array = FixedSizeListArray::new(
        Arc::new(Field::new("item", D::Int16, true)),
        2,
        Arc::new(values),
        Some(NullBuffer::from(vec![true, false, true, false, true, true])),
    );
    let pair = TypeSpec::Tensor(vec!["i16".into(), "2".into()]);
    (TypeSpec::Nullable(Box::new(pair)), Arc::new(array))
}

#[test]
fn dense_tensors_check_visible_elements_of_slices() -> Result<()> {
    let (ty, array) = pairs();
    validate_values(&ty, &array.slice(1, 3))?;
    validate_values(&ty, &array.slice(4, 0))?;
    for bad in [array.slice(0, 1), array.slice(1, 4), array.slice(4, 2)] {
        let error = validate_values(&ty, &bad).unwrap_err();
        assert!(error.to_string().contains("null element in dense tensor"));
    }
    let TypeSpec::Nullable(required) = ty else { unreachable!() };
    validate_values(&required, &array.slice(2, 1))?;
    assert!(validate_values(&required, &array.slice(1, 1)).is_err());
    Ok(())
}

#[test]
fn null_lists_mask_dense_tensors_without_hiding_adjacent_errors() -> Result<()> {
    let (ty, array) = pairs();
    let nested = TypeSpec::Nullable(Box::new(TypeSpec::List(Box::new(ty))));
    for expose in [false, true] {
        let lists: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", array.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1, 4, 5, 6].into()),
            array.clone(),
            Some(NullBuffer::from(vec![true, true, expose, true])),
        ));
        assert!(validate_values(&nested, &lists).is_err());
        let visible = lists.slice(1, 3);
        if expose {
            assert!(validate_values(&nested, &visible).is_err());
        } else {
            validate_values(&nested, &visible)?;
        }
    }
    Ok(())
}

// Regression: stored tensors must decode with the canonical non-null
// elements, or a union of stored and live rows fails to concatenate.
#[tokio::test]
async fn stored_tensors_keep_the_canonical_layout() -> Result<()> {
    use arrow_array::{Float32Array, Float64Array};
    for args in [vec!["f32".to_owned(), "4".to_owned()], vec![]] {
        let ty = tensor_type(&args)?;
        let array: ArrayRef = match &ty {
            D::FixedSizeList(item, n) => Arc::new(
                FixedSizeListArray::try_new(
                    item.clone(),
                    *n,
                    Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])),
                    None,
                )
                .map_err(failure)?,
            ),
            D::List(item) => Arc::new(
                ListArray::try_new(
                    item.clone(),
                    OffsetBuffer::from_lengths([2]),
                    Arc::new(Float64Array::from(vec![1.0, 2.0])),
                    None,
                )
                .map_err(failure)?,
            ),
            _ => unreachable!(),
        };
        let restored = decode_column(encode_column(array.clone()).await?).await?;
        assert_eq!(restored.data_type(), &ty, "{args:?}");
        assert_eq!(column_id(&restored)?, column_id(&array)?);
    }
    Ok(())
}

#[tokio::test]
async fn nested_tensors_restore_every_child_layout() -> Result<()> {
    use arrow_array::{StructArray, UInt8Array};
    use arrow_schema::Fields;
    // list[tensor[i16, 2]] with a null outer row.
    let D::FixedSizeList(item, n) = tensor_type(&["i16".to_owned(), "2".to_owned()])? else { unreachable!() };
    let shaped = FixedSizeListArray::try_new(item, n, Arc::new(Int16Array::from(vec![1, 2, 3, 4])), None)
        .map_err(failure)?;
    let field = Arc::new(Field::new("item", shaped.data_type().clone(), false));
    let nulls = Some(NullBuffer::from(vec![true, false, true]));
    let lists: ArrayRef = Arc::new(
        ListArray::try_new(field, OffsetBuffer::from_lengths([1, 0, 1]), Arc::new(shaped), nulls)
            .map_err(failure)?,
    );
    // list[record{z: tensor[u8, 2]}].
    let D::FixedSizeList(item, n) = tensor_type(&["u8".to_owned(), "2".to_owned()])? else { unreachable!() };
    let bytes = FixedSizeListArray::try_new(item, n, Arc::new(UInt8Array::from(vec![5, 6, 7, 8])), None)
        .map_err(failure)?;
    let fields = Fields::from(vec![Field::new("z", bytes.data_type().clone(), false)]);
    let records = StructArray::try_new(fields, vec![Arc::new(bytes)], None).map_err(failure)?;
    let field = Arc::new(Field::new("item", records.data_type().clone(), true));
    let nested: ArrayRef = Arc::new(
        ListArray::try_new(field, OffsetBuffer::from_lengths([2]), Arc::new(records), None)
            .map_err(failure)?,
    );
    for array in [lists, nested] {
        let restored = decode_column(encode_column(array.clone()).await?).await?;
        assert_eq!(restored.data_type(), array.data_type());
        assert_eq!(column_id(&restored)?, column_id(&array)?);
        arrow_select::concat::concat(&[restored.as_ref(), array.as_ref()]).map_err(failure)?;
    }
    Ok(())
}
