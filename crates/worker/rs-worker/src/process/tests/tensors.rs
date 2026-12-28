use super::{Columns, Encoding, Value, json};
use arrow_array::{Array, FixedSizeListArray, Int64Array};
use arrow_schema::{DataType, Field};
use std::io::Result;
use std::sync::Arc;

#[test]
fn nullable_tensor_keeps_parent_mask_and_all_dimensions() -> Result<()> {
    let output = [Encoding::new(&json!({"Nullable":{"Tensor":["i64","2","2"]}}))?];
    let mut batch = Columns::new(&output);
    batch.column("frame", vec![Some(vec![0i64; 4]), None, Some(vec![7, -3, 8, 2])])?;
    let field = &batch.fields[0];
    assert!(field.is_nullable());
    assert_eq!(field.metadata()["tl.tensor"], r#"["i64","2","2"]"#);
    let values = batch.arrays[0].as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    assert_eq!(values.value_length(), 4);
    assert_eq!(values.values().null_count(), 0);
    assert_eq!(values.values().len(), 12);
    assert_eq!(values.null_count(), 1);
    let slice = values.slice(1, 2);
    assert_eq!(Option::<Vec<i64>>::read(&slice, 0)?, None);
    assert_eq!(Vec::<i64>::read(&slice, 1)?, [7, -3, 8, 2]);
    assert!(Vec::<i64>::read(&slice, 0).is_err());
    Ok(())
}

#[test]
fn bytes_and_tensor_bind_independently_on_empty_and_sliced_batches() -> Result<()> {
    let output = [Encoding::Bytes, Encoding::new(&json!({"Tensor":["u8","2"]}))?];
    for values in [vec![], vec![vec![2u8, 128], vec![0, 255]]] {
        let mut batch = Columns::new(&output);
        batch.column("payload", values.clone())?;
        batch.column("tensor", values.clone())?;
        assert_eq!(batch.fields[0].data_type(), &DataType::Binary);
        assert!(batch.fields[0].metadata().is_empty());
        let child = Arc::new(Field::new("item", DataType::UInt8, false));
        assert_eq!(batch.fields[1].data_type(), &DataType::FixedSizeList(child, 2));
        if !values.is_empty() {
            for col in &batch.arrays {
                assert_eq!(Vec::<u8>::read(&col.slice(1, 1), 0)?, [0, 255]);
            }
        }
    }
    Ok(())
}

#[test]
fn nullable_list_and_nullable_child_are_distinct() -> Result<()> {
    type Cell = Option<Vec<Option<Vec<f64>>>>;
    let ty = json!({"Nullable":{"List":{"Nullable":{"Tensor":["f64","2"]}}}});
    let output = [Encoding::new(&ty)?];
    let mut batch = Columns::new(&output);
    let rows: Vec<Cell> = vec![None, Some(vec![]), Some(vec![Some(vec![0.5, -2.]), None])];
    batch.column("blocks", rows.clone())?;
    let DataType::List(item) = batch.fields[0].data_type() else { panic!("expected list") };
    assert!(item.is_nullable() && batch.fields[0].is_nullable());
    assert_eq!(item.metadata()["tl.tensor"], r#"["f64","2"]"#);
    for (i, want) in rows.into_iter().enumerate() {
        assert_eq!(Cell::read(&batch.arrays[0], i)?, want);
    }
    Ok(())
}

#[test]
fn invalid_length_cannot_shift_cells_or_allocate_excess_padding() -> Result<()> {
    let ty = Encoding::new(&json!({"Tensor":["i64","2"]}))?;
    assert!(Vec::<i64>::array(vec![vec![1], vec![2, 3, 4]], &ty).is_err());
    let huge = Encoding::new(&json!({"Tensor":["i64","33554433"]}))?;
    assert!(Option::<Vec<i64>>::array(vec![None], &huge).is_err());
    for dims in [json!(["i64", "-1", "-1"]), json!(["i64", "0"]), json!(["i64", "65536", "65536"])] {
        assert!(Encoding::new(&json!({"Tensor":dims})).is_err());
    }
    let item = Arc::new(Field::new("item", DataType::Int64, true));
    let child = Int64Array::from(vec![Some(1), None]);
    let invalid = FixedSizeListArray::new(item, 2, Arc::new(child), None);
    assert!(Vec::<i64>::read(&invalid, 0).is_err());
    Ok(())
}

#[test]
fn shaped_tensor_list_reads_preserve_axes_after_sql_or_storage() -> Result<()> {
    type ListCell = Vec<Option<crate::Tensor<f64>>>;
    let ty = json!({"List":{"Nullable":{"Tensor":["f64","2","2"]}}});
    let array = Vec::<Option<Vec<f64>>>::array(
        vec![vec![None, Some(vec![0.0, 1.0, 2.0, 3.0])]],
        &Encoding::new(&ty)?,
    )?;
    let list = array.as_any().downcast_ref::<arrow_array::ListArray>().unwrap();
    let (item, offsets, values, nulls) = list.clone().into_parts();
    let sql = item
        .as_ref()
        .clone()
        .with_metadata([("tensorlane.type".into(), json!({"Tensor":["f64","2","2"]}).to_string())].into());
    let projected = arrow_array::ListArray::new(Arc::new(sql), offsets, values, nulls);
    for input in [list, &projected] {
        let row = ListCell::read(input, 0)?;
        assert!(row[0].is_none());
        assert_eq!(row[1].as_ref().unwrap().shape(), [2, 2]);
    }
    Ok(())
}
