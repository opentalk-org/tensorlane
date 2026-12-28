use super::*;
use arrow_array::{Array, FixedSizeListArray, types::Float32Type};
use futures::StreamExt;

async fn project(values: ArrayRef, shape: &str, width: &str, filtered: bool) -> Result<RecordBatch> {
    let spec = SqlSpec {
        query: r#"SELECT image FROM "$in0""#.into(),
        incremental: true,
        mask: filtered,
        computed_filter: false,
        aligned: false,
        columns: vec![vec!["image".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let tensor = TypeSpec::Tensor(vec![shape.into(), width.into()]);
    let ty = TypeSpec::Nullable(Box::new(tensor));
    let fields = vec![Field::new("image", ty)];
    let batch = RecordBatch::try_from_iter([("image", values)]).unwrap();
    let stream = stream::iter([Ok(batch)]).boxed();
    let sql = tl_sql::DataFusion::new(8 << 20, 1)?;
    let mut result = query(&sql, &spec, vec![(fields, stream)], None)?;
    let out = result.try_next().await?.unwrap();
    assert!(result.try_next().await?.is_none());
    Ok(out)
}

#[tokio::test]
async fn tensor_sql_projection_shares_the_visible_slice_and_retains_ordinals() -> Result<()> {
    let data = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        [Some(vec![Some(-1.0); 2]), None, Some(vec![Some(3.0), Some(4.0)])],
        2,
    )
    .slice(1, 2);
    let values = data.values().clone();
    for filtered in [false, true] {
        let out = project(Arc::new(data.clone()), "f32", "2", filtered).await?;
        let list = out.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert!(Arc::ptr_eq(list.values(), &values), "SQL copied the tensor buffer");
        assert!(list.is_null(0) && list.is_valid(1));
        let arrow_schema::DataType::FixedSizeList(item, 2) = list.data_type() else { panic!("wrong width") };
        assert!(!item.is_nullable(), "worker elements must be dense");
        if filtered {
            assert_eq!(out.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[0, 1]);
        } else {
            assert_eq!(out.num_columns(), 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn tensor_sql_rejects_visible_null_elements_and_wrong_shapes() {
    for (last, shape, width) in [(None, "f32", "2"), (Some(1.0), "i32", "2"), (Some(1.0), "f32", "1")] {
        let data =
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>([Some(vec![Some(0.0), last])], 2);
        let err = project(Arc::new(data), shape, width, true).await.unwrap_err();
        assert!(err.to_string().contains("SQL schema mismatch"), "{err}");
    }
}
