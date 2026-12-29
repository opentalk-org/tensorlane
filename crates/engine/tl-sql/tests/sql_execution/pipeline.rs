//! Pipeline views: `"$inN"` statements validated against graph schemas and
//! evaluated over ordered input streams.
use super::{engine, schema, source};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{Field, SqlSpec, TypeSpec as Ty};
use tl_sql::{InputSchema, View};

fn spec(text: &str) -> SqlSpec {
    SqlSpec {
        query: text.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["k".into(), "v".into(), "label".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

#[tokio::test]
async fn preserve_empty_schema_and_execute_a_pipeline() -> Result<()> {
    let sql = engine();
    let spec = spec(r#"SELECT v+1 AS score FROM "$in0" WHERE k=2 ORDER BY v"#);
    let inputs = Map::from([("$in0".into(), schema())]);
    assert_eq!(tl_sql::validate_view(&spec.query, &inputs)?, vec![Field::new("score", Ty::Int)]);
    let mut empty = sql.view(&spec, vec![(schema(), stream::empty())])?;
    assert_eq!(empty.schema().field(0).name(), "score");
    assert!(empty.try_next().await?.is_none());
    let mut result = sql.view(&spec, vec![(schema(), stream::iter([Ok(source())]))])?;
    let batch = result.try_next().await?.unwrap();
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![8, 9]));
    Ok(())
}

#[tokio::test]
async fn repeated_cte_reads_one_pipeline_and_preserves_multiplicity() -> Result<()> {
    let query = spec(
        r#"WITH t AS (SELECT k, v FROM "$in0")
        SELECT a.v AS x, b.v AS y FROM t a JOIN t b ON a.k = b.k ORDER BY x, y"#,
    );
    let data = stream::iter([Ok(source().slice(0, 2)), Ok(source().slice(2, 2))]);
    let result = engine().view(&query, vec![(schema(), data)])?;
    let fields = result.schema().clone();
    let rows = concat_batches(&fields, &result.try_collect::<Vec<_>>().await?).unwrap();
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![2, 6, 7, 7, 8, 8]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![2, 6, 7, 8, 7, 8]));
    Ok(())
}

#[tokio::test]
async fn typed_pipeline_preserves_handles_and_tensor_buffers() -> Result<()> {
    use arrow_array::{BinaryArray, FixedSizeBinaryArray, FixedSizeListArray, types::Float32Type};
    let descriptor =
        Arc::new(FixedSizeBinaryArray::try_from_iter([[3u8; 52]].into_iter()).unwrap()) as ArrayRef;
    // Shaped tensors use the canonical non-null element layout everywhere.
    let element = Arc::new(datafusion::arrow::datatypes::Field::new(
        "item",
        datafusion::arrow::datatypes::DataType::Float32,
        false,
    ));
    let values = Arc::new(arrow_array::PrimitiveArray::<Float32Type>::from(vec![1.0; 4]));
    let tensor = Arc::new(FixedSizeListArray::try_new(element, 4, values, None).unwrap()) as ArrayRef;
    let inline = Arc::new(BinaryArray::from_vec(vec![b"data"])) as ArrayRef;
    let db = engine();
    let statement = spec(r#"SELECT audio AS handle, image FROM "$in0""#);
    let shape = || vec!["f32".to_owned(), "2".to_owned(), "2".to_owned()];
    for (blob, args, physical) in [(descriptor, shape(), false), (inline, shape(), true)] {
        let batch = RecordBatch::try_from_iter([("audio", blob.clone()), ("image", tensor.clone())]).unwrap();
        let fields = vec![Field::new("audio", Ty::Blob), Field::new("image", Ty::Tensor(args.clone()))];
        let output = tl_sql::validate_view(&statement.query, &Map::from([("$in0".into(), fields.clone())]))?;
        assert_eq!(output[0].ty, Ty::Blob);
        assert_eq!(output[1].ty, Ty::Tensor(args.clone()));
        let bound = || {
            let mut input = InputSchema::from(fields.clone());
            input.physical = physical.then(|| batch.schema());
            input
        };
        let empty = db.view(&statement, vec![(bound(), stream::empty())])?;
        let mut result = db.view(&statement, vec![(bound(), stream::iter([Ok(batch.clone())]))])?;
        let data = result.try_next().await?.unwrap();
        assert_eq!(empty.schema(), data.schema_ref());
        assert!(Arc::ptr_eq(data.column(0), &blob));
        assert!(Arc::ptr_eq(data.column(1), &tensor));
    }
    Ok(())
}

#[tokio::test]
async fn pipeline_output_uses_graph_widths() -> Result<()> {
    let query =
        spec(r#"SELECT CAST(k AS INT) AS number, row_number() OVER (ORDER BY v) AS position FROM "$in0""#);
    let mut rows = engine().view(&query, vec![(schema(), stream::iter([Ok(source())]))])?;
    let batch = rows.try_next().await?.unwrap();
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![4, 1, 2, 2]));
    assert_eq!(batch.column(1).as_ref(), &Int64Array::from(vec![1, 2, 3, 4]));
    Ok(())
}

#[test]
fn pipeline_restrictions_and_missing_physical_shapes_fail_before_poll() {
    for statement in [
        r#"EXPLAIN SELECT k FROM "$in0""#,
        r#"DELETE FROM "$in0""#,
        r#"SELECT k FROM "$in0" UNION ALL SELECT k FROM "$in0""#,
        r#"SELECT UNNEST([k]) FROM "$in0""#,
        r#"SELECT k FROM "$in1""#,
    ] {
        let db = engine();
        assert!(tl_sql::validate_view(statement, &Map::from([("$in0".into(), schema())])).is_err());
        assert!(db.view(&spec(statement), vec![(schema(), stream::empty())]).is_err());
    }
    // A bare tensor has the canonical List<Float64> layout and needs no
    // physical schema. An opaque named payload still does.
    let bare = vec![Field::new("x", Ty::Tensor(vec![]))];
    assert!(engine().view(&spec(r#"SELECT x FROM "$in0""#), vec![(bare, stream::empty())]).is_ok());
    let missing = vec![Field::new("x", Ty::Named("Opaque".into()))];
    assert!(engine().view(&spec(r#"SELECT x FROM "$in0""#), vec![(missing, stream::empty())]).is_err());
}
