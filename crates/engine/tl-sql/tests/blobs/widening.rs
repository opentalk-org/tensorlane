//! A query combining one inline and one descriptor blob column keeps every
//! other blob column in its narrow native layout, with unchanged results.
use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StructArray};
use datafusion::arrow::datatypes::DataType;
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, TypeSpec};
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema};

fn files(byte: u8) -> ArrayRef {
    let values = (0..3).map(|i| Some(vec![byte + i; 52]));
    Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 52).unwrap())
}

fn batch() -> RecordBatch {
    let inline = |prefix: &[u8]| -> ArrayRef {
        Arc::new(BinaryArray::from_iter([Some(prefix.to_vec()), None, Some([7u8; 52].to_vec())]))
    };
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![0, 1, 2])) as ArrayRef),
        ("a", inline(b"a")),
        ("b", files(10)),
        ("c", inline(b"c")),
        ("d", files(20)),
    ])
    .unwrap()
}

fn bytes(array: &ArrayRef, row: usize) -> Vec<u8> {
    match array.as_any().downcast_ref::<BinaryArray>() {
        Some(inline) => inline.value(row).to_vec(),
        None => array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row).to_vec(),
    }
}

#[tokio::test]
async fn only_the_mixed_pair_takes_the_common_layout() -> Result<()> {
    mixed_pair(None, "t").await
}

// A qualified snapshot name binds the same per-column layout.
#[tokio::test]
async fn qualified_inputs_widen_the_mixed_pair() -> Result<()> {
    mixed_pair(Some("archive"), r#""archive"."t""#).await
}

async fn mixed_pair(alias: Option<&str>, table: &str) -> Result<()> {
    let blob = || TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let mut fields = vec![Field::new("id", TypeSpec::Int)];
    fields.extend(["a", "b", "c", "d"].map(|n| Field::new(n, blob())));
    let schema = InputSchema::stored(fields, 3, &Map::from([(1, 3), (3, 3)]))?;
    let view = CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: alias.map(str::to_owned),
        tables: Map::from([("t".into(), ("root".into(), schema))]),
    };
    let sql = DataFusion::new(32 << 20, 1)?;
    let statement =
        format!("SELECT id, a, b, COALESCE(c, d) AS m, COALESCE(d, c) AS n FROM {table} ORDER BY id");
    let request = Query { statement, parameters: Default::default() };
    let rows = sql
        .query(request, &[view], |scan| stream::iter([Ok(batch().project(scan.projection).unwrap())]))
        .await?;
    let schema = rows.schema().clone();
    assert_eq!(schema.field(1).data_type(), &DataType::Binary);
    assert_eq!(schema.field(2).data_type(), &DataType::FixedSizeBinary(52));
    assert!(matches!(schema.field(3).data_type(), DataType::Struct(_)));
    let batches: Vec<RecordBatch> = rows.try_collect().await?;
    let [out] = batches.as_slice() else { panic!("expected one batch") };
    let input = batch();
    assert_eq!(out.column(1).as_ref(), input.column(1).as_ref());
    assert_eq!(out.column(2).as_ref(), input.column(2).as_ref());
    // COALESCE keeps the tagged branch of whichever value it selected.
    for (column, first, second) in [(3, 3, 4), (4, 4, 3)] {
        let pair = out.column(column).as_any().downcast_ref::<StructArray>().unwrap();
        let (inline, descriptor) = (pair.column(0), pair.column(1));
        for row in 0..3 {
            let chosen = if input.column(first).is_valid(row) { first } else { second };
            let (taken, other) = if chosen == 3 { (inline, descriptor) } else { (descriptor, inline) };
            assert!(other.is_null(row), "column {column} row {row}");
            assert_eq!(bytes(taken, row), bytes(input.column(chosen), row));
        }
    }
    Ok(())
}
