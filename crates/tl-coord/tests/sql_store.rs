use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, LineageId, TypeSpec};
use tl_pack::{ArtifactReader, Scoped};
use tl_sql::{CatalogView, DataFusion, Engine};
use tl_storage::Local;
use tl_store::Store;

#[tokio::test]
async fn sql_projects_a_single_column_from_a_historical_root() -> Result<()> {
    let path = tempfile::tempdir().unwrap();
    let (fs, _) = Local::open(path.path().join("objects"), 2, 32 << 20)?;
    let s = Store::create(path.path().join("catalog"), fs)?;
    let schema = vec![Field::new("x", TypeSpec::Int), Field::new("y", TypeSpec::Int)];
    let arr = |start| Arc::new(Int64Array::from_iter_values(start..start + 5000)) as ArrayRef;
    let data = RecordBatch::try_from_iter([("x", arr(1)), ("y", arr(10001))]).unwrap();
    let id = LineageId("source".into());
    let r = s.tables().ingest(&id, &schema, &data).await?;
    let commit = s.history().put_source(&s.head("main")?, &id, &r)?;
    let view = CatalogView {
        store: s.store().clone(),
        commit,
        alias: None,
        tables: Map::from([("example".into(), (r.content, schema.clone().into()))]),
    };
    let newer = s.tables().ingest(&id, &schema, &data.slice(0, 1)).await?;
    s.history().put_source(&s.head("main")?, &id, &newer)?;
    let counter = s.clone();
    let count =
        Query { statement: "select count(*) as n from example".into(), parameters: Default::default() };
    let result = DataFusion::new(128 << 20, 1)?
        .query(count, std::slice::from_ref(&view), move |scan| counter.scan(scan))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].num_columns(), 1);
    assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![5000]));
    assert_eq!(s.traffic().gets, 0);
    let db = s.clone();
    let q =
        Query { statement: "select sum(x) as result from example".into(), parameters: Default::default() };
    let stream = DataFusion::new(128 << 20, 1)?.query(q, &[view], move |scan| db.scan(scan)).await?;
    let result = stream.try_collect::<Vec<_>>().await?;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].num_columns(), 1);
    assert_eq!(result[0].column(0).as_ref(), &Int64Array::from(vec![12_502_500]));
    let stats = s.traffic();
    assert_eq!(stats.gets, 1);
    assert!(stats.bytes_read < stats.bytes_written);
    Ok(())
}
