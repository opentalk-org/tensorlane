//! Exercise the real scoped reader with SQLite metadata and local Lance payloads.
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, FixedSizeListArray, Int64Array, RecordBatch, types::Float32Type,
};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_api::{Parameters, Query, Scalar};
use tl_core::{Map, Result};
use tl_graph::{Field, LineageId, TypeSpec as Ty};
use tl_pack::{ArtifactReader, Blob, Scoped};
use tl_sql::{CatalogView, DataFusion, Engine};
use tl_storage::Local;
use tl_store::Store;

fn query(sql: &str) -> Query {
    Query { statement: sql.into(), parameters: Default::default() }
}
fn store() -> Result<(tempfile::TempDir, Store<Local>)> {
    let path = tempfile::tempdir().unwrap();
    let (fs, _) = Local::open(path.path().join("objects"), 2, 32 << 20)?;
    let store = Store::create(path.path().join("catalog"), fs)?;
    Ok((path, store))
}

#[tokio::test]
async fn projection_explain_and_drop_use_the_real_reader() -> Result<()> {
    let (_temp, store) = store()?;
    let fields = vec![Field::new("x", Ty::Int), Field::new("y", Ty::Int)];
    let arr = |start| Arc::new(Int64Array::from_iter_values(start..start + 8192)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("x", arr(0)), ("y", arr(10000))]).unwrap();
    let id = LineageId("data".into());
    let root = store.tables().ingest(&id, &fields, &batch).await?;
    let commit = store.history().put_source(&store.head("main")?, &id, &root)?;
    let sources = [CatalogView {
        store: store.store().clone(),
        alias: None,
        commit,
        tables: Map::from([("data".into(), (root.content, fields.into()))]),
    }];
    let db = DataFusion::new(32 << 20, 1)?;
    let run = |request| {
        let reader = store.clone();
        db.query(request, &sources, move |scan| reader.scan(scan))
    };
    let before = store.traffic();
    let plan = run(query("EXPLAIN SELECT x FROM data")).await?.try_collect::<Vec<_>>().await?;
    assert!(!plan.is_empty());
    let mut rows = run(query("SELECT x FROM data")).await?;
    assert_eq!(store.traffic().requests, before.requests);
    let first = rows.try_next().await?.unwrap();
    assert!(first.num_rows() > 0 && first.num_rows() < batch.num_rows());
    drop(rows);
    let stopped = store.traffic();
    tokio::task::yield_now().await;
    assert_eq!(store.traffic().requests, stopped.requests);

    let mut q = query("SELECT x FROM data WHERE x >= $1");
    q.parameters = Parameters { positional: vec![Scalar::Int(8176)], ..Default::default() };
    let mut rows = run(q).await?;
    let mut values = Vec::new();
    while let Some(batch) = rows.try_next().await? {
        let x = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(x.null_count(), 0);
        assert_eq!(batch.num_columns(), 1);
        values.extend(x.values().iter().copied());
    }
    assert_eq!(values, (8176..8192).collect::<Vec<_>>());
    let one = store.traffic();
    let mut both = run(query("SELECT SUM(x+y) AS total FROM data")).await?;
    let total = both.try_next().await?.unwrap();
    let expected = (0..8192i64).map(|k| 10000 + 2 * k).sum::<i64>();
    assert_eq!(total.column(0).as_ref(), &Int64Array::from(vec![expected]));
    assert!(both.try_next().await?.is_none());
    assert_eq!(total.num_columns(), 1);
    let all = store.traffic();
    assert!(one.bytes_read - stopped.bytes_read < all.bytes_read - one.bytes_read);
    assert_eq!(all.puts, before.puts);
    for (name, start, end) in [("early drop", before, stopped), ("x", stopped, one), ("x+y", one, all)] {
        eprintln!(
            "{name} on 8192 rows: {} GET, {} bytes",
            end.gets - start.gets,
            end.bytes_read - start.bytes_read
        );
    }
    Ok(())
}

#[tokio::test]
async fn sql_preserves_blob_and_tensor_storage_identity() -> Result<()> {
    let (_temp, store) = store()?;
    let blobs = store.blobs(&[vec![7u8; 131072].into()]).await?;
    let Blob::Descriptor(descriptor) = &blobs[0] else { panic!("expected descriptor") };
    let fields = vec![
        Field::new("file", Ty::Blob),
        Field::new("image", Ty::Tensor(vec!["f32".into(), "2".into(), "2".into()])),
    ];
    let blob = Arc::new(FixedSizeBinaryArray::try_from_iter([descriptor.as_slice()].into_iter()).unwrap())
        as ArrayRef;
    // The canonical tensor layout has non-null elements (tl_graph::tensor_layout).
    let element = Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, false));
    let values = Arc::new(arrow_array::PrimitiveArray::<Float32Type>::from(vec![1.0; 4]));
    let tensor = Arc::new(FixedSizeListArray::try_new(element, 4, values, None).unwrap()) as ArrayRef;
    let data = RecordBatch::try_from_iter([("file", blob), ("image", tensor)]).unwrap();
    let id = LineageId("video".into());
    let root = store.tables().ingest(&id, &fields, &data).await?;
    let commit = store.history().put_source(&store.head("main")?, &id, &root)?;
    let sources = [CatalogView {
        store: store.store().clone(),
        commit,
        alias: None,
        tables: Map::from([("media".into(), (root.content.clone(), fields.clone().into()))]),
    }];
    let reader = store.clone();
    let before = store.traffic();
    let mut rows = DataFusion::new(32 << 20, 1)?
        .query(query("SELECT file, image FROM media"), &sources, move |s| reader.scan(s))
        .await?;
    let actual = rows.try_next().await?.unwrap();
    assert_eq!(actual.columns(), data.columns());
    assert!(rows.try_next().await?.is_none());
    assert!(store.traffic().bytes_read - before.bytes_read < 131072);
    assert_eq!(store.tables().ingest(&id, &fields, &actual).await?, root);
    assert_eq!(store.traffic().puts, before.puts);
    Ok(())
}

#[tokio::test]
async fn joins_windows_and_empty_sources_use_the_bound_snapshot() -> Result<()> {
    let (_temp, store) = store()?;
    let fields = vec![Field::new("k", Ty::Int), Field::new("v", Ty::Int)];
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(vec![1, 1, 2])) as ArrayRef),
        ("v", Arc::new(Int64Array::from(vec![3, 4, 7])) as ArrayRef),
    ])
    .unwrap();
    let mut tables = Map::new();
    for (name, data) in [("items", batch.clone()), ("vacant", batch.slice(0, 0))] {
        let id = LineageId(name.into());
        let root = store.tables().ingest(&id, &fields, &data).await?;
        store.history().put_source(&store.head("main")?, &id, &root)?;
        tables.insert(name.into(), (root.content, fields.clone().into()));
    }
    let head = store.head("main")?;
    let views =
        [CatalogView { store: store.store().clone(), alias: None, commit: head.expected.unwrap(), tables }];
    let db = DataFusion::new(32 << 20, 2)?;
    let run = |sql: &str| {
        let reader = store.clone();
        db.query(query(sql), &views, move |s| reader.scan(s))
    };
    let before = store.traffic();
    let mut empty = run("SELECT v AS value FROM vacant").await?;
    assert_eq!(empty.schema().field(0).name(), "value");
    assert!(empty.try_next().await?.is_none());
    assert!(run("SELECT * FROM items LEFT JOIN denied ON true").await.is_err());
    assert_eq!(store.traffic().requests, before.requests);
    let mut running =
        run("SELECT SUM(b.v) OVER (PARTITION BY a.k ORDER BY a.v,b.v ROWS UNBOUNDED PRECEDING) AS subtotal
        FROM items a INNER JOIN items b ON a.k=b.k ORDER BY a.k,a.v,b.v")
        .await?;
    let mut values = Vec::new();
    while let Some(data) = running.try_next().await? {
        let subtotals = data.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(subtotals.null_count(), 0);
        assert_eq!(data.num_columns(), 1);
        values.extend(subtotals.values().iter().copied());
    }
    assert_eq!(values, vec![3, 7, 10, 14, 7]);
    Ok(())
}
