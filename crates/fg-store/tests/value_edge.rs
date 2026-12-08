//! End-to-end Value-Edge storage integration test through the public `fg-store` API.

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use fg_model::edge::{BlobDesc, CommitOp, DelBitmap};
use fg_model::ids::{Domain, Key};
use fg_store::commit::StoreCatalog;
use fg_store::diskcache::DiskCache;
use fg_store::lease;
use fg_store::objstore::Store;
use fg_store::sql::{EdgeSource, GroupBinding, TableSpec, query_ve_sql};
use fg_store::store::{
    compute_all_group_stats, read_heavy_blob_range, write_edge, write_group, write_standalone_blob_stream,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn value_edge_end_to_end_store_catalog_blobs_and_sql() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let cache = DiskCache::open(cache_dir.path(), 32 << 20).unwrap();
    let store =
        Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap().with_disk_cache(cache);
    store.keep_local("groups", true);
    store.keep_local("edges", true);

    lease::claim(&store, "demo").await.unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    let base_sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("meta", DataType::Utf8, false),
    ]));
    let base = RecordBatch::try_new(
        base_sc,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![r#"{"lang":"en"}"#, r#"{"lang":"fr"}"#])),
        ],
    )
    .unwrap();
    let (g, _) = write_group(&store, &base).await.unwrap();

    let mos_sc = Arc::new(Schema::new(vec![Field::new("mos", DataType::Float64, false)]));
    let mos = RecordBatch::try_new(mos_sc, vec![Arc::new(Float64Array::from(vec![4.1, 4.9]))]).unwrap();
    let edge = Key::derive(Domain::Edge, &[b"mos"]);
    write_edge(&store, edge, g, &mos).await.unwrap();

    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "clips".into(), seq: 1, group: g }], 100)
        .await
        .unwrap();

    let h = Key::derive(Domain::Cell, &[b"audio-stream"]);
    write_standalone_blob_stream(&store, h, &[b"hello ", b"value-edge"]).await.unwrap();
    let slice = read_heavy_blob_range(&store, Some(&cat), &BlobDesc::standalone(h, 16), 6..16).await.unwrap();
    assert_eq!(slice, b"value-edge");

    let mut stats = compute_all_group_stats(g, &base);
    stats.extend(compute_all_group_stats(g, &mos));
    let full_sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("meta", DataType::Utf8, false),
        Field::new("mos", DataType::Float64, false),
    ]));
    let spec = TableSpec {
        schema: full_sc,
        base_cols: vec!["id".into(), "meta".into()],
        groups: vec![GroupBinding {
            group: g,
            del_bitmap: DelBitmap::Empty,
            mask_bits: None,
            stats,
            edge_overrides: BTreeMap::from([("mos".into(), EdgeSource::EdgeFile(edge))]),
        }],
    };
    let tables = BTreeMap::from([("demo.main.clips".into(), spec)]);
    let out = query_ve_sql(&store, &tables, "SELECT meta ->> 'lang' FROM demo.main.clips WHERE mos > 4.5")
        .await
        .unwrap();
    assert_eq!(out[0].num_rows(), 1);
    assert_eq!(out[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "fr");
}
