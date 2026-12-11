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
            seq: 0,
            ext_meta: None,
            row_count: None,
        }],
    };
    let tables = BTreeMap::from([("demo.main.clips".into(), spec)]);
    let out = query_ve_sql(&store, &tables, "SELECT meta ->> 'lang' FROM demo.main.clips WHERE mos > 4.5")
        .await
        .unwrap();
    assert_eq!(out[0].num_rows(), 1);
    assert_eq!(out[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "fr");
}

#[tokio::test]
async fn ve_table_spec_ext_parquet_and_append_source_count_star() {
    let dir = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(dir.faults.clone()), &dir.url).unwrap();
    let cat = StoreCatalog::open(dir.dir.path().join("cat.sqlite").to_str().unwrap()).await.unwrap();
    let pq_path = dir.dir.path().join("shard.parquet");
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        sc.clone(),
        vec![
            Arc::new(StringArray::from(vec!["p0", "p1", "p2"])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    let mut pw =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&pq_path).unwrap(), sc, None).unwrap();
    pw.write(&batch).unwrap();
    pw.close().unwrap();

    // 1. AppendSource table: COUNT(*) must NOT silently return 0!
    let (lg, _) = write_group(&store, &batch).await.unwrap();
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "lance_tbl".into(), seq: 1, group: lg }], 1)
        .await
        .unwrap();
    let lvt = fg_model::edge::VeTableDef { source_id: "lance_tbl".into(), ..Default::default() };
    let lspec = fg_store::schema::build_ve_table_spec(&store, &cat, &lvt).await.unwrap().expect("lspec");
    assert_eq!(lspec.fast_count(), None);
    let lcnt = query_ve_sql(
        &store,
        &BTreeMap::from([("lance_tbl".into(), lspec)]),
        "SELECT COUNT(*) FROM lance_tbl",
    )
    .await
    .unwrap();
    assert_eq!(lcnt[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);

    // 2. ext_parquet: File::group_hash, durable SyncExtSource + failover replay, derived edge, group_stats.
    let shards = fg_store::ext_parquet::probe_source(pq_path.to_str().unwrap()).await.unwrap();
    let (meta, rows, _) = &shards[0];
    let ext_json = fg_store::ext_parquet::encode_ext(meta);
    let gh: Key = meta.group_hash.parse().unwrap();
    let probe_file = fg_model::record::File {
        table_id: fg_model::ids::TableId(1),
        id: fg_model::ids::FileId(1),
        fragment: fg_model::ids::FileId(1),
        column_name: None,
        op_key: None,
        value_type: None,
        version: 1,
        rows: *rows,
        tail_start: 0,
        tail_end: 0,
        size: meta.size,
        retired: None,
        extra: ext_json.clone(),
        span: String::new(),
    };
    assert_eq!(probe_file.group_hash(), Some(gh));

    cat.sync_ext_parquet_sources(&store, "ext_tbl", vec![(1, gh, ext_json.clone(), *rows)], vec![], 2)
        .await
        .unwrap();
    let cat2 = StoreCatalog::open(dir.dir.path().join("cat2.sqlite").to_str().unwrap()).await.unwrap();
    cat2.takeover_and_replay(&store, "node-b", 3).await.unwrap();

    let eh = Key::derive(Domain::Edge, &[b"doubled"]);
    let edge_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("doubled", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![20, 40, 60]))],
    )
    .unwrap();
    write_edge(&store, eh, gh, &edge_batch).await.unwrap();
    // Insert a group_stats row (as coordinator does) — must NOT shadow row_count with 0!
    sqlx::query(
        "INSERT INTO group_stats (group_hash, edge_hash, min_val, max_val) VALUES (?1, ?2, 20.0, 60.0)",
    )
    .bind(gh.to_string())
    .bind(eh.to_string())
    .execute(cat2.pool())
    .await
    .unwrap();

    let vt = fg_model::edge::VeTableDef {
        source_id: "ext_tbl".into(),
        root_cols: vec![("val".into(), 0), ("id".into(), 1)],
        derived_edges: BTreeMap::from([("doubled".into(), eh)]),
        ..Default::default()
    };
    let spec = fg_store::schema::build_ve_table_spec(&store, &cat2, &vt).await.unwrap().expect("spec");
    assert_eq!(spec.fast_count(), Some(3));
    let tables = BTreeMap::from([("ext_tbl".into(), spec)]);
    let cnt0 = query_ve_sql(&store, &tables, "SELECT COUNT(*) FROM ext_tbl").await.unwrap();
    assert_eq!(cnt0[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);
    let out = query_ve_sql(&store, &tables, "SELECT _id, id, val, doubled FROM ext_tbl ORDER BY val")
        .await
        .unwrap();
    let ids = out[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
    let vals = out[0].column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    let dbls = out[0].column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ids.value(0), ids.value(1), ids.value(2)), ("p0", "p1", "p2"));
    assert_eq!(vals.values(), &[10, 20, 30]);
    assert_eq!(dbls.values(), &[20, 40, 60]);

    cat2.commit(
        &store,
        vec![CommitOp::DeleteRows {
            source_id: "ext_tbl".into(),
            seq: 1,
            del_seq: 1,
            added_offsets: vec![1],
            spilled_hash: None,
        }],
        4,
    )
    .await
    .unwrap();
    let spec_del = fg_store::schema::build_ve_table_spec(&store, &cat2, &vt).await.unwrap().expect("spec");
    assert_eq!(spec_del.fast_count(), Some(2));
    let tables_del = BTreeMap::from([("ext_tbl".into(), spec_del)]);
    let cnt = query_ve_sql(&store, &tables_del, "SELECT COUNT(*) FROM ext_tbl").await.unwrap();
    assert_eq!(cnt[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 2);
    let after =
        query_ve_sql(&store, &tables_del, "SELECT val, doubled FROM ext_tbl ORDER BY val").await.unwrap();
    assert_eq!(after[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[10, 30]);
    assert_eq!(after[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[20, 60]);

    cat2.sync_ext_parquet_sources(&store, "ext_tbl", vec![], vec![1], 5).await.unwrap();
    assert!(fg_store::schema::build_ve_table_spec(&store, &cat2, &vt).await.unwrap().is_none());
}
