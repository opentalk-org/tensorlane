use super::*;
use arrow_array::{Int64Array, cast::AsArray};
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;

#[test]
fn normalize_hf_parquet_uris() {
    assert_eq!(
        normalize_parquet_uri("hf://datasets/org/repo/data/train.parquet"),
        "https://huggingface.co/datasets/org/repo/resolve/main/data/train.parquet"
    );
    assert_eq!(
        normalize_parquet_uri("hf://datasets/org/repo@v2.1/data/train.parquet"),
        "https://huggingface.co/datasets/org/repo/resolve/v2.1/data/train.parquet"
    );
    assert_eq!(
        normalize_parquet_uri("hf://org/repo/part-0.parquet"),
        "https://huggingface.co/org/repo/resolve/main/part-0.parquet"
    );
    assert_eq!(
        normalize_parquet_uri("hf://org/repo@abc123/sub/part-0.parquet"),
        "https://huggingface.co/org/repo/resolve/abc123/sub/part-0.parquet"
    );
    assert_eq!(normalize_parquet_uri("https://example.com/a.parquet"), "https://example.com/a.parquet");
    assert_eq!(normalize_parquet_uri("s3://bucket/a.parquet"), "s3://bucket/a.parquet");
    assert_eq!(normalize_parquet_uri("/tmp/a.parquet"), "/tmp/a.parquet");
}

#[test]
fn hf_token_host_gating() {
    assert!(is_hf_url("https://huggingface.co/datasets/org/repo/resolve/main/a.parquet"));
    assert!(is_hf_url("https://cdn-lfs.huggingface.co/repos/a.parquet"));
    assert!(is_hf_url("https://HUGGINGFACE.CO/api/datasets/org/repo/tree/main"));
    assert!(!is_hf_url("http://huggingface.co/datasets/org/repo/resolve/main/a.parquet"));
    assert!(!is_hf_url("https://evil-huggingface.co/a.parquet"));
    assert!(!is_hf_url("https://huggingface.co.evil.com/a.parquet"));
    assert!(!is_hf_url("https://example.com/huggingface.co/a.parquet"));
    assert!(!is_hf_url("not-a-url"));
}

#[test]
fn hf_tree_query_and_prefix_glob_matching() {
    let q = parse_hf_tree_query("datasets/org/repo/data/train-*.parquet").unwrap();
    assert_eq!(q.api_url, "https://huggingface.co/api/datasets/org/repo/tree/main/data");
    assert_eq!(q.resolve_base, "https://huggingface.co/datasets/org/repo/resolve/main");
    assert_eq!(q.glob.as_deref(), Some("data/train-*.parquet"));
    assert!(glob_match("data/train-*.parquet", "data/train-00000.parquet"));
    assert!(!glob_match("data/train-*.parquet", "data/test-00000.parquet"));
    assert!(!glob_match("data/train-*.parquet", "data/sub/train-00000.parquet"));

    let q_rec = parse_hf_tree_query("datasets/org/repo@v2/data/**/train-*.parquet").unwrap();
    assert_eq!(q_rec.api_url, "https://huggingface.co/api/datasets/org/repo/tree/v2/data?recursive=true");
    assert_eq!(q_rec.resolve_base, "https://huggingface.co/datasets/org/repo/resolve/v2");
    assert_eq!(q_rec.glob.as_deref(), Some("data/**/train-*.parquet"));
    assert!(glob_match("data/**/train-*.parquet", "data/train-0.parquet"));
    assert!(glob_match("data/**/train-*.parquet", "data/a/b/train-0.parquet"));
    assert!(!glob_match("data/**/train-*.parquet", "other/train-0.parquet"));

    let q_root_rec = parse_hf_tree_query("datasets/org/repo/**/*.parquet").unwrap();
    assert_eq!(q_root_rec.api_url, "https://huggingface.co/api/datasets/org/repo/tree/main?recursive=true");
    assert!(glob_match("**/*.parquet", "root.parquet"));
    assert!(glob_match("**/*.parquet", "a/b/c.parquet"));

    // Non-datasets hf:// URI (consistent with normalize_parquet_uri)
    let q_model = parse_hf_tree_query("org/repo@abc/shards/part-??.parquet").unwrap();
    assert_eq!(q_model.api_url, "https://huggingface.co/api/models/org/repo/tree/abc/shards");
    assert_eq!(q_model.resolve_base, "https://huggingface.co/org/repo/resolve/abc");
    assert!(glob_match("shards/part-??.parquet", "shards/part-01.parquet"));
    assert!(!glob_match("shards/part-??.parquet", "shards/part-001.parquet"));
}

#[tokio::test]
async fn stream_shard_streams_projected_and_filtered_rows() {
    let dir = tempfile::tempdir().unwrap();
    let pq = dir.path().join("part.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            Arc::new(Int64Array::from(vec![100, 200, 300, 400])),
        ],
    )
    .unwrap();
    {
        let file = std::fs::File::create(&pq).unwrap();
        let mut w = ArrowWriter::try_new(file, schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }
    let probed = probe_source(&pq.display().to_string()).await.unwrap();
    assert_eq!(probed.len(), 1);
    let (meta, rows, _) = probed.into_iter().next().unwrap();
    assert_eq!(rows, 4);
    assert!(!meta.footer_hash.is_empty() && !meta.group_hash.is_empty());
    let fk: Key = meta.footer_hash.parse().unwrap();
    assert_eq!(
        meta.group_hash,
        fg_logic::value_edge::parquet_group_hash(&meta.uri, &meta.etag, meta.size, meta.mtime, 0, fk)
            .to_string()
    );

    let stream =
        stream_shard(meta, FileId(7), vec!["_id".into(), "val".into()], Some(vec![1, 3])).await.unwrap();
    let out: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(out.len(), 1);
    let ids = out[0].column_by_name("_id").unwrap().as_string::<i32>();
    let vals = out[0].column_by_name("val").unwrap().as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!((ids.value(0), ids.value(1)), ("20", "40"));
    assert_eq!(vals.values(), &[200, 400]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_store_chunk_reader_enforces_if_match_etag() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
    let mut buf = Vec::new();
    {
        let mut w = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }
    let path = ObjPath::from("data/part-0.parquet");
    let put_res = store.put(&path, object_store::PutPayload::from(Bytes::from(buf.clone()))).await.unwrap();
    let etag = put_res.e_tag.expect("in-memory store returns e_tag");

    let meta_in = store.head(&path).await.unwrap();
    let (meta, rows, size) = probe_s3_obj(store.clone(), "test-bucket", meta_in).await.unwrap();
    assert_eq!(rows, 3);
    assert_eq!(size, buf.len() as u64);
    assert_eq!(meta.uri, "s3://test-bucket/data/part-0.parquet");
    assert!(!meta.footer_hash.is_empty() && !meta.group_hash.is_empty());
    let fk: Key = meta.footer_hash.parse().unwrap();
    assert_eq!(
        meta.group_hash,
        fg_logic::value_edge::parquet_group_hash(&meta.uri, &meta.etag, meta.size, meta.mtime, 0, fk)
            .to_string()
    );

    // Mutate object -> stale ETag must fail If-Match!
    store.put(&path, object_store::PutPayload::from(Bytes::from(buf))).await.unwrap();
    let stale_reader = RemoteReader { src: RemoteSrc::S3 { store, path }, len: size, etag: Some(etag) };
    let err = tokio::task::spawn_blocking(move || ParquetRecordBatchReaderBuilder::try_new(stale_reader))
        .await
        .unwrap()
        .err()
        .expect("expected If-Match error");
    assert!(err.to_string().contains("If-Match"), "expected If-Match error, got: {err}");
}
