use crate::commit::StoreCatalog;
use crate::compact::repack_sparse_blob_pack;
use crate::objstore::Store;
use crate::store::*;
use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_model::edge::{
    BLOB_INLINE_MAX, BLOB_PACK_MAX, ChildEndOffsets, GcBudget, MAX_GROUP_ROWS, MIN_GROUP_ROWS, deletion_path,
    run_path, stats_path,
};
use fg_model::ids::{Domain, Key};
use object_store::{ObjectStoreExt, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("mos", DataType::Float64, false),
        Field::new("id", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Float64Array::from(vec![3.5, 4.2, 4.8])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["cat", "dog", "fox"])),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn group_epack_parquet_stats_masks_and_blob_pack_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    // 1. Group write + read + zone-map stats (real Lance columnar file ending in LANC!)
    let batch = sample_batch();
    let (g, stats) = write_group(&store, &batch).await.unwrap();
    let raw_g =
        store.inner.get(&Path::from(fg_model::edge::group_path(g))).await.unwrap().bytes().await.unwrap();
    assert!(raw_g.ends_with(b"LANC"), "expected real Lance columnar group file");
    assert_eq!(stats.row_count, 3);
    assert_eq!(stats.min_f64, Some(3.5));
    assert_eq!(stats.max_f64, Some(4.8));
    let back = read_group(&store, g).await.unwrap();
    assert_eq!(back[0].num_rows(), 3);
    let proj = read_group_projected(&store, g, &["id"]).await.unwrap();
    assert_eq!(proj[0].num_columns(), 1);
    assert_eq!(proj[0].schema().field(0).name(), "id");

    // 1a. write_group_with_tail + write_edge_with_tail embed tail bytes in 1 PUT (real Lance)
    let e0 = Key::derive(Domain::Edge, &[b"e0"]);
    let (g_tail, _, g_tr, _) = write_group_with_tail(&store, &batch, b"gtail").await.unwrap();
    assert_eq!(g_tr.end - g_tr.start, 5);
    assert_eq!(
        store.get(&Path::from(fg_model::edge::group_path(g_tail)), g_tr).await.unwrap(),
        &b"gtail"[..]
    );
    let (ep_path, _, e_tr) = write_edge_with_tail(&store, e0, g, &batch, b"etail").await.unwrap();
    let raw_e = store.inner.get(&Path::from(ep_path.as_str())).await.unwrap().bytes().await.unwrap();
    assert!(raw_e.ends_with(b"LANC"), "expected real Lance columnar edge file");
    assert_eq!(store.get(&Path::from(ep_path.as_str()), e_tr).await.unwrap(), &b"etail"[..]);
    assert_eq!(read_edge(&store, e0, g).await.unwrap()[0].num_rows(), 3);

    // 1b. compute_all_group_stats covers ALL columns (mos, id, text)
    let all_stats = compute_all_group_stats(g, &batch);
    assert_eq!(all_stats["mos"].min_f64, Some(3.5));
    assert_eq!(all_stats["id"].min_i64, Some(1));
    assert_eq!(all_stats["id"].max_i64, Some(3));
    assert_eq!(all_stats["text"].min_str.as_deref(), Some("cat"));
    assert_eq!(all_stats["text"].max_str.as_deref(), Some("fox"));

    // 2. Write-time .epack co-packing + range-GET read
    let e1 = Key::derive(Domain::Edge, &[b"e1"]);
    let e2 = Key::derive(Domain::Edge, &[b"e2"]);
    let raw = encode_batch(&batch).unwrap();
    assert!(EpackBuilder::should_pack(raw.len()));
    let mut epack = EpackBuilder::default();
    epack.add(e1, g, &raw);
    epack.add(e2, g, &raw);
    let epack_ref = epack.finish(&store, 1).await.unwrap();
    let got = read_epack_edge(&store, &epack_ref, e2, g).await.unwrap();
    assert_eq!(got[0].num_rows(), 3);

    // 3. Supergroup stats written as real typed columnar Parquet (PAR1 magic) and roundtripped
    let sg = Key::derive(Domain::Supergroup, &[&g.0]);
    write_supergroup_stats(&store, sg, e1, std::slice::from_ref(&stats)).await.unwrap();
    let pq_bytes = store.inner.get(&Path::from(stats_path(sg, e1))).await.unwrap().bytes().await.unwrap();
    assert!(pq_bytes.starts_with(b"PAR1"), "expected Parquet magic in stats file");
    let st_schema = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(pq_bytes)
        .unwrap()
        .schema()
        .clone();
    assert_eq!(st_schema.field(0).name(), "group");
    assert_eq!(st_schema.field(1).name(), "rows");
    assert_eq!(st_schema.field(4).name(), "min_f64");
    let loaded = read_supergroup_stats(&store, sg, e1).await.unwrap();
    assert_eq!(loaded, vec![stats]);

    // 4. Multi-blob BlobPackWriter: <=64 KiB inline, 64 KiB..=4 MiB packed, >4 MiB standalone
    let mut pw = BlobPackWriter::new(7);
    let small = Bytes::from(vec![1u8; 1024]);
    assert!(matches!(pw.add(&store, small).await.unwrap(), StoredBlob::Inline(_)));
    let med1 = Bytes::from(vec![0xAAu8; BLOB_INLINE_MAX + 512]);
    let med2 = Bytes::from(vec![0xBBu8; BLOB_INLINE_MAX + 1024]);
    let StoredBlob::External(d1) = pw.add(&store, med1.clone()).await.unwrap() else {
        panic!("expected packed")
    };
    let StoredBlob::External(d2) = pw.add(&store, med2.clone()).await.unwrap() else {
        panic!("expected packed")
    };
    let big = Bytes::from(vec![0xCCu8; BLOB_PACK_MAX + 16]);
    let StoredBlob::External(d_big) = pw.add(&store, big.clone()).await.unwrap() else {
        panic!("expected standalone")
    };
    assert!(d_big.is_standalone());
    let (pack_path, _idx) = pw.finish(&store).await.unwrap();
    assert!(pack_path.starts_with("blobs/07/") && pack_path.ends_with(".pack"));
    assert_eq!(read_heavy_blob(&store, d1, &BTreeMap::new(), None).await.unwrap(), med1);
    assert_eq!(read_heavy_blob(&store, d2, &BTreeMap::new(), None).await.unwrap(), med2);
    assert_eq!(read_heavy_blob(&store, d_big, &BTreeMap::new(), None).await.unwrap(), big);

    // 5. Simulate repack: delete pack 7, repack into pack 9 with pack_redirect + persisted blob_index
    store.inner.delete(&Path::from(blob_pack_path(7))).await.unwrap();
    repack_sparse_blob_pack(&store, &cat, 7, 9, &[(d2.blob_hash, med2.clone())], 500).await.unwrap();
    assert_eq!(read_heavy_blob(&store, d2, &BTreeMap::new(), Some(&cat)).await.unwrap(), med2);

    // 6. Persisted masks/<mask_hash>.lance (Zstd bitset) & Zstd delta-encoded spilled deletions
    let mh = Key::derive(Domain::Mask, &[b"m1"]);
    let bits = vec![true, false, true, true, false, false, true, false, true];
    write_mask(&store, mh, &bits).await.unwrap();
    let (got_bits, live_count) = read_mask(&store, mh).await.unwrap();
    assert_eq!(got_bits, bits);
    assert_eq!(live_count, 5);

    let offs: Vec<u32> = vec![10, 2, 100, 10, 5000, 42];
    let dh = write_spilled_deletion(&store, &offs).await.unwrap();
    let raw_del = store.inner.get(&Path::from(deletion_path(dh))).await.unwrap().bytes().await.unwrap();
    let bm = roaring::RoaringBitmap::deserialize_from(&raw_del[..]).expect("expected real RoaringBitmap");
    assert_eq!(bm.iter().collect::<Vec<u32>>(), vec![2, 10, 42, 100, 5000]);
    assert_eq!(read_spilled_deletion(&store, dh).await.unwrap(), vec![2, 10, 42, 100, 5000]);

    // 7. Persisted ChildEndOffsets (FGCO + Zstd delta-u64)
    let co = ChildEndOffsets::from_counts(&[2, 0, 5, 1, 100]);
    let co_path = write_child_offsets(&store, e1, g, &co).await.unwrap();
    let raw_co = store.inner.get(&Path::from(co_path)).await.unwrap().bytes().await.unwrap();
    assert!(raw_co.starts_with(b"FGCO"), "expected FGCO magic");
    assert_eq!(read_child_offsets(&store, e1, g).await.unwrap(), co);
}

#[tokio::test]
async fn fenced_gc_budgeted_run_parquet_split_and_orphan_age() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    let (g_dead1, _) = write_group(&store, &sample_batch()).await.unwrap();
    let batch2 = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![99, 100]))],
    )
    .unwrap();
    let (g_dead2, _) = write_group(&store, &batch2).await.unwrap();
    let p1 = fg_model::edge::group_path(g_dead1);
    let p2 = fg_model::edge::group_path(g_dead2);
    let owned = vec![(p1.clone(), 0i64), (p2.clone(), 0i64)];
    let live = BTreeSet::new();

    // Dry run reports without mutating
    let dry = execute_fenced_gc(&store, &cat, &owned, &live, 1000, 500, None, true).await.unwrap();
    assert_eq!(dry.tombstoned.len(), 2);
    assert!(cat.tombstones().await.unwrap().is_empty());

    // Pass 1: tombstones both
    let r1 = execute_fenced_gc(&store, &cat, &owned, &live, 1000, 500, Some(900), false).await.unwrap();
    assert_eq!(r1.tombstoned.len(), 2);
    assert!(r1.deleted.is_empty());

    // Pass 2a with max_duration_ms = Some(0): stops immediately without deleting.
    let r_zero = execute_fenced_gc_budgeted(
        &store,
        &cat,
        &owned,
        &live,
        1200,
        500,
        Some(1050),
        false,
        GcBudget { max_duration_ms: Some(0), ..Default::default() },
    )
    .await
    .unwrap();
    assert!(r_zero.deleted.is_empty());

    // Pass 2b with max_containers = Some(1): deletes only 1 container and prunes its tombstone!
    let r2 = execute_fenced_gc_budgeted(
        &store,
        &cat,
        &owned,
        &live,
        1200,
        500,
        Some(1050),
        false,
        GcBudget { max_containers: Some(1), ..Default::default() },
    )
    .await
    .unwrap();
    assert_eq!(r2.deleted.len(), 1);
    assert_eq!(cat.tombstones().await.unwrap().len(), 1);
    // Pass 3 deletes remaining container and prunes the last tombstone
    let remaining: Vec<_> = owned.iter().filter(|(p, _)| !r2.deleted.contains(p)).cloned().collect();
    let r3 = execute_fenced_gc_budgeted(
        &store,
        &cat,
        &remaining,
        &live,
        1300,
        500,
        Some(1050),
        false,
        GcBudget { max_bytes: Some(1 << 20), ..Default::default() },
    )
    .await
    .unwrap();
    assert_eq!(r3.deleted.len(), 1);
    assert!(cat.tombstones().await.unwrap().is_empty());
    assert!(read_group(&store, g_dead1).await.is_err());
    assert!(read_group(&store, g_dead2).await.is_err());

    // Inline (<=4 KiB) vs spilled (>4 KiB) Parquet run snapshots
    let small = b"{\"clips\":[\"g1\"]}".to_vec();
    record_run_snapshot(&store, &cat, "run-1", "demo", small.clone(), true, 1300).await.unwrap();
    assert_eq!(load_run_snapshot(&store, &cat, "run-1").await.unwrap(), Some(small));
    let big = vec![b'x'; 5000];
    record_run_snapshot(&store, &cat, "run-2", "demo", big.clone(), false, 1400).await.unwrap();
    let run_raw = store.inner.get(&Path::from(run_path("run-2"))).await.unwrap().bytes().await.unwrap();
    assert!(run_raw.starts_with(b"PAR1"), "expected Parquet magic in spilled run snapshot");
    let run_schema = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(run_raw)
        .unwrap()
        .schema()
        .clone();
    let col_names: Vec<&str> = run_schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(col_names, vec!["table_name", "group_hash", "rows", "base_cols", "edges_json", "epack_ref"]);
    assert_eq!(load_run_snapshot(&store, &cat, "run-2").await.unwrap(), Some(big));

    // split_byte_bounded respects MIN_GROUP_ROWS and caps at MAX_GROUP_ROWS
    let by_rows = split_byte_bounded(&sample_batch(), 1024, 2);
    assert_eq!(by_rows.len(), 2);
    assert_eq!(by_rows[0].num_rows() + by_rows[1].num_rows(), 3);
    assert_eq!(split_byte_bounded(&sample_batch(), 16, 10).len(), 3);
    let large_col = Int64Array::from_iter_values(0..(MIN_GROUP_ROWS as i64 * 2 + 10));
    let large_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(large_col)],
    )
    .unwrap();
    let splits = split_byte_bounded(&large_batch, 16, MAX_GROUP_ROWS + 500);
    assert_eq!(splits[0].num_rows(), MIN_GROUP_ROWS);

    // sweep_orphans respects min_age_ms and max_duration_ms
    let (g_orphan, _) = write_group(&store, &sample_batch()).await.unwrap();
    let now_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    let skipped = sweep_orphans(&store, "groups", &BTreeSet::new(), 10, 60_000, now_ms, None).await.unwrap();
    assert!(skipped.is_empty(), "fresh orphan should not be swept before min_age_ms");
    let timed_out = sweep_orphans(&store, "groups", &BTreeSet::new(), 10, 60_000, now_ms + 120_000, Some(0))
        .await
        .unwrap();
    assert!(timed_out.is_empty(), "zero duration budget should sweep nothing");
    let swept =
        sweep_orphans(&store, "groups", &BTreeSet::new(), 10, 60_000, now_ms + 120_000, None).await.unwrap();
    assert!(swept.contains(&fg_model::edge::group_path(g_orphan)));
}

#[tokio::test]
async fn streaming_standalone_blob_range_reads_and_no_legacy_pack_id() {
    assert_eq!(parse_blob_pack_id(&blob_pack_path(42)), Some(42));
    assert_eq!(parse_blob_pack_id("blobs/p42.pack"), None);

    let dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let cache = crate::diskcache::DiskCache::open(cache_dir.path(), 64 << 20).unwrap();
    let store =
        Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap().with_disk_cache(cache);
    let cat = StoreCatalog::open_memory().await.unwrap();

    // Stream a standalone blob in chunks without buffering it whole, then read a sub-range.
    let h = Key::derive(Domain::Cell, &[b"streamed-big"]);
    let (c1, c2, c3) = (vec![0x11u8; 4096], vec![0x22u8; 4096], vec![0x33u8; 4096]);
    let p = write_standalone_blob_stream(&store, h, &[&c1, &c2, &c3]).await.unwrap();
    assert!(p.starts_with("blobs/"));
    let desc = fg_model::edge::BlobDesc::standalone(h, 12288);
    let mid = read_heavy_blob_range(&store, None, &desc, 4094..4098).await.unwrap();
    assert_eq!(mid, vec![0x11, 0x11, 0x22, 0x22]);
    assert!(read_heavy_blob_range(&store, None, &desc, 100..20000).await.is_err());

    // Packed blob range read + fallback after repack redirect.
    let mut pw = BlobPackWriter::new(11);
    let mut payload = vec![0u8; BLOB_INLINE_MAX + 64];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    let StoredBlob::External(pd) = pw.add(&store, Bytes::from(payload.clone())).await.unwrap() else {
        panic!("expected packed")
    };
    pw.finish(&store).await.unwrap();
    assert_eq!(read_heavy_blob_range(&store, None, &pd, 100..120).await.unwrap(), payload[100..120]);
    store.inner.delete(&Path::from(blob_pack_path(11))).await.unwrap();
    repack_sparse_blob_pack(&store, &cat, 11, 12, &[(pd.blob_hash, Bytes::from(payload.clone()))], 900)
        .await
        .unwrap();
    assert_eq!(read_heavy_blob_range(&store, Some(&cat), &pd, 200..230).await.unwrap(), payload[200..230]);
}
