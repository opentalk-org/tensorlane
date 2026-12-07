use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_store::*;
use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_model::ids::{Domain, Key};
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
async fn group_epack_stats_and_blob_hint_fallback_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();

    // 1. Group write + read + zone-map stats
    let batch = sample_batch();
    let (g, stats) = write_group(&store, &batch).await.unwrap();
    assert_eq!(stats.row_count, 3);
    assert_eq!(stats.min_f64, Some(3.5));
    assert_eq!(stats.max_f64, Some(4.8));
    let back = read_group(&store, g).await.unwrap();
    assert_eq!(back[0].num_rows(), 3);

    // 2. Write-time .epack co-packing (1 PUT for multiple tiny edges)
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

    // 3. Supergroup stats roundtrip
    let sg = Key::derive(Domain::Supergroup, &[&g.0]);
    write_supergroup_stats(&store, sg, e1, &[stats.clone()]).await.unwrap();
    let loaded = read_supergroup_stats(&store, sg, e1).await.unwrap();
    assert_eq!(loaded, vec![stats]);

    // 4. 32B BlobDesc hint direct read + fallback to blob_index after repack
    let data = Bytes::from_static(b"audio-bytes-payload");
    let desc = write_heavy_blob(&store, 7, data.clone()).await.unwrap();
    assert_eq!(read_heavy_blob(&store, desc, &BTreeMap::new()).await.unwrap(), data);

    // Simulate repack: pack 7 deleted, moved to pack 9 in blob_index!
    store.inner.delete(&object_store::path::Path::from("blobs/p7.pack")).await.unwrap();
    let desc_new = write_heavy_blob(&store, 9, data.clone()).await.unwrap();
    let blob_index = BTreeMap::from([(desc.blob_hash, (9u64, 0u32, desc_new.hint_len))]);
    assert_eq!(read_heavy_blob(&store, desc, &blob_index).await.unwrap(), data);
}

#[tokio::test]
async fn fenced_gc_dry_run_tombstone_and_post_lease_delete() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let (g_dead, _) = write_group(&store, &sample_batch()).await.unwrap();
    let dead_path = fg_model::edge::group_path(g_dead);
    let owned = vec![(dead_path.clone(), 0i64)];
    let live = BTreeSet::new();

    // Dry run reports without deleting or tombstoning
    let dry = execute_fenced_gc(&store, &cat, &owned, &live, 1000, 500, None, true).await.unwrap();
    assert_eq!(dry.tombstoned, vec![dead_path.clone()]);
    assert!(cat.tombstones().await.unwrap().is_empty());

    // Pass 1: tombstones dead_path (file still exists on disk)
    let r1 = execute_fenced_gc(&store, &cat, &owned, &live, 1000, 500, Some(900), false).await.unwrap();
    assert_eq!(r1.tombstoned, vec![dead_path.clone()]);
    assert!(r1.deleted.is_empty());
    assert!(read_group(&store, g_dead).await.is_ok());

    // Pass 2 (after pre-tombstone leases finished): deletes file!
    let r2 = execute_fenced_gc(&store, &cat, &owned, &live, 1200, 500, Some(1050), false).await.unwrap();
    assert_eq!(r2.deleted, vec![dead_path]);
    assert!(read_group(&store, g_dead).await.is_err());

    // Inline (<=4 KiB) vs spilled (>4 KiB) run snapshots + byte-bounded split + orphan sweep
    let small = b"{\"clips\":[\"g1\"]}".to_vec();
    record_run_snapshot(&store, &cat, "run-1", "demo", small.clone(), true, 1300).await.unwrap();
    assert_eq!(load_run_snapshot(&store, &cat, "run-1").await.unwrap(), Some(small));
    let big = vec![b'x'; 5000];
    record_run_snapshot(&store, &cat, "run-2", "demo", big.clone(), false, 1400).await.unwrap();
    assert_eq!(load_run_snapshot(&store, &cat, "run-2").await.unwrap(), Some(big));

    let by_rows = split_byte_bounded(&sample_batch(), 1024, 2);
    assert_eq!(by_rows.len(), 2);
    assert_eq!(by_rows[0].num_rows() + by_rows[1].num_rows(), 3);
    assert_eq!(split_byte_bounded(&sample_batch(), 16, 10).len(), 3);

    let (g_orphan, _) = write_group(&store, &sample_batch()).await.unwrap();
    let swept = sweep_orphans(&store, "groups", &BTreeSet::new(), 10).await.unwrap();
    assert!(swept.contains(&fg_model::edge::group_path(g_orphan)));
}
