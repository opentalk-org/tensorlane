use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_compact::*;
use crate::ve_store::{
    EpackBuilder, encode_batch, read_edge, read_epack_edge, read_group, read_heavy_blob,
    read_supergroup_stats, write_edge, write_group, write_heavy_blob,
};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_logic::value_edge::supergroup_hash;
use fg_model::edge::CommitOp;
use fg_model::ids::{Domain, Key};
use object_store::ObjectStoreExt;
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn compaction_folds_groups_edges_and_persists_stats_without_recompute() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let base_schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
    let edge_schema = Arc::new(Schema::new(vec![Field::new("len", DataType::Int64, false)]));
    let edge = Key::derive(Domain::Edge, &[b"len"]);

    let b1 = RecordBatch::try_new(base_schema.clone(), vec![Arc::new(StringArray::from(vec!["cat", "dog"]))])
        .unwrap();
    let (g1, _) = write_group(&store, &b1).await.unwrap();
    let e1 = RecordBatch::try_new(edge_schema.clone(), vec![Arc::new(Int64Array::from(vec![3, 3]))]).unwrap();
    write_edge(&store, edge, g1, &e1).await.unwrap();

    let b2 =
        RecordBatch::try_new(base_schema.clone(), vec![Arc::new(StringArray::from(vec!["wolf"]))]).unwrap();
    let (g2, _) = write_group(&store, &b2).await.unwrap();
    let e2 = RecordBatch::try_new(edge_schema.clone(), vec![Arc::new(Int64Array::from(vec![4]))]).unwrap();
    write_edge(&store, edge, g2, &e2).await.unwrap();

    cat.commit(
        &store,
        vec![
            CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g1 },
            CommitOp::AppendSource { source_id: "cases".into(), seq: 2, group: g2 },
            CommitOp::DeleteRows {
                source_id: "cases".into(),
                seq: 1,
                del_seq: 1,
                added_offsets: vec![1], // delete "dog"
                spilled_hash: None,
            },
        ],
        100,
    )
    .await
    .unwrap();

    let g_clean = compact_source_groups(&store, &cat, "cases", &[1, 2], &[edge], 200).await.unwrap();
    let clean_base = read_group(&store, g_clean).await.unwrap();
    let clean_edge = read_edge(&store, edge, g_clean).await.unwrap();
    assert_eq!(clean_base[0].num_rows(), 2); // "cat", "wolf"
    assert_eq!(clean_edge[0].num_rows(), 2); // 3, 4
    let lens = clean_edge[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((lens.value(0), lens.value(1)), (3, 4));

    // Verify compacted group & edge zone-map stats were persisted as Parquet!
    let sg = supergroup_hash(&[g_clean]);
    let base_stats = read_supergroup_stats(&store, sg, g_clean).await.unwrap();
    assert_eq!(base_stats.len(), 1);
    assert_eq!(base_stats[0].row_count, 2);
    assert_eq!(base_stats[0].min_str.as_deref(), Some("cat"));
    assert_eq!(base_stats[0].max_str.as_deref(), Some("wolf"));
    let edge_stats = read_supergroup_stats(&store, sg, edge).await.unwrap();
    assert_eq!(edge_stats[0].min_i64, Some(3));
    assert_eq!(edge_stats[0].max_i64, Some(4));

    // Verify sparse blob-pack repacking records pack_redirect + blob_index run & resolves NotFound.
    let wav = Bytes::from_static(b"wav-audio");
    let desc = write_heavy_blob(&store, 1, wav.clone()).await.unwrap();
    repack_sparse_blob_pack(&store, &cat, 1, 2, &[(desc.blob_hash, wav.clone())], 300).await.unwrap();
    assert_eq!(cat.pack_redirects().await.unwrap().get(&1), Some(&2));
    store.inner.delete(&object_store::path::Path::from(crate::ve_store::blob_pack_path(1))).await.unwrap();
    assert_eq!(read_heavy_blob(&store, desc, &BTreeMap::new(), Some(&cat)).await.unwrap(), wav);
}

#[tokio::test]
async fn find_sparse_packs_and_repack_sparse_epack() {
    let sparse = find_sparse_packs(&[
        ("p_full.pack".into(), 100, 100),
        ("p_half.pack".into(), 100, 50),   // exactly 50% dead -> NOT >50%
        ("p_sparse.pack".into(), 100, 49), // 51% dead -> trigger!
        ("p_empty.pack".into(), 0, 0),
    ]);
    assert_eq!(sparse, vec!["p_sparse.pack".to_string()]);

    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let b_live = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7, 8]))]).unwrap();
    let b_dead = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))]).unwrap();
    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let g2 = Key::derive(Domain::Group, &[b"g2"]);
    let sg = supergroup_hash(&[g1]);
    let e1 = Key::derive(Domain::Edge, &[b"e1"]);
    let e2 = Key::derive(Domain::Edge, &[b"e2"]);

    let mut eb = EpackBuilder::default();
    eb.add(e1, g1, &encode_batch(&b_live).unwrap());
    eb.add(e2, g2, &encode_batch(&b_dead).unwrap());
    let old_ref = eb.finish(&store, 1).await.unwrap();

    let new_ref = repack_sparse_epack(&store, &cat, &old_ref, 2, &[(sg, e1, g1)], 500).await.unwrap();
    assert_ne!(new_ref, old_ref);
    let got = read_epack_edge(&store, &new_ref, e1, g1).await.unwrap();
    assert_eq!(got[0].num_rows(), 2);
    assert!(cat.all_live_containers().await.unwrap().contains(&new_ref));
}

#[tokio::test]
async fn truncate_commits_before_deletes_only_older_commits() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();
    assert_eq!(truncate_commits_before(&store, 5).await.unwrap(), 0);

    for seq in 1u64..=4 {
        let g = Key::derive(Domain::Group, &[&seq.to_le_bytes()]);
        cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq, group: g }], 100)
            .await
            .unwrap();
    }
    assert_eq!(truncate_commits_before(&store, 3).await.unwrap(), 2);
    for seq in 1..=2 {
        let p = object_store::path::Path::from(fg_model::edge::commit_path(seq));
        assert!(store.head(&p).await.unwrap().is_none(), "seq {seq} should be deleted");
    }
    for seq in 3..=4 {
        let p = object_store::path::Path::from(fg_model::edge::commit_path(seq));
        assert!(store.head(&p).await.unwrap().is_some(), "seq {seq} should remain");
    }
    assert_eq!(truncate_commits_before(&store, 3).await.unwrap(), 0);
}
