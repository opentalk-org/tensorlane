use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_compact::*;
use crate::ve_store::{read_edge, read_group, write_edge, write_group};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use fg_model::edge::CommitOp;
use fg_model::ids::{Domain, Key};
use std::sync::Arc;

#[tokio::test]
async fn compaction_folds_groups_and_sibling_edges_without_recompute() {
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

    // Verify sparse blob-pack repacking records pack_redirect + blob_index run.
    let h = Key::derive(Domain::Cell, &[b"wav"]);
    repack_sparse_blob_pack(&store, &cat, 1, 2, &[(h, Bytes::from_static(b"wav"))], 300).await.unwrap();
    assert_eq!(cat.pack_redirects().await.unwrap().get(&1), Some(&2));
}
