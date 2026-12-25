mod common;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch};
use common::{batch, schema, store};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_graph::{Field, LineageId, TargetPort, TypeSpec};
use tl_pack::ArtifactReader;
use tl_storage::Local;
use tl_store::{Edit, Editable, MediaReader, Store};
use tl_work::Scan;

#[tokio::test]
async fn direct_blob_put_range_read_and_pending_ttl_gc() -> tl_core::Result<()> {
    let root = tempfile::tempdir().unwrap();
    let (local, mut deleter) = Local::open(root.path().join("objects"), 4, 128 << 20).unwrap();
    let s = Store::create(root.path().join("catalog"), local).unwrap();

    // Put two blobs: one will remain an orphan, one will be attached to a committed row.
    let orphan_bytes: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
    let committed_bytes: Vec<u8> = (0..100_000).map(|i| ((i * 7 + 13) % 251) as u8).collect();
    let orphan = s.put_blob_direct(&orphan_bytes, 300).await?;
    let committed = s.put_blob_direct(&committed_bytes, 300).await?;

    assert_eq!(orphan.descriptor.len(), 52);
    assert_eq!(orphan.length, orphan_bytes.len() as u64);
    assert_eq!(committed.descriptor.len(), 52);
    assert_eq!(committed.length, committed_bytes.len() as u64);

    // Verify Range reads directly via descriptor.
    let slice = s.read_blob_range(&committed.descriptor, 1024..2048).await?;
    assert_eq!(slice.as_ref(), &committed_bytes[1024..2048]);
    assert!(s.read_blob_range(&committed.descriptor, 2048..2048).await.is_err());

    // Verify blind MediaReader authorization & forged descriptor rejection.
    let (len, reader) = s.authorize_blob_descriptor(&committed.descriptor)?;
    assert_eq!(len, committed_bytes.len() as u64);
    let MediaReader::Local(read_fn) = reader else {
        panic!("expected local MediaReader");
    };
    let head_bytes = read_fn(0..512).await?;
    assert_eq!(head_bytes.as_ref(), &committed_bytes[..512]);
    let mut forged = committed.descriptor.clone();
    forged[0] ^= 0xff;
    assert!(s.authorize_blob_descriptor(&forged).is_err());

    // Commit `committed` into an external table column with a FixedSizeBinary(52) blob descriptor.
    let mut id_field = Field::new("id", TypeSpec::Int);
    id_field.key = true;
    let blob_schema = vec![id_field, Field::new("media", TypeSpec::Blob)];
    let desc_arr =
        FixedSizeBinaryArray::try_from_iter([committed.descriptor.as_slice()].into_iter()).unwrap();
    let row = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("media", Arc::new(desc_arr) as ArrayRef),
    ])
    .unwrap();
    let table_id = LineageId("media-ext".into());
    let root_tbl = s.tables().ingest(&table_id, &blob_schema, &row).await?;
    s.history().put_source(&s.head("main")?, &table_id, &root_tbl)?;

    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    // Before TTL expires, both blobs are protected from GC.
    assert!(s.is_blob_protected(&orphan.hash, now)?);
    assert!(s.is_blob_protected(&committed.hash, now)?);
    assert_eq!(s.sweep_expired_pending_blobs(now)?, 0);

    // After TTL expires, orphan is no longer protected, committed blob STILL IS!
    let after_ttl = now + 600;
    assert!(!s.is_blob_protected(&orphan.hash, after_ttl)?);
    assert!(s.is_blob_protected(&committed.hash, after_ttl)?);

    let reclaimed_logical = s.sweep_expired_pending_blobs(after_ttl)?;
    assert_eq!(reclaimed_logical, orphan_bytes.len() as u64);
    let deleted_physical = s.collector().sweep(&mut deleter).await?;
    assert!(deleted_physical >= orphan_bytes.len() as u64);

    // Orphan is gone; committed blob remains intact and readable!
    assert!(s.read_blob_range(&orphan.descriptor, 0..16).await.is_err());
    let still_there = s.read_blob_range(&committed.descriptor, 50_000..50_512).await?;
    assert_eq!(still_there.as_ref(), &committed_bytes[50_000..50_512]);
    Ok(())
}

#[tokio::test]
async fn commit_deltas_skips_unchanged_blocks_and_tracks_add_update_delete() -> tl_core::Result<()> {
    let (_root, s) = store();
    let id = LineageId("events".into());
    let target = TargetPort { node: id.clone(), port: None };
    // 5 full blocks (10,240 rows).
    let n = 5 * 2048;
    let initial =
        s.tables().ingest(&id, &schema(), &batch((0..n).collect(), (0..n).map(|i| i * 10).collect())).await?;
    let c0 = s.history().put_source(&s.head("main")?, &id, &initial)?;

    // Append 5 rows -> creates block 5; blocks 0..5 are untouched.
    let c1 = s
        .edit(s.head("main")?, target.clone(), Edit::Append(batch((n..n + 5).collect(), vec![999; 5])))
        .await?;
    let before_gets = s.traffic().gets;
    let deltas = s.commit_deltas("main", target.clone(), Some(&c0)).await?;
    let after_gets = s.traffic().gets;
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].0.commit_id, c1);
    assert_eq!(deltas[0].0.parent_commit_id.as_deref(), Some(c0.as_str()));
    assert_eq!(deltas[0].0.rows_added, 5);
    assert_eq!(deltas[0].0.rows_updated, 0);
    assert_eq!(deltas[0].0.rows_deleted, 0);
    assert_eq!(deltas[0].1.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    // Block 5 has 2 columns packed in 1 pack; unchanged blocks 0..4 must NOT be read.
    assert!(
        after_gets - before_gets <= 2,
        "expected <= 2 reads for 1 new block, got {}",
        after_gets - before_gets
    );

    // Upsert 1 existing row in block 2 (id = 4500) + 2 new rows.
    let c2 = s
        .edit(
            s.head("main")?,
            target.clone(),
            Edit::Upsert(batch(vec![4500, n + 5, n + 6], vec![7777, 1, 2])),
        )
        .await?;
    let d2 = s.commit_deltas("main", target.clone(), Some(&c1)).await?;
    assert_eq!(d2.len(), 1);
    assert_eq!(d2[0].0.commit_id, c2);
    assert_eq!(d2[0].0.rows_added, 2);
    assert_eq!(d2[0].0.rows_updated, 1);
    assert_eq!(d2[0].0.rows_deleted, 0);
    assert_eq!(d2[0].1.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

    // Delete 3 rows from block 0.
    let del_keys = batch(vec![0, 5, 10], vec![0, 0, 0]).project(&[0]).unwrap();
    let c3 = s.edit(s.head("main")?, target.clone(), Edit::DeleteKeys(del_keys)).await?;
    let d3 = s.commit_deltas("main", target.clone(), Some(&c2)).await?;
    assert_eq!(d3.len(), 1);
    assert_eq!(d3[0].0.commit_id, c3);
    assert_eq!(d3[0].0.rows_added, 0);
    assert_eq!(d3[0].0.rows_updated, 0);
    assert_eq!(d3[0].0.rows_deleted, 3);

    // Full cursor replay since c0 yields all 3 commits in order.
    let replay = s.commit_deltas("main", target, Some(&c0)).await?;
    assert_eq!(replay.len(), 3);
    assert_eq!(replay[0].0.commit_id, c1);
    assert_eq!(replay[1].0.commit_id, c2);
    assert_eq!(replay[2].0.commit_id, c3);
    Ok(())
}

#[tokio::test]
async fn compact_external_merges_blocks_preserving_ids_order_keys_and_hwm() -> tl_core::Result<()> {
    let (_root, s) = store();
    let id = LineageId("fragmented".into());
    let target = TargetPort { node: id.clone(), port: None };
    let first = s.tables().ingest(&id, &schema(), &batch(vec![1, 2, 3], vec![10, 20, 30])).await?;
    s.history().put_source(&s.head("main")?, &id, &first)?;

    // Append 9 small micro-batches (total 10 fragmented blocks, 30 rows).
    for b in 1..10i64 {
        let base = b * 3 + 1;
        s.edit(
            s.head("main")?,
            target.clone(),
            Edit::Append(batch(
                vec![base, base + 1, base + 2],
                vec![base * 10, (base + 1) * 10, (base + 2) * 10],
            )),
        )
        .await?;
    }
    // Delete 2 rows to create permanent row-ID holes (next_id = 30, live rows = 28).
    let del = batch(vec![2, 14], vec![0, 0]).project(&[0]).unwrap();
    let pre_commit = s.edit(s.head("main")?, target.clone(), Edit::DeleteKeys(del)).await?;

    let pre_root = s.history().snapshot(&pre_commit)?.nodes[&id].tables[""].root.clone().unwrap();
    assert_eq!(pre_root.blocks, 10);
    assert_eq!(pre_root.rows, 28);
    let mut expected_ids = Vec::new();
    for i in 0..pre_root.blocks {
        expected_ids.extend(s.tables().row_ids(&pre_root.content, i)?);
    }
    let pre_rows: Vec<(i64, i64)> = scan_pairs(&s, &pre_root.content).await?;

    // Below threshold -> no-op.
    assert!(s.collector().compact_external("main", target.clone(), 20).await?.is_none());

    // Compact with min_blocks = 4 -> merges 10 blocks into 1 consolidated block!
    let compacted_commit =
        s.collector().compact_external("main", target.clone(), 4).await?.expect("compaction should commit");
    let post_root = s.history().snapshot(&compacted_commit)?.nodes[&id].tables[""].root.clone().unwrap();
    assert_eq!(post_root.blocks, 1);
    assert_eq!(post_root.rows, 28);

    // Permanent row IDs and row ordering are 100% preserved!
    let post_ids = s.tables().row_ids(&post_root.content, 0)?;
    assert_eq!(post_ids, expected_ids);
    let post_rows = scan_pairs(&s, &post_root.content).await?;
    assert_eq!(post_rows, pre_rows);

    // Changefeed across compaction commit emits zero spurious changes!
    let compact_deltas = s.commit_deltas("main", target.clone(), Some(&pre_commit)).await?;
    assert!(compact_deltas.is_empty(), "compaction should emit zero logical deltas");

    // Subsequent append respects preserved high-water mark (next_id == 30) and
    // subsequent upsert finds existing keys in the rebuilt key index!
    let c_app = s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![100], vec![1000]))).await?;
    let app_root = s.history().snapshot(&c_app)?.nodes[&id].tables[""].root.clone().unwrap();
    assert_eq!(s.tables().row_ids(&app_root.content, 1)?, vec![30]);

    let c_ups = s.edit(s.head("main")?, target, Edit::Upsert(batch(vec![15], vec![9999]))).await?;
    let ups_root = s.history().snapshot(&c_ups)?.nodes[&id].tables[""].root.clone().unwrap();
    let final_rows = scan_pairs(&s, &ups_root.content).await?;
    assert!(final_rows.contains(&(15, 9999)));
    assert_eq!(final_rows.len(), 29);
    Ok(())
}

async fn scan_pairs(s: &Store<Local>, root: &String) -> tl_core::Result<Vec<(i64, i64)>> {
    let batches: Vec<RecordBatch> =
        s.scan(Scan { root, schema: &schema(), projection: &[0, 1] }).try_collect().await?;
    let mut out = Vec::new();
    for b in batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let vals = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            out.push((ids.value(i), vals.value(i)));
        }
    }
    Ok(out)
}
