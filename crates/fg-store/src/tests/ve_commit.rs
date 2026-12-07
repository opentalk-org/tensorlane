use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_store::{blob_pack_path, read_spilled_deletion};
use bytes::Bytes;
use fg_model::edge::{CommitOp, CommitRecord, DelBitmap, DoneBits, commit_path, group_path};
use fg_model::ids::{Domain, Key};
use object_store::{ObjectStoreExt, PutPayload, path::Path};

#[tokio::test]
async fn commit_log_replays_after_crash_and_fences_split_brain() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat1 = VeCatalog::open_memory().await.unwrap();

    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let s1 = Key::derive(Domain::Supergroup, &[&g1.0]);
    let fn1 = Key::derive(Domain::Op, &[b"upper"]);
    let mask = fg_logic::value_edge::all_mask();
    let mut bits = DoneBits::default();
    bits.set(0);

    cat1.commit(
        &store,
        vec![
            CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g1 },
            CommitOp::SetSupergroupDone { supergroup: s1, canon_fn: fn1, mask, del_seq: 0, done_bits: bits },
            CommitOp::RegisterKeyMapRun {
                map_id: "blob_index".into(),
                level: 0,
                run_ref: "blobs/p1.pack".into(),
            },
        ],
        1000,
    )
    .await
    .unwrap();

    // Verify FGCB + Zstd binary frame on disk.
    let raw = store.inner.get(&Path::from(commit_path(1))).await.unwrap().bytes().await.unwrap();
    assert!(raw.starts_with(b"FGCB"), "expected FGCB zstd frame");

    // Also write a legacy plain-JSON commit at seq=2 to verify backwards-compat replay.
    let legacy = CommitRecord {
        seq: 2,
        epoch: 0,
        timestamp_ms: 1500,
        ops: vec![CommitOp::SetFnKeep { new_fn: Key::derive(Domain::Op, &[b"upper_v2"]), old_fn: fn1 }],
    };
    let legacy_bytes = serde_json::to_vec(&legacy).unwrap();
    store.inner.put(&Path::from(commit_path(2)), PutPayload::from(Bytes::from(legacy_bytes))).await.unwrap();

    // Fresh catalog simulates SQLite loss: takeover replays both FGCB and legacy JSON, then writes EpochFence!
    let cat2 = VeCatalog::open_memory().await.unwrap();
    let epoch = cat2.takeover_and_replay(&store, "host-b", 2000).await.unwrap();
    assert_eq!(epoch, 1);
    assert_eq!(cat2.last_commit_seq().await.unwrap(), 3);
    assert_eq!(cat2.supergroup_done(s1, fn1, mask, 0).await.unwrap(), bits);
    assert_eq!(cat2.source_groups("cases").await.unwrap().len(), 1);
    assert_eq!(cat2.key_map_runs("blob_index").await.unwrap(), vec![(0, "blobs/p1.pack".into())]);
    assert_eq!(cat2.keep_map().await.unwrap().canon_fn(Key::derive(Domain::Op, &[b"upper_v2"])), fn1);

    // Zombie cat1 (still at last_commit_seq=1) tries to commit at seq=2 -> FENCED!
    let err = cat1
        .commit(&store, vec![CommitOp::AppendSource { source_id: "cases".into(), seq: 2, group: g1 }], 2500)
        .await
        .unwrap_err();
    assert!(matches!(err, fg_model::Error::Conflict(_)), "expected Conflict, got {err:?}");
}

#[tokio::test]
async fn compaction_cas_rejects_concurrent_delete() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();
    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let g2 = Key::derive(Domain::Group, &[b"g2"]);

    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g1 }], 100)
        .await
        .unwrap();
    cat.commit(
        &store,
        vec![CommitOp::DeleteRows {
            source_id: "cases".into(),
            seq: 1,
            del_seq: 1,
            added_offsets: vec![5, 42],
            spilled_hash: None,
        }],
        200,
    )
    .await
    .unwrap();

    let err = cat
        .commit(
            &store,
            vec![CommitOp::CompactSource {
                source_id: "cases".into(),
                old_seqs: vec![(1, 0)],
                new_seq: 2,
                new_group: g2,
            }],
            300,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, fg_model::Error::Conflict(_)));

    cat.commit(
        &store,
        vec![CommitOp::CompactSource {
            source_id: "cases".into(),
            old_seqs: vec![(1, 1)],
            new_seq: 2,
            new_group: g2,
        }],
        400,
    )
    .await
    .unwrap();
    let groups = cat.source_groups("cases").await.unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].group, g2);
}

#[tokio::test]
async fn tombstoned_containers_rejected_across_all_commit_ops() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let g_live = Key::derive(Domain::Group, &[b"live"]);
    let g_dead = Key::derive(Domain::Group, &[b"dead"]);
    let sg = Key::derive(Domain::Supergroup, &[&g_live.0]);
    let edge = Key::derive(Domain::Edge, &[b"e"]);

    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq: 1, group: g_live }], 100)
        .await
        .unwrap();
    cat.commit(
        &store,
        vec![
            CommitOp::Tombstone { container_ref: "blobs/p1.pack".into(), tombstoned_at_ms: 500 },
            CommitOp::Tombstone { container_ref: group_path(g_dead), tombstoned_at_ms: 500 },
            CommitOp::Tombstone { container_ref: "epacks/000000000001.epack".into(), tombstoned_at_ms: 500 },
            CommitOp::Tombstone { container_ref: "runs/r1.parquet".into(), tombstoned_at_ms: 500 },
        ],
        500,
    )
    .await
    .unwrap();

    let rejected_ops = vec![
        CommitOp::SetExternalPin {
            owner_project: "a".into(),
            container_ref: "blobs/p1.pack".into(),
            held_by_project: "b".into(),
        },
        CommitOp::AppendSource { source_id: "s".into(), seq: 2, group: g_dead },
        CommitOp::CompactSource {
            source_id: "s".into(),
            old_seqs: vec![(1, 0)],
            new_seq: 2,
            new_group: g_dead,
        },
        CommitOp::SetSupergroupEpack { supergroup: sg, edge, epack_ref: "epacks/000000000001.epack".into() },
        CommitOp::RecordRun {
            run_id: "r1".into(),
            project: "p".into(),
            snapshot_inline: None,
            snapshot_path: Some("runs/r1.parquet".into()),
            pinned: false,
        },
    ];
    for op in rejected_ops {
        let err = cat.commit(&store, vec![op], 600).await.unwrap_err();
        assert!(matches!(err, fg_model::Error::Conflict(_)), "expected Conflict, got {err:?}");
    }
}

#[tokio::test]
async fn delete_rows_auto_spills_above_4kib_and_batch_done_and_live_containers() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let sg1 = Key::derive(Domain::Supergroup, &[&g1.0]);
    let sg2 = Key::derive(Domain::Supergroup, &[b"sg2"]);
    let fn1 = Key::derive(Domain::Op, &[b"f1"]);
    let mask = fg_logic::value_edge::all_mask();
    let mut b1 = DoneBits::default();
    b1.set(3);
    let mut b2 = DoneBits::default();
    b2.set(7);

    // 1025 offsets = 4100 bytes > 4096 -> auto-spill to deletions/<hash>.roaring!
    let offsets: Vec<u32> = (0..1025).map(|i| i * 2).collect();
    cat.commit(
        &store,
        vec![
            CommitOp::AppendSource { source_id: "s".into(), seq: 1, group: g1 },
            CommitOp::SetSupergroupDone { supergroup: sg1, canon_fn: fn1, mask, del_seq: 0, done_bits: b1 },
            CommitOp::SetSupergroupDone { supergroup: sg2, canon_fn: fn1, mask, del_seq: 0, done_bits: b2 },
            CommitOp::SetSupergroupEpack {
                supergroup: sg1,
                edge: fn1,
                epack_ref: "epacks/000000000009.epack".into(),
            },
            CommitOp::RegisterKeyMapRun {
                map_id: "idx".into(),
                level: 0,
                run_ref: "index/idx/r0.lsm".into(),
            },
            CommitOp::RecordRun {
                run_id: "run-9".into(),
                project: "p".into(),
                snapshot_inline: None,
                snapshot_path: Some("runs/run-9.parquet".into()),
                pinned: true,
            },
            CommitOp::SetExternalPin {
                owner_project: "a".into(),
                container_ref: blob_pack_path(10),
                held_by_project: "b".into(),
            },
            CommitOp::SetPackRedirect { old_pack_id: 10, new_pack_id: 20 },
        ],
        100,
    )
    .await
    .unwrap();

    cat.commit(
        &store,
        vec![CommitOp::DeleteRows {
            source_id: "s".into(),
            seq: 1,
            del_seq: 1,
            added_offsets: offsets.clone(),
            spilled_hash: None,
        }],
        200,
    )
    .await
    .unwrap();

    let groups = cat.source_groups("s").await.unwrap();
    let DelBitmap::Spilled { hash, .. } = groups[0].del_bitmap else {
        panic!("expected spilled deletion bitmap, got {:?}", groups[0].del_bitmap);
    };
    assert_eq!(read_spilled_deletion(&store, hash).await.unwrap(), offsets);

    // Batched supergroup_done lookup (2 hits + 1 miss, preserving order).
    let sg_miss = Key::derive(Domain::Supergroup, &[b"miss"]);
    let batch = cat
        .supergroup_done_batch(&[(sg1, fn1, mask, 0), (sg_miss, fn1, mask, 0), (sg2, fn1, mask, 0)])
        .await
        .unwrap();
    assert_eq!(batch, vec![b1, DoneBits::default(), b2]);

    // all_live_containers merges all 5 tables + follows pack_redirect (10 -> 20).
    let live = cat.all_live_containers().await.unwrap();
    assert!(live.contains(&group_path(g1)));
    assert!(live.contains(&fg_model::edge::deletion_path(hash)));
    assert!(live.contains("epacks/000000000009.epack"));
    assert!(live.contains("index/idx/r0.lsm"));
    assert!(live.contains("runs/run-9.parquet"));
    assert!(live.contains(&blob_pack_path(10)));
    assert!(live.contains(&blob_pack_path(20)));
}
