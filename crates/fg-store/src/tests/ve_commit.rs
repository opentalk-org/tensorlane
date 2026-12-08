use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_store::{blob_pack_path, read_spilled_deletion, record_run_snapshot};
use bytes::Bytes;
use fg_model::edge::{
    CommitOp, CommitRecord, DelBitmap, DoneBits, RunSnapshotEntry, commit_path, edge_path, group_path,
};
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
    let gs_del = cat.source_groups("cases").await.unwrap();
    assert_eq!(gs_del[0].del_bitmap, DelBitmap::Inline(vec![5, 42]));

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
    let DelBitmap::Spilled { hash, count } = groups[0].del_bitmap else {
        panic!("expected spilled deletion bitmap, got {:?}", groups[0].del_bitmap);
    };
    assert_eq!(count, 1025);
    assert_eq!(read_spilled_deletion(&store, hash).await.unwrap(), offsets);

    // supergroup_epacks reloads epack pointers by supergroup hash.
    let epacks = cat.supergroup_epacks(&sg1.to_string()).await.unwrap();
    assert_eq!(epacks.get(&fn1.to_string()).map(String::as_str), Some("epacks/000000000009.epack"));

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

#[tokio::test]
async fn live_containers_parses_inline_and_spilled_runs_and_guards_redirect_and_prunes_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let g_in = Key::derive(Domain::Group, &[b"snap_inline_g"]);
    let e_in = Key::derive(Domain::Edge, &[b"snap_inline_e"]);
    let g_sp = Key::derive(Domain::Group, &[b"snap_spilled_g"]);
    let e_sp = Key::derive(Domain::Edge, &[b"snap_spilled_e"]);

    // Inline run snapshot (Vec<RunSnapshotEntry>)
    let inline_entries = vec![RunSnapshotEntry {
        source_id: "src".into(),
        supergroups: vec![g_in],
        edges: vec![("col".into(), e_in), ("epacks/000000000077.epack".into(), e_in)],
    }];
    record_run_snapshot(&store, &cat, "run-in", "p", serde_json::to_vec(&inline_entries).unwrap(), true, 10)
        .await
        .unwrap();

    // Spilled run snapshot (> 4 KiB Parquet)
    let mut spilled_entries = vec![RunSnapshotEntry {
        source_id: "src".into(),
        supergroups: vec![g_sp],
        edges: vec![("col".into(), e_sp)],
    }];
    for i in 0..80 {
        spilled_entries.push(RunSnapshotEntry {
            source_id: format!("pad-{i:04}-{}", "x".repeat(40)),
            supergroups: vec![],
            edges: vec![],
        });
    }
    let spilled_bytes = serde_json::to_vec(&spilled_entries).unwrap();
    assert!(spilled_bytes.len() > fg_model::edge::INLINE_SNAPSHOT_MAX);
    record_run_snapshot(&store, &cat, "run-sp", "p", spilled_bytes, true, 20).await.unwrap();

    let live_inline = cat.all_live_containers().await.unwrap();
    assert!(live_inline.contains(&group_path(g_in)));
    assert!(live_inline.contains(&edge_path(e_in, g_in)));
    assert!(live_inline.contains("epacks/000000000077.epack"));

    let live_full = cat.all_live_containers_with_store(&store).await.unwrap();
    assert!(live_full.contains(&group_path(g_sp)));
    assert!(live_full.contains(&edge_path(e_sp, g_sp)));

    // SetPackRedirect to a tombstoned new_pack_id must fail; ensure_containers_live must fail; prune_tombstones clears it.
    let dead_pack = blob_pack_path(99);
    cat.commit(
        &store,
        vec![CommitOp::Tombstone { container_ref: dead_pack.clone(), tombstoned_at_ms: 30 }],
        30,
    )
    .await
    .unwrap();
    let err = cat
        .commit(&store, vec![CommitOp::SetPackRedirect { old_pack_id: 1, new_pack_id: 99 }], 40)
        .await
        .unwrap_err();
    assert!(matches!(err, fg_model::Error::Conflict(_)));
    assert!(cat.ensure_containers_live(std::slice::from_ref(&dead_pack)).await.is_err());

    cat.prune_tombstones(std::slice::from_ref(&dead_pack)).await.unwrap();
    assert!(!cat.is_tombstoned(&dead_pack).await.unwrap());
    assert!(cat.ensure_containers_live(&[dead_pack]).await.is_ok());
}

#[tokio::test]
async fn leases_and_store_lock_lifecycle() {
    let cat = VeCatalog::open_memory().await.unwrap();
    assert_eq!(cat.min_active_lease_start_ms(1000).await.unwrap(), None);

    cat.register_lease("l1", 100, 500).await.unwrap(); // expired at 1000
    cat.register_lease("l2", 300, 1500).await.unwrap();
    cat.register_lease("l3", 200, 1200).await.unwrap();
    assert_eq!(cat.min_active_lease_start_ms(1000).await.unwrap(), Some(200));
    assert_eq!(cat.min_active_lease_start_ms(1200).await.unwrap(), Some(300));
    cat.release_lease("l2").await.unwrap();
    assert_eq!(cat.min_active_lease_start_ms(1200).await.unwrap(), None);

    assert!(cat.acquire_store_lock("coord-a", 1, 1000, 500).await.unwrap());
    assert!(!cat.acquire_store_lock("coord-b", 1, 1200, 500).await.unwrap());
    assert!(cat.acquire_store_lock("coord-a", 1, 1300, 500).await.unwrap()); // renews to 1800
    assert!(!cat.acquire_store_lock("coord-b", 1, 1600, 500).await.unwrap());
    assert!(cat.acquire_store_lock("coord-b", 1, 1800, 500).await.unwrap()); // expired -> acquired
    assert!(cat.acquire_store_lock("coord-c", 2, 1900, 500).await.unwrap()); // higher epoch fences
    assert!(!cat.acquire_store_lock("coord-c", 1, 1950, 500).await.unwrap()); // stale epoch rejected
}
