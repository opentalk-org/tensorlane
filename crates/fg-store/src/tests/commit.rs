use crate::commit::{StoreCatalog, decode_commit, encode_commit};
use crate::objstore::Store;
use crate::store::{blob_pack_path, read_spilled_deletion, record_run_snapshot, zstd_pack};
use fg_model::edge::{
    CommitOp, CommitRecord, DelBitmap, DoneBits, FnIndexMode, RunSnapshotEntry, commit_path, edge_path,
    group_path,
};
use fg_model::ids::{Domain, Key};
use object_store::{ObjectStoreExt, path::Path};

#[tokio::test]
async fn commit_log_replays_after_crash_and_fences_split_brain() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat1 = StoreCatalog::open_memory().await.unwrap();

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
            CommitOp::SetSupergroupDone {
                supergroup: s1,
                edge_hash: fn1,
                canon_fn: fn1,
                mask,
                del_seq: 0,
                done_bits: bits,
            },
            CommitOp::RegisterKeyMapRun { map_id: "blob_index".into(), level: 0, run_ref: blob_pack_path(1) },
        ],
        1000,
    )
    .await
    .unwrap();

    // Verify real RFC 8949 CBOR map header on disk (major type 5, not JSON).
    let raw = store.inner.get(&Path::from(commit_path(1))).await.unwrap().bytes().await.unwrap();
    assert_eq!(raw[0] >> 5, 5, "expected RFC 8949 CBOR map header");
    assert_ne!(raw[0], b'{', "commit must not be JSON");

    // Verify legacy FGCB and plain JSON formats are rejected (pure RFC 8949 CBOR only).
    let legacy = CommitRecord {
        seq: 2,
        epoch: 0,
        timestamp_ms: 1500,
        ops: vec![CommitOp::SetFnKeep { new_fn: Key::derive(Domain::Op, &[b"upper_v2"]), old_fn: fn1 }],
    };
    let legacy_json = serde_json::to_vec(&legacy).unwrap();
    let legacy_fgcb = [b"FGCB".as_slice(), &zstd_pack(&legacy_json).unwrap()].concat();
    assert!(decode_commit(&legacy_json).is_err(), "plain JSON commit must be rejected");
    assert!(decode_commit(&legacy_fgcb).is_err(), "legacy FGCB commit must be rejected");

    // Write a second CBOR commit via cat1, then simulate SQLite loss.
    cat1.commit(
        &store,
        vec![CommitOp::SetFnKeep { new_fn: Key::derive(Domain::Op, &[b"upper_v2"]), old_fn: fn1 }],
        1500,
    )
    .await
    .unwrap();

    // Fresh catalog simulates SQLite loss: takeover replays CBOR commits, then writes EpochFence!
    let cat2 = StoreCatalog::open_memory().await.unwrap();
    let epoch = cat2.takeover_and_replay(&store, "host-b", 2000).await.unwrap();
    assert_eq!(epoch, 1);
    assert_eq!(cat2.last_commit_seq().await.unwrap(), 3);
    assert_eq!(cat2.supergroup_done(s1, fn1, mask, 0).await.unwrap(), bits);
    assert_eq!(cat2.source_groups("cases").await.unwrap().len(), 1);
    assert_eq!(cat2.key_map_runs("blob_index").await.unwrap(), vec![(0, blob_pack_path(1))]);
    assert_eq!(cat2.keep_map().await.unwrap().canon_fn(Key::derive(Domain::Op, &[b"upper_v2"])), fn1);

    // Zombie cat1 (still at last_commit_seq=2) tries to commit at seq=3 -> FENCED!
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
    let cat = StoreCatalog::open_memory().await.unwrap();
    let (g1, g2) = (Key::derive(Domain::Group, &[b"g1"]), Key::derive(Domain::Group, &[b"g2"]));
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "cases".into(), seq: 1, group: g1 }], 100)
        .await
        .unwrap();
    let del = CommitOp::DeleteRows {
        source_id: "cases".into(),
        seq: 1,
        del_seq: 1,
        added_offsets: vec![5, 42],
        spilled_hash: None,
    };
    cat.commit(&store, vec![del], 200).await.unwrap();
    assert_eq!(cat.source_groups("cases").await.unwrap()[0].del_bitmap, DelBitmap::Inline(vec![5, 42]));
    let bad = CommitOp::CompactSource {
        source_id: "cases".into(),
        old_seqs: vec![(1, 0)],
        new_seq: 2,
        new_group: g2,
    };
    let err = cat.commit(&store, vec![bad], 300).await.unwrap_err();
    assert!(matches!(err, fg_model::Error::Conflict(_)));
    let ok = CommitOp::CompactSource {
        source_id: "cases".into(),
        old_seqs: vec![(1, 1)],
        new_seq: 2,
        new_group: g2,
    };
    cat.commit(&store, vec![ok], 400).await.unwrap();
    let groups = cat.source_groups("cases").await.unwrap();
    assert_eq!((groups.len(), groups[0].group), (1, g2));
}

#[tokio::test]
async fn tombstoned_containers_rejected_across_all_commit_ops() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let (g_live, g_dead) = (Key::derive(Domain::Group, &[b"live"]), Key::derive(Domain::Group, &[b"dead"]));
    let (sg, edge) = (Key::derive(Domain::Supergroup, &[&g_live.0]), Key::derive(Domain::Edge, &[b"e"]));
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq: 1, group: g_live }], 100)
        .await
        .unwrap();
    let ts =
        [blob_pack_path(1), group_path(g_dead), "epacks/000000000001.epack".into(), "runs/r1.parquet".into()];
    let ops =
        ts.into_iter().map(|c| CommitOp::Tombstone { container_ref: c, tombstoned_at_ms: 500 }).collect();
    cat.commit(&store, ops, 500).await.unwrap();
    let rejected_ops = vec![
        CommitOp::SetExternalPin {
            owner_project: "a".into(),
            container_ref: blob_pack_path(1),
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
    let cat = StoreCatalog::open_memory().await.unwrap();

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
            CommitOp::SetSupergroupDone {
                supergroup: sg1,
                edge_hash: fn1,
                canon_fn: fn1,
                mask,
                del_seq: 0,
                done_bits: b1,
            },
            CommitOp::SetSupergroupDone {
                supergroup: sg2,
                edge_hash: fn1,
                canon_fn: fn1,
                mask,
                del_seq: 0,
                done_bits: b2,
            },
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
    let cat = StoreCatalog::open_memory().await.unwrap();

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
    let cat = StoreCatalog::open_memory().await.unwrap();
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

#[tokio::test]
async fn cbor_commit_header_and_all_commit_op_variants_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let (k1, k2, k3) = (
        Key::derive(Domain::Group, &[b"a"]),
        Key::derive(Domain::Op, &[b"b"]),
        Key::derive(Domain::Edge, &[b"c"]),
    );
    let mut bits = DoneBits::default();
    bits.set(255);
    let ops = vec![
        CommitOp::EpochFence { new_epoch: 7, holder: "n1".into() },
        CommitOp::AppendSource { source_id: "s".into(), seq: 1, group: k1 },
        CommitOp::DeleteRows {
            source_id: "s".into(),
            seq: 1,
            del_seq: 2,
            added_offsets: vec![0, 24, 300, 70000],
            spilled_hash: Some(k2),
        },
        CommitOp::CompactSource { source_id: "s".into(), old_seqs: vec![(1, 2)], new_seq: 3, new_group: k1 },
        CommitOp::SetSupergroupDone {
            supergroup: k1,
            edge_hash: k2,
            canon_fn: k2,
            mask: k3,
            del_seq: 0,
            done_bits: bits,
        },
        CommitOp::SetSupergroupEpack {
            supergroup: k1,
            edge: k3,
            epack_ref: "epacks/000000000001.epack".into(),
        },
        CommitOp::RegisterKeyMapRun { map_id: "m".into(), level: 2, run_ref: "index/m/r.lsm".into() },
        CommitOp::DropKeyMapRuns { map_id: "m".into(), run_refs: vec!["index/m/r.lsm".into()] },
        CommitOp::SetPackRedirect { old_pack_id: 1, new_pack_id: u64::MAX - 1 },
        CommitOp::SetFnKeep { new_fn: k2, old_fn: k3 },
        CommitOp::SetFnIndexMode { canon_fn: k2, mode: FnIndexMode::ValueIndexed },
        CommitOp::RecordRun {
            run_id: "r".into(),
            project: "p".into(),
            snapshot_inline: Some(vec![1, 2, 3]),
            snapshot_path: None,
            pinned: true,
        },
        CommitOp::SetExternalPin {
            owner_project: "a".into(),
            container_ref: blob_pack_path(1),
            held_by_project: "b".into(),
        },
        CommitOp::ClearExternalPins { held_by_project: "b".into() },
        CommitOp::Tombstone { container_ref: blob_pack_path(2), tombstoned_at_ms: -42 },
        CommitOp::SetRef { name: "refs/heads/main".into(), run_id: "r".into(), kind: "branch".into() },
        CommitOp::DeleteRef { name: "refs/heads/old".into() },
    ];
    let rec = CommitRecord { seq: 1, epoch: 3, timestamp_ms: -1_000_000, ops };
    let enc = encode_commit(&rec).unwrap();
    assert_eq!(enc[0] >> 5, 5);
    assert_ne!(enc[0], b'{');
    assert_eq!(decode_commit(&enc).unwrap(), rec);
    // Also verify on-disk _commits/000000000001.cbor written by StoreCatalog::commit.
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq: 1, group: k1 }], 42)
        .await
        .unwrap();
    let disk =
        store.inner.get(&Path::from("_commits/000000000001.cbor")).await.unwrap().bytes().await.unwrap();
    assert_eq!(disk[0] >> 5, 5);
    assert_ne!(disk[0], b'{');
    assert_eq!(decode_commit(&disk).unwrap().seq, 1);
}

#[tokio::test]
async fn concurrent_commits_serialize_and_fleet_tables_exist() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let mut handles = Vec::new();
    for i in 1u64..=8 {
        let (c, s) = (cat.clone(), store.clone());
        handles.push(tokio::spawn(async move {
            let g = Key::derive(Domain::Group, &[&i.to_le_bytes()]);
            c.commit(&s, vec![CommitOp::AppendSource { source_id: "s".into(), seq: i, group: g }], i as i64)
                .await
        }));
    }
    let mut seqs = Vec::new();
    for h in handles {
        seqs.push(h.await.unwrap().unwrap().seq);
    }
    seqs.sort_unstable();
    assert_eq!(seqs, (1..=8).collect::<Vec<_>>());
    assert_eq!(cat.last_commit_seq().await.unwrap(), 8);
    assert_eq!(cat.source_groups("s").await.unwrap().len(), 8);
}

#[tokio::test]
async fn refs_survive_replay_and_scope_gc_reachability() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let (e1, e2, e3) = (
        Key::derive(Domain::Edge, &[b"e1"]),
        Key::derive(Domain::Edge, &[b"e2"]),
        Key::derive(Domain::Edge, &[b"e3"]),
    );
    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let snap = |e: Key| {
        serde_json::to_vec(&vec![fg_model::edge::RunSnapshotEntry {
            source_id: "t".into(),
            supergroups: vec![g1],
            edges: vec![("c".into(), e)],
        }])
        .unwrap()
    };
    record_run_snapshot(&store, &cat, "run-1", "p", snap(e1), false, 100).await.unwrap();
    record_run_snapshot(&store, &cat, "run-2", "p", snap(e2), false, 200).await.unwrap();
    record_run_snapshot(&store, &cat, "run-fail", "p", snap(e3), false, 300).await.unwrap();
    // Spilled (>64 KiB) unreferenced snapshot must also be excluded from live containers.
    let big = vec![b' '; 70_000];
    record_run_snapshot(&store, &cat, "run-spilled-dead", "p", big.clone(), false, 150).await.unwrap();
    record_run_snapshot(&store, &cat, "run-spilled-live", "p", big, false, 250).await.unwrap();
    cat.set_ref(&store, "refs/heads/main", "run-2", "branch", 200).await.unwrap();
    cat.set_ref(&store, "refs/failed/run-fail", "run-fail", "failed", 300).await.unwrap();
    cat.set_ref(&store, "refs/tags/v1", "run-spilled-live", "tag", 250).await.unwrap();

    let live = cat.all_live_containers().await.unwrap();
    assert!(live.contains(&fg_model::edge::edge_path(e2, g1)), "main ref keeps run-2 live");
    assert!(live.contains(&fg_model::edge::edge_path(e3, g1)), "failed ref keeps checkpoint live");
    assert!(!live.contains(&fg_model::edge::edge_path(e1, g1)), "unreferenced run-1 must be reclaimable");
    assert!(!live.contains("runs/run-spilled-dead.parquet"), "unreferenced spilled snapshot is reclaimable");
    assert!(live.contains("runs/run-spilled-live.parquet"), "tagged spilled snapshot stays live");

    assert_eq!(cat.resolve_ref("main").await.unwrap().as_deref(), Some("run-2"));
    assert_eq!(cat.resolve_ref("refs/failed/run-fail").await.unwrap().as_deref(), Some("run-fail"));
    assert_eq!(cat.resolve_ref("v1").await.unwrap().as_deref(), Some("run-spilled-live"));

    // SetFnKeep committed through WAL survives takeover_and_replay.
    let (fn_old, fn_new) = (Key::derive(Domain::Op, &[b"fn_v1"]), Key::derive(Domain::Op, &[b"fn_v2"]));
    cat.commit(&store, vec![CommitOp::SetFnKeep { new_fn: fn_new, old_fn: fn_old }], 350).await.unwrap();

    // Replay into a fresh StoreCatalog proves refs + fn_keep survive crash/reopen.
    let fresh = StoreCatalog::open_memory().await.unwrap();
    fresh.takeover_and_replay(&store, "n2", 400).await.unwrap();
    assert_eq!(fresh.resolve_ref("main").await.unwrap().as_deref(), Some("run-2"));
    assert_eq!(fresh.list_refs(Some("branch")).await.unwrap().len(), 1);
    assert_eq!(fresh.keep_map().await.unwrap().0.get(&fn_new), Some(&fn_old));

    // Deleting a ref makes its run unreachable.
    fresh.delete_ref(&store, "refs/failed/run-fail", 500).await.unwrap();
    let live2 = fresh.all_live_containers().await.unwrap();
    assert!(!live2.contains(&fg_model::edge::edge_path(e3, g1)), "deleted failed ref is reclaimable");
}
