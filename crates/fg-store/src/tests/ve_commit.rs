use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use fg_model::edge::{CommitOp, DoneBits};
use fg_model::ids::{Domain, Key};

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

    // Fresh catalog simulates SQLite loss: takeover replays `_commits/` and writes EpochFence!
    let cat2 = VeCatalog::open_memory().await.unwrap();
    let epoch = cat2.takeover_and_replay(&store, "host-b", 2000).await.unwrap();
    assert_eq!(epoch, 1);
    assert_eq!(cat2.last_commit_seq().await.unwrap(), 2);
    assert_eq!(cat2.supergroup_done(s1, fn1, mask, 0).await.unwrap(), bits);
    assert_eq!(cat2.source_groups("cases").await.unwrap().len(), 1);
    assert_eq!(cat2.key_map_runs("blob_index").await.unwrap(), vec![(0, "blobs/p1.pack".into())]);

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
    // Concurrent delete bumps del_seq from 0 -> 1.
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

    // Compaction expecting del_seq=0 MUST fail CAS!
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

    // Compaction with matching del_seq=1 succeeds.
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
async fn tombstoned_container_cannot_be_pinned() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();
    cat.commit(
        &store,
        vec![CommitOp::Tombstone { container_ref: "blobs/p1.pack".into(), tombstoned_at_ms: 500 }],
        500,
    )
    .await
    .unwrap();
    let err = cat
        .commit(
            &store,
            vec![CommitOp::SetExternalPin {
                owner_project: "a".into(),
                container_ref: "blobs/p1.pack".into(),
                held_by_project: "b".into(),
            }],
            600,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, fg_model::Error::Conflict(_)));
}
