use futures_util::TryStreamExt;
use serde::Serialize;
use tl_graph::TypeSpec;
use tl_objects::{ObjectRouter, Objects, Payload};
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_run::{Eviction, GcPolicy};
use tl_storage::Storage;
use tl_tables::{
    BlobValue, CommitRef, GitRef, HeadRef, ReuseHit, ReuseQuery, ShareRequest, TableStore, Tables,
    WriteContext, encode_cbor,
};
use tl_types::{
    ActorCheckpoint, Extent, FailedRunRecord, GcMode, GcReport, InboxEntry, InboxWatermark, ReadSet,
    RunRecord, TableRoot,
};

use crate::support::*;

pub const HOUR: u64 = 3600;

pub async fn table(store: &TableStore, version: &str) -> TableRoot {
    store.write_table(write(&keyed(), vec![rows(0..50, version)])).await.unwrap()
}

pub async fn set(refs: &ObjectRefs, key: &str, body: Option<&(impl Serialize + Sync)>) {
    let token = refs.get(key).await.unwrap().token;
    let body = body.map(|body| encode_cbor(body).unwrap().into());
    assert!(refs.cas(key, token.as_ref(), body).await.unwrap());
}

pub async fn gc(store: &TableStore, mode: GcMode) -> GcReport {
    store.gc(mode, false, &GcPolicy::default()).await.unwrap()
}

/// A commit that no branch has, stored by publishing it to a branch that is dropped again.
pub async fn detached(
    store: &TableStore,
    objects: &Counted,
    refs: &ObjectRefs,
    version: &str,
) -> (String, TableRoot) {
    let table = table(store, version).await;
    let id = publish(store, objects, "scratch", commit([(target("t"), table.clone())], version)).await;
    set(refs, &RefKeys::head("scratch"), None::<&HeadRef>).await;
    (id, table)
}

#[tokio::test(flavor = "multi_thread")]
async fn only_old_unreachable_objects_are_deleted() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let live = table(store, "live").await;
    publish(store, objects, "main", commit([(target("t"), live.clone())], "r1")).await;
    let next = table(store, "next").await;
    publish(store, objects, "main", commit([(target("t"), next.clone())], "r2")).await;
    let (_, orphan) = detached(store, objects, refs, "orphan").await;
    let (tagged, tag_table) = detached(store, objects, refs, "tagged").await;
    set(refs, &RefKeys::tag("v1"), Some(&CommitRef { commit: tagged })).await;
    let (pinned, pin_table) = detached(store, objects, refs, "pinned").await;
    set(refs, &RefKeys::pin("p"), Some(&CommitRef { commit: pinned })).await;
    let before = objects.keys("").await;
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0, "everything is within the grace period");

    let unused = table(store, "unused").await;
    objects.wait(2 * HOUR);
    let dry = store.gc(GcMode::Manual, true, &GcPolicy::default()).await.unwrap();
    assert_eq!(objects.keys("packs/").await.len(), 6);
    let report = gc(store, GcMode::Manual).await;
    assert_eq!((report.deleted_objects, report.deleted_bytes), (dry.deleted_objects, dry.deleted_bytes));
    assert_eq!(report.deleted_objects, 3, "the orphan's commit and pack, and the uncommitted pack");
    for table in [&live, &next, &tag_table, &pin_table] {
        assert_eq!(pairs(store, table).await.len(), 50);
    }
    for table in [&orphan, &unused] {
        let rows = store.scan(request(table, &keyed())).await.unwrap();
        assert!(rows.try_collect::<Vec<_>>().await.is_err(), "its data is gone");
    }
    // The collection left the ref of its lease.
    assert_eq!(objects.keys("").await.len(), before.len() - 2 + 1);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0);

    // Without the tag its commit goes, and so does history that is older than the policy keeps.
    set(refs, &RefKeys::tag("v1"), None::<&CommitRef>).await;
    let ttl = GcPolicy { eviction: Eviction::Ttl { seconds: HOUR }, ..GcPolicy::default() };
    assert_eq!(store.gc(GcMode::Manual, false, &ttl).await.unwrap().deleted_objects, 2);
    let guarded = GcPolicy { protect_branches: ["main".to_owned()].into(), ..ttl.clone() };
    assert_eq!(store.gc(GcMode::Auto, false, &guarded).await.unwrap().deleted_objects, 0);
    assert_eq!(store.gc(GcMode::Auto, false, &ttl).await.unwrap().deleted_objects, 2);
    assert_eq!(pairs(store, &next).await.len(), 50);
    let fresh = table(store, "fresh").await;
    assert_eq!(gc(store, GcMode::Full).await.deleted_objects, 0, "a run may still be about to commit it");
    assert_eq!(pairs(store, &fresh).await.len(), 50);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_kind_of_root_keeps_its_data() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let now = objects.server_time_ms().await.unwrap() + 2 * HOUR * 1000;
    let (running, _) = detached(store, objects, refs, "running").await;
    let run = |id: &str, heartbeat_ms, partial: &str| RunRecord {
        run_id: id.into(),
        heartbeat_ms,
        partial_commit: Some(partial.into()),
        ..RunRecord::default()
    };
    let (lost, _) = detached(store, objects, refs, "lost").await;
    set(refs, &RefKeys::run("lost"), Some(&run("lost", 100 * now, &lost))).await;
    let (failed, _) = detached(store, objects, refs, "failed").await;
    let record = FailedRunRecord {
        run_id: "failed".into(),
        branch: "main".into(),
        partial_commit: failed.clone(),
        auto_drops: vec![],
        failed_nodes: vec![],
        failed_parents: Default::default(),
        // The clock of a client is not to be trusted.
        failed_ms: 100 * now,
    };
    set(refs, &RefKeys::failed("failed"), Some(&record)).await;

    let mut pack = store.storage().pack("actors");
    let state_extent: Extent = pack.push(noise(1, 100), tl_core::raw_hash(&noise(1, 100))).unwrap();
    pack.finish().await.unwrap();
    let actor = ActorCheckpoint {
        actor: Default::default(),
        lifetime: "l".into(),
        epoch: 1,
        seq: 1,
        state_extent,
        journal_extent: None,
        updated_ms: 0,
    };
    set(refs, &RefKeys::actor("l"), Some(&actor)).await;

    // Values that only the reuse index knows.
    let mut pack = store.storage().pack("values");
    let extent = pack.push(noise(2, 100), tl_core::raw_hash(&noise(2, 100))).unwrap();
    pack.finish().await.unwrap();
    let hit = ReuseHit { input_hash: [1; 32], extent, row_idx: 3 };
    assert!(store.record_reuse("values", "op", "m", std::slice::from_ref(&hit)).await.unwrap());

    let entry = |peer: &str, commit: &str| InboxEntry {
        branch: "main".into(),
        peer_id: peer.into(),
        seq: 4,
        run_id: "r".into(),
        commit: commit.into(),
        read_set: ReadSet::default(),
    };
    let (waiting, _) = detached(store, objects, refs, "waiting").await;
    let (folded, _) = detached(store, objects, refs, "folded").await;
    for (peer, id) in [("new", &waiting), ("done", &folded)] {
        let key = RefKeys::inbox_entry("main", peer, 4);
        objects.put_if_absent(&key, encode_cbor(&entry(peer, id)).unwrap().into()).await.unwrap();
    }
    let mut tip = commit([], "tip");
    tip.inbox_watermarks =
        vec![InboxWatermark { peer_id: "done".into(), seq: 4, accepted_runs: vec!["taken".into()] }];
    publish(store, objects, "main", tip).await;
    for (run, pack) in [("tip", "aa"), ("unknown", "bb"), ("taken", "cc")] {
        let git = GitRef { git_sha: "0".into(), pack_hashes: vec![pack.into()] };
        set(refs, &RefKeys::git(run), Some(&git)).await;
        for suffix in ["pack", "idx"] {
            objects.put(&format!("git/packs/{pack}.{suffix}"), Payload::Bytes(noise(9, 10))).await.unwrap();
        }
    }

    let BlobValue::Stored { key, .. } = store.write_blob_value("main", noise(3, 5 << 20)).await.unwrap()
    else {
        panic!("stored inline")
    };
    let hash = blake3::Hash::from_bytes(key.blake3).to_hex().to_string();
    objects.wait(2 * HOUR);
    set(refs, &RefKeys::run("busy"), Some(&run("busy", 0, &running))).await;
    let refs_now = objects.keys("refs/").await.len();
    let report = gc(store, GcMode::Manual).await;
    // The folded entry with its commit and pack, the blob, and two files of an unknown run.
    assert_eq!(report.deleted_objects, 3 + 1 + 2);
    assert_eq!(report.released_git_runs, ["unknown"]);
    assert!(objects.keys("blobs/").await.is_empty(), "{hash} had no pending upload");
    for id in [&running, &lost, &failed, &waiting] {
        let commit = store.read_commit(0, id).await.unwrap().unwrap();
        assert_eq!(pairs(store, &commit.tables[&target("t")]).await.len(), 50);
    }
    assert!(store.read_commit(0, &folded).await.unwrap().is_none());
    assert_eq!(
        objects.keys("git/packs/").await,
        ["aa.idx", "aa.pack", "cc.idx", "cc.pack"].map(|name| format!("git/packs/{name}"))
    );
    let query = ReuseQuery { op_hash: "op".into(), answer_mark: "m".into(), input_hashes: vec![[1; 32]] };
    let found = store.probe_reuse(&query).await.unwrap().pop().unwrap().unwrap();
    assert_eq!(found, hit);
    store.storage().read(&[found.extent, actor.state_extent]).await.unwrap();
    // The lost run moved to the failed ones.
    assert!(refs.get(&RefKeys::run("lost")).await.unwrap().body.is_none());
    assert!(refs.get(&RefKeys::failed("lost")).await.unwrap().body.is_some());
    // So did the one of the lease.
    assert_eq!(objects.keys("refs/").await.len(), refs_now + 2 - report.reaped_tombstones as usize);

    let keep = GcPolicy { keep_failed: Some(HOUR), ..GcPolicy::default() };
    let report = store.gc(GcMode::Manual, false, &keep).await.unwrap();
    assert_eq!(report.deleted_objects, 2, "only the older failure is out of the policy");
    assert_eq!(report.expired_failures, 1);
    assert!(store.read_commit(0, &failed).await.unwrap().is_none());
    assert!(store.read_commit(0, &lost).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_uploads_shares_and_damage() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let source = table(store, "source").await;
    let id = publish(store, objects, "main", commit([(target("t"), source)], "r")).await;
    let sharing = store.with_schemas([(target("t"), keyed())].into());
    let request = ShareRequest {
        share_id: "s".into(),
        source_commit: id,
        target: target("t"),
        columns: vec![],
        filter_sql: None,
    };
    sharing.materialize_share(request).await.unwrap();
    // One upload has an object of its own, and a small one lies in a pack.
    let (large, small) = (noise(3, 5 << 20), noise(4, 100));
    store.hold_blob("main", large.clone(), 2 * HOUR * 1000).await.unwrap();
    store.hold_blob("main", small.clone(), 1).await.unwrap();
    let hashes = [&large, &small].map(|data| *blake3::hash(data).as_bytes());
    let names = hashes.map(|hash| RefKeys::pending_blob(&blake3::Hash::from_bytes(hash).to_hex()));
    objects.wait(HOUR - 60);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0);
    assert!(store.held_blob(&hashes[0]).await.unwrap().is_some());
    assert!(store.held_blob(&hashes[1]).await.unwrap().is_none(), "it stays only for edits that found it");
    objects.wait(HOUR);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 1, "the small upload was never used");
    assert!(refs.get(&names[1]).await.unwrap().body.is_none());
    // The same upload again only waits longer.
    objects.take();
    store.hold_blob("main", large.clone(), 2 * HOUR * 1000).await.unwrap();
    assert_eq!(objects.keys("blobs/").await.len(), 1);
    objects.wait(2 * HOUR + 60);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0, "expired, but within the grace period");
    objects.wait(HOUR);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 1);
    assert!(refs.get(&names[0]).await.unwrap().body.is_none());

    let shared = objects.keys("shared/s/").await.len() as u64;
    assert!(shared >= 4);
    set(refs, &RefKeys::share("s"), None::<&HeadRef>).await;
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, shared);
    assert!(objects.keys("shared/").await.is_empty());

    // Anything that cannot be understood stops the collection before it deletes.
    table(store, "orphan").await;
    objects.wait(2 * HOUR);
    let (count, missing) = (objects.keys("packs/").await.len(), CommitRef { commit: "0".repeat(64) });
    for key in ["refs/tags/broken", "refs/unknown/kind", "refs/_migrated_to"] {
        set(refs, key, Some(&missing)).await;
        assert!(store.gc(GcMode::Manual, false, &GcPolicy::default()).await.is_err(), "{key}");
        set(refs, key, None::<&CommitRef>).await;
    }
    assert_eq!(objects.keys("packs/").await.len(), count);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_moves_chunks_of_branch_tips_only() {
    let Fixture { dir, objects, store } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    // One narrow column survives of a wide table, next to a packed blob of which others are gone.
    let wide = schema(&[("a", TypeSpec::Int), ("b", TypeSpec::Bytes), ("file", TypeSpec::Blob)]);
    let make = async |seed: u64| {
        let stored = store
            .write_blob_values("main", (0..4).map(|i| noise(seed + i, 100_000)).collect())
            .await
            .unwrap();
        let BlobValue::Stored { descriptor, key, extent } = &stored[0] else { panic!("stored inline") };
        let filler = noise(seed + 9, 40_000);
        let filler = arrow_array::BinaryArray::from_iter_values(filler.chunks(400));
        let columns = vec![ints(0..100), std::sync::Arc::new(filler) as _, descriptors(&[*descriptor; 100])];
        let context =
            WriteContext { blobs: [(2, [(*key, extent.clone())].into())].into(), ..WriteContext::default() };
        let table = write(&wide, vec![batch(&wide, columns)]);
        let table = store.write_table_with(table, &context).await.unwrap();
        (store.project(&table, &[0, 2]).await.unwrap(), *descriptor, noise(seed, 100_000))
    };
    let narrow = [wide[0].clone(), wide[2].clone()].to_vec();
    let (tip, cell, file) = make(1).await;
    let (tagged, ..) = make(100).await;
    // A table with its indexes in trees loses its text column.
    let large = store.write_table(write(&keyed(), vec![rows(0..70_000, "large")])).await.unwrap();
    let ids = store.project(&large, &[0]).await.unwrap();
    assert!(ids.row_tree_root.is_some());
    let start = publish(store, objects, "main", commit([], "start")).await;
    let old = commit([(target("t"), tip.clone()), (target("ids"), ids)], "r");
    let old = publish(store, objects, "main", old).await;
    let fixed = publish(store, objects, "release", commit([(target("t"), tagged.clone())], "r")).await;
    set(refs, &RefKeys::tag("v1"), Some(&CommitRef { commit: fixed.clone() })).await;
    let before = objects.keys("packs/").await;
    let expected = read(store, request(&tip, &narrow)).await;

    let dry = store.gc(GcMode::Compact, true, &GcPolicy::default()).await.unwrap();
    assert_eq!((dry.compacted_packs, objects.keys("packs/").await == before), (3, true));
    let report = gc(store, GcMode::Compact).await;
    assert_eq!((report.compacted_packs, report.deleted_objects), (3, 0));
    let (head, _) = store.resolve_head("main").await.unwrap();
    let new = store.read_commit(0, head.as_ref().unwrap()).await.unwrap().unwrap();
    assert_eq!(
        (new.parent.as_ref(), store.resolve_head("release").await.unwrap().0),
        (Some(&old), Some(fixed))
    );
    assert_eq!(new.compacted_from.as_ref(), Some(&old));
    let moved = &new.tables[&target("t")];
    assert_ne!(*moved, tip);
    let check = async || {
        assert_eq!(read(store, request(moved, &narrow)).await, expected, "cells keep their bytes");
        let extent = store.resolve_blob(moved, 1, &cell).await.unwrap();
        assert_eq!(store.storage().read(&[extent]).await.unwrap()[0], file);
    };
    check().await;
    assert_eq!(store.diff_tables(&tip, moved).await.unwrap(), Default::default());
    assert_eq!(read(store, request(&tip, &narrow)).await, expected, "old readers are not disturbed");

    // The old packs stay for the grace period after the compaction, however old they are.
    assert_eq!(gc(store, GcMode::Compact).await.compacted_packs, 0);
    objects.wait(HOUR - 60);
    assert_eq!(gc(store, GcMode::Compact).await.deleted_objects, 0);
    objects.wait(120);
    let report = gc(store, GcMode::Full).await;
    // Three packs. The key index in the old index file is still in use.
    assert_eq!((report.compacted_packs, report.deleted_objects), (0, 3));
    let after = objects.keys("packs/").await;
    assert_eq!(
        before.iter().filter(|key| after.contains(key)).count(),
        2,
        "the tag keeps its fragmented packs"
    );
    check().await;
    read(store, request(&tagged, &narrow)).await;
    let only_ids = keyed()[..1].to_vec();
    assert_eq!(read(store, request(&new.tables[&target("ids")], &only_ids)).await.num_rows(), 70_000);
    // The old revision is only a link to older history now, which later passes and copies respect.
    assert!(store.read_commit(0, &old).await.unwrap().is_some());
    assert_eq!(gc(store, GcMode::Full).await.deleted_objects, 0);
    let far = Counted::open(dir, "far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(7, far.clone());
    let both = tables(dir, &router, objects.clone(), 0);
    both.transfer_objects(0, 7, head.as_ref().unwrap()).await.unwrap();
    assert!(both.read_commit(7, &start).await.unwrap().is_some());
}
