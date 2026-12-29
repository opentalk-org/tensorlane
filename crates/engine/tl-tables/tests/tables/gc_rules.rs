//! What collection must not guess, and how it follows its policy.
use tl_objects::{ObjectRouter, Objects, Payload};
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_run::{Eviction, GcPolicy};
use tl_storage::{Storage, TreeEdit};
use tl_tables::{CacheRef, CommitRef, HeadRef, Tables, encode_cbor};
use tl_types::{
    BlobExtent, BlobLocation, Commit, Completion, FailedRunRecord, GcMode, InboxEntry, PagePtr,
    PortCompletion, ReadSet, RunRecord, TableRoot,
};

use crate::gc::{HOUR, detached, gc, set, table};
use crate::support::*;

#[tokio::test(flavor = "multi_thread")]
async fn equal_looking_commits_are_not_taken_for_compaction() {
    let Fixture { objects, store, .. } = &fixture(0);
    // The same rows written twice: only where they are stored differs between the two commits.
    let (first, second) = (table(store, "same").await, table(store, "same").await);
    publish(store, objects, "main", commit([(target("t"), first.clone())], "r")).await;
    let twin = Commit { created_ms: 1, ..commit([(target("t"), second.clone())], "r") };
    publish(store, objects, "main", twin).await;
    objects.wait(2 * HOUR);
    assert_eq!(gc(store, GcMode::Full).await.deleted_objects, 0);
    assert_eq!(pairs(store, &first).await, pairs(store, &second).await);

    // Data that is missing for no known reason is damage.
    let pack = objects.keys("manifests/").await;
    assert!(pack.is_empty());
    let large = store.write_table(write(&keyed(), vec![rows(0..70_000, "a")])).await.unwrap();
    publish(store, objects, "main", commit([(target("t"), large)], "r")).await;
    publish(store, objects, "main", commit([(target("t"), second)], "r")).await;
    objects.delete_batch(&objects.keys("manifests/").await).await.unwrap();
    assert!(store.gc(GcMode::Manual, false, &GcPolicy::default()).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_collection_deletes_nothing() {
    let Fixture { objects, store, .. } = &fixture(0);
    table(store, "orphan").await;
    objects.wait(2 * HOUR);
    objects.tick(HOUR / 2);
    assert!(store.gc(GcMode::Manual, false, &GcPolicy::default()).await.is_err());
    assert_eq!(objects.keys("packs/").await.len(), 1);
    objects.tick(HOUR / 2 - 60);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn roots_are_listed_once() {
    let Fixture { objects, store, .. } = &fixture(0);
    let id = publish(store, objects, "main", commit([(target("t"), table(store, "a").await)], "r")).await;
    // More orphans than one request deletes.
    for i in 0..2100 {
        objects.put(&format!("packs/main/{i:04}.pk"), Payload::Bytes(noise(1, 1))).await.unwrap();
    }
    objects.wait(2 * HOUR);
    objects.take();
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 2100);
    assert!(objects.take().gets <= 3, "one read each for the head, its ref and nothing twice");
    assert!(store.read_commit(0, &id).await.unwrap().is_some());
}

fn abroad(tree: PagePtr) -> PagePtr {
    PagePtr { origin_idx: 1, ..tree }
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_results_may_name_other_stores() {
    let Fixture { dir, objects, .. } = &fixture(0);
    let far = Counted::open(dir, "far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(7, far.clone());
    let store = &tables(dir, &router, objects.clone(), 0);
    let refs = &ObjectRefs::new(objects.clone());
    let kept = table(store, "kept").await;
    let large = store.write_table(write(&keyed(), vec![rows(0..70_000, "a")])).await.unwrap();
    let foreign = TableRoot {
        row_tree_root: large.row_tree_root.map(abroad),
        col_tree_roots: large.col_tree_roots.into_iter().map(|(i, tree)| (i, abroad(tree))).collect(),
        key_tree_root: large.key_tree_root.map(abroad),
        ..large
    };
    // A local table with a blob that stayed upstream.
    let blob = tl_types::BlobKey { blake3: tl_core::raw_hash(b"x"), gen_or_0: 0 };
    let location = BlobLocation::Standalone { key: "blobs/main/x.blob".into(), len: 1 };
    let extent = BlobExtent { origin_idx: 1, scope_id: "main".into(), location };
    let mixed = store.register_blobs(&kept, 1, &[(blob, extent)].into()).await.unwrap();
    let port = |table: TableRoot| PortCompletion { port: "out".to_owned(), rows: table.rows, table };
    let unit = Completion { ports: vec![port(foreign), port(mixed)], ..Completion::default() };
    let entry = TreeEdit { key: b"unit".to_vec(), value: Some(encode_cbor(&unit).unwrap().into()) };
    let root = store.storage().tree_update(None, &[entry]).await.unwrap();
    set(refs, RefKeys::cache_units(), Some(&CacheRef { root })).await;
    objects.wait(2 * HOUR);
    far.take();
    // The large table is only known here by its upstream name, so its local files are unused.
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 2);
    assert_eq!(far.take(), Requests::default());
    assert_eq!(pairs(store, &kept).await.len(), 50);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_policy_protects_tags_and_recent_branches() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    for branch in ["main", "work"] {
        for version in ["1", "2"] {
            let table = table(store, &format!("{branch}{version}")).await;
            publish(store, objects, branch, commit([(target("t"), table)], version)).await;
        }
    }
    // The tag is all that is left of its branch.
    let commit = store.resolve_head("work").await.unwrap().0.unwrap();
    set(refs, &RefKeys::tag("v1"), Some(&CommitRef { commit })).await;
    set(refs, &RefKeys::head("work"), None::<&HeadRef>).await;
    objects.wait(3 * HOUR);
    let ttl = GcPolicy { eviction: Eviction::Ttl { seconds: 2 * HOUR }, ..GcPolicy::default() };
    let deleted =
        async |policy: &GcPolicy| store.gc(GcMode::Full, true, policy).await.unwrap().deleted_objects;
    // Old revisions of the branch, and of the tag, with one pack each.
    assert_eq!(deleted(&ttl).await, 2 + 2);
    let tags = GcPolicy { protect_tags: ["v1".to_owned()].into(), ..ttl.clone() };
    assert_eq!(deleted(&tags).await, 2);
    let tips = GcPolicy { keep_branch_tips: Some(4 * HOUR), ..tags.clone() };
    assert_eq!(deleted(&tips).await, 0);
    let tips = GcPolicy { keep_branch_tips: Some(2 * HOUR), ..tags };
    assert_eq!(deleted(&tips).await, 2, "the branch has not moved for longer than that");
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_folds_the_inbox_of_a_deleted_branch() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let (id, data) = detached(store, objects, refs, "waiting").await;
    for branch in ["main", "gone"] {
        publish(store, objects, branch, commit([], branch)).await;
    }
    set(refs, &RefKeys::head("gone"), None::<&HeadRef>).await;
    let add = async |branch: &str| {
        let entry = InboxEntry {
            branch: branch.into(),
            peer_id: "peer".into(),
            seq: 1,
            run_id: "r".into(),
            commit: id.clone(),
            read_set: ReadSet::default(),
        };
        let key = RefKeys::inbox_entry(branch, "peer", 1);
        objects.put_if_absent(&key, encode_cbor(&entry).unwrap().into()).await.unwrap();
    };
    add("gone").await;
    add("main").await;
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0);
    objects.wait(2 * HOUR);
    // The commit of the deleted branch, and its inbox entry. The other entry still waits.
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 2);
    assert_eq!(pairs(store, &data).await.len(), 50);
    set(refs, &RefKeys::head("main"), None::<&HeadRef>).await;
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_run_is_salvaged_over_an_old_failure() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let (partial, _) = detached(store, objects, refs, "partial").await;
    let key = RefKeys::failed("r");
    set(refs, &key, Some(&true)).await;
    set(refs, &key, None::<&bool>).await;
    let run = RunRecord { run_id: "r".into(), partial_commit: Some(partial.clone()), ..RunRecord::default() };
    set(refs, &RefKeys::run("r"), Some(&run)).await;
    objects.wait(HOUR / 2);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0);
    let body = refs.get(&key).await.unwrap().body.unwrap();
    assert_eq!(tl_tables::decode_cbor::<FailedRunRecord>(&body).unwrap().partial_commit, partial);
    assert!(refs.get(&RefKeys::run("r")).await.unwrap().body.is_none());
    objects.wait(2 * HOUR);
    gc(store, GcMode::Manual).await;
    assert!(store.read_commit(0, &partial).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn unused_cached_results_expire_before_their_data_goes() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let (used, unused) = (table(store, "used").await, table(store, "unused").await);
    publish(store, objects, "main", commit([(target("t"), used.clone())], "r")).await;
    let edit = |name: &str, table: &TableRoot| {
        let port = PortCompletion { port: "out".into(), rows: table.rows, table: table.clone() };
        let unit = Completion { ports: vec![port], ..Completion::default() };
        TreeEdit { key: name.into(), value: Some(encode_cbor(&unit).unwrap().into()) }
    };
    let edits = [edit("unused", &unused), edit("used", &used)];
    let root = store.storage().tree_update(None, &edits).await.unwrap();
    set(refs, RefKeys::cache_units(), Some(&CacheRef { root })).await;
    let units = async || {
        let body = refs.get(RefKeys::cache_units()).await.unwrap().body.unwrap();
        let root = tl_tables::decode_cbor::<CacheRef>(&body).unwrap().root;
        let names: [(_, &[u8]); 2] = [(root, b"unused"), (root, b"used")];
        let found = store.storage().tree_get_batch(&names, Default::default()).await.unwrap().into_iter();
        let expired = |unit: tl_core::Result<Completion>| unit.unwrap().expired_ms.is_some();
        found.map(|unit| unit.map(|unit| expired(tl_tables::decode_cbor(&unit)))).collect::<Vec<_>>()
    };
    objects.wait(2 * HOUR);
    gc(store, GcMode::Manual).await;
    assert_eq!(units().await, [Some(false), Some(false)], "only a full collection evicts");
    gc(store, GcMode::Full).await;
    assert_eq!(units().await, [Some(true), Some(false)]);
    gc(store, GcMode::Full).await;
    assert_eq!(pairs(store, &unused).await.len(), 50, "a run may still publish what it found before");
    objects.wait(2 * HOUR);
    assert!(gc(store, GcMode::Full).await.deleted_objects > 0);
    assert_eq!(units().await, [None, Some(false)]);
    assert_eq!(pairs(store, &used).await.len(), 50);
    let packs = objects.keys("packs/").await;
    assert_eq!(packs.len(), 1, "{packs:?}");
}
