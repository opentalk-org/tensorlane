//! The metadata of a commit through collection, compaction and transfer.
use tl_core::Map;
use tl_graph::TypeSpec;
use tl_run::GcPolicy;
use tl_storage::Storage;
use tl_tables::{TableStore, Tables};
use tl_types::{Commit, CommitMeta, GcMode, NodeResult, NodeState, TableRoot};

use crate::gc::HOUR;
use crate::support::*;

/// A commit of `table` whose proof also names a table that only the metadata lists.
async fn proven(store: &TableStore, table: &TableRoot, counts: &TableRoot, run: &str) -> Commit {
    let result = NodeResult {
        tables: Map::from([(String::new(), table.clone())]),
        counts: Map::from([(String::new(), counts.clone())]),
        ..NodeResult::default()
    };
    let node = NodeState { result, ..NodeState::default() };
    let id = target("t").node;
    let meta = CommitMeta { nodes: Map::from([(id.clone(), node)]), computed: [id].into() };
    let (_, extent) = store.write_meta("main", meta, Vec::new()).await.unwrap();
    Commit { meta_extent: Some(extent), ..commit([(target("t"), table.clone())], run) }
}

async fn collect_garbage(store: &TableStore, mode: GcMode) -> tl_types::GcReport {
    store.gc(mode, false, &GcPolicy::default()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_and_its_tables_live_as_long_as_their_commit() {
    let Fixture { objects, store, .. } = &fixture(0);
    let wide = schema(&[("a", TypeSpec::Int), ("b", TypeSpec::Bytes)]);
    let filler = arrow_array::BinaryArray::from_iter_values(noise(1, 40_000).chunks(400));
    let page = batch(&wide, vec![ints(0..100), std::sync::Arc::new(filler)]);
    let table = store.write_table(write(&wide, vec![page])).await.unwrap();
    // Most of the pack is dead, so compaction moves the rest.
    let table = store.project(&table, &[0]).await.unwrap();
    let counts = store.write_table(write(&keyed(), vec![rows(0..5, "count")])).await.unwrap();
    let old = proven(store, &table, &counts, "run").await;
    publish(store, objects, "main", old.clone()).await;
    objects.wait(2 * HOUR);
    assert_eq!(collect_garbage(store, GcMode::Manual).await.deleted_objects, 0);

    assert_eq!(collect_garbage(store, GcMode::Compact).await.compacted_packs, 1);
    let (head, _) = store.resolve_head("main").await.unwrap();
    let new = store.read_commit(0, head.as_ref().unwrap()).await.unwrap().unwrap();
    assert_ne!(new.tables[&target("t")], table);
    let meta = store.commit_meta(&new).await.unwrap().unwrap();
    let result = &meta.nodes[&target("t").node].result;
    assert_eq!(result.tables[""], new.tables[&target("t")], "the proof is still about the listed table");
    assert_eq!(result.counts[""], counts);

    // Nothing needs the old version any more, and everything about the new one stays readable.
    objects.wait(2 * HOUR);
    assert!(collect_garbage(store, GcMode::Manual).await.deleted_objects >= 2);
    let fresh = TableStore::new(
        store.storage().clone(),
        tl_objects::ObjectRouter::new(objects.clone()),
        std::sync::Arc::new(tl_refs::ObjectRefs::new(objects.clone())),
    );
    assert_eq!(fresh.commit_meta(&new).await.unwrap().unwrap(), meta);
    assert_eq!(pairs(&fresh, &counts).await.len(), 5);
    assert!(store.storage().read(&[old.meta_extent.unwrap()]).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transferred_commit_brings_its_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let (here, there) = (Counted::open(&dir, "here"), Counted::open(&dir, "there"));
    let mut router = tl_objects::ObjectRouter::new(here.clone());
    router.register(7, there.clone());
    let store = &tables(&dir, &router, here.clone(), 0);
    let table = store.write_table(write(&keyed(), vec![rows(0..5, "a")])).await.unwrap();
    let counts = store.write_table(write(&keyed(), vec![rows(0..3, "count")])).await.unwrap();
    let commit = proven(store, &table, &counts, "run").await;
    let id = publish(store, &here, "main", commit.clone()).await;
    store.transfer_objects(0, 7, &id).await.unwrap();
    let other_dir = tempfile::tempdir().unwrap();
    let other = tables(&other_dir, &tl_objects::ObjectRouter::new(there.clone()), there, 0);
    let read = other.read_commit(0, &id).await.unwrap().unwrap();
    assert_eq!(read.meta_extent, commit.meta_extent);
    let meta = other.commit_meta(&read).await.unwrap().unwrap();
    assert_eq!(pairs(&other, &meta.nodes[&target("t").node].result.counts[""]).await.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_look_at_old_metadata_leaves_the_caches_alone() {
    let Fixture { dir, objects, store } = &fixture(64 << 20);
    let table = store.write_table(write(&keyed(), vec![rows(0..5, "a")])).await.unwrap();
    let commit = proven(store, &table, &table, "run").await;
    let router = tl_objects::ObjectRouter::new(objects.clone());
    let fresh = tables(&tempfile::tempdir_in(dir).unwrap(), &router, objects.clone(), 64 << 20);
    objects.take();
    // The slab would admit it on the second read.
    for _ in 0..3 {
        assert!(fresh.commit_meta_cold(&commit).await.unwrap().is_some());
        assert_eq!(objects.take().gets, 1);
    }
    let meta = fresh.commit_meta(&commit).await.unwrap();
    assert_eq!(objects.take().gets, 1);
    assert_eq!(fresh.commit_meta_cold(&commit).await.unwrap(), meta);
    assert_eq!(objects.take().gets, 0, "what is in memory is used");
}

#[tokio::test(flavor = "multi_thread")]
async fn collection_leaves_fetched_branches_to_their_store() {
    let dir = tempfile::tempdir().unwrap();
    let (here, there) = (Counted::open(&dir, "here"), Counted::open(&dir, "there"));
    let mut router = tl_objects::ObjectRouter::new(here.clone());
    router.register(7, there.clone());
    let store = &tables(&dir, &router, here.clone(), 0);
    let other_dir = tempfile::tempdir().unwrap();
    let other = &tables(&other_dir, &tl_objects::ObjectRouter::new(there.clone()), there.clone(), 0);
    let fetched = |commit: &Commit| Commit { origin_table: vec![7], ..commit.clone() };

    // One branch was fetched only. Of the other there is a copy, most of whose pack is dead.
    let table = other.write_table(write(&keyed(), vec![rows(0..5, "a")])).await.unwrap();
    let absent = proven(other, &table, &table, "absent").await;
    let wide = schema(&[("a", TypeSpec::Int), ("b", TypeSpec::Bytes)]);
    let filler = arrow_array::BinaryArray::from_iter_values(noise(1, 40_000).chunks(400));
    let page = batch(&wide, vec![ints(0..100), std::sync::Arc::new(filler)]);
    let copied = store.write_table(write(&wide, vec![page])).await.unwrap();
    let copied = store.project(&copied, &[0]).await.unwrap();
    let copied = proven(store, &copied, &copied, "copied").await;
    let id = publish(store, &here, "main", copied.clone()).await;
    store.transfer_objects(0, 7, &id).await.unwrap();
    let absent = publish(store, &here, "remote:up/absent", fetched(&absent)).await;
    let copy = publish(store, &here, "remote:up/copied", fetched(&copied)).await;

    here.wait(2 * HOUR);
    assert_eq!(collect_garbage(store, GcMode::Compact).await.compacted_packs, 1);
    here.wait(2 * HOUR);
    collect_garbage(store, GcMode::Manual).await;
    assert_ne!(store.resolve_head("main").await.unwrap().0, Some(id));
    let extent = copied.meta_extent.unwrap();
    assert!(
        store.storage().read(&[extent]).await.is_err(),
        "the copy moved, and only the other store has this"
    );
    for (branch, id) in [("remote:up/absent", absent), ("remote:up/copied", copy)] {
        assert_eq!(store.resolve_head(branch).await.unwrap().0.as_ref(), Some(&id), "{branch}");
        let commit = store.read_commit(0, &id).await.unwrap().unwrap();
        assert!(store.commit_meta_cold(&commit).await.unwrap().is_some(), "{branch}");
        let far = store.with_origins(&commit.origin_table);
        assert!(far.stored_bytes(&commit.tables[&target("t")]).await.unwrap() > 0, "{branch}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_leaves_trees_of_a_store_out_of_reach() {
    let Fixture { objects, store, .. } = &fixture(0);
    let large = store.write_table(write(&keyed(), vec![rows(0..70_000, "large")])).await.unwrap();
    let ids = store.project(&large, &[0]).await.unwrap();
    // The commit reads these from a store that nobody registered.
    let mut far = ids.clone();
    let trees =
        far.row_tree_root.iter_mut().chain(&mut far.key_tree_root).chain(far.col_tree_roots.values_mut());
    trees.for_each(|tree| tree.origin_idx = 1);
    let near = TableRoot { refresh_base_root: far.row_tree_root, ..ids.clone() };
    far.refresh_base_root = far.row_tree_root;
    let tables = [(target("far"), far.clone()), (target("near"), near.clone())];
    let made = proven(store, &far, &near, "r").await;
    let made = Commit { origin_table: vec![0, 7], ..made };
    let made = Commit { tables: tables.into(), ..made };
    let old = publish(store, objects, "main", made).await;

    let report = store.gc(GcMode::Compact, false, &GcPolicy::default()).await.unwrap();
    assert_eq!(report.compacted_packs, 1);
    let head = store.resolve_head("main").await.unwrap().0.unwrap();
    assert_ne!(head, old);
    let new = store.read_commit(0, &head).await.unwrap().unwrap();
    assert_eq!((&new.tables[&target("far")], &new.origin_table), (&far, &vec![0, 7]));
    let moved = &new.tables[&target("near")];
    assert_ne!(moved.col_tree_roots, near.col_tree_roots);
    assert_eq!(moved.refresh_base_root, near.refresh_base_root);
}
