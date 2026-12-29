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
