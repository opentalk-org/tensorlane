use std::sync::Mutex;

use tl_core::Map;
use tl_graph::{PortId, TypeSpec};
use tl_objects::{ObjectRouter, Objects, Payload};
use tl_storage::Storage;
use tl_tables::{BlobValue, EditOp, OverlayRequest, Replacement, Tables, WriteContext};
use tl_types::{Commit, LoopCheckpoint};

use crate::support::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_copied_commit_reads_the_same_and_copies_once() {
    let Fixture { dir, objects, .. } = &fixture(0);
    let far = Counted::open(dir, "far");
    let remote = ObjectRouter::origin_id("file://far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(remote, far.clone());
    let store = &tables(dir, &router, objects.clone(), 0);

    // A large table with an overlay, a table with both kinds of blobs, and history.
    let large = store.write_table(write(&keyed(), vec![rows(0..70_000, "a")])).await.unwrap();
    publish(store, objects, "main", commit([(target("large"), large.clone())], "run-1")).await;
    let text = schema(&[("text", TypeSpec::Str)]);
    let change =
        Replacement { block: 1, start_row: 0, columns: vec![1], rows: batch(&text, vec![texts(["new"])]) };
    let slices = store.write_overlays("main", &large, &keyed(), vec![change]).await.unwrap();
    let shown = OverlayRequest { base: large, slices, keep_refresh_base: true };
    let shown = store.apply_overlay(shown).await.unwrap();
    let files = [noise(1, 100_000), noise(2, 5 << 20)];
    let stored = store.write_blob_values("main", files.to_vec()).await.unwrap();
    let (cells, refs): (Vec<_>, Map<_, _>) = stored
        .into_iter()
        .map(|value| match value {
            BlobValue::Stored { descriptor, key, extent } => (descriptor, (key, extent)),
            BlobValue::Inline(_) => panic!("stored inline"),
        })
        .unzip();
    let blobs = schema(&[("file", TypeSpec::Blob)]);
    let context = WriteContext { blobs: [(0, refs)].into(), ..WriteContext::default() };
    let files_table = write(&blobs, vec![batch(&blobs, vec![descriptors(&cells)])]);
    let files_table = store.write_table_with(files_table, &context).await.unwrap();
    let small = store.write_table(write(&keyed(), vec![rows(0..3, "s")])).await.unwrap();
    let edited = store.edit_table(&small, &keyed(), &[EditOp::Append(rows([3], "s"))]).await.unwrap();
    let mut whole = commit([(target("large"), shown), (target("files"), files_table)], "run-2");
    whole.sys_tables.insert("_sys/jobs".into(), small);
    let outputs = [(PortId::from("out".to_owned()), edited)].into();
    let point = LoopCheckpoint { loop_node: target("loop").node, iter: 1, outputs, stopped: false };
    whole.loop_checkpoints.insert(target("loop").node, vec![point]);
    let id = publish(store, objects, "main", whole).await;

    let copied = store.transfer_objects(0, remote, &id).await.unwrap();
    let mut keys = Vec::new();
    for prefix in ["commits/", "manifests/", "packs/", "blobs/"] {
        let here = objects.keys(prefix).await;
        assert!(!here.is_empty() && far.keys(prefix).await == here, "{prefix}");
        keys.extend(here);
    }
    assert_eq!(copied, keys.len() as u64);
    far.take();
    assert_eq!((store.transfer_objects(0, remote, &id).await.unwrap(), far.take().puts), (0, 0));

    // Read the copy as an upstream store: its own origin 0 is the remote.
    let upstream = store.with_origins(&[remote]);
    let copy = upstream.read_commit(remote, &id).await.unwrap().unwrap();
    objects.take();
    let table = &copy.tables[&target("large")];
    let there = pairs(&upstream, table).await;
    assert_eq!((there.len(), there[65_536].1.as_str()), (70_000, "new"));
    for (cell, file) in cells.iter().zip(&files) {
        let extent = upstream.resolve_blob(&copy.tables[&target("files")], 0, cell).await.unwrap();
        assert_eq!(&upstream.storage().read(&[extent]).await.unwrap()[0], file);
    }
    assert_eq!(objects.take().gets, 0, "nothing comes from the local store");

    // Lost objects are copied again, and damaged ones are not passed on.
    let pack = far.keys("packs/").await.pop().unwrap();
    far.delete_batch(std::slice::from_ref(&pack)).await.unwrap();
    assert_eq!(store.transfer_objects(0, remote, &id).await.unwrap(), 1);
    far.delete_batch(std::slice::from_ref(&pack)).await.unwrap();
    let (data, _) = objects.get(&pack).await.unwrap().unwrap();
    let mut data = data.to_vec();
    data[0] ^= 1;
    objects.put(&pack, Payload::Bytes(data.into())).await.unwrap();
    assert!(store.transfer_objects(0, remote, &id).await.is_err());
    assert!(!far.keys("packs/").await.contains(&pack));
    // A pack that is fine by itself but not the one that the manifests describe.
    let other = objects.keys("packs/").await.into_iter().find(|key| *key != pack).unwrap();
    let (other, _) = objects.get(&other).await.unwrap().unwrap();
    objects.put(&pack, Payload::Bytes(other)).await.unwrap();
    assert!(store.transfer_objects(0, remote, &id).await.is_err());
    assert!(!far.keys("packs/").await.contains(&pack));
    assert!(store.transfer_objects(0, 0, &id).await.is_err());
    assert!(store.transfer_objects(0, remote, &"0".repeat(64)).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_manifests_are_not_passed_on() {
    let Fixture { dir, objects, .. } = &fixture(0);
    let far = Counted::open(dir, "far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(7, far.clone());
    let store = &tables(dir, &router, objects.clone(), 0);
    let table = store.write_table(write(&keyed(), vec![rows(0..70_000, "a")])).await.unwrap();
    let id = publish(store, objects, "main", commit([(target("t"), table)], "r")).await;
    let key = objects.keys("manifests/").await.pop().unwrap();
    let (good, _) = objects.get(&key).await.unwrap().unwrap();
    let mut bad = good.to_vec();
    bad[40] ^= 1;
    objects.put(&key, Payload::Bytes(bad.into())).await.unwrap();
    assert!(store.transfer_objects(0, 7, &id).await.is_err());
    assert!(far.keys("manifests/").await.is_empty() && far.keys("commits/").await.is_empty());
    objects.put(&key, Payload::Bytes(good)).await.unwrap();
    assert_eq!(store.transfer_objects(0, 7, &id).await.unwrap(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_stops_at_the_history_that_is_there() {
    let Fixture { dir, objects, .. } = &fixture(0);
    let far = Counted::open(dir, "far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(7, far.clone());
    let store = &tables(dir, &router, objects.clone(), 0);
    let mut ids = Vec::new();
    for run in ["r0", "r1", "r2", "r3"] {
        ids.push(publish(store, objects, "main", commit([], run)).await);
    }
    let copy = async |id: &str| {
        let vetted = Mutex::new(Vec::new());
        let vet = |commit: &Commit| {
            vetted.lock().unwrap().push(commit.git.run_id.clone());
            Ok(())
        };
        let copied = store.transfer_vetted(0, 7, id, &vet).await.unwrap();
        (copied, vetted.into_inner().unwrap())
    };
    let runs = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect::<Vec<_>>();
    assert_eq!(copy(&ids[2]).await, (3, runs(&["r2", "r1", "r0"])));
    assert_eq!(copy(&ids[3]).await, (1, runs(&["r3", "r2"])));
}

/// Collection keeps a revision that compaction replaced as a link, without its data.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_is_there_without_its_data_gets_it_back() {
    let Fixture { dir, objects, .. } = &fixture(0);
    let far = Counted::open(dir, "far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(7, far.clone());
    let store = &tables(dir, &router, objects.clone(), 0);
    let mut ids = Vec::new();
    for run in ["r0", "r1", "r2"] {
        let table = store.write_table(write(&keyed(), vec![rows(0..70_000, run)])).await.unwrap();
        ids.push(publish(store, objects, "main", commit([(target("t"), table)], run)).await);
        if run == "r1" {
            store.transfer_objects(0, 7, &ids[1]).await.unwrap();
        }
    }
    let payloads = async |objects: &Counted| [objects.keys("packs/").await, objects.keys("manifests/").await];
    for key in payloads(&far).await.concat() {
        far.delete_batch(&[key]).await.unwrap();
    }
    store.transfer_objects(0, 7, &ids[2]).await.unwrap();
    assert_eq!(payloads(&far).await, payloads(objects).await);
    let there = store.with_origins(&[7]);
    for (id, run) in ids.iter().zip(["r0", "r1", "r2"]) {
        let copy = there.read_commit(7, id).await.unwrap().unwrap();
        assert_eq!(pairs(&there, &copy.tables[&target("t")]).await[69_999].1, format!("{run}69999"));
    }
    assert_eq!(store.transfer_objects(0, 7, &ids[2]).await.unwrap(), 0);
}
