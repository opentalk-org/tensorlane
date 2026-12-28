use std::sync::Arc;

use tl_core::Map;
use tl_graph::{Schema, TypeSpec};
use tl_objects::{LocalObjects, LocalObjectsConfig, ObjectRouter, Objects, Payload};
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_storage::Storage;
use tl_tables::{
    BlobValue, EditOp, HeadRef, ScanRequest, ShareRef, ShareRequest, TableStore, Tables, WriteContext,
};
use tl_types::{Commit, GcMode, ShareSpec, TableRoot};

use crate::gc::{HOUR, gc, set};
use crate::support::*;

fn share(id: &str, commit: &str, columns: &[&str], filter: Option<&str>) -> ShareRequest {
    ShareRequest {
        share_id: id.into(),
        source_commit: commit.into(),
        target: target("t"),
        columns: columns.iter().map(|&name| name.into()).collect(),
        filter_sql: filter.map(Into::into),
    }
}

/// Open a share the way its recipient does: with nothing but `shared/<share_id>/`.
async fn receive(fixture: &Fixture, spec: &ShareSpec) -> (TableStore, TableRoot, Arc<dyn Objects>) {
    let root = fixture.dir.path().join("store/shared").join(&spec.share_id);
    assert!(root.join("store.toml").is_file());
    let config = LocalObjectsConfig { root, lock_dir: fixture.dir.path().join("recipient-locks") };
    let objects: Arc<dyn Objects> = Arc::new(LocalObjects::open(config).unwrap());
    let store = tables(&fixture.dir, &ObjectRouter::new(objects.clone()), objects.clone(), 0);
    let (head, _) = store.resolve_head("share").await.unwrap();
    assert_eq!(head.as_ref(), Some(&spec.share_commit));
    let commit = store.read_commit(0, &spec.share_commit).await.unwrap().unwrap();
    assert_eq!(commit.tables.len(), 1);
    (store, commit.tables[&spec.target].clone(), objects)
}

fn with_schema(store: &TableStore, schema: &Schema) -> TableStore {
    store.with_schemas(Map::from([(target("t"), schema.clone())]))
}

#[tokio::test(flavor = "multi_thread")]
async fn dense_columns_are_copied_as_they_are() {
    let fixture = fixture(0);
    let Fixture { objects, store, .. } = &fixture;
    let schema = schema(&[("a", TypeSpec::Int), ("secret", TypeSpec::Str), ("b", TypeSpec::Str)]);
    let secret = texts((0..70_000).map(|i| format!("classified {i}")));
    let columns = vec![ints(0..70_000), secret, texts((0..70_000).map(|i| format!("b{i}")))];
    let table = store.write_table(write(&schema, vec![batch(&schema, columns)])).await.unwrap();
    let id = publish(
        store,
        objects,
        "main",
        commit([(target("t"), table.clone()), (target("other"), table.clone())], "r"),
    )
    .await;
    assert!(store.materialize_share(share("s", &id, &["b", "a"], None)).await.is_err(), "no schema given");
    let store = with_schema(store, &schema);
    let spec = store.materialize_share(share("s", &id, &["b", "a"], None)).await.unwrap();
    assert_eq!(store.materialize_share(share("s", &id, &["b", "a"], None)).await.unwrap(), spec);
    assert!(store.materialize_share(share("s", &id, &["a"], None)).await.is_err(), "the ID is taken");
    for bad in [
        share("a/b", &id, &["a"], None),
        share("x", &id, &["none"], None),
        share("x", &id, &["a"], Some("f(a)")),
    ] {
        assert!(store.materialize_share(bad).await.is_err());
    }

    let (recipient, shared, files) = receive(&fixture, &spec).await;
    let picked = [schema[2].clone(), schema[0].clone()].to_vec();
    let source = ScanRequest { projection: Some(vec![2, 0]), ..request(&table, &schema) };
    assert_eq!(read(&recipient, request(&shared, &picked)).await, read(&store, source).await);
    // The chunks are the same bytes: nothing was encoded again.
    let view = store.project(&table, &[2, 0]).await.unwrap();
    assert_eq!(store.diff_tables(&view, &view).await.unwrap(), Default::default());
    for entry in files.list("packs/", None, 100).await.unwrap() {
        let (data, _) = files.get(&entry.key).await.unwrap().unwrap();
        assert!(!data.windows(10).any(|window| window == b"classified"), "a column leaked");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn filtered_rows_take_only_their_blobs_along() {
    let fixture = fixture(0);
    let Fixture { objects, store, .. } = &fixture;
    let mut schema = schema(&[("id", TypeSpec::Int), ("name", TypeSpec::Str), ("file", TypeSpec::Blob)]);
    schema[0].key = true;
    let files: Vec<_> =
        [100_000, 5 << 20, 200_000, 6 << 20].into_iter().zip(0..).map(|(len, i)| noise(i, len)).collect();
    let stored = store.write_blob_values("main", files.clone()).await.unwrap();
    let (cells, refs): (Vec<_>, Map<_, _>) = stored
        .into_iter()
        .map(|value| match value {
            BlobValue::Stored { descriptor, key, extent } => (descriptor, (key, extent)),
            BlobValue::Inline(_) => panic!("stored inline"),
        })
        .unzip();
    let names = texts(["keep", "keep", "hidden", "hidden"]);
    let context = WriteContext { blobs: [(2, refs)].into(), ..WriteContext::default() };
    let table = write(&schema, vec![batch(&schema, vec![ints(0..4), names, descriptors(&cells)])]);
    let table = store.write_table_with(table, &context).await.unwrap();
    let id = publish(store, objects, "main", commit([(target("t"), table.clone())], "run-1")).await;
    let sharing = with_schema(store, &schema);
    let spec =
        sharing.materialize_share(share("s1", &id, &["file", "id"], Some("name = 'keep'"))).await.unwrap();

    let (recipient, shared, objects_there) = receive(&fixture, &spec).await;
    assert_eq!(shared.rows, 2);
    let picked = [schema[2].clone(), schema[0].clone()].to_vec();
    let got = read(&recipient, request(&shared, &picked)).await;
    assert_eq!(got.column(1).as_ref(), ints([0, 1]).as_ref());
    for (cell, file) in cells[..2].iter().zip(&files) {
        let extent = recipient.resolve_blob(&shared, 0, cell).await.unwrap();
        assert_eq!(&recipient.storage().read(&[extent]).await.unwrap()[0], file);
    }
    for cell in &cells[2..] {
        assert!(recipient.resolve_blob(&shared, 0, cell).await.is_err());
    }
    assert_eq!(objects_there.list("blobs/", None, 10).await.unwrap().len(), 1);
    let packs = objects_there.list("packs/", None, 10).await.unwrap();
    assert!(packs.iter().map(|pack| pack.len).sum::<u64>() < 150_000, "the hidden medium blob is not there");

    // Deleted rows are not shared either, although their chunk still holds them.
    let gone = EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["0".into(), "3".into()] };
    let edited = store.edit_table(&table, &schema, &[gone]).await.unwrap();
    let id = publish(store, objects, "main", commit([(target("t"), edited)], "run-2")).await;
    let spec = sharing.materialize_share(share("s2", &id, &[], None)).await.unwrap();
    let (recipient, shared, there) = receive(&fixture, &spec).await;
    let got = read(&recipient, request(&shared, &schema)).await;
    assert_eq!(got.column(0).as_ref(), ints([1, 2]).as_ref());
    assert_eq!(there.list("blobs/", None, 10).await.unwrap().len(), 1);
}

/// Publish a table together with its declared columns.
async fn source(fixture: &Fixture, table: &TableRoot, schema: &Schema, run: &str) -> String {
    let schemas = [(target("t"), schema.clone())].into();
    let commit = Commit { schemas, ..commit([(target("t"), table.clone())], run) };
    publish(&fixture.store, &fixture.objects, "main", commit).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_share_id_is_used_once() {
    let fixture = fixture(0);
    let Fixture { objects, store, .. } = &fixture;
    let refs = &ObjectRefs::new(objects.clone());
    let table = store.write_table(write(&keyed(), vec![rows(0..50, "a")])).await.unwrap();
    let id = source(&fixture, &table, &keyed(), "r").await;
    // Whoever loses writes nothing below the prefix of the winner.
    let tasks = (0..8).map(|i| {
        let (store, id) = (store.clone(), id.clone());
        let columns = if i % 2 == 0 { &["id"][..] } else { &["text"] };
        let request = share("race", &id, columns, Some(&format!("id >= {i}")));
        tokio::spawn(async move { store.materialize_share(request).await })
    });
    let mut won = Vec::new();
    for task in tasks.collect::<Vec<_>>() {
        won.extend(task.await.unwrap());
    }
    assert_eq!(won.len(), 1);
    let (_, shared, files) = receive(&fixture, &won[0]).await;
    assert_eq!((files.list("packs/", None, 10).await.unwrap().len(), shared.rows > 40), (1, true));
    assert_eq!(files.list("commits/", None, 10).await.unwrap().len(), 1);

    set(refs, &RefKeys::share("race"), None::<&HeadRef>).await;
    objects.put("shared/left/store.toml", Payload::Bytes(noise(1, 9))).await.unwrap();
    set(refs, &RefKeys::share("busy"), Some(&ShareRef::Staging)).await;
    for taken in ["race", "left", "busy"] {
        let before = objects.keys(&format!("shared/{taken}/")).await;
        assert!(store.materialize_share(share(taken, &id, &[], None)).await.is_err(), "{taken}");
        assert_eq!(objects.keys(&format!("shared/{taken}/")).await, before);
    }
    // A request that cannot work leaves the ID alone, and one that fails half way gives it up.
    assert!(store.materialize_share(share("new", &id, &["none"], None)).await.is_err());
    assert!(refs.get(&RefKeys::share("new")).await.unwrap().token.is_none());
    objects.delete_batch(&objects.keys("packs/").await).await.unwrap();
    assert!(store.materialize_share(share("new", &id, &[], None)).await.is_err());
    let given_up = refs.get(&RefKeys::share("new")).await.unwrap();
    assert!(given_up.body.is_none() && given_up.token.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn columns_have_the_names_of_the_source_commit() {
    let fixture = fixture(0);
    let Fixture { store, .. } = &fixture;
    let schema = schema(&[("open", TypeSpec::Int), ("secret", TypeSpec::Int)]);
    let renamed = vec![schema[1].clone(), schema[0].clone()];
    let table = batch(&schema, vec![ints(0..5), ints(100..105)]);
    let table = store.write_table(write(&schema, vec![table])).await.unwrap();
    let id = source(&fixture, &table, &schema, "r").await;
    // Declarations of today do not change what the names meant then.
    let today = with_schema(store, &renamed);
    for (share_id, filter) in [("copied", None), ("filtered", Some("secret >= 100"))] {
        let spec = today.materialize_share(share(share_id, &id, &["open"], filter)).await.unwrap();
        let (recipient, shared, _) = receive(&fixture, &spec).await;
        assert_eq!(read(&recipient, request(&shared, &schema[..1].to_vec())).await.column(0), &ints(0..5));
        let commit = recipient.read_commit(0, &spec.share_commit).await.unwrap().unwrap();
        assert_eq!(commit.schemas[&target("t")], schema[..1]);
    }
    // A commit that records no columns needs a declaration that fits the table.
    let commit = commit([(target("t"), table)], "old");
    let id = publish(store, &fixture.objects, "main", commit).await;
    let text = crate::support::schema(&[("open", TypeSpec::Str), ("secret", TypeSpec::Int)]);
    for wrong in [&schema[..1].to_vec(), &text] {
        assert!(with_schema(store, wrong).materialize_share(share("s", &id, &["open"], None)).await.is_err());
    }
    with_schema(store, &schema).materialize_share(share("s", &id, &["open"], None)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn shares_do_not_say_what_made_their_rows() {
    let fixture = fixture(0);
    let Fixture { objects, store, .. } = &fixture;
    let context = WriteContext { writer_lineage: "private-pipeline".into(), ..WriteContext::default() };
    let table = write(&keyed(), vec![rows(0..5, "a")]);
    let table = store.write_table_with(table, &context).await.unwrap();
    let id = source(&fixture, &table, &keyed(), "private-run").await;
    for (share_id, filter) in [("copied", None), ("filtered", Some("id > 1"))] {
        store.materialize_share(share(share_id, &id, &[], filter)).await.unwrap();
    }
    let keys = objects.keys("shared/").await;
    assert!(keys.len() >= 8);
    for key in keys {
        let (data, _) = objects.get(&key).await.unwrap().unwrap();
        assert!(!data.windows(7).any(|bytes| bytes == b"private"), "{key}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn collection_takes_what_unfinished_shares_left() {
    let fixture = fixture(0);
    let Fixture { objects, store, .. } = &fixture;
    let refs = &ObjectRefs::new(objects.clone());
    // Enough columns for an index outside of the commit.
    let names: Vec<_> = (0..50).map(|i| format!("c{i}")).collect();
    let schema = schema(&names.iter().map(|name| (name.as_str(), TypeSpec::Int)).collect::<Vec<_>>());
    let whole = batch(&schema, (0..50).map(|i| ints(i..i + 10)).collect());
    let table = store.write_table(write(&schema, vec![whole.clone()])).await.unwrap();
    let id = source(&fixture, &table, &schema, "r").await;
    let spec = store.materialize_share(share("live", &id, &[], None)).await.unwrap();
    let files = objects.keys("shared/live/").await;
    assert!(files.iter().any(|key| key.contains("/manifests/")));
    set(refs, &RefKeys::share("crashed"), Some(&ShareRef::Staging)).await;
    for key in
        ["shared/live/packs/share/lost.pk", "shared/crashed/packs/share/lost.pk", "shared/crashed/store.toml"]
    {
        objects.put(key, Payload::Bytes(noise(1, 9))).await.unwrap();
    }
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 0, "somebody may still be writing");
    assert!(refs.get(&RefKeys::share("crashed")).await.unwrap().body.is_some());
    objects.wait(2 * HOUR);
    assert_eq!(gc(store, GcMode::Manual).await.deleted_objects, 3);
    assert_eq!(objects.keys("shared/").await, files);
    assert!(refs.get(&RefKeys::share("crashed")).await.unwrap().body.is_none());
    let (recipient, shared, _) = receive(&fixture, &spec).await;
    assert_eq!(read(&recipient, request(&shared, &schema)).await, whole);
}
