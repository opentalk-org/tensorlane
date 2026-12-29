//! `fetch`, `pull` and `push` between two stores.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch};
use futures_util::TryStreamExt;
use tl_core::{Error, Map};
use tl_engine::Engine;
use tl_storage::Storage;
use tl_tables::{BlobValue, CommitOutcome, EditOp, ScanRequest, Tables, WriteContext};
use tl_types::{ReadSet, RunStatus};

use crate::rig::{Rig, caller, compile, editable, target};
use crate::stores::{Stores, request};

const SOURCE: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\n";

/// A store with some data, and an empty one that knows it.
async fn pair() -> (Rig, tl_graph::Compilation, Rig) {
    let up = Rig::new();
    let source = compile(&up.engine, SOURCE);
    up.run(&source).await;
    up.append(&target(&source, "numbers"), 1..=4).await;
    up.run(&source).await;
    let known = Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())]));
    (up, source, Rig::with(|builder| builder.remotes(Arc::new(known))))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fetched_branch_is_read_where_it_is() {
    let (up, _, here) = pair().await;
    let fetched = here.engine.fetch(&caller(), request(None)).await.unwrap();
    assert_eq!(fetched.objects_copied, 0);
    let remote = "SELECT value FROM \"remote:up/main\".\"a.tlane:a\" ORDER BY _pos";
    assert_eq!(here.ints(remote).await, [2, 4, 6, 8]);
    let again = here.engine.fetch(&caller(), request(None)).await.unwrap();
    assert_eq!(again.commit, fetched.commit, "nothing new");
    let denied =
        here.engine.edit(&caller(), "up/main", &editable(&compile(&up.engine, SOURCE), "numbers"), &[]).await;
    assert!(denied.is_err(), "another store is read-only");
}

#[tokio::test(flavor = "multi_thread")]
async fn pull_and_push_move_a_branch_forward() {
    let (up, source, here) = pair().await;
    let pulled = here.engine.pull(&caller(), request(None)).await.unwrap();
    assert!(pulled.objects_copied > 0);
    assert_eq!(Some(pulled.commit), up.head().await);
    assert_eq!(here.engine.pull(&caller(), request(None)).await.unwrap().objects_copied, 0);
    assert_eq!(here.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8]);

    here.append(&target(&source, "numbers"), [5]).await;
    assert_eq!(here.run(&source).await.status, RunStatus::Succeeded);
    let pushed = here.engine.push(&caller(), request(None)).await.unwrap();
    assert!(pushed.objects_copied > 0);
    assert_eq!(up.head().await, Some(pushed.commit));
    assert_eq!(up.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8, 10]);

    // Once both sides went their own way, neither overwrites the other.
    here.append(&target(&source, "numbers"), [6]).await;
    up.append(&target(&source, "numbers"), [7]).await;
    for refused in
        [here.engine.push(&caller(), request(None)).await, here.engine.pull(&caller(), request(None)).await]
    {
        assert!(refused.unwrap_err().to_string().contains("diverged"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_gets_a_commit_of_its_own() {
    let (up, source, here) = pair().await;
    let slice = "SELECT * FROM \"a.tlane:numbers\" WHERE x > 2";
    let pulled = here.engine.pull(&caller(), request(Some(slice))).await.unwrap();
    assert!(pulled.objects_copied > 0);
    assert_ne!(Some(pulled.commit), up.head().await);
    assert_eq!(here.ints("SELECT x FROM \"a.tlane:numbers\" ORDER BY _pos").await, [3, 4]);
    // The slice of a source is a source.
    assert_eq!(here.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(here.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [6, 8]);

    let slice = "SELECT value + 1 AS more FROM \"a.tlane:a\"";
    here.engine.push(&caller(), request(Some(slice))).await.unwrap();
    assert_eq!(up.ints("SELECT more FROM \"a.tlane:a\" ORDER BY more").await, [7, 9]);
    assert_eq!(up.ints("SELECT count(*) FROM \"a.tlane:numbers\"").await, [4], "the rest stays");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_protected_branch_takes_no_push_of_unknown_code() {
    let (up, source, here) = pair().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    crate::access::protect(&up, "main").await;
    let head = up.head().await;
    here.append(&target(&source, "numbers"), [5]).await;
    // This run has no Git commit.
    here.run(&source).await;
    let slice = "SELECT value + 1 AS more FROM \"a.tlane:a\"";
    for slice in [None, Some(slice)] {
        let refused = here.engine.push(&caller(), request(slice)).await;
        assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
    }
    assert_eq!(up.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_brings_the_files_of_its_rows() {
    let up = Rig::new();
    let source = compile(&up.engine, "external numbers: { x: int, file: blob }\n");
    up.run(&source).await;
    let files: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 100_000 + usize::from(i)]).collect();
    let head = up.head().await.unwrap();
    let tables = up.engine.stores().tables();
    let mut commit = tables.read_commit(0, &head).await.unwrap().unwrap();
    let mut context = WriteContext::default();
    let mut cells = Vec::new();
    for value in
        tables.write_blob_values("main", files.iter().cloned().map(Into::into).collect()).await.unwrap()
    {
        let BlobValue::Stored { descriptor, key, extent } = value else { panic!("stored inline") };
        cells.push(descriptor);
        context.blobs.entry(1).or_default().insert(key, extent);
    }
    let xs: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4));
    let blobs: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(cells.into_iter()).unwrap());
    let rows = EditOp::Append(RecordBatch::try_from_iter([("x", xs), ("file", blobs)]).unwrap());
    let numbers = target(&source, "numbers");
    let schema = commit.schemas[&numbers].clone();
    let root = tables.edit_table_with(&commit.tables[&numbers], &schema, &[rows], &context).await.unwrap();
    commit.tables.insert(numbers, root);
    commit.parent = Some(head.clone());
    let token = tables.resolve_head("main").await.unwrap().1.token;
    let read_set = ReadSet { branch: "main".into(), expected_head: Some(head), ..ReadSet::default() };
    let done = tables.commit_cas("main", token.as_ref(), &read_set, &commit).await.unwrap();
    assert!(matches!(done, CommitOutcome::Published(_)), "{done:?}");

    let known = Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())]));
    let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
    let slice = "SELECT * FROM \"a.tlane:numbers\" WHERE x IN (1, 3)";
    here.engine.pull(&caller(), request(Some(slice))).await.unwrap();
    // The other store is gone, and the files are here.
    std::fs::remove_dir_all(up.dir.path().join("store")).unwrap();
    let head = here.head().await.unwrap();
    let tables = here.engine.stores().tables();
    let commit = tables.read_commit(0, &head).await.unwrap().unwrap();
    let root = &commit.tables[&target(&source, "numbers")];
    let schema = commit.schemas[&target(&source, "numbers")].clone();
    let request = ScanRequest {
        table: root.clone(),
        schema,
        projection: Some(vec![1]),
        row_range: None,
        filter_hint: None,
    };
    let pages: Vec<_> = tables.scan(request).await.unwrap().try_collect().await.unwrap();
    let mut found = Vec::new();
    for descriptor in pages.iter().flat_map(|page| page.column(0).as_fixed_size_binary().iter().flatten()) {
        let place = tables.resolve_blob(root, 1, descriptor).await.unwrap();
        found.append(&mut tables.storage().read(&[place]).await.unwrap());
    }
    found.sort();
    assert_eq!(found, [files[1].clone(), files[3].clone()]);
}
