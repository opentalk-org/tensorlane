//! `fetch`, `pull` and `push` between two stores.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch};
use futures_util::TryStreamExt;
use tl_api::BranchChange;
use tl_core::{Error, Map};
use tl_engine::{Engine, RunSubmission, TransferRequest, is_upstream};
use tl_storage::Storage;
use tl_tables::{BlobValue, CommitOutcome, EditOp, ScanRequest, Tables, WriteContext};
use tl_types::{OriginId, OriginStore, ReadSet, RunStatus};

use crate::rig::{Rig, caller, compile, editable, submission, target};
use crate::stores::{Stores, request};

mod existing;
mod ids;
mod parts;
mod tables;

const REMOTE: &str = "remote:up/main";
const SOURCE: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\n";

/// A store with some data, and an empty one that knows it.
pub async fn pair() -> (Rig, tl_graph::Compilation, Rig) {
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
        here.engine.edit(&caller(), REMOTE, &editable(&compile(&up.engine, SOURCE), "numbers"), &[]).await;
    assert!(denied.is_err(), "another store is read-only");
    assert!(here.engine.branches(&caller()).await.unwrap().is_empty(), "it is no branch of this store");
    here.engine.change_branch(&caller(), REMOTE, &BranchChange::Delete).await.unwrap();
    assert!(here.engine.change_branch(&caller(), REMOTE, &BranchChange::Delete).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_never_becomes_another_store() {
    let (up, source, _) = pair().await;
    let other = Rig::new();
    other.run(&source).await;
    for rig in [&up, &other] {
        let dev = RunSubmission { branch: "dev".into(), ..submission(None) };
        rig.engine.run(dev, &source).await.unwrap();
    }
    let places = [("store://up", &up), ("store://other", &other)];
    let known = Stores(places.map(|(url, rig)| (url.to_owned(), rig.dir.path().to_owned())).into());
    let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
    let ask = |url: &str, branch: &str| TransferRequest {
        remote_url: url.into(),
        branch: branch.into(),
        ..request(None)
    };
    here.engine.fetch(&caller(), request(None)).await.unwrap();
    // Neither the fetched branch nor another one of the same remote.
    for branch in ["main", "dev"] {
        let refused = here.engine.fetch(&caller(), ask("store://other", branch)).await.unwrap_err();
        assert!(
            refused.to_string().contains("the remote up already is another store"),
            "{branch}: {refused}"
        );
    }
    let remote = "SELECT value FROM \"remote:up/main\".\"a.tlane:a\" ORDER BY _pos";
    assert_eq!(here.ints(remote).await, [2, 4, 6, 8]);
    here.engine.fetch(&caller(), ask("store://up", "dev")).await.unwrap();
    let other = TransferRequest { remote: "other".into(), ..ask("store://other", "main") };
    here.engine.fetch(&caller(), other).await.unwrap();

    // The name keeps its meaning without any fetched branch.
    for branch in ["remote:up/main", "remote:up/dev"] {
        here.engine.change_branch(&caller(), branch, &BranchChange::Delete).await.unwrap();
    }
    assert!(here.engine.fetch(&caller(), ask("store://other", "main")).await.is_err());
    here.engine.fetch(&caller(), ask("store://up", "dev")).await.unwrap();
    // A branch that is not there claims nothing.
    let free = |url: &str, branch: &str| TransferRequest { remote: "free".into(), ..ask(url, branch) };
    assert!(here.engine.fetch(&caller(), free("store://up", "nothing")).await.is_err());
    here.engine.fetch(&caller(), free("store://other", "main")).await.unwrap();
}

/// Two first fetches of different branches would each find the name unused.
#[tokio::test(flavor = "multi_thread")]
async fn stores_that_race_for_a_name_never_share_it() {
    let (up, source, _) = pair().await;
    let other = Rig::new();
    let dev = RunSubmission { branch: "dev".into(), ..submission(None) };
    other.engine.run(dev, &source).await.unwrap();
    for _ in 0..16 {
        let places = [("store://up", &up), ("store://other", &other)];
        let known = Stores(places.map(|(url, rig)| (url.to_owned(), rig.dir.path().to_owned())).into());
        let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
        let second =
            TransferRequest { remote_url: "store://other".into(), branch: "dev".into(), ..request(None) };
        let me = caller();
        let both = tokio::join!(here.engine.fetch(&me, request(None)), here.engine.fetch(&me, second));
        assert!(both.0.is_err() || both.1.is_err());
        let tables = here.engine.stores().tables();
        let heads = [tables.resolve_head(REMOTE).await, tables.resolve_head("remote:up/dev").await];
        let found = heads.map(|head| head.unwrap().0.is_some());
        assert_eq!(found, [both.0.is_ok(), both.1.is_ok()]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transfer_names_a_branch_and_a_remote_that_can_be_written() {
    let (_up, _, here) = pair().await;
    for (remote, branch) in [("..", "main"), ("a/b", "main"), ("", "main"), ("up", "a//b"), ("up", "../x")] {
        let bad = || TransferRequest { remote: remote.into(), branch: branch.into(), ..request(None) };
        for refused in [
            here.engine.fetch(&caller(), bad()).await,
            here.engine.pull(&caller(), bad()).await,
            here.engine.push(&caller(), bad()).await,
        ] {
            assert!(refused.unwrap_err().to_string().contains("cannot name"), "{remote:?} {branch:?}");
        }
    }
    // Each of them is short enough, but not the name that they make.
    let (remote, branch) = ("r".repeat(200), "b".repeat(200));
    let refused = here.engine.fetch(&caller(), TransferRequest { remote, branch, ..request(None) }).await;
    assert!(refused.unwrap_err().to_string().contains("cannot name a version"));
}

/// The commit that reads another store is older than what this store has already.
#[tokio::test(flavor = "multi_thread")]
async fn no_part_of_a_copied_history_reads_further_stores() {
    let (up, _, here) = pair().await;
    smuggle(&up, 7, "store://secret").await;
    // The next commit is fine by itself.
    let tables = up.engine.stores().tables();
    let (head, state) = tables.resolve_head("main").await.unwrap();
    let mut commit = tables.read_commit(0, head.as_ref().unwrap()).await.unwrap().unwrap();
    (commit.origins, commit.origin_table, commit.parent) = (Map::new(), Vec::new(), head.clone());
    let read_set = ReadSet { branch: "main".into(), expected_head: head.clone(), ..ReadSet::default() };
    tables.commit_cas("main", state.token.as_ref(), &read_set, &commit).await.unwrap();
    // Somebody brought the older history here in another way.
    let head = head.unwrap();
    std::fs::create_dir_all(here.dir.path().join("store/commits")).unwrap();
    let mut next = Some(head.clone());
    while let Some(id) = next {
        let file = format!("store/commits/{id}.cbor");
        std::fs::copy(up.dir.path().join(&file), here.dir.path().join(&file)).unwrap();
        next = tables.read_commit(0, &id).await.unwrap().unwrap().parent;
    }
    let body = tl_tables::encode_cbor(&tl_tables::HeadRef { head: Some(head.clone()), protected: false });
    let refs = here.engine.stores().refs();
    assert!(refs.cas(&tl_refs::RefKeys::head("main"), None, Some(body.unwrap().into())).await.unwrap());
    let refused = here.engine.pull(&caller(), request(None)).await;
    assert!(matches!(&refused, Err(Error::PermissionDenied(text)) if text.contains("further stores")));
    assert_eq!(here.engine.stores().tables().resolve_head("main").await.unwrap().0, Some(head));
}

/// Give the branch `main` another commit that also reads the store `url`, which it calls `id`.
async fn smuggle(rig: &Rig, id: OriginId, url: &str) {
    let tables = rig.engine.stores().tables();
    let (head, state) = tables.resolve_head("main").await.unwrap();
    let mut commit = tables.read_commit(0, head.as_ref().unwrap()).await.unwrap().unwrap();
    commit.origins.insert(id, OriginStore { id, url: url.into(), region: None });
    commit.origin_table = vec![0, id];
    commit.parent = head.clone();
    let read_set = ReadSet { branch: "main".into(), expected_head: head, ..ReadSet::default() };
    let done = tables.commit_cas("main", state.token.as_ref(), &read_set, &commit).await.unwrap();
    assert!(matches!(done, CommitOutcome::Published(_)), "{done:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn another_store_cannot_name_further_ones() {
    let (up, _, here) = pair().await;
    smuggle(&up, 7, "store://secret").await;
    let slice = "SELECT * FROM \"a.tlane:numbers\"";
    for refused in [
        here.engine.fetch(&caller(), request(None)).await,
        here.engine.pull(&caller(), request(None)).await,
        here.engine.pull(&caller(), request(Some(slice))).await,
    ] {
        assert!(matches!(&refused, Err(Error::PermissionDenied(text)) if text.contains("further stores")));
    }
    assert_eq!(here.head().await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_cannot_give_a_store_the_id_of_another() {
    let (_up, source, here) = pair().await;
    here.run(&source).await;
    // The address could be opened, and only its ID is wrong.
    smuggle(&here, 7, "store://up").await;
    let refused = here.try_sql("SELECT value FROM \"a.tlane:a\"").await.unwrap_err();
    assert!(refused.to_string().contains("the ID of another store"), "{refused}");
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

#[test]
fn a_server_hands_out_versions_and_nothing_private() {
    let given = [
        "commits/0a.cbor",
        "packs/main/0a.pk",
        "refs/heads/exp/a",
        "refs/git/r1",
        "refs/_migrated_to",
        "store.toml",
    ];
    assert!(given.iter().all(|key| is_upstream(key)));
    let kept =
        ["refs/control/secrets", "refs/control/tokens", "refs/actors/a", "refs/runs/r1", "shared/x/y", "x"];
    assert!(!kept.iter().any(|key| is_upstream(key)));
}
