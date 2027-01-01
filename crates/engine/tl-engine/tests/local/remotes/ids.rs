//! Which store an address stands for, and what a slice may read and replace.
use std::sync::Arc;

use tl_api::TagChange;
use tl_core::{Error, Map};
use tl_engine::{Engine, TransferRequest};
use tl_run::CommitId;
use tl_tables::Tables;
use tl_types::OriginStore;

use super::pair;
use crate::rig::{Rig, caller, target};
use crate::stores::{Stores, request};
use crate::worker::Calls;

const SLICE: &str = "SELECT * FROM \"a.tlane:numbers\" WHERE x > 2";

/// Every object of a store.
fn objects(rig: &Rig) -> Vec<std::path::PathBuf> {
    let (mut dirs, mut found) = (vec![rig.dir.path().join("store")], Vec::new());
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() { dirs.push(path) } else { found.push(path) }
        }
    }
    found.sort();
    found
}

fn named(rig: &Rig, id: &str) {
    std::fs::write(rig.dir.path().join("id"), id).unwrap();
}

/// A process over the store of `rig`, for which the address `store://up` is at `up`.
fn with_up(rig: &Rig, up: &Rig) -> Rig {
    let known = Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())]));
    Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder.remotes(Arc::new(known)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_reads_one_table_of_its_branch() {
    let (_up, _, here) = pair().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    let head = here.head().await.unwrap();
    for slice in [
        "SELECT * FROM \"main\".\"a.tlane:numbers\"".to_owned(),
        "SELECT * FROM \"dev\".\"a.tlane:numbers\"".to_owned(),
        format!("SELECT * FROM \"{head}\".\"a.tlane:numbers\""),
        "SELECT n.x FROM \"a.tlane:numbers\" n JOIN \"a.tlane:a\" a ON a.value = n.x".to_owned(),
        "SELECT x FROM \"a.tlane:numbers\" WHERE x IN (SELECT value FROM \"dev\".\"a.tlane:a\")".to_owned(),
        "SELECT 1 AS x".to_owned(),
    ] {
        for refused in [
            here.engine.push(&caller(), request(Some(&slice))).await,
            here.engine.pull(&caller(), request(Some(&slice))).await,
        ] {
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains("a slice has to read a table of the branch"), "{slice}: {refused}");
        }
    }
    let twice = "SELECT x FROM \"a.tlane:numbers\" WHERE x = (SELECT max(x) FROM \"a.tlane:numbers\")";
    here.engine.push(&caller(), request(Some(twice))).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_branch_is_pushed() {
    let (up, source, here) = pair().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    here.append(&target(&source, "numbers"), [5]).await;
    let ran = here.run(&source).await;
    let (run, head) = (ran.run_id, ran.commit.unwrap());
    here.engine.change_tag(&caller(), "v1", &head, &TagChange::Create { run }).await.unwrap();
    let before = objects(&up);
    for (reference, said) in [("v1", "this store has no branch v1"), (&head, "cannot name a branch")] {
        for slice in [None, Some(SLICE)] {
            let ask = TransferRequest { branch: reference.into(), ..request(slice) };
            let refused = here.engine.push(&caller(), ask).await.unwrap_err().to_string();
            assert!(refused.contains(said), "{reference}: {refused}");
        }
    }
    assert_eq!(objects(&up), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_protected_branch_refuses_a_slice_before_anything_is_written() {
    let (up, _, here) = pair().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    crate::access::protect(&up, "main").await;
    let before = objects(&up);
    let refused = here.engine.push(&caller(), request(Some(SLICE))).await;
    assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
    assert_eq!(objects(&up), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_never_replaces_the_table_that_it_is_from() {
    let (up, _, _) = pair().await;
    // The address leads to the store itself, whose engine calls it this.
    named(&up, "store");
    let here = with_up(&up, &up);
    let head = here.head().await;
    for (refused, doing) in [
        (here.engine.push(&caller(), request(Some(SLICE))).await, "pushing"),
        (here.engine.pull(&caller(), request(Some(SLICE))).await, "pulling"),
    ] {
        let said = format!("cannot use --slice when {doing} within the same store");
        assert!(refused.unwrap_err().to_string().contains(&said));
    }
    assert_eq!(here.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_address_that_leads_to_another_store_is_refused() {
    let (up, _, here) = pair().await;
    let (other, _, _) = pair().await;
    named(&up, "one");
    named(&other, "two");
    let query = "SELECT value FROM \"remote:up/main\".\"a.tlane:a\" ORDER BY _pos";
    here.engine.fetch(&caller(), request(None)).await.unwrap();

    let moved = with_up(&here, &other);
    let refused = moved.try_sql(query).await.unwrap_err().to_string();
    assert!(refused.contains("the ID of another store"), "{refused}");
    let refused = moved.engine.fetch(&caller(), request(None)).await.unwrap_err().to_string();
    assert!(refused.contains("the remote up already is another store"), "{refused}");
    // Another name is free, and does not change what the first one means.
    let free = TransferRequest { remote: "free".into(), ..request(None) };
    moved.engine.fetch(&caller(), free).await.unwrap();
    assert_eq!(moved.ints(&query.replace("remote:up", "remote:free")).await, [2, 4, 6, 8]);
    assert!(moved.try_sql(query).await.is_err());

    assert_eq!(with_up(&here, &up).ints(query).await, [2, 4, 6, 8]);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_was_fetched_without_the_id_of_its_store_gets_it() {
    let (up, _, here) = pair().await;
    let query = "SELECT value FROM \"remote:up/main\".\"a.tlane:a\" ORDER BY _pos";
    here.engine.fetch(&caller(), request(None)).await.unwrap();
    let origin = |rig: &Rig| {
        let tables = rig.engine.stores().tables();
        async move {
            let head: CommitId = tables.resolve_head("remote:up/main").await.unwrap().0.unwrap();
            let commit = tables.read_commit(0, &head).await.unwrap().unwrap();
            commit.origins.values().next().cloned().unwrap()
        }
    };
    let old: OriginStore = origin(&here).await;
    named(&up, "one");
    let here = with_up(&here, &up);
    assert_eq!(here.ints(query).await, [2, 4, 6, 8]);
    here.engine.fetch(&caller(), request(None)).await.unwrap();
    assert_ne!(origin(&here).await.id, old.id);
    assert_eq!(here.ints(query).await, [2, 4, 6, 8]);

    named(&up, "two");
    let here = with_up(&here, &up);
    assert!(here.try_sql(query).await.is_err());
    assert!(here.engine.fetch(&caller(), request(None)).await.is_err());
}
