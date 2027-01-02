//! Copies of some tables of a branch.
use std::sync::Arc;

use tl_api::BranchChange;
use tl_core::{Error, Map};
use tl_engine::{Engine, RunSubmission, TransferOutcome, TransferRequest};
use tl_refs::RefKeys;
use tl_run::GitRun;
use tl_tables::Tables;
use tl_types::{Commit, RunStatus};

use super::ids::{named, objects, with_up};
use super::pair;
use crate::rig::{Rig, caller, compile, submission, target};
use crate::stores::{Stores, request};
use crate::worker::Calls;

/// `wide` has a column of its own in another result than its rows.
const WIDE: &str = "external numbers: { x: int }\nlet a = inc(numbers.x)\nlet wide = numbers extend { y = double(wide.x) }\n";

pub(super) fn only(tables: &[&str]) -> TransferRequest {
    TransferRequest { tables: tables.iter().map(|&table| table.to_owned()).collect(), ..request(None) }
}

pub(super) fn knows(up: &Rig) -> Arc<Stores> {
    Arc::new(Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())])))
}

pub(super) async fn wide() -> (Rig, tl_graph::Compilation, Rig) {
    let up = Rig::new();
    let source = compile(&up.engine, WIDE);
    up.run(&source).await;
    up.append(&target(&source, "numbers"), 1..=3).await;
    up.run(&source).await;
    let here = Rig::with(|builder| builder.remotes(knows(&up)));
    (up, source, here)
}

pub(super) async fn commit(rig: &Rig, branch: &str) -> Commit {
    let tables = rig.engine.stores().tables();
    let id = tables.resolve_head(branch).await.unwrap().0.unwrap();
    tables.read_commit(0, &id).await.unwrap().unwrap()
}

pub(super) fn refused(result: tl_core::Result<TransferOutcome>, said: &str) {
    let refused = result.unwrap_err().to_string();
    assert!(refused.contains(said), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_named_tables_are_copied() {
    let (up, source, here) = pair().await;
    let pulled = here.engine.pull(&caller(), only(&["a.tlane:numbers", "a.tlane:numbers"])).await.unwrap();
    assert_eq!(here.ints("SELECT x FROM \"a.tlane:numbers\" ORDER BY _pos").await, [1, 2, 3, 4]);
    assert!(here.try_sql("SELECT value FROM \"a.tlane:a\"").await.is_err());
    let (there, made) = (commit(&up, "main").await, commit(&here, "main").await);
    assert_eq!(made.parent, None);
    let numbers = target(&source, "numbers");
    assert_eq!(made.tables, Map::from([(numbers.clone(), there.tables[&numbers].clone())]), "as it is");
    assert_eq!(made.auto_drops, [], "nobody gave up a table that is not there");
    let stored = objects(&here).iter().filter(|path| !path.to_str().unwrap().contains("/refs/")).count();
    assert_eq!(pulled.objects_copied, stored as u64 - 1, "all but the commit, which is no copy");

    // A source stays one that can be edited, and a run computes what is not there.
    here.append(&numbers, [5]).await;
    assert_eq!(here.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(here.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8, 10]);
    assert_eq!(commit(&here, "main").await.auto_drops, []);

    // The table that is there already stays, and so does its other version over there.
    here.engine.push(&caller(), only(&["a.tlane:a"])).await.unwrap();
    assert_eq!(up.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8, 10]);
    assert_eq!(up.ints("SELECT count(*) FROM \"a.tlane:numbers\"").await, [4]);
    assert_eq!(commit(&up, "main").await.auto_drops, []);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_brings_all_of_its_columns() {
    let (up, source, here) = wide().await;
    here.engine.pull(&caller(), only(&["a.tlane:wide"])).await.unwrap();
    std::fs::rename(up.dir.path().join("store"), up.dir.path().join("gone")).unwrap();
    assert_eq!(here.ints("SELECT x FROM \"a.tlane:wide\" ORDER BY _pos").await, [1, 2, 3]);
    assert_eq!(here.ints("SELECT y FROM \"a.tlane:wide\" ORDER BY _pos").await, [2, 4, 6]);
    assert!(here.try_sql("SELECT value FROM \"a.tlane:a\"").await.is_err());
    std::fs::rename(up.dir.path().join("gone"), up.dir.path().join("store")).unwrap();

    // The rest of the file can come later.
    here.engine.pull(&caller(), only(&["a.tlane"])).await.unwrap();
    assert_eq!(here.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 3, 4]);
    assert_eq!(here.ints("SELECT y FROM \"a.tlane:wide\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(commit(&here, "main").await.auto_drops, []);
    assert_eq!(here.run(&source).await.status, RunStatus::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slice_replaces_a_table_with_other_columns() {
    let (up, _, here) = wide().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    let slice = "SELECT x + 10 AS z FROM \"a.tlane:wide\" WHERE x > 1";
    here.engine.pull(&caller(), request(Some(slice))).await.unwrap();
    assert_eq!(here.ints("SELECT z FROM \"a.tlane:wide\" ORDER BY z").await, [12, 13]);
    assert!(here.try_sql("SELECT y FROM \"a.tlane:wide\"").await.is_err());
    // Nothing is left of its old columns, which no other name has.
    let (made, there) = (commit(&here, "main").await, commit(&up, "main").await);
    assert!(made.names.keys().all(|name| !name.starts_with("a.tlane:wide.")), "{:?}", made.names);
    assert!(!made.sys_tables.contains_key("views"), "no view needs a description");
    let y = &there.names["a.tlane:wide.y"];
    assert!(there.tables.contains_key(y) && !made.tables.contains_key(y) && !made.schemas.contains_key(y));
    let meta = here.engine.stores().tables().commit_meta(&made).await.unwrap().unwrap();
    assert!(!meta.computed.contains(&y.node) && !meta.nodes.contains_key(&y.node));
    // The table itself has its columns again.
    here.engine.pull(&caller(), only(&["a.tlane:wide"])).await.unwrap();
    assert_eq!(here.ints("SELECT y FROM \"a.tlane:wide\" ORDER BY _pos").await, [2, 4, 6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_copy_writes_nothing() {
    let (up, _, here) = pair().await;
    here.engine.pull(&caller(), request(None)).await.unwrap();
    let before = (objects(&up), objects(&here));
    for missing in ["a.tlane:none", "b.tlane", "a.tlane:", "a", "", "tlane:a", "a.tlane:a.value"] {
        let ask = || only(&["a.tlane:a", missing]);
        for result in [here.engine.push(&caller(), ask()).await, here.engine.pull(&caller(), ask()).await] {
            assert!(matches!(&result, Err(Error::NotFound(_))), "{missing}: {result:?}");
            refused(result, &format!("branch main has no table {missing}"));
        }
    }
    let both = || TransferRequest { slice_sql: Some("SELECT 1".into()), ..only(&["a.tlane:a"]) };
    refused(here.engine.push(&caller(), both()).await, "cannot combine --slice with table targets");
    refused(here.engine.pull(&caller(), both()).await, "cannot combine --slice with table targets");
    refused(here.engine.fetch(&caller(), only(&["a.tlane:a"])).await, "fetch tracks whole branches");
    let other = TransferRequest { branch: "none".into(), ..only(&["a.tlane:a"]) };
    refused(here.engine.push(&caller(), other).await, "no branch none");

    let committing = caller().committing("main");
    let hosted =
        Rig::reopen(here.dir.clone(), Calls::usual(), |builder| builder.remotes(knows(&up)).hosted(true));
    refused(here.engine.pull(&committing, only(&["a.tlane:a"])).await, "is protected");
    refused(hosted.engine.pull(&caller(), only(&["a.tlane:a"])).await, "is protected");
    assert_eq!((objects(&up), objects(&here)), before);
    crate::access::protect(&up, "main").await;
    let before = objects(&up);
    refused(here.engine.push(&caller(), only(&["a.tlane:a"])).await, "is protected");
    assert_eq!(objects(&up), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_takes_no_tables_from_itself() {
    let (up, _, _) = pair().await;
    named(&up, "store");
    let here = with_up(&up, &up);
    let before = objects(&here);
    refused(here.engine.push(&caller(), only(&["a.tlane:a"])).await, "within the same store");
    refused(here.engine.pull(&caller(), only(&["a.tlane:a"])).await, "within the same store");
    assert_eq!(objects(&here), before);
}

/// A part of a version names the clean run behind it, and is still never taken for what that run made.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_a_version_is_never_promoted() {
    let (up, source, here) = pair().await;
    let git = GitRun { base_git_sha: Some("ba5e".into()), ..crate::access::clean("c0de") };
    for branch in ["tables", "rows"] {
        let run = RunSubmission { branch: branch.into(), git: git.clone(), ..submission(None) };
        up.engine.run(run, &source).await.unwrap();
    }
    let slice = "SELECT * FROM \"a.tlane:a\"";
    let parts = [("tables", only(&["a.tlane:a"])), ("rows", request(Some(slice)))];
    for (branch, ask) in parts {
        let on = |branch: &str, ask| TransferRequest { branch: branch.into(), ..ask };
        // Branches that have the whole version, here and over there.
        here.engine.pull(&caller(), on(branch, request(None))).await.unwrap();
        let (refs, goal) = (here.engine.stores().refs(), format!("v-{branch}"));
        let whole = refs.get(&RefKeys::head(branch)).await.unwrap().body;
        assert!(refs.cas(&RefKeys::head(&goal), None, whole).await.unwrap());
        here.engine.push(&caller(), on(&goal, request(None))).await.unwrap();
        crate::access::protect(&up, &goal).await;

        here.engine.pull(&caller(), on(branch, ask)).await.unwrap();
        let (whole, part) = (commit(&up, branch).await.git, commit(&here, branch).await.git);
        assert!(!whole.run_id.is_empty() && !whole.dirty_worktree);
        assert_eq!(part, GitRun { dirty_worktree: true, ..whole });

        let id = here.engine.stores().tables().resolve_head(branch).await.unwrap().0.unwrap();
        let forward = BranchChange::FastForward(id);
        let moved = here.engine.change_branch(&caller().committing(&goal), &goal, &forward).await;
        assert!(matches!(moved, Err(Error::PermissionDenied(_))), "{moved:?}");
        // Nor by way of a branch here that demands nothing.
        here.engine.change_branch(&caller(), &goal, &forward).await.unwrap();
        let before = objects(&up);
        let pushed = here.engine.push(&caller(), on(&goal, request(None))).await;
        assert!(matches!(pushed, Err(Error::PermissionDenied(_))), "{pushed:?}");
        assert_eq!(objects(&up), before);
    }
}
