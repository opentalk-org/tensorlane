//! What a run read and what a commit knows about its tables, while others change the branch and the cache.
use std::sync::Arc;

use tl_api::{BranchChange, TagChange};
use tl_core::Error;
use tl_engine::Engine;
use tl_refs::RefKeys;
use tl_types::RunStatus;

use crate::access::protect;
use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, caller, compile, integers, numbers, soon, target};
use crate::worker::Calls;

const SOURCE: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = slow(a.value)\n";

/// Delete the cache of finished units.
async fn wipe_cache(rig: &Rig) {
    let refs = rig.engine.stores().refs();
    let state = refs.get(RefKeys::cache_units()).await.unwrap();
    assert!(state.body.is_some(), "a run leaves its units there");
    assert!(refs.cas(RefKeys::cache_units(), state.token.as_ref(), None).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_edited_during_a_run_keeps_its_results_out_of_the_branch() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    let numbers = target(&source, "numbers");
    rig.append(&numbers, [1, 2]).await;
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let wait = std::sync::Mutex::new(wait);
    rig.calls.set("slow", move |x| {
        let _first = started.send(());
        // Later calls find the channel closed.
        let _go = wait.lock().unwrap().recv();
        Ok(vec![x])
    });
    let run = rig.submit(&source, None);
    let edit = async {
        starts.recv().await.unwrap();
        let id = rig.append(&numbers, [3]).await;
        drop(go);
        id
    };
    let (outcome, edited) = soon(futures_util::future::join(run, edit)).await;
    assert_eq!(outcome.unwrap_err(), Error::PlanStale);
    assert_eq!(rig.head().await, Some(edited));

    rig.calls.set("slow", |x| Ok(vec![x]));
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [2, 4, 6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_knows_its_computed_tables_without_the_cache() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    let first = rig.run(&source).await;
    wipe_cache(&rig).await;
    // A process that never saw the run.
    let other = Rig::reopen(rig.dir.clone(), Calls::usual(), |builder| builder);
    let row = [tl_tables::EditOp::Append(numbers([7]))];
    let refused =
        other.engine.edit(&caller(), "main", &integers(&target(&source, "a")), &row).await.unwrap_err();
    assert!(refused.to_string().contains("computed"), "{refused}");
    let warm = other.run(&source).await;
    assert_eq!((warm.commit, warm.dispatched_units), (first.commit, 0), "the proofs are in the commit too");
    other.append(&target(&source, "numbers"), [2]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_succeeds_without_the_unit_cache() {
    // It cannot be read, or it can and every update fails.
    for fault in [Verb::Get, Verb::Swap] {
        let dir = Arc::new(tempfile::tempdir().unwrap());
        let refs = FaultyRefs::new(dir.path());
        let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
        refs.rule(move |verb, key| {
            let hit = verb == fault && key.starts_with("refs/cache/");
            if hit { Fault::Refuse } else { Fault::None }
        });
        let source = compile(&rig.engine, "let first = [1, 2]\nlet a = double(first.value)\n");
        let run = rig.run(&source).await;
        assert_eq!(run.status, RunStatus::Succeeded);
        assert_eq!(rig.head().await, run.commit);
        assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4]);
        assert!(refs.take("refs/cache/").contains(&fault), "it was tried");
        assert_eq!(rig.run(&source).await.dispatched_units, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_moves_only_along_its_history() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let first = rig.run(&source).await.commit.unwrap();
    let second = rig.append(&target(&source, "numbers"), [1]).await;
    let by = caller();
    let change = async |change: BranchChange| rig.engine.change_branch(&by, "main", &change).await;
    assert_eq!(change(BranchChange::Reset(first.clone())).await, Ok(Some(first.clone())));
    assert_eq!(rig.head().await.as_ref(), Some(&first));
    assert!(change(BranchChange::Reset(second.clone())).await.is_err(), "that is not in its history");
    assert_eq!(change(BranchChange::FastForward(second.clone())).await, Ok(Some(second.clone())));
    assert!(change(BranchChange::FastForward(first.clone())).await.is_err(), "that would lose a commit");
    assert_eq!(rig.engine.protected(&by, "main").await, Ok(false));

    protect(&rig, "main").await;
    assert_eq!(rig.engine.protected(&by, "main").await, Ok(true));
    for refused in [BranchChange::Reset(first), BranchChange::Delete] {
        assert!(matches!(change(refused).await, Err(Error::PermissionDenied(_))));
    }
    assert_eq!(rig.head().await, Some(second));
    let missing = rig.engine.change_branch(&by, "nothing", &BranchChange::Delete).await;
    assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_names_one_commit_and_never_moves() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let run = rig.run(&source).await;
    let (first, by) = (run.commit.unwrap(), caller());
    let second = rig.append(&target(&source, "numbers"), [1]).await;
    let create = TagChange::Create { run: run.run_id };
    let tag =
        async |commit: &String, change: &TagChange| rig.engine.change_tag(&by, "good", commit, change).await;
    assert!(tag(&"main".to_owned(), &create).await.is_err(), "a branch is no commit");
    tag(&first, &create).await.unwrap();
    tag(&first, &create).await.expect("a repeated request is no conflict");
    assert_eq!(
        rig.texts("SELECT commit_id FROM refs WHERE name = 'good'").await,
        std::slice::from_ref(&first)
    );
    let version = rig.engine.tags(&by, None, 10).await.unwrap().version;
    let remove = TagChange::Remove { version };
    assert_eq!(tag(&second, &remove).await, Err(Error::PlanStale));
    let old = TagChange::Remove { version: first.clone() };
    assert_eq!(tag(&first, &old).await, Err(Error::PlanStale), "the list has changed since");
    tag(&first, &remove).await.unwrap();
    assert!(matches!(tag(&first, &remove).await, Err(Error::NotFound(_))));
}
