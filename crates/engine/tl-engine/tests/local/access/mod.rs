//! What limited callers and protected branches refuse.
mod scopes;
mod seeds;

use std::sync::Arc;

use tl_api::{BranchChange, Permission, Query, TagChange};
use tl_core::{Error, Result, Set};
use tl_engine::{Engine, RetryRequest, RunOptions, RunSubmission, resolve_target};
use tl_graph::Compilation;
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_run::{Caller, GcPolicy, GitRun, Scope};
use tl_tables::{HeadRef, decode_cbor, encode_cbor};
use tl_types::{RunStatus, TargetKey};

use crate::faults::{Fault, FaultyRefs, Verb};
use crate::rig::{Rig, caller, compile, objects, submission, target};
use crate::worker::Calls;

const SOURCE: &str = "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = inc(numbers.x)\n";

/// A caller with some limits.
fn limited(limit: impl FnOnce(&mut Scope)) -> Caller {
    let mut scope = (*Scope::everything()).clone();
    limit(&mut scope);
    Caller { scope: Arc::new(scope), ..caller() }
}

fn names(names: &[&str]) -> Option<Set<String>> {
    Some(names.iter().map(|name| (*name).to_owned()).collect())
}

pub fn by(caller: Caller, targets: Vec<TargetKey>, git: GitRun) -> RunSubmission {
    RunSubmission { caller, targets, git, ..submission(None) }
}

fn denied<T: std::fmt::Debug>(result: Result<T>) {
    assert!(matches!(result, Err(Error::PermissionDenied(_))), "{result:?}");
}

pub fn clean(sha: &str) -> GitRun {
    GitRun { git_sha: sha.into(), ..GitRun::default() }
}

/// Code whose origin nobody can tell.
fn unclean() -> [GitRun; 3] {
    [
        GitRun::default(),
        GitRun { dirty_worktree: true, ..clean("c0de") },
        GitRun { deps_overridden: true, ..clean("c0de") },
    ]
}

pub async fn protect(rig: &Rig, branch: &str) {
    protect_in(rig.engine.stores().refs().as_ref(), branch).await;
}

async fn protect_in(refs: &dyn Refs, branch: &str) {
    let key = RefKeys::head(branch);
    let state = refs.get(&key).await.unwrap();
    let head: HeadRef = state.body.as_ref().map(|body| decode_cbor(body).unwrap()).unwrap_or_default();
    let body = encode_cbor(&HeadRef { protected: true, ..head }).unwrap();
    assert!(refs.cas(&key, state.token.as_ref(), Some(body.into())).await.unwrap());
}

fn sources(rig: &Rig) -> (Compilation, TargetKey) {
    let source = compile(&rig.engine, SOURCE);
    let a = target(&source, "a");
    (source, a)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_limited_to_some_paths_cannot_go_around_them() {
    let rig = Rig::new();
    let (source, a) = sources(&rig);
    let run = |caller, targets| rig.engine.run(by(caller, targets, GitRun::default()), &source);
    // Everything means more than what is allowed.
    denied(run(limited(|scope| scope.runs = names(&["a.tlane:a"])), vec![]).await);
    denied(run(limited(|scope| scope.tables = names(&["a.tlane:a"])), vec![]).await);
    // A key stands for the name of its table.
    denied(run(limited(|scope| scope.runs = names(&["a.tlane:b"])), vec![a.clone()]).await);
    denied(run(limited(|scope| scope.tables = names(&["a.tlane:b"])), vec![a.clone()]).await);
    // One without a name could be anything, so no limited caller may use it.
    let nested = compile(&rig.engine, &format!("{SOURCE}let c = double(slow(numbers.x))\n"));
    let named = |key: &TargetKey| {
        nested.names.tables.values().any(|table| {
            let columns = table.columns.values().chain([&table.row]);
            columns.map(|input| TargetKey::from(input.target())).any(|target| target.node == key.node)
        })
    };
    let mut keys = nested.graph.nodes.keys().map(|node| TargetKey { node: node.clone(), port: None });
    let unnamed = keys.find(|key| !named(key)).unwrap();
    let run = |caller, targets| rig.engine.run(by(caller, targets, GitRun::default()), &nested);
    denied(run(limited(|scope| scope.runs = names(&["a.tlane:a"])), vec![unnamed.clone()]).await);
    denied(run(limited(|scope| scope.tables = names(&["a.tlane:a"])), vec![unnamed.clone()]).await);
    assert_eq!(rig.head().await, None);
    let allowed = limited(|scope| scope.runs = names(&["a.tlane:a"]));
    assert_eq!(run(allowed, vec![a]).await.unwrap().status, RunStatus::Succeeded);
    assert_eq!(run(caller(), vec![unnamed]).await.unwrap().status, RunStatus::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_without_code_repeats_what_the_branch_ran_before() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    let run = |caller, git| rig.engine.run(by(caller, vec![], git), &source);
    let no_code = || limited(|scope| scope.code = false);
    denied(run(no_code(), clean("c0de")).await);
    assert_eq!(run(caller(), clean("c0de")).await.unwrap().status, RunStatus::Succeeded);
    assert_eq!(run(no_code(), clean("c0de")).await.unwrap().status, RunStatus::Succeeded);
    denied(run(no_code(), clean("0ther")).await);
    for git in unclean() {
        denied(run(no_code(), git).await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_cannot_read_a_branch_that_its_caller_may_not() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    let hidden = RunSubmission { branch: "hidden".into(), ..submission(None) };
    rig.engine.run(hidden, &source).await.unwrap();
    let past = compile(&rig.engine, &format!("{SOURCE}let old = a@\"hidden\"\nlet c = slow(old.value)\n"));
    let only_main = || limited(|scope| scope.branches = names(&["main"]));
    denied(rig.engine.run(by(only_main(), vec![], GitRun::default()), &past).await);
    denied(rig.engine.plan(&only_main(), &past, "main", &[], None).await);
    assert_eq!(rig.run(&past).await.status, RunStatus::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_protected_branch_takes_known_code_only() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    protect(&rig, "main").await;
    let head = rig.head().await;
    for git in unclean() {
        denied(rig.engine.run(by(caller(), vec![], git), &source).await);
    }
    assert_eq!(rig.head().await, head);
    let run = rig.engine.run(by(caller(), vec![], clean("c0de")), &source).await.unwrap();
    assert_eq!(rig.head().await, run.commit);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_keeps_uncommitted_code_off_its_main_branches() {
    let rig = Rig::with(|builder| builder.hosted(true));
    let (source, _) = sources(&rig);
    let run = async |branch: &str, git: GitRun| {
        let order = RunSubmission { branch: branch.into(), ..by(caller(), vec![], git) };
        rig.engine.run(order, &source).await
    };
    rig.append(&target(&source, "numbers"), [1]).await;
    run("main", clean("c0de")).await.unwrap();
    rig.append(&target(&source, "numbers"), [2]).await;
    let head = rig.head().await;
    let [_, dirty, overridden] = unclean();
    for git in [&dirty, &overridden] {
        denied(run("main", git.clone()).await);
        denied(run("v1", git.clone()).await);
    }
    // Neither does it get there from another branch.
    let options = RunOptions { from: Some("main".into()), trial: None };
    let order = RunSubmission { branch: "exp/a".into(), ..by(caller(), vec![], dirty) };
    rig.engine.run_with(order, options, &source).await.unwrap();
    let change = BranchChange::FastForward("exp/a".into());
    denied(rig.engine.change_branch(&caller(), "main", &change).await);
    assert_eq!(rig.head().await, head);
    run("main", clean("c0de")).await.unwrap();
    assert_ne!(rig.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_obeys_the_protection_of_its_branch() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1]).await;
    rig.calls.set("double", |_| Err(Error::Call("not now".into())));
    let failed = rig.run(&source).await;
    assert_ne!(failed.status, RunStatus::Succeeded);
    rig.calls.set("double", |x| Ok(vec![x * 2]));
    let retry = || RetryRequest {
        caller: caller(),
        branch: "main".into(),
        run_id: failed.run_id.clone(),
        only_errors: false,
        filter: None,
        new_run: None,
        secrets: Default::default(),
    };
    protect(&rig, "main").await;
    let head = rig.head().await;
    denied(rig.engine.retry(retry(), &source).await);
    assert_eq!(rig.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_opens_no_branch_and_no_name_leaves_its_place() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    let run = rig.run(&source).await;
    let (main, everyone) = (run.commit.unwrap(), caller());
    // A tag with a name that a limited caller may use as a branch.
    let create = TagChange::Create { run: run.run_id };
    rig.engine.change_tag(&everyone, "try", &main, &create).await.unwrap();
    let by = limited(|scope| scope.branches = names(&["try", "try-*"]));
    let query = |statement: &str| Query { statement: statement.into(), parameters: Default::default() };
    let all = query("SELECT count(*) FROM \"a.tlane:a\"");
    assert!(rig.engine.sql(&everyone, "try", &all).await.is_ok());
    assert!(rig.engine.sql(&by, "try", &all).await.is_err());
    let nested = query("SELECT count(*) FROM \"try\".\"a.tlane:a\"");
    assert!(rig.engine.sql(&everyone, "main", &nested).await.is_ok());
    assert!(rig.engine.sql(&by, "try-new", &nested).await.is_err());
    assert!(rig.engine.log(&by, "try", 10).await.is_err());
    assert!(rig.engine.branches(&by).await.unwrap().is_empty());
    let reset = BranchChange::FastForward("try".into());
    assert!(rig.engine.change_branch(&by, "try-new", &reset).await.is_err());

    let head = rig.head().await;
    for bad in ["../heads/main", "", "a\\b", ".x", "a:b", "x\n", main.as_str()] {
        assert!(rig.engine.change_tag(&everyone, bad, &main, &create).await.is_err(), "{bad:?}");
        let delete = BranchChange::Delete;
        assert!(rig.engine.change_branch(&everyone, bad, &delete).await.is_err(), "{bad:?}");
    }
    for bad in ["../heads/main", "", "a/b", "a:b"] {
        assert!(rig.engine.unpin(&everyone, bad).await.is_err(), "{bad:?}");
        assert!(rig.engine.revoke_share(&everyone, bad).await.is_err(), "{bad:?}");
        assert!(rig.engine.cancel(&everyone, bad).await.is_err(), "{bad:?}");
    }
    assert_eq!(rig.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_learns_nothing_of_runs_about_other_tables() {
    let rig = Rig::new();
    let (source, a) = sources(&rig);
    let b = target(&source, "b");
    let message = |text: &str| GitRun { run_message: text.into(), ..GitRun::default() };
    let first = rig.engine.run(by(caller(), vec![a], message("shown")), &source).await.unwrap();
    let hidden = rig.engine.run(by(caller(), vec![b], message("hidden")), &source).await.unwrap();
    let reader = limited(|scope| scope.tables = names(&["a.tlane:a"]));
    let log = rig.engine.log(&reader, "main", 10).await.unwrap();
    assert_eq!(log.iter().map(|entry| entry.run_message.as_str()).collect::<Vec<_>>(), ["shown"]);
    assert_eq!((&log[0].run_id, log[0].targets.as_slice()), (&first.run_id, &["a.tlane:a".to_owned()][..]));
    assert_eq!(rig.engine.log(&caller(), "main", 10).await.unwrap().len(), 2);
    let info = |run| rig.engine.run_info(&reader, "main", run);
    assert!(info(Some(&hidden.run_id)).await.unwrap().is_none());
    assert_eq!(info(None).await.unwrap().unwrap().info.progress.run, first.run_id);
    let changed = rig.engine.diff(&reader, first.commit.as_ref().unwrap(), "main").await.unwrap();
    assert!(changed.is_empty(), "{changed:?}");
    let heads = rig.engine.branch_heads(&reader, "main").await.unwrap();
    assert_eq!((heads.len(), heads[0].head.run_message.as_str()), (1, ""));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_limited_to_a_column_runs_what_is_behind_it() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let raw = [{ x: 1 }, { x: 2 }]\nlet enriched = raw extend { extra = double(raw.x) }\n",
    );
    let find = |item: &str| {
        let found = resolve_target(&source.names, item).unwrap();
        found.into_iter().map(|(_, target)| target).collect::<Vec<_>>()
    };
    let run = async |allowed: &str, item: &str| {
        let caller = limited(|scope| scope.runs = names(&[allowed]));
        rig.engine.run(by(caller, find(item), GitRun::default()), &source).await
    };
    let (inherited, added) = ("a.tlane:enriched.x", "a.tlane:enriched.extra");
    // Its values are in `raw`, a shorter name that this caller may not use.
    assert_eq!(run(inherited, inherited).await.unwrap().status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [0; 0]);
    for more in [added, "a.tlane:enriched"] {
        assert!(matches!(run(inherited, more).await, Err(Error::PermissionDenied(_))), "{more}");
    }
    assert_eq!(run(added, added).await.unwrap().status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [1, 2]);
    assert!(matches!(run(added, "a.tlane:enriched").await, Err(Error::PermissionDenied(_))));
    assert_eq!(run("a.tlane:enriched", "a.tlane:enriched").await.unwrap().status, RunStatus::Succeeded);
}

/// A version of another branch says nothing about the code that this one ran.
#[tokio::test(flavor = "multi_thread")]
async fn a_seed_lets_no_code_into_another_branch() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    let run = async |caller, branch: &str, from: Option<&str>, sha: &str| {
        let options = RunOptions { from: from.map(str::to_owned), trial: None };
        let sub = RunSubmission { branch: branch.into(), ..by(caller, vec![], clean(sha)) };
        rig.engine.run_with(sub, options, &source).await
    };
    run(caller(), "main", None, "c0de").await.unwrap();
    run(caller(), "other", None, "0ther").await.unwrap();
    let no_code = || limited(|scope| scope.code = false);
    for branch in ["other", "new"] {
        denied(run(no_code(), branch, Some("main"), "c0de").await);
    }
    let known = run(no_code(), "other", Some("main"), "0ther").await.unwrap();
    assert_eq!(known.status, RunStatus::Succeeded);
    // Once the branch has a version of that code, everybody may repeat it.
    let forced = RunSubmission {
        branch: "other".into(),
        force_commit_on_hit: true,
        ..by(caller(), vec![], clean("c0de"))
    };
    rig.engine.run(forced, &source).await.unwrap();
    assert_eq!(run(no_code(), "other", Some("main"), "c0de").await.unwrap().status, RunStatus::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_is_withdrawn_only_where_the_caller_may() {
    let rig = Rig::new();
    let (source, _) = sources(&rig);
    rig.append(&target(&source, "numbers"), [1]).await;
    rig.run(&source).await;
    let policy = GcPolicy::default();
    let withdraw = async |by: Caller, dry| rig.engine.withdraw(&by, "main", "a.tlane:a", dry, &policy).await;
    let storage = Set::from([Permission::Storage.name()]);
    let only = |table: &str| {
        let (tables, storage) = (names(&[table]), storage.clone());
        limited(|scope| (scope.tables, scope.granted) = (tables, Some(storage)))
    };
    for dry in [true, false] {
        denied(withdraw(only("a.tlane:b"), dry).await);
    }
    assert!(withdraw(only("a.tlane:a"), true).await.is_ok());
    protect(&rig, "main").await;
    let head = rig.head().await;
    assert!(withdraw(caller(), true).await.unwrap().candidate.protected);
    denied(withdraw(caller(), false).await);
    assert_eq!(rig.head().await, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_stays_on_a_branch_that_is_protected_during_its_withdrawal() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let refs = FaultyRefs::new(dir.path());
    let rig = Rig::over(dir, Calls::usual(), refs.clone(), |builder| builder);
    let (source, _) = sources(&rig);
    rig.append(&target(&source, "numbers"), [1]).await;
    // A protected branch takes commits of clean code, so only the withdrawal itself can refuse.
    rig.engine.run(by(caller(), Vec::new(), clean("c0de")), &source).await.unwrap();
    let head = rig.head().await;
    let others = ObjectRefs::new(objects(rig.dir.path()));
    let mut first = true;
    refs.rule(move |verb, key| {
        if verb == Verb::Swap && key == RefKeys::head("main") && std::mem::take(&mut first) {
            let protected = protect_in(&others, "main");
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(protected));
        }
        Fault::None
    });
    let policy = GcPolicy::default();
    let late = rig.engine.withdraw(&caller(), "main", "a.tlane:a", false, &policy).await;
    assert!(matches!(late, Err(Error::PlanStale)), "{late:?}");
    assert_eq!(rig.engine.protected(&caller(), "main").await, Ok(true));
    assert_eq!(rig.head().await, head);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\"").await, [2]);
}
