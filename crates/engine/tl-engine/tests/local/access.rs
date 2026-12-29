//! What limited callers and protected branches refuse.
use std::sync::Arc;

use tl_core::{Error, Result, Set};
use tl_engine::{Engine, RetryRequest, RunSubmission};
use tl_graph::Compilation;
use tl_refs::RefKeys;
use tl_run::{Caller, GitRun, Scope};
use tl_tables::{HeadRef, decode_cbor, encode_cbor};
use tl_types::{RunStatus, TargetKey};

use crate::rig::{Rig, caller, compile, submission, target};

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

fn by(caller: Caller, targets: Vec<TargetKey>, git: GitRun) -> RunSubmission {
    RunSubmission { caller, targets, git, ..submission(None) }
}

fn denied<T: std::fmt::Debug>(result: Result<T>) {
    assert!(matches!(result, Err(Error::PermissionDenied(_))), "{result:?}");
}

fn clean(sha: &str) -> GitRun {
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
    let (refs, key) = (rig.engine.stores().refs(), RefKeys::head(branch));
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
    };
    protect(&rig, "main").await;
    let head = rig.head().await;
    denied(rig.engine.retry(retry(), &source).await);
    assert_eq!(rig.head().await, head);
}
