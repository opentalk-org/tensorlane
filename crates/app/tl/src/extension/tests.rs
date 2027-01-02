use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};
use tl_api::{ChangesRequest, EditorRequest, Revision, Source, TelemetryReport};
use tl_core::{Map, Set};
use tl_engine::{EditSource, Place, ProjectStore, StoreHost};
use tl_gateway::TelemetryProvider;
use tl_run::{GitRevision, Preview, Scope};
use tl_worker::LoopMetricPoint as Point;

use super::committed::sources;
use super::*;
use crate::project::Setup;
use crate::source::Siblings;
use crate::store::Remotes;

mod plans;
mod storage;

const CODE: &str = "external numbers: { x: int }\n";

fn git(root: &Path, args: &[&str]) -> String {
    let who = ["-c", "user.name=t", "-c", "user.email=t@example.com"];
    let done = Command::new("git").arg("-C").arg(root).args(who).args(args).output().unwrap();
    assert!(done.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap().trim().to_owned()
}

/// A checkout with one commit, and a file that nobody committed.
async fn checkout(dir: &Path) -> Arc<Project> {
    let root = dir.join("work");
    std::fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("a.tlane"), CODE).unwrap();
    git(&root, &["add", "-A"]);
    git(&root, &["commit", "-qm", "first"]);
    std::fs::write(root.join("draft.tlane"), "external private: { x: int }\n").unwrap();
    std::fs::write(root.join("a.tlane"), format!("{CODE}external more: {{ x: int }}\n")).unwrap();
    let cache = dir.join("cache");
    for part in ["locks", "slab"] {
        std::fs::create_dir_all(cache.join(part)).unwrap();
    }
    let host = StoreHost { cache, postgres: None };
    let store = ProjectStore::open(Place::Disk(dir.join("store")), &host).await.unwrap();
    let remotes = Remotes::Local { root: root.clone(), login: None };
    let setup = Setup { inputs: Vec::new(), compute: false, member: None, remotes };
    Arc::new(Project::open(&root, store, setup).unwrap())
}

fn host(project: &Arc<Project>, hosted: bool) -> HostOperations {
    HostOperations::new(project.clone(), "p".into(), hosted)
}

fn limited(project: &Project, branch: &str) -> Caller {
    let mut caller = Caller::unlimited("limited", project.store.id.clone());
    let scope = Scope { branches: Some(Set::from([branch.to_owned()])), ..(*Scope::everything()).clone() };
    caller.scope = Arc::new(scope);
    caller
}

fn asked(at: Revision, method: &str, path: &str) -> Operation {
    let params = serde_json::from_value(json!({ "path": path })).unwrap();
    let request = EditorRequest { path: path.into(), method: method.into(), params };
    Operation::Editor { branch: "main".into(), at, requests: vec![request] }
}

async fn said(host: &HostOperations, operation: Operation) -> Result<Value> {
    let caller = Caller::unlimited("t", host.project.store.id.clone());
    let replies = host.answer(&caller, operation).await?.unwrap();
    Ok(serde_json::to_value(&replies[0]).unwrap())
}

#[tokio::test]
async fn a_hosted_checkout_shows_only_what_is_committed() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let (hosted, own) = (host(&project, true), host(&project, false));
    for at in [Revision::Checkout, Revision::Head] {
        let files = said(&hosted, asked(at.clone(), "tensorlane/files", "")).await.unwrap();
        assert_eq!(files["Editor"][0]["result"], json!(["a.tlane"]), "{files}");
        let text = said(&hosted, asked(at, "tensorlane/source", "a.tlane")).await.unwrap();
        assert_eq!(text["Editor"][0]["result"], CODE);
    }
    let files = said(&own, asked(Revision::Checkout, "tensorlane/files", "")).await.unwrap();
    assert_eq!(files["Editor"][0]["result"], json!(["a.tlane", "draft.tlane"]));

    let sha = GitRevision::parse(&git(&project.root, &["rev-parse", "HEAD"])).unwrap();
    let proposed = Revision::Proposed(Preview::Commit(sha), Map::new());
    assert!(said(&own, asked(proposed.clone(), "tensorlane/files", "")).await.is_ok());
    let refused = said(&hosted, asked(proposed.clone(), "tensorlane/files", "")).await.unwrap_err();
    assert!(refused.to_string().contains("no local changes"), "{refused}");
    for to in [Revision::Checkout, proposed] {
        let ask =
            || ChangesRequest { branch: "main".into(), from: Revision::Empty, to: to.clone(), file: None };
        let refused = said(&hosted, Operation::Changes(Box::new(ask()))).await.unwrap_err();
        assert!(refused.to_string().contains("no checkout"), "{refused}");
        assert!(said(&own, Operation::Changes(Box::new(ask()))).await.is_ok());
    }

    // A checkout has a fingerprint before its branch has a version.
    let print = |host| said(host, Operation::PlanFingerprint { branch: "main".into() });
    let unborn = print(&own).await.unwrap();
    assert!(unborn["PlanFingerprint"]["fingerprint"].is_string(), "{unborn}");
    assert_eq!(unborn["PlanFingerprint"]["head"], Value::Null);
    assert_eq!(print(&hosted).await.unwrap()["PlanFingerprint"]["fixed"], true);
    let current = sources(&project, true).freeze("main", &Source::Current, &Map::new()).await.unwrap();
    let source = EditSource::find(&current.compilation.names, "a.tlane:numbers").unwrap();
    let caller = Caller::unlimited("t", project.store.id.clone());
    Engine::edit(&project.engine, &caller, "main", &source, &[]).await.unwrap();
    let (fixed, open) = (print(&hosted).await.unwrap(), print(&own).await.unwrap());
    assert_eq!(fixed["PlanFingerprint"]["fixed"], true);
    assert_eq!(fixed["PlanFingerprint"]["fingerprint"], Value::Null);
    assert_eq!(
        (&open["PlanFingerprint"]["fixed"], open["PlanFingerprint"]["fingerprint"].is_string()),
        (&json!(false), true)
    );
}

#[tokio::test]
async fn a_large_manifest_or_lock_is_refused_before_it_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    for name in ["tl.toml", "tl.lock"] {
        let path = project.root.join(name);
        std::fs::write(&path, vec![b'#'; tl_lsp::TEXT_LIMIT as usize + 1]).unwrap();
        let ask = asked(Revision::Checkout, "tensorlane/files", "");
        let refused = said(&host(&project, false), ask).await.unwrap_err();
        assert!(refused.to_string().contains(&format!("{name} is larger than 8 MiB")), "{refused}");
        let ask = Operation::PlanFiles { branch: "main".into(), commit: None, source_only: true };
        let refused = said(&host(&project, false), ask).await.unwrap_err();
        assert!(refused.to_string().contains(&format!("{name} is larger than 8 MiB")), "{refused}");
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test]
async fn a_hosted_plan_names_code_that_everybody_can_read() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let plan = Operation::PlanFiles { branch: "main".into(), commit: None, source_only: false };
    let Ok(Some(replies)) = host(&project, true).answer(&limited(&project, "main"), plan).await else {
        panic!("no plan")
    };
    let Reply::PlanFiles(planned) = &replies[0] else { panic!("another answer") };
    assert_eq!((&planned.source, planned.hosted, &planned.fingerprint), (&Revision::Checkout, true, &None));
    assert_eq!(planned.plans.iter().map(|plan| &*plan.file).collect::<Vec<_>>(), ["a.tlane"]);
}

#[tokio::test]
async fn a_token_for_one_branch_gets_no_code_or_metrics_of_others() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let host = host(&project, true);
    let caller = limited(&project, "exp/*");
    let commit = "0".repeat(64);
    let hidden = [
        asked(Revision::Checkout, "tensorlane/files", ""),
        asked(Revision::Commit(commit.clone()), "tensorlane/files", ""),
        Operation::PlanFiles { branch: "main".into(), commit: None, source_only: false },
        Operation::PlanFiles { branch: "exp/a".into(), commit: Some(commit), source_only: false },
    ];
    for operation in hidden {
        let refused = host.answer(&caller, operation).await.err();
        assert!(matches!(refused, Some(Error::PermissionDenied(_))), "{refused:?}");
    }

    let point = |branch: &str| Point {
        project: "p".into(),
        branch: branch.into(),
        run_id: "r".into(),
        op: "o".into(),
        iteration: 0,
        timestamp_ms: 1,
        metrics: Map::new(),
    };
    project.executor.worker.collector().record_loop_points([point("main"), point("exp/a")]);
    let seen = |report: TelemetryReport| {
        report.recent_loop_metrics.into_iter().map(|point| point.branch).collect::<Vec<_>>()
    };
    assert_eq!(seen(host.report(&caller).await.unwrap()), ["exp/a"]);
    assert_eq!(seen(host.telemetry().await.unwrap()), ["main", "exp/a"]);
}

#[tokio::test]
async fn a_bare_repository_takes_and_plans_only_what_has_a_commit() {
    let dir = tempfile::tempdir().unwrap();
    let work = checkout(dir.path()).await;
    let bare = dir.path().join("work.git");
    git(dir.path(), &["clone", "-q", "--bare", "work", "work.git"]);
    let setup = Setup { inputs: Vec::new(), compute: false, member: None, remotes: Remotes::Hosted };
    let served = Arc::new(Project::open(&bare, work.store.clone(), setup).unwrap());
    let object = |name: &str| GitRevision::parse(&git(&bare, &["rev-parse", name])).unwrap();
    let (commit, tree) = (object("HEAD"), object("HEAD^{tree}"));
    let refused = host(&served, true).stage(Preview::Tree(tree.clone()), None).await.unwrap_err();
    let same = sources(&served, true).freeze("main", &Source::Tree(tree), &Map::new()).await.err().unwrap();
    assert_eq!(refused.to_string(), same.to_string());
    assert!(refused.to_string().contains("no uncommitted code"), "{refused}");
    let staged = async |sha| host(&served, true).stage(Preview::Commit(sha), None).await.unwrap();
    assert!(!staged(commit.clone()).await, "it has what somebody pushed");
    git(&work.root, &["commit", "-qam", "second"]);
    let next = GitRevision::parse(&git(&work.root, &["rev-parse", "HEAD"])).unwrap();
    assert!(staged(next).await, "send the pack");
    let code = sources(&served, true).freeze("main", &Source::Commit(commit), &Map::new()).await.unwrap();
    assert!(!code.edited);
}

#[tokio::test]
async fn new_code_of_a_bare_repository_replaces_the_pin_of_another_project() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let lib = dir.path().join("lib");
    std::fs::create_dir(&lib).unwrap();
    git(&lib, &["init", "-q", "-b", "main"]);
    let commit = |body: &str| {
        std::fs::write(lib.join("ops.py"), format!("def double(x: int) -> int: return {body}\n")).unwrap();
        git(&lib, &["add", "-A"]);
        git(&lib, &["commit", "-qm", body]);
        git(&lib, &["rev-parse", "HEAD"])
    };
    let (old, new) = (commit("x * 2"), commit("x + x"));
    git(dir.path(), &["clone", "-q", "--bare", "lib", "lib.git"]);
    let (root, bare) = (&project.root, dir.path().join("lib.git"));
    let url = "https://github.com/acme/lib";
    git(root, &["config", &format!("url.file://{}.insteadOf", bare.display()), url]);
    let pin = format!("[deps.lib]\ngit = \"{url}\"\nrev = \"main\"\n");
    std::fs::write(root.join("tl.toml"), &pin).unwrap();
    std::fs::write(root.join("tl.lock"), format!("{pin}sha = \"{old}\"\n")).unwrap();
    let uses = "from \"@lib/ops.py\" import double\nlet n = [1, 2]\nlet twice = double(n.value)\n";
    std::fs::write(root.join("b.tlane"), uses).unwrap();
    git(root, &["add", "-A"]);
    git(root, &["commit", "-qm", "uses lib"]);

    let siblings = Siblings::new(vec![("work".into(), root.clone()), ("lib".into(), bare.clone())]);
    let known = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect::<Set<_>>();
    let new = Preview::Commit(GitRevision::parse(&new).unwrap());
    for hosted in [false, true] {
        let sources = super::committed::sources_beside(&project, hosted, siblings.clone());
        let pins = sources.dependencies("main", &known(&["work", "lib"])).await.unwrap();
        assert_eq!((pins[0].project.as_deref(), pins[0].newer), (Some("lib"), Some(1)), "{hosted}");
        // Nothing says that there is a project of which the caller may not know.
        let pins = sources.dependencies("main", &known(&["work"])).await.unwrap();
        assert_eq!((&pins[0].project, pins[0].newer), (&None, None), "{hosted}");
        let code = sources.against("main", &["lib".into()], "lib", &new).await.unwrap();
        assert!((code.file)("@lib/ops.py").unwrap().contains("x + x"), "{hosted}");
        assert!(code.edited && code.compilation.names.tables.contains_key("b.tlane:twice"));
    }
    let tree = Preview::Tree(GitRevision::parse(&git(&lib, &["rev-parse", "HEAD^{tree}"])).unwrap());
    let refused = sources(&project, false).against("main", &["lib".into()], "lib", &tree).await;
    assert!(refused.is_err());
}

#[tokio::test]
async fn a_branch_without_code_shows_a_limited_token_none_of_another() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let head = |branch: &str| {
        let mut editor = asked(Revision::Head, "tensorlane/source", "a.tlane");
        let Operation::Editor { branch: named, .. } = &mut editor else { unreachable!() };
        *named = branch.into();
        let (from, to) = (Revision::Empty, Revision::Head);
        let changes = ChangesRequest { branch: branch.into(), from, to, file: None };
        [editor, Operation::Changes(Box::new(changes))]
    };
    let refused = async |hosted: bool, branch: &str| {
        for operation in head(branch) {
            let caller = limited(&project, "exp/*");
            let refused = host(&project, hosted).answer(&caller, operation).await.err();
            assert!(matches!(refused, Some(Error::NotFound(_))), "{hosted} {branch}: {refused:?}");
        }
    };
    // First there is no branch at all, and then one with rows that name no code.
    for hosted in [false, true] {
        refused(hosted, "exp/a").await;
    }
    let current = sources(&project, true).freeze("main", &Source::Current, &Map::new()).await.unwrap();
    let source = EditSource::find(&current.compilation.names, "a.tlane:numbers").unwrap();
    let everybody = Caller::unlimited("t", project.store.id.clone());
    Engine::edit(&project.engine, &everybody, "exp/a", &source, &[]).await.unwrap();
    for hosted in [false, true] {
        refused(hosted, "exp/a").await;
        for operation in head("exp/a") {
            assert!(host(&project, hosted).answer(&everybody, operation).await.is_ok(), "{hosted}");
        }
    }
}

#[tokio::test]
async fn versions_of_the_code_are_compiled_once() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let host = host(&project, false);
    let graph = async |path: &str| {
        let answer = said(&host, asked(Revision::Checkout, "tensorlane/graph", path)).await.unwrap();
        answer["Editor"][0].clone()
    };
    let compiled =
        async |code| code::compiled(&host, code, |found, _| std::ptr::from_ref(found) as usize).await;
    assert_eq!(graph("a.tlane").await["result"]["tables"].as_array().unwrap().len(), 2);
    let first = compiled(code::Code::Checkout).await.unwrap();
    assert_eq!(graph("draft.tlane").await["result"]["tables"].as_array().unwrap().len(), 1);
    assert_eq!(compiled(code::Code::Checkout).await.unwrap(), first);

    // Any edit is another version, and the one before is still there.
    let before = std::fs::read(project.root.join("a.tlane")).unwrap();
    std::fs::write(project.root.join("a.tlane"), CODE).unwrap();
    assert_eq!(graph("a.tlane").await["result"]["tables"].as_array().unwrap().len(), 1);
    assert_ne!(compiled(code::Code::Checkout).await.unwrap(), first);
    std::fs::write(project.root.join("a.tlane"), "let broken = absent(1)\n").unwrap();
    assert!(graph("a.tlane").await["error"].is_string());
    let error = compiled(code::Code::Checkout).await.unwrap_err();
    assert!(error.to_string().contains("absent"), "{error}");
    std::fs::write(project.root.join("a.tlane"), before).unwrap();
    assert_eq!(compiled(code::Code::Checkout).await.unwrap(), first);
}
