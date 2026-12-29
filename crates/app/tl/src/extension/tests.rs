use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};
use tl_api::{ChangesRequest, EditorRequest, Revision, Source};
use tl_core::{Map, Set};
use tl_engine::{EditSource, Place, ProjectStore, StoreHost};
use tl_run::{GitRevision, Preview, Scope};
use tl_worker::LoopMetricPoint as Point;

use super::committed::sources;
use super::*;
use crate::project::Setup;
use crate::store::Remotes;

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
    let setup = Setup { inputs: Vec::new(), compute: false, member: None, remotes: Remotes::Hosted };
    Arc::new(Project::open(&root, store, setup).unwrap())
}

fn host(project: &Arc<Project>, hosted: bool) -> HostOperations {
    HostOperations { project: project.clone(), name: "p".into(), hosted }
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
        std::fs::remove_file(path).unwrap();
    }
}

#[tokio::test]
async fn a_hosted_plan_names_code_that_everybody_can_read() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let plan = Operation::PlanFiles { branch: "main".into(), commit: None };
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
        Operation::PlanFiles { branch: "main".into(), commit: None },
        Operation::PlanFiles { branch: "exp/a".into(), commit: Some(commit) },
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
