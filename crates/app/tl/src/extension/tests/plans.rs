//! Plans of all files, the source alone, and the compilations behind both.
use tl_api::PlanFiles;
use tl_engine::RunSubmission;
use tl_run::Limits;

use super::*;

async fn planned(
    host: &HostOperations,
    caller: &Caller,
    commit: Option<String>,
    source_only: bool,
) -> Result<PlanFiles> {
    let ask = Operation::PlanFiles { branch: "main".into(), commit, source_only };
    let reply = host.answer(caller, ask).await?.unwrap().remove(0);
    let Reply::PlanFiles(planned) = reply else { panic!("another answer") };
    Ok(*planned)
}

fn everybody(project: &Project) -> Caller {
    Caller::unlimited("t", project.store.id.clone())
}

/// A version of the data that names its code: a run of nothing but a literal.
async fn ran(project: &Project) -> String {
    literal(project, "[1]").await
}

/// The same with these rows.
pub(super) async fn literal(project: &Project, rows: &str) -> String {
    std::fs::write(project.root.join("literal.tlane"), format!("let n = {rows}\n")).unwrap();
    let frozen = sources(project, false).freeze("main", &Source::Current, &Map::new()).await.unwrap();
    let target = tl_engine::resolve_target(&frozen.compilation.names, "literal.tlane:n").unwrap().pop();
    let run = RunSubmission {
        caller: everybody(project),
        branch: "main".into(),
        targets: vec![target.unwrap().1],
        git: frozen.held.keep().await.unwrap(),
        cache: None,
        expected_plan_hash: None,
        detach: false,
        force_commit_on_hit: true,
        secrets: Default::default(),
    };
    let outcome = Engine::run(&project.engine, run, &frozen.compilation).await.unwrap();
    outcome.commit.unwrap_or_else(|| panic!("{:?}", outcome.status))
}

#[tokio::test]
async fn requests_share_what_they_compile() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let commit = ran(&project).await;
    let sha = GitRevision::parse(&git(&project.root, &["rev-parse", "HEAD"])).unwrap();
    // Each request has sources of its own.
    let compiled = async |source: Source| {
        sources(&project, false).freeze("main", &source, &Map::new()).await.map(|frozen| frozen.compilation)
    };
    for source in [Source::Current, Source::Commit(sha.clone()), Source::Recorded(commit.parse().unwrap())] {
        let (first, second) =
            (compiled(source.clone()).await.unwrap(), compiled(source.clone()).await.unwrap());
        assert!(Arc::ptr_eq(&first, &second), "{source:?}");
    }
    let (old, new) =
        (compiled(Source::Commit(sha.clone())).await.unwrap(), compiled(Source::Current).await.unwrap());
    assert!(!new.names.tables.keys().eq(old.names.tables.keys()));
    std::fs::write(project.root.join("a.tlane"), CODE).unwrap();
    assert!(!Arc::ptr_eq(&new, &compiled(Source::Current).await.unwrap()), "an edit is another version");
}

#[tokio::test]
async fn a_checkout_replaces_a_dependency_only_while_it_is_configured() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let (root, lib) = (&project.root, dir.path().join("lib"));
    std::fs::create_dir(&lib).unwrap();
    git(&lib, &["init", "-q", "-b", "main"]);
    std::fs::write(lib.join("up.tlane"), "let n = [1]\n").unwrap();
    git(&lib, &["add", "-A"]);
    git(&lib, &["commit", "-qm", "lib"]);
    let sha = |root: &Path| GitRevision::parse(&git(root, &["rev-parse", "HEAD"])).unwrap();
    let pin = "[deps.lib]\ngit = \"https://github.com/acme/lib\"\nrev = \"main\"\n";
    std::fs::write(root.join("tl.toml"), pin).unwrap();
    std::fs::write(root.join("tl.lock"), format!("{pin}sha = \"{}\"\n", sha(&lib).as_str())).unwrap();
    std::fs::write(root.join("b.tlane"), "import \"@lib/up.tlane\" as up\nlet same = up.n\n").unwrap();
    git(root, &["add", "-A"]);
    git(root, &["commit", "-qm", "uses lib"]);
    let commit = Source::Commit(sha(root));
    let replaced = Map::from([("lib".to_owned(), Preview::Commit(sha(&lib)))]);
    let frozen = async || sources(&project, false).freeze("main", &commit, &replaced).await;

    let local = root.join("tl.local.toml");
    std::fs::write(&local, "[deps.override.lib]\npath = \"../lib\"\n").unwrap();
    assert!(frozen().await.unwrap().compilation.names.tables.contains_key("b.tlane:same"));
    std::fs::write(&local, "[deps.override.lib]\npath = \"../gone\"\n").unwrap();
    assert!(frozen().await.is_err(), "it is another checkout now");
    std::fs::remove_file(&local).unwrap();
    let refused = frozen().await.err().unwrap();
    assert!(refused.to_string().contains("unavailable dependency override"), "{refused}");
}

#[tokio::test]
async fn an_error_is_not_what_a_commit_compiles_to() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let sha = GitRevision::parse(&git(&project.root, &["rev-parse", "HEAD"])).unwrap();
    let compiled =
        async || sources(&project, false).freeze("main", &Source::Commit(sha.clone()), &Map::new()).await;
    let (objects, away) = (project.root.join(".git/objects"), dir.path().join("away"));
    std::fs::rename(&objects, &away).unwrap();
    std::fs::create_dir(&objects).unwrap();
    assert!(compiled().await.is_err());
    std::fs::remove_dir(&objects).unwrap();
    std::fs::rename(&away, &objects).unwrap();
    assert!(compiled().await.is_ok());
}

#[tokio::test]
async fn a_push_to_a_bare_repository_is_compiled_once() {
    let dir = tempfile::tempdir().unwrap();
    let work = checkout(dir.path()).await;
    let bare = dir.path().join("work.git");
    git(dir.path(), &["clone", "-q", "--bare", "work", "work.git"]);
    let setup = Setup { inputs: Vec::new(), compute: false, member: None, remotes: Remotes::Hosted };
    let served = Project::open(&bare, work.store.clone(), setup).unwrap();
    let newest = async || {
        let frozen = sources(&served, true).freeze("main", &Source::Current, &Map::new()).await;
        frozen.unwrap().compilation
    };
    let first = newest().await;
    assert!(Arc::ptr_eq(&first, &newest().await));
    git(&work.root, &["commit", "-qam", "more"]);
    git(&work.root, &["push", "-q", &bare.display().to_string(), "main"]);
    let second = newest().await;
    assert!(!Arc::ptr_eq(&first, &second) && second.names.tables.contains_key("a.tlane:more"));
}

#[tokio::test]
async fn the_source_alone_is_named_without_compiling_it() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let (own, hosted, all) = (host(&project, false), host(&project, true), everybody(&project));
    let commit = ran(&project).await;
    let (whole, source) =
        (planned(&own, &all, None, false).await.unwrap(), planned(&own, &all, None, true).await.unwrap());
    assert_eq!((&source.source, &source.fingerprint), (&whole.source, &whole.fingerprint));
    assert!(source.fingerprint.is_some() && source.plans.is_empty() && whole.plans.len() == 3);

    std::fs::write(project.root.join("a.tlane"), "let broken = absent(1)\n").unwrap();
    assert!(planned(&own, &all, None, false).await.is_err());
    let broken = planned(&own, &all, None, true).await.unwrap();
    assert!(matches!(broken.source, Revision::Proposed(..)) && broken.source != source.source);
    let old = planned(&own, &all, Some(commit.clone()), true).await.unwrap();
    assert_eq!((old.source, old.fingerprint, old.plans.len()), (Revision::Commit(commit.clone()), None, 0));
    let fixed = planned(&hosted, &all, None, true).await.unwrap();
    assert_eq!((fixed.source, fixed.hosted, fixed.fingerprint), (Revision::Checkout, true, None));

    // It says no more than the plans would to whoever may not see the branch or the version.
    let other = limited(&project, "exp/*");
    for host in [&own, &hosted] {
        for commit in [None, Some(commit.clone())] {
            let refused = planned(host, &other, commit, true).await;
            assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
        }
        assert!(planned(host, &all, Some("0".repeat(64)), true).await.is_err());
    }
}

#[tokio::test]
async fn a_file_without_a_plan_leaves_the_others_theirs() {
    let dir = tempfile::tempdir().unwrap();
    let project = checkout(dir.path()).await;
    let host = host(&project, false);
    std::fs::write(project.root.join("b.tlane"), "let old = gone@\"no/branch\"\nlet gone = [1]\n").unwrap();
    let told = |planned: PlanFiles| {
        let plans = planned.plans.into_iter();
        plans.map(|plan| (plan.file, plan.summary.is_some(), plan.error.is_some())).collect::<Vec<_>>()
    };
    let found = told(planned(&host, &everybody(&project), None, false).await.unwrap());
    let expected = [("a.tlane", true), ("b.tlane", false), ("draft.tlane", true)];
    assert_eq!(found, expected.map(|(file, known)| (file.to_owned(), known, !known)));

    std::fs::remove_file(project.root.join("b.tlane")).unwrap();
    let mut one = everybody(&project);
    let tables = Some(Set::from(["draft.tlane:private".to_owned()]));
    one.scope = Arc::new(Scope { tables, limits: Limits::default(), ..(*Scope::everything()).clone() });
    let found = told(planned(&host, &one, None, false).await.unwrap());
    let expected = [("a.tlane", false), ("draft.tlane", true)];
    assert_eq!(found, expected.map(|(file, known)| (file.to_owned(), known, !known)));
}

#[test]
fn the_request_for_plans_stays_what_it_was() {
    // Servers from before `source_only` refuse a field that they do not know.
    let sent = |source_only| {
        serde_json::to_value(Operation::PlanFiles { branch: "main".into(), commit: None, source_only })
            .unwrap()
    };
    assert_eq!(sent(false), json!({ "PlanFiles": { "branch": "main", "commit": null } }));
    assert_eq!(sent(true)["PlanFiles"]["source_only"], true);
    assert!(serde_json::from_value::<Operation>(sent(false)).is_ok());
}
