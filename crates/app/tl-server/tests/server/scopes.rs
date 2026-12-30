//! A token gets no further through a name that stands for something else: a preset, a branch or a version.
use serde_json::{Value, json};
use tl_api::{Access, Change, Maintenance, Operation, Permission, Visitors};
use tl_client::{Gc, Kind};

use crate::host::{Host, OPERATOR, Options, may};
use crate::least::{filled, maintain, only};

fn run(plan: Value) -> Operation {
    let mut all = json!({"source": "Current", "selection": {"target": {"Preset": "quick"}}});
    all.as_object_mut().unwrap().extend(plan.as_object().unwrap().clone());
    serde_json::from_value(json!({"Run": {"plan": all, "message": "", "detach": false}})).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_a_preset_runs_what_the_committed_code_says() {
    let host = Host::new().await;
    filled(&host).await;
    let quick = run(json!({"branch": "main"}));
    for items in [&["quick"][..], &["quick", "a.tlane:a"], &["quick", "a.tlane"], &[]] {
        let token = host.token(only(Permission::Run, items)).await;
        let (status, answer) = host.ask(Some(&token), "demo", &quick).await;
        assert!(status == 200 && answer.contains("\"Succeeded\":"), "{items:?} {status} {answer}");
    }
    let other = host.token(only(Permission::Run, &["nightly", "a.tlane:a"])).await;
    assert_eq!(host.ask(Some(&other), "demo", &quick).await.0, 403, "it is another preset");

    // Whoever sends code chooses what a preset there runs. In that of the project, `quick` runs something else.
    host.reached();
    let sent = run(json!({"branch": "main", "source": {"Tree": "1".repeat(40)}}));
    let coder = |items: &[&str]| {
        let mut access = only(Permission::Run, items);
        access.grant(Permission::Read, None);
        access.grant(Permission::Code, None);
        access
    };
    for items in [&["quick"][..], &["quick", "a.tlane:a"]] {
        let (status, answer) = host.ask(Some(&host.token(coder(items)).await), "demo", &sent).await;
        assert!(status == 403 && answer.contains("a.tlane:b"), "{items:?} {status} {answer}");
    }
    // The same is true for changes in a checkout that nobody committed.
    let token = host.token(only(Permission::Run, &["quick"])).await;
    host.code.lock().unwrap().edited = true;
    let (status, answer) = host.ask(Some(&token), "demo", &quick).await;
    assert!(status == 403 && answer.contains("a.tlane:a"), "{status} {answer}");
    assert!(!host.reached().contains(&"run_with"));
    let (status, answer) =
        host.ask(Some(&host.token(coder(&["quick", "a.tlane:b"])).await), "demo", &sent).await;
    assert_eq!(status, 200, "{answer}");
    // A plan runs nothing, so it needs no right to run.
    let viewer = host.token(may(&[Permission::Read])).await;
    let mut plan = serde_json::to_value(&quick).unwrap();
    let plan = serde_json::from_value(json!({"Plan": plan["Run"]["plan"].take()})).unwrap();
    let (status, answer) = host.ask(Some(&viewer), "demo", &plan).await;
    assert_eq!(status, 200, "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_a_preset_repeats_and_stops_it() {
    let host = Host::new().await;
    filled(&host).await;
    // It plans before each run, which is `Read`.
    let mut access = only(Permission::Run, &["quick"]);
    access.grant(Permission::Read, None);
    let token = host.token(access).await;
    let run = serde_json::to_value(run(json!({"branch": "main"}))).unwrap()["Run"].take();
    let mut ask = json!({"run": run, "options": {"debounce_ms": 10}});
    ask["run"]["detach"] = json!(true);
    let (status, answer) = host.post(Some(&token), "/v1/demo/RunContinuous", ask.to_string()).await;
    assert_eq!(status, 200, "{answer}");
    let started: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
    let stop = Operation::CancelRun(started["Run"]["progress"]["run"].as_str().unwrap().into());
    let other = host.token(only(Permission::Run, &["quick"])).await;
    let (_, answer) = host.ask(Some(&other), "demo", &stop).await;
    assert!(answer.starts_with("{\"Cancelled\":false}"), "somebody else started it: {answer}");
    let (_, answer) = host.ask(Some(&token), "demo", &stop).await;
    assert!(answer.starts_with("{\"Cancelled\":true}"), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_of_a_version_needs_the_right_to_that_version() {
    let host = Host::new().await;
    let db = filled(&host).await;
    db.on("hidden").table("a.tlane:numbers").append(&[json!({"x": 9})]).await.unwrap();
    let hidden = db.log(Some("hidden"), 1).await.unwrap()[0].commit.clone();
    let absent = json!({"Recorded": "0".repeat(hidden.len())});
    let edit = |source: &Value| {
        let head = json!({"source": source, "path": "a.tlane", "name": "numbers", "branch": "main",
            "action": "Append", "data_only": true});
        format!("{head}\n{{\"x\":1}}\n")
    };
    host.frozen.lock().unwrap().clear();
    let run = serde_json::to_value(run(json!({"branch": "main", "source": absent}))).unwrap()["Run"].take();
    let actor = json!({"lifetime": "x", "name": "counter", "source": absent, "branch": "main"});
    for (route, body) in [
        ("Plan", run["plan"].to_string()),
        ("Run", run.to_string()),
        ("RunContinuous", json!({"run": run, "options": {"debounce_ms": 10}}).to_string()),
        ("OpenActor", actor.to_string()),
        ("Edit", edit(&absent)),
    ] {
        let (status, answer) = host.post(Some(OPERATOR), &format!("/v1/demo/{route}"), body).await;
        assert_eq!(status, 410, "{route}: {answer}");
    }
    let branches = Some(["main".to_owned()].into());
    let limited = host.token(Access { branches, ..may(&[Permission::Edit, Permission::Read]) }).await;
    let body = edit(&json!({"Recorded": hidden}));
    assert_eq!(host.post(Some(&limited), "/v1/demo/Edit", body.clone()).await.0, 403);
    assert!(host.frozen.lock().unwrap().is_empty(), "nobody read the code");
    assert_eq!(host.post(Some(OPERATOR), "/v1/demo/Edit", body).await.0, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_reads_a_commit_that_they_may_not_name() {
    let host = Host::new().await;
    filled(&host).await;
    host.frozen.lock().unwrap().clear();
    let permissions = [Permission::Run, Permission::Edit, Permission::Read, Permission::Call];
    let blind = host.token(may(&permissions)).await;
    let mut access = may(&permissions);
    access.grant(Permission::Code, None);
    access.branches = Some(["main".to_owned()].into());
    let limited = host.token(access).await;
    // Staged code, and other versions of a dependency, are Git objects as well.
    let sha = "1".repeat(40);
    let mut replaced = serde_json::to_value(run(json!({"branch": "main"}))).unwrap()["Run"]["plan"].take();
    replaced["overrides"] = json!({"lib": {"Commit": sha}});
    let mut tree = replaced.clone();
    (tree["overrides"], tree["source"]) = (json!({}), json!({"Tree": sha}));
    let staged = json!({"Commit": sha});
    for token in [&blind, &limited] {
        for (route, body) in [("Plan", &replaced), ("Plan", &tree), ("StageSource", &staged)] {
            let (status, answer) =
                host.post(Some(token), &format!("/v1/demo/{route}"), body.to_string()).await;
            assert_eq!(status, 403, "{route} {body}: {answer}");
        }
    }
    let source = json!({"Commit": "1".repeat(40)});
    let plan = serde_json::to_value(run(json!({"branch": "main", "source": source}))).unwrap()["Run"].take();
    let edit = json!({"source": source, "path": "a.tlane", "name": "numbers", "branch": "main",
        "action": "Append", "data_only": true});
    let actor = json!({"lifetime": "x", "name": "counter", "source": source, "branch": "main"});
    for (route, body) in [
        ("Plan", plan["plan"].to_string()),
        ("PlanInputs", plan["plan"].to_string()),
        ("Run", plan.to_string()),
        ("Edit", format!("{edit}\n{{\"x\":1}}\n")),
        ("OpenActor", actor.to_string()),
    ] {
        for token in [&blind, &limited] {
            let (status, answer) = host.post(Some(token), &format!("/v1/demo/{route}"), body.clone()).await;
            assert_eq!(status, 403, "{route}: {answer}");
        }
        assert!(host.frozen.lock().unwrap().is_empty(), "{route}");
        assert_eq!(host.post(Some(OPERATOR), &format!("/v1/demo/{route}"), body).await.0, 404, "{route}");
        host.frozen.lock().unwrap().clear();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_code_of_a_branch_is_read_for_somebody_who_may_not_enter_it() {
    let host = Host::new().await;
    filled(&host).await;
    let target = json!({"target": {"Preset": "nightly"}});
    host.frozen.lock().unwrap().clear();
    let branches = Some(["main".to_owned()].into());
    let limited = Access { branches, ..may(&[Permission::Run, Permission::Edit, Permission::Read]) };
    let token = host.token(limited).await;
    for plan in [json!({"local_branch": "hidden"}), json!({"branch": "hidden"}), json!({"selection": target})]
    {
        assert_eq!(host.ask(Some(&token), "demo", &run(plan.clone())).await.0, 403, "{plan}");
    }
    let head = json!({"source": "Current", "path": "a.tlane", "name": "numbers", "branch": "hidden",
        "action": "Append", "data_only": true});
    assert_eq!(host.post(Some(&token), "/v1/demo/Edit", format!("{head}\n{{\"x\":1}}\n")).await.0, 403);
    assert!(host.frozen.lock().unwrap().is_empty());
    // A preset with a branch of its own runs the code of that.
    let (status, answer) = host.ask(Some(OPERATOR), "demo", &run(json!({"selection": target}))).await;
    assert!(status == 200 && answer.contains("exp/nightly"), "{status} {answer}");
    assert_eq!(*host.frozen.lock().unwrap(), ["main", "exp/nightly"]);
    // It comes before the settings of a folder, and what the request names comes before it.
    for (named, branch) in [("local_branch", "exp/nightly"), ("branch", "exp/mine")] {
        let (_, answer) =
            host.ask(Some(OPERATOR), "demo", &run(json!({"selection": target, named: "exp/mine"}))).await;
        let first: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
        assert_eq!(first["Run"]["branch"], branch, "{named}: {answer}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_code_of_a_version_needs_the_right_to_that_version() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let mut ran = db.run("a.tlane").start().await.unwrap();
    ran.wait().await.unwrap();
    db.tag("feature", &ran).await.unwrap();
    let head = db.log(None, 1).await.unwrap()[0].commit.clone();
    host.frozen.lock().unwrap().clear();
    let schema = |branch: &str, commit: Option<&str>| Operation::Schema {
        branch: branch.into(),
        commit: commit.map(Into::into),
    };
    let absent = "0".repeat(head.len());
    assert_eq!(host.ask(Some(OPERATOR), "demo", &schema("main", Some(&absent))).await.0, 410);
    let branches = Some(["feature".to_owned()].into());
    let limited = host.token(Access { branches, ..may(&[Permission::Read]) }).await;
    assert_eq!(host.ask(Some(&limited), "demo", &schema("feature", Some(&head))).await.0, 403);
    assert!(host.frozen.lock().unwrap().is_empty());
    // The tag has the name of the branch that the token allows, but it is a version of another one.
    let (_, answer) = host.ask(Some(&limited), "demo", &schema("feature", None)).await;
    assert!(!answer.contains(&head), "{answer}");
    let (status, answer) = host.ask(Some(OPERATOR), "demo", &schema("feature", None)).await;
    assert!(status == 200 && answer.contains(&head), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_computed_table_can_be_given_up() {
    let host = Host::new().await;
    let db = filled(&host).await;
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    let gc = |table: &str, dry_run, stamp| {
        let drop = Some(table.to_owned());
        maintain(Maintenance::Gc(Gc { branch: "main".into(), drop, dry_run, stamp, ..Gc::default() }))
    };
    let count = async || db.sql("SELECT count(*) AS n FROM \"a.tlane:a\"").first::<Value>().await;
    let collected = async |operation: &Operation| {
        let (status, answer) = host.ask(Some(OPERATOR), "demo", operation).await;
        assert_eq!(status, 200, "{answer}");
        let first: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
        serde_json::from_value::<Change>(first["Change"].clone()).unwrap()
    };
    let Change::Collection { target, reclaimable_bytes, retired_bytes, stamp, .. } =
        collected(&gc("a.tlane:a", true, None)).await
    else {
        panic!("not a collection")
    };
    assert_eq!((target.as_deref(), retired_bytes), (Some("a.tlane:a"), 0));
    assert!(reclaimable_bytes > 0);
    assert_eq!(count().await.unwrap(), Some(json!({"n": 2})), "nothing happened yet");
    let stale = gc("a.tlane:a", false, Some(stamp.wrapping_add(1)));
    assert_eq!(host.ask(Some(OPERATOR), "demo", &stale).await.0, 409);
    let Change::Collection { retired_bytes, .. } = collected(&gc("a.tlane:a", false, Some(stamp))).await
    else {
        panic!("not a collection")
    };
    assert_eq!(retired_bytes, reclaimable_bytes);
    assert_eq!(count().await.unwrap_err().kind, Kind::NotFound);
    assert_eq!(host.ask(Some(OPERATOR), "demo", &gc("a.tlane:numbers", false, None)).await.0, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_visitor_reads_objects_as_far_as_visitors_may() {
    for (open, status) in [("admin", 200), ("viewer", 403)] {
        let visitors = Some(Visitors { open: Some(open.into()), hosts: Default::default() });
        let host = Host::with(Options { visitors, ..Options::default() }).await;
        host.shelf.objects.lock().unwrap().insert("refs/heads/main".into(), "data".into());
        assert_eq!(host.raw("GET", "/v1/demo/objects/refs/heads/main", None).await.0, status, "{open}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_names_only_actors_and_secrets_that_the_caller_can_use() {
    let host = Host::new().await;
    filled(&host).await;
    let named = tl_api::SchemaApp {
        actors: vec!["a.tlane:counter".into()],
        secrets: vec!["key".into()],
        ..crate::project::app("page")
    };
    host.code.lock().unwrap().apps = vec![named];
    let schema = json!({"branch": "exp/new"}).to_string();
    for (more, shown) in [
        (None, (0, 0)),
        (Some(Permission::Call), (1, 0)),
        (Some(Permission::UseSecret), (0, 1)),
        (Some(Permission::Secrets), (0, 1)),
    ] {
        let mut access = may(&[Permission::Read]);
        more.into_iter().for_each(|more| access.grant(more, None));
        let token = host.token(access).await;
        let (status, answer) = host.post(Some(&token), "/v1/demo/Schema", schema.clone()).await;
        assert_eq!(status, 200, "{answer}");
        let first: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
        let app = &first["Schema"]["apps"][0];
        let count = |of: &str| app[of].as_array().unwrap().len();
        assert_eq!((count("actors"), count("secrets")), shown, "{more:?}: {app}");
    }
}
