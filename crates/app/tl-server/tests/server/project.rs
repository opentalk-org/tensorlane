//! Settings of a project, and what a hosted one refuses.
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tl_api::{Access, Permission, SchemaApp};
use tl_core::Result;
use tl_run::GitRun;
use tl_server::Held;

use crate::host::{Host, OPERATOR, Options};
use crate::least::{filled, only};

/// An app that names no tables, so everybody sees it.
pub fn app(name: &str) -> SchemaApp {
    SchemaApp {
        name: name.into(),
        entry: None,
        read: Vec::new(),
        write: Vec::new(),
        actors: Vec::new(),
        secrets: Vec::new(),
        allowed_origins: Vec::new(),
    }
}

async fn change(host: &Host, ask: Value) -> (u16, Vec<Value>) {
    let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/Maintenance", ask.to_string()).await;
    (status, answer.lines().map(|line| serde_json::from_str(line).unwrap()).collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_policy_is_kept_and_a_collection_holds_only_for_what_it_saw() {
    let host = Host::new().await;
    let (status, answer) = change(&host, json!({ "Policy": null })).await;
    assert_eq!((status, &answer[0]["Change"]["Policy"]["mode"]), (200, &json!("manual")));
    let mut policy = answer[0]["Change"]["Policy"].clone();
    policy["keep_history"] = json!(86_400);
    let (status, answer) = change(&host, json!({ "Policy": policy.to_string() })).await;
    assert_eq!((status, &answer[0]["Change"]["Policy"]), (200, &policy));
    assert_eq!(change(&host, json!({ "Policy": null })).await.1[0]["Change"]["Policy"], policy);
    assert_eq!(change(&host, json!({ "Policy": "{\"mode\":\"never\"}" })).await.0, 400);

    let gc = |dry_run: bool, stamp: Value| json!({ "Gc": { "dry_run": dry_run, "drop": null, "branch": "main", "brief": true, "stamp": stamp } });
    let seen = change(&host, gc(true, Value::Null)).await.1;
    let stamp = seen[0]["Change"]["Collection"]["stamp"].as_u64().unwrap();
    assert_eq!(change(&host, gc(false, json!(stamp - 1))).await.0, 409);
    assert_eq!(change(&host, gc(false, json!(stamp))).await.0, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_project_opens_no_store_for_others() {
    let host = Host::with(Options { hosted: true, ..Options::default() }).await;
    for url in ["file:///srv/other", "s3://bucket/p", "r2://bucket/p", "gs://bucket/p", "http://a/v1/b"] {
        for command in ["fetch", "pull", "push"] {
            let ask = json!({ "remote": "r", "url": url, "branch": "main" }).to_string();
            let (status, answer) = host.post(Some(OPERATOR), &format!("/v1/demo/{command}"), ask).await;
            assert!(status == 403 && answer.contains("has no login"), "{command} {url}: {answer}");
        }
    }
    assert!(host.reached().is_empty(), "nothing reached the engine");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schema_at_a_tag_names_its_version() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    let mut run = db.run("a.tlane").start().await.unwrap();
    let commit = run.wait().await.unwrap().progress.state.clone();
    db.tag("first", &run).await.unwrap();
    let schema = async |branch: &str| {
        let ask = json!({ "branch": branch }).to_string();
        let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/Schema", ask).await;
        assert_eq!(status, 200, "{answer}");
        serde_json::from_str::<Value>(answer.lines().next().unwrap()).unwrap()["Schema"].clone()
    };
    let tl_client::RunState::Succeeded(commit) = commit else { panic!("{commit:?}") };
    assert_eq!(schema("first").await["commit"], json!(commit));
    for branch in ["main", "exp/new"] {
        assert_eq!(schema(branch).await["commit"], Value::Null, "{branch} moves");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checkout_serves_the_sdk_beside_the_workbench() {
    let checkout = tempfile::tempdir().unwrap();
    let (ui, sdk) = (checkout.path().join("ui"), checkout.path().join("sdks/js"));
    std::fs::create_dir_all(ui.join("workbench")).unwrap();
    std::fs::create_dir_all(&sdk).unwrap();
    std::fs::write(sdk.join("index.js"), "export const here = 1").unwrap();
    let host = Host::with(Options { assets: Some(ui), ..Options::default() }).await;
    let (status, answer) = host.raw("GET", "/workbench/sdk/index.js", None).await;
    assert!(status == 200 && answer.contains("export const here"), "{answer}");
}

/// The version whose code describes a branch, or `None` for the checkout.
async fn described(host: &Host, token: &str, branch: &str) -> (u16, Option<String>) {
    let ask = json!({ "branch": branch }).to_string();
    let (status, answer) = host.post(Some(token), "/v1/demo/Schema", ask).await;
    let schema: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
    (status, schema["Schema"]["apps"][0]["name"].as_str().map(Into::into))
}

/// Code that no commit has, such as that of a run with replaced dependencies.
struct Unnamed;

#[async_trait]
impl Held for Unnamed {
    async fn keep(&self) -> Result<GitRun> {
        Ok(GitRun::default())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schema_comes_from_the_last_version_with_a_source() {
    let host = Host::new().await;
    assert_eq!(described(&host, OPERATOR, "main").await, (200, None), "nothing made this branch yet");
    let db = filled(&host).await;
    host.code.lock().unwrap().held = Arc::new(Unnamed);
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    let log = db.log(None, 10).await.unwrap();
    assert_eq!(log.iter().map(|entry| entry.git_sha.is_empty()).collect::<Vec<_>>(), [true, false, false]);
    let sourced = Some(log[1].commit.clone());
    assert_eq!(described(&host, OPERATOR, "main").await, (200, sourced.clone()));

    // This one may not know who ran what, so no version that it sees names a source.
    let table = Some("a.tlane:numbers".to_owned());
    let mut access = Access { branches: Some(["main".to_owned()].into()), ..Access::default() };
    access.grant(Permission::Read, table);
    let limited = host.token(access).await;
    let seen = host.client(&limited).await.log(None, 10).await.unwrap();
    assert!(!seen.is_empty() && seen.iter().all(|entry| entry.git_sha.is_empty()), "{seen:?}");
    assert_eq!(described(&host, &limited, "main").await, (200, sourced));

    // Edits alone name no source either, and never pass for a branch without versions.
    db.on("edited").table("a.tlane:numbers").append(&[json!({"x": 9})]).await.unwrap();
    host.frozen.lock().unwrap().clear();
    for token in [OPERATOR.to_owned(), host.token(only(Permission::Read, &["a.tlane:a"])).await] {
        assert_eq!(described(&host, &token, "edited").await, (404, None));
    }
    assert!(host.frozen.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schema_comes_from_the_head_though_the_caller_sees_only_older_versions() {
    let host = Host::new().await;
    let db = filled(&host).await;
    for table in ["a.tlane:a", "a.tlane:b"] {
        db.run(table).start().await.unwrap().wait().await.unwrap();
    }
    let log = db.log(None, 2).await.unwrap();
    let limited = host.token(only(Permission::Read, &["a.tlane:a"])).await;
    // The last run changed nothing that this one sees, but its code may give the same table other columns.
    let seen = host.client(&limited).await.log(None, 1).await.unwrap();
    assert_eq!((&seen[0].commit, seen[0].git_sha.is_empty()), (&log[1].commit, false));
    assert_eq!(described(&host, &limited, "main").await, (200, Some(log[0].commit.clone())));
    let ask = json!({ "branch": "main" }).to_string();
    let (_, answer) = host.post(Some(&limited), "/v1/demo/Schema", ask).await;
    let schema: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
    let tables = schema["Schema"]["tables"].as_array().unwrap();
    let names: Vec<_> = tables.iter().map(|table| table["target"].as_str().unwrap()).collect();
    assert_eq!(names, ["a.tlane:a"], "it still shows only what the caller sees");
}
