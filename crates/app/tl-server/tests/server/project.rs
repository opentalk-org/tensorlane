//! Settings of a project, and what a hosted one refuses.
use serde_json::{Value, json};

use crate::host::{Host, OPERATOR, Options};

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
