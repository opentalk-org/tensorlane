//! Parts of requests that change what an operation does, and what the server counts.
use serde_json::{Value, json};
use tl_api::{Access, Permission};
use tl_client::RunState;

use crate::host::{Host, OPERATOR, Options, may};
use crate::rig::soon;

async fn ask(host: &Host, token: &str, route: &str, body: Value) -> (u16, Value) {
    let (status, answer) = host.post(Some(token), &format!("/v1/demo/{route}"), body.to_string()).await;
    (status, serde_json::from_str(answer.lines().next().unwrap()).unwrap())
}

fn plan(from: Option<&str>) -> Value {
    json!({ "source": "Current", "branch": "main",
        "selection": { "target": { "File": { "path": "a.tlane", "names": [] } }, "from_ref": from } })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_starts_from_the_version_that_it_names() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    db.table("a.tlane:numbers").append(&[json!({"x": 1})]).await.unwrap();
    let before = db.log(None, 1).await.unwrap()[0].commit.clone();
    let mut run = db.run("a.tlane").start().await.unwrap();
    run.wait().await.unwrap();
    let (status, now) = ask(&host, OPERATOR, "Plan", plan(None)).await;
    assert_eq!((status, &now["Plan"]["stages"]), (200, &json!([])), "all of it is done: {now}");
    let (status, then) = ask(&host, OPERATOR, "Plan", plan(Some(&*before))).await;
    assert_eq!((status, &then["Plan"]["seed"]), (200, &json!(before)), "{then}");
    assert!(!then["Plan"]["stages"].as_array().unwrap().is_empty(), "nothing was done there: {then}");
    db.table("a.tlane:numbers").append(&[json!({"x": 2})]).await.unwrap();
    let (status, answer) = ask(&host, OPERATOR, "Plan", plan(Some(&*before))).await;
    assert_eq!(status, 409, "it would undo an edit: {answer}");
    assert_eq!(ask(&host, OPERATOR, "Plan", plan(Some("nothing"))).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_names_the_dependencies_that_it_uses() {
    let host = Host::new().await;
    let (status, answer) = ask(&host, OPERATOR, "PlanInputs", plan(None)).await;
    assert_eq!((status, &answer["Sources"]), (200, &json!([])), "the code imports nothing: {answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_whoever_may_send_code_stages_it() {
    let host = Host::new().await;
    let viewer = host.token(may(&[Permission::Read])).await;
    let source = json!({ "Commit": "0".repeat(40) });
    assert_eq!(ask(&host, &viewer, "StageSource", source.clone()).await.0, 403);
    // Code is sent to run it, so a token that may not run anything sends none either.
    let reader = host.token(may(&[Permission::Read, Permission::Code])).await;
    let (status, answer) = host.post(Some(&reader), "/v1/demo/StageSource", format!("{source}\nPACK")).await;
    assert!(status == 403 && answer.contains("does not allow run"), "{answer}");
    let (status, answer) = ask(&host, OPERATOR, "StageSource", source).await;
    assert_eq!(status, 400, "this host keeps no source: {answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_link_opens_a_file_of_an_older_version() {
    let source = "external clips: { key id: int, sound: blob? }\n";
    let host = Host::with(Options { source, ..Options::default() }).await;
    let data = b"RIFF\0\0\0\0WAVEfmt ";
    let body = [json!({ "length": data.len() }).to_string().as_bytes(), b"\n", data].concat();
    let sent = reqwest::Client::new().post(format!("{}/v1/demo/BlobPut", host.address));
    let sent = sent.bearer_auth(OPERATOR).body(body).send().await.unwrap().text().await.unwrap();
    let blob: Value = serde_json::from_str(sent.lines().next().unwrap()).unwrap();
    let descriptor = blob["Blob"]["descriptor"].clone();
    let bytes: Vec<u8> = serde_json::from_value(descriptor.clone()).unwrap();
    let file: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let clips = host.client(OPERATOR).await;
    clips.table("a.tlane:clips").append(&[json!({ "id": 1, "sound": { "file": file } })]).await.unwrap();
    let (_, log) = ask(&host, OPERATOR, "Log", json!({ "branch": "main", "start": null, "limit": 1 })).await;
    let commit = log["History"]["commit"].clone();
    assert!(commit.is_string(), "{log}");
    clips.table("a.tlane:clips").delete(&[json!({ "id": 1 })]).await.unwrap();

    let request = json!({ "descriptor": descriptor, "ttl_s": 60 });
    assert_eq!(ask(&host, OPERATOR, "BlobSign", request.clone()).await.0, 404, "no branch has it now");
    let at = json!({ "request": request, "commit": commit });
    let (status, answer) = ask(&host, OPERATOR, "BlobSignAt", at.clone()).await;
    assert_eq!((status, &answer["SignedMedia"]["length"]), (200, &json!(data.len())), "{answer}");
    let access = Access { branches: Some(["main".to_owned()].into()), ..may(&[Permission::Read]) };
    let limited = host.token(access).await;
    assert_eq!(ask(&host, &limited, "BlobSignAt", at).await.0, 403, "a token for branches names no version");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_with_a_limit_ends_with_the_whole_result() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    db.table("a.tlane:numbers").append(&[json!({"x": 1})]).await.unwrap();
    host.rig.calls.set("double", |_| Err(tl_core::Error::Call("ValueError: not now".into())));
    let mut run = db.run("a.tlane:a").start().await.unwrap();
    assert!(soon(run.wait()).await.is_err());
    host.rig.calls.set("double", |x| Ok(vec![x * 2]));
    let again = run.retry(false, None, std::num::NonZeroU32::new(1)).await.unwrap();
    assert!(matches!(again.info.progress.state, RunState::Succeeded(_)), "{:?}", again.info);
    assert!(again.info.leases > 0, "{:?}", again.info);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collection_does_what_its_mode_says() {
    let host = Host::new().await;
    host.client(OPERATOR).await.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    for mode in ["manual", "auto", "compact", "full"] {
        let gc = json!({ "Gc": { "dry_run": true, "drop": null, "branch": "main", "mode": mode } });
        let (status, answer) = ask(&host, OPERATOR, "Maintenance", gc).await;
        assert_eq!(status, 200, "{mode}: {answer}");
    }
    let gc = json!({ "Gc": { "dry_run": true, "drop": "a.tlane:a", "branch": "main", "mode": "auto" } });
    let (status, answer) = ask(&host, OPERATOR, "Maintenance", gc).await;
    assert!(status == 400 && answer.to_string().contains("mode cannot be used with drop"), "{answer}");
    let gc = json!({ "Gc": { "dry_run": true, "drop": null, "branch": "main", "mode": "some" } });
    assert_eq!(ask(&host, OPERATOR, "Maintenance", gc).await.0, 400);
}
