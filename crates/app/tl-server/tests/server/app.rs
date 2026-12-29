//! The access of a running app.
use serde_json::{Value, json};
use tl_api::{Operation, Permission};

use crate::host::{Host, OPERATOR, demo, may};
use crate::rig::soon;

/// Open an app and return the answer, which goes on, and the token in it.
async fn open(host: &Host, request: &Value) -> (reqwest::Response, String) {
    let url = format!("{}/v1/demo/App", host.address);
    let request = reqwest::Client::new().post(url).bearer_auth(OPERATOR).body(request.to_string());
    let mut answer = request.send().await.unwrap();
    let first = answer.chunk().await.unwrap().unwrap();
    assert_eq!(answer.status().as_u16(), 200, "{first:?}");
    let first: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!((&first["App"]["project"], &first["App"]["url"]), (&json!("demo"), &json!(host.address)));
    let token = first["App"]["token"].as_str().unwrap().to_owned();
    (answer, token)
}

async fn status(host: &Host, token: &str) -> u16 {
    host.ask(Some(token), "demo", &Operation::Permissions).await.0
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_has_access_as_long_as_it_is_connected() {
    let host = Host::new().await;
    let request = json!({"name": "board", "branch": "main", "access": may(&[Permission::Read]), "token": null,
        "gateways": tl_api::GatewayConfig::default()});
    let (answer, token) = open(&host, &request).await;
    assert_eq!(status(&host, &token).await, 200);
    let refused = host.post(Some(&token), "/v1/demo/App", request.to_string()).await;
    assert_eq!(refused.0, 403, "an app cannot give itself more");
    drop(answer);
    soon(async {
        while status(&host, &token).await != 401 {
            tokio::task::yield_now().await;
        }
    })
    .await;

    // An operator can end it as well.
    let (_answer, token) = open(&host, &request).await;
    host.server.registry().revoke(&demo(), "app:board").await.unwrap();
    assert_eq!(status(&host, &token).await, 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_that_moves_to_another_replica_keeps_its_token() {
    let host = Host::new().await;
    let replica = host.replica().await;
    let request = |name: &str, token: Option<&str>| {
        json!({"name": name, "branch": "main", "access": may(&[Permission::Read]), "token": token,
            "gateways": tl_api::GatewayConfig::default()})
    };
    let (first, token) = open(&host, &request("board", None)).await;
    let (other, ended) = open(&host, &request("other", None)).await;
    let (_second, same) = open(&replica, &request("board", Some(&token))).await;
    assert_eq!(same, token);
    drop((first, other));
    // The replica has noticed both ends once the token of the other app is gone.
    for (token, wanted) in [(&ended, 401), (&token, 200)] {
        soon(async {
            while status(&replica, token).await != wanted {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_hears_that_the_server_is_there() {
    let host = Host::new().await;
    let request = json!({"name": "board", "branch": "main", "access": may(&[Permission::Read]), "token": null,
        "gateways": tl_api::GatewayConfig::default()});
    let (mut answer, _) = open(&host, &request).await;
    let sign = soon(answer.chunk()).await.unwrap().unwrap();
    assert!(!sign.is_empty() && sign.iter().all(|byte| *byte == b' '), "{sign:?}");
}
