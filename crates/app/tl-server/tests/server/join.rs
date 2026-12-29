//! Workers that ask to join the cluster of a project.
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tl_api::{Access, Permission};
use tl_core::Result;
use tl_server::Admission;

use crate::host::{Host, OPERATOR, Options, may};

struct Open;

#[async_trait]
impl Admission for Open {
    async fn welcome(&self, project: &str, peer: Option<&str>) -> Result<Value> {
        Ok(json!({ "project": project, "peer": peer }))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_an_unlimited_worker_token_opens_a_cluster() {
    let host = Host::with(Options { admission: Some(Arc::new(Open)), ..Options::default() }).await;
    let worker = Access::preset("worker").unwrap();
    let limited = Access { branches: Some(["exp/*".to_owned()].into()), ..worker.clone() };
    let everything_else = {
        let all = Permission::ALL.into_iter().filter(|permission| *permission != Permission::Workers);
        may(&all.collect::<Vec<_>>())
    };
    for access in [Access::preset("viewer").unwrap(), limited, everything_else] {
        let token = host.token(access.clone()).await;
        assert_eq!(host.post(Some(&token), "/v1/demo/join", "").await.0, 403, "{access:?}");
    }
    let token = host.token(worker).await;
    for known in [token.as_str(), OPERATOR] {
        let (status, said) = host.post(Some(known), "/v1/demo/join", "").await;
        assert_eq!(
            (status, serde_json::from_str(&said).unwrap()),
            (200, json!({ "project": "demo", "peer": null }))
        );
    }
    let (_, said) = host.post(Some(&token), "/v1/demo/join", "{\"peer\":\"node-1\"}").await;
    assert_eq!(serde_json::from_str::<Value>(&said).unwrap()["peer"], "node-1", "it stays the same peer");
    assert_eq!(host.post(Some(&token), "/v1/demo/join", "{\"root\":1}").await.0, 400);
    assert_eq!(host.post(Some(&token), "/v1/other/join", "").await.0, 401, "it is of another project");
    assert_eq!(host.post(None, "/v1/demo/join", "").await.0, 401);
    assert_eq!(host.raw("GET", "/v1/demo/join", Some(&token)).await.0, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_without_a_cluster_has_nothing_to_join() {
    let host = Host::new().await;
    assert_eq!(host.post(Some(OPERATOR), "/v1/demo/join", "").await.0, 404);
}
