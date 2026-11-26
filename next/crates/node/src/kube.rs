//! `--runtime k3s` (any Kubernetes): workers run as pods on this machine, created through
//! the API server. In a pod, the service account's token and CA are used; `FG_KUBE_API`
//! names another API server (e.g. `http://127.0.0.1:8001` through `kubectl proxy`).

use fg_core::{Error, Result};
use serde_json::Value;

use crate::http;

const SA: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

fn api() -> Result<String> {
    if let Ok(u) = std::env::var("FG_KUBE_API") {
        return Ok(u);
    }
    let host = std::env::var("KUBERNETES_SERVICE_HOST").map_err(|_| {
        Error::Worker("k3s mode needs KUBERNETES_SERVICE_HOST or FG_KUBE_API".into())
    })?;
    let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".into());
    Ok(format!("https://{host}:{port}"))
}

/// The name of the pod of the worker launch `id`.
pub fn pod_name(id: &str) -> String {
    id.to_ascii_lowercase().replace('_', "-")
}

/// Delete pod `name` of namespace `ns`; one already gone is no error.
pub async fn delete_pod(ns: &str, name: &str) -> Result<()> {
    let base = api()?;
    let (headers, tls) = auth(&base)?;
    let r = http::tcp(
        &base,
        "DELETE",
        &format!("/api/v1/namespaces/{ns}/pods/{name}"),
        &headers,
        None,
        tls,
    )
    .await?;
    if !((200..300).contains(&r.status) || r.status == 404) {
        return Err(Error::Worker(format!(
            "deleting pod {name} failed ({}): {}",
            r.status, r.body
        )));
    }
    Ok(())
}

type Auth = (
    Vec<(&'static str, String)>,
    Option<std::sync::Arc<rustls::ClientConfig>>,
);

/// In a pod, the service account's token and CA.
fn auth(base: &str) -> Result<Auth> {
    let mut headers = vec![];
    let mut tls = None;
    if base.starts_with("https") {
        let token = std::fs::read_to_string(format!("{SA}/token"))?;
        headers.push(("Authorization", format!("Bearer {}", token.trim())));
        let ca = std::fs::read_to_string(format!("{SA}/ca.crt"))?;
        tls = Some(fg_protocol::transport::tls::client_config(&ca, None)?);
    }
    Ok((headers, tls))
}

/// Create a pod from a `k3s_pod` body.
pub async fn create_pod(pod: &Value) -> Result<()> {
    create_pod_at(&api()?, pod).await
}

async fn create_pod_at(base: &str, pod: &Value) -> Result<()> {
    let ns = pod["metadata"]["namespace"].as_str().unwrap_or("default");
    let (headers, tls) = auth(base)?;
    let r = http::tcp(
        base,
        "POST",
        &format!("/api/v1/namespaces/{ns}/pods"),
        &headers,
        Some(pod),
        tls,
    )
    .await?;
    if !(200..300).contains(&r.status) {
        return Err(Error::Worker(format!(
            "creating pod failed ({}): {}",
            r.status, r.body
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;

    use super::*;
    use crate::docker::tests::{Conn, mock};
    use crate::launch::{Launch, k3s_pod};

    #[tokio::test]
    async fn posts_the_pod_to_the_api_server() {
        let l = Arc::new(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        let base = format!("http://{}", l.local_addr().unwrap());
        let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::default();
        tokio::spawn(mock(
            move || {
                let l = l.clone();
                Box::pin(async move { Some(Box::new(l.accept().await.ok()?.0) as Box<dyn Conn>) })
            },
            |_| (201, "{}".into()),
            seen.clone(),
        ));
        let launch = Launch {
            id: "p-asr-0".into(),
            argv: vec!["python".into()],
            env: Default::default(),
            cpu: 2.0,
            gpu: 0.0,
            memory_bytes: 1 << 30,
            uv_cache: "/var/cache/fg/uv".into(),
            envs: "/var/cache/fg/envs".into(),
            socket_dir: "/run/fg".into(),
            image: None,
            rootfs: None,
            binds: vec![],
            slice: None,
        };
        create_pod_at(&base, &k3s_pod(&launch, "box-1", "fieldgraph"))
            .await
            .unwrap();
        let seen = seen.lock();
        assert!(
            seen[0]
                .0
                .starts_with("POST /api/v1/namespaces/fieldgraph/pods")
        );
        assert_eq!(seen[0].1["spec"]["nodeName"], "box-1");
        assert_eq!(seen[0].1["spec"]["hostIPC"], true);
    }
}
