//! What several suites need.
pub mod report;
pub mod scripted;
pub mod store;
pub mod wire;

use std::time::Duration;

use tl_gateway::{GatewaySession, Quotas};
use tl_run::Scope;
use tokio::time::timeout;

/// Longer than anything here takes, even on a busy machine.
const DEADLINE: Duration = Duration::from_secs(30);

pub async fn soon<T>(what: &str, future: impl Future<Output = T>) -> T {
    timeout(DEADLINE, future).await.unwrap_or_else(|_| panic!("no {what} in time"))
}

/// Ask until it is so.
pub async fn eventually(what: &str, mut so: impl AsyncFnMut() -> bool) {
    soon(what, async {
        while !so().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// Any free port of this machine.
pub fn anywhere() -> std::net::SocketAddr {
    ([127, 0, 0, 1], 0).into()
}

/// A session that may read everything on `main`.
pub fn session() -> GatewaySession {
    GatewaySession {
        principal: "tester".into(),
        project: "demo".into(),
        branch: "main".into(),
        pinned_commit: None,
        allowed_tables: None,
        scope: Scope::everything(),
        quotas: Quotas::default(),
    }
}
