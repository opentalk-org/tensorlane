//! `tl app`: a running app gets a token of its own for as long as its request stays open. The token is a lease
//! that every replica knows, so it ends by itself when the server or the connection breaks.
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, stream};
use tl_api::{Access, AppAccess, AppRequest, GatewayConfig, Reply};
use tl_core::{Error, Result, invalid};
use tokio::time::{Instant, sleep};

use crate::http::{Answer, line};
use crate::ops::Task;
use crate::registry::{Lease, now_s};
use crate::server::Server;

/// How long a lease lasts, and how often it is renewed.
const LEASE_S: u64 = 90;
const RENEW: Duration = Duration::from_secs(30);
/// How often a sign of life goes to the app. A connection that broke in silence shows only when it is written
/// to. A space may stand before any record.
const BEAT: Duration = Duration::from_secs(5);
const SIGN: &[u8] = b" ";

/// The token of one connected app.
struct Held {
    server: Arc<Server>,
    access: Access,
    lease: Lease,
    renewed: Instant,
}

impl Held {
    /// Renew the lease when it is time. A store that does not answer gets another chance with the next beat.
    async fn keep(&mut self) -> Result<()> {
        if self.renewed.elapsed() < RENEW {
            return Ok(());
        }
        let asked = Instant::now();
        match self.server.registry.renew(&self.lease, &self.access, now_s() + LEASE_S).await {
            Ok(()) => self.renewed = asked,
            Err(error @ Error::PermissionDenied(_)) => return Err(error),
            Err(error) if self.renewed.elapsed().as_secs() >= LEASE_S => return Err(error),
            Err(_later) => {}
        }
        Ok(())
    }
}

impl Drop for Held {
    /// The app is gone. If this fails, the lease runs out.
    fn drop(&mut self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (server, lease) = (self.server.clone(), self.lease.clone());
        runtime.spawn(async move {
            let _expires = server.registry.release(&lease).await;
        });
    }
}

pub(crate) async fn attach(task: Task, request: AppRequest) -> Result<Answer> {
    // A limited token could make itself a stronger one.
    task.entry.access.manages()?;
    if request.gateways != GatewayConfig::default() {
        return Err(invalid("this server does not open gateways. Start them with tl gateway"));
    }
    let (server, access) = (task.server.clone(), request.access);
    let (name, secret, renewed) = (format!("app:{}", request.name), request.token.as_deref(), Instant::now());
    let store = &task.entry.project.store;
    let lease = server.registry.lease(store, &name, &access, secret, now_s() + LEASE_S).await?;
    let held = Held { server, access, lease, renewed };
    let project = task.entry.project.name.clone();
    let token = held.lease.secret.clone();
    let first: Bytes = line(&Reply::App(Box::new(AppAccess { url: task.address, project, token })))?.into();
    let rest = stream::unfold(held, |mut held| async move {
        sleep(BEAT).await;
        Some((held.keep().await.map(|()| Bytes::from_static(SIGN)), held))
    });
    Ok(Answer::Lines(stream::iter([Ok(first)]).chain(rest).boxed()))
}
