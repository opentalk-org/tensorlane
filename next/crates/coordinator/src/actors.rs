//! `actor_open` (spec 3.33): starts the actor's job if none runs; answers its node and a ticket.
// changed: needs pub(crate) Jobs.inner.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fg_core::{Error, Result};
use fg_protocol::{Body, RunRequest};
use fg_store::auth::registry::Access;
use fg_store::system::Scope;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};

use crate::ProjectHost;
use crate::leases::LeaseStatus;
use crate::nodes::NodeEntry;
use crate::server::Server;

const PLACED: Duration = Duration::from_secs(120);

#[derive(Default)]
pub(crate) struct ActorLocks {
    locks: Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>,
}

impl ActorLocks {
    pub(crate) async fn lock(
        &self,
        project: &str,
        actor: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = self
            .locks
            .lock()
            .unwrap()
            .entry((project.to_string(), actor.to_string()))
            .or_default()
            .clone();
        lock.lock_owned().await
    }
}

impl Server {
    pub(crate) async fn actor_open(
        self: &Arc<Self>,
        project: &str,
        host: &Arc<ProjectHost>,
        access: &Access,
        args: &RawValue,
        body: Option<Body>,
    ) -> Result<Value> {
        #[derive(Deserialize)]
        struct A {
            name: String,
            request: RunRequest,
        }
        let a: A = fg_protocol::parse_args(args)?;
        let name = a.name.as_str();
        let until = tokio::time::Instant::now() + PLACED;
        let scope = if access.sees_cluster() {
            Scope::Cluster
        } else {
            Scope::Org
        };
        let mut req_body = body.map(Body::into_batch);
        loop {
            let (job, reused) = {
                let _one = self.actors.lock(project, name).await;
                match self.actor_job(project, name) {
                    Some(j) => (j, true),
                    None => (
                        self.submit(
                            project,
                            host,
                            access,
                            a.request.clone(),
                            req_body.take(),
                        )
                        .await?,
                        false,
                    ),
                }
            };
            loop {
                let changed = self.jobs.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.jobs.with(&job, |_| ()).is_none() {
                    let s = host.status(&job).await?;
                    if reused && s.status == "succeeded" {
                        break;
                    }
                    return Err(Error::Worker(format!(
                        "actor {name:?} ended ({}): {}",
                        s.status,
                        s.error.unwrap_or_default()
                    )));
                }
                if let Some(n) = self.home_of(&job)
                    && let Some(addr) = n.addr.lock().unwrap().clone()
                {
                    let ticket = self.ticket(project, &addr, scope)?;
                    return Ok(json!({"job": job, "addr": addr, "ticket": ticket}));
                }
                if tokio::time::timeout_at(until, changed).await.is_err() {
                    return Err(Error::Worker(format!(
                        "actor {name:?} found no node within {PLACED:?}"
                    )));
                }
            }
        }
    }

    fn actor_job(&self, project: &str, name: &str) -> Option<String> {
        let jobs = self.jobs.inner.lock().unwrap();
        jobs.iter()
            .find(|(_, j)| {
                j.project == project
                    && j.cancel.is_none()
                    && j.entry.request.graph.actor() == Some(name)
            })
            .map(|(id, _)| id.clone())
    }

    /// The node of the running lease holding the home set (from partition 0).
    fn home_of(&self, job: &str) -> Option<Arc<NodeEntry>> {
        let node = self.jobs.with(job, |j| {
            let running = || {
                j.leases
                    .values()
                    .filter(|l| l.status == LeaseStatus::Running)
            };
            running()
                .find(|l| l.sets.iter().any(|s| s.lo == 0))
                .or_else(|| running().next())
                .map(|l| l.node.clone())
        })??;
        self.nodes.lock().unwrap().get(&node).cloned()
    }
}
