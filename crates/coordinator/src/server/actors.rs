//! Actors on a cluster (design §3.11): a handle opens its actor here, which starts the
//! actor's job when none runs and names the node holding rank 0, with a data ticket for it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use fg_core::{Error, Result};
use fg_protocol::RunRequest;
use serde_json::{Value, json};

use super::{NodeEntry, Server, arg, arg_str, parse};
use crate::ProjectHost;

/// How long an actor's job may take to reach its node.
const PLACED: Duration = Duration::from_secs(120);

/// Opens are one at a time, so two handles never start two jobs for one actor.
static OPEN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl Server {
    /// `actor_open`: the actor's job (started now if none runs) and its node's address.
    pub(super) async fn actor_open(
        &self,
        project: &str,
        host: &Arc<ProjectHost>,
        args: &Value,
    ) -> Result<Value> {
        let name = arg_str(args, "name")?;
        let job = {
            let _one = OPEN.lock().await;
            match self.actor_job(project, name) {
                Some(j) => j,
                None => {
                    let req: RunRequest = parse(arg(args, "request")?)?;
                    self.submit(project, host, req).await?
                }
            }
        };
        let until = Instant::now() + PLACED;
        loop {
            if !self.jobs.lock().unwrap().contains_key(&job) {
                let (status, error) = host.status(&job).await?;
                return Err(Error::Worker(format!(
                    "actor {name:?} ended ({status}): {}",
                    error.unwrap_or_default()
                )));
            }
            if let Some(n) = self.home_of(&job)
                && let Some(addr) = &n.addr
            {
                // The node takes the client with this one-time ticket (`check_ticket`).
                let ticket = self.ticket(project, addr, fg_store::system::Scope::Org)?;
                return Ok(json!({"job": job, "addr": addr, "ticket": ticket}));
            }
            if Instant::now() > until {
                return Err(Error::Worker(format!(
                    "actor {name:?} found no node within {PLACED:?}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The running job of actor `name`.
    fn actor_job(&self, project: &str, name: &str) -> Option<String> {
        self.jobs
            .lock()
            .unwrap()
            .iter()
            .find(|(_, j)| j.project == project && j.plan.actor() == Some(name))
            .map(|(id, _)| id.clone())
    }

    fn home_of(&self, job: &str) -> Option<Arc<NodeEntry>> {
        let home = self.jobs.lock().unwrap().get(job)?.home.clone()?;
        self.nodes.lock().unwrap().get(&home).cloned()
    }
}
