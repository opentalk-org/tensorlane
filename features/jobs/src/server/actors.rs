//! Actors on a cluster (design §3.11): a handle opens its actor here, which starts the
//! actor's job when none runs and names the node holding rank 0, with a data ticket for it. Clients that cannot reach
//! that node send their calls here, and the coordinator relays them in order.

use std::sync::Arc;
use std::time::{Duration, Instant};

use fg_core::{Error, Result};
use fg_protocol::{Frame, Message, RunRequest};
use fg_transport::Peer;
use serde_json::{Value, json};

use super::{NodeEntry, Server, arg, arg_str, parse};
use crate::ProjectHost;

/// How long an actor's job may take to reach its node.
const PLACED: Duration = Duration::from_secs(120);

/// Opens are one at a time, so two handles never start two jobs for one actor.
static OPEN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Client requests the coordinator relays to an actor's node.
pub(super) fn relayed(method: &str) -> bool {
    matches!(
        method,
        "actor_call" | "actor_stop" | "actor_flush" | "actor_detach"
    )
}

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
                let ticket = fg_auth::random_hex(24)?;
                self.tickets.lock().unwrap().insert(
                    ticket.clone(),
                    (project.to_string(), Instant::now() + super::TICKET_TTL),
                );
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

    /// Relay a client's actor request to the actor's node. It is sent before the next
    /// request of the connection is read, so calls keep their order. Returns the
    /// `(actor, handle)` a call came from: its handle detaches when the client goes.
    pub(super) async fn relay_actor(
        &self,
        client: &Arc<Peer>,
        project: &str,
        frame: &Frame,
    ) -> Option<(String, String)> {
        let Message::Request { seq, method, args } = &frame.message else {
            return None;
        };
        let handle = args["handle"].as_str().unwrap_or_default();
        let driver = (method == "actor_call").then(|| {
            (
                args["name"].as_str().unwrap_or_default().to_string(),
                handle.to_string(),
            )
        });
        let name = args["name"].as_str().unwrap_or_default();
        let node = self
            .actor_job(project, name)
            .and_then(|job| self.home_of(&job));
        let Some(node) = node else {
            let gone = Error::NotFound(format!("actor {name:?} is not running"));
            let _ = client.reply(*seq, Err(gone)).await;
            return driver;
        };
        let mut args = args.clone();
        args["project"] = json!(project);
        let out = Frame {
            message: Message::Request {
                seq: node.peer.seq(),
                method: method.clone(),
                args,
            },
            body: frame.body.clone(),
        };
        let (client, seq) = (client.clone(), *seq);
        match node.peer.request_stream(out).await {
            Ok(mut replies) => {
                tokio::spawn(async move {
                    let r = replies.next().await.and_then(|f| match f.message {
                        Message::Reply { value, .. } => Ok((value, f.body)),
                        other => Err(Error::Protocol(format!("unexpected {}", other.name()))),
                    });
                    let _ = client.reply_frame(seq, r).await;
                });
            }
            Err(e) => {
                let _ = client.reply(seq, Err(e)).await;
            }
        }
        driver
    }

    /// A client whose calls were relayed went away: its handles detach.
    pub(super) async fn detach_relayed(&self, project: &str, handles: Vec<(String, String)>) {
        for (name, handle) in handles {
            let node = self
                .actor_job(project, &name)
                .and_then(|j| self.home_of(&j));
            if let Some(node) = node {
                let detach = Message::Request {
                    seq: 0,
                    method: "actor_detach".into(),
                    args: json!({"project": project, "name": name, "handle": handle}),
                };
                let _ = node.peer.send_message(detach).await;
            }
        }
    }
}
