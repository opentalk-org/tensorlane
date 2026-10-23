//! Actor calls reaching this node (design §3.11): straight from a client over its data
//! connection, or relayed by the coordinator. Each request goes to its actor before the next one
//! of the connection is read, so calls run in the order they were sent.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use fg_core::{Error, Key, Result};
use fg_execution::{ActorCall, ActorMsg, reply_to_wire};
use fg_protocol::{Frame, Message};
use fg_transport::Peer;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use super::NodeHost;

/// How long a call waits for an actor whose job is starting on this node.
const STARTING: Duration = Duration::from_secs(120);

type Answer = BoxFuture<'static, Result<(Value, Option<RecordBatch>)>>;

fn gone(name: &str) -> Error {
    Error::NotFound(format!("actor {name:?} is not running here"))
}

impl NodeHost {
    /// Whether a coordinator request is an actor's.
    pub(super) fn is_actor_request(method: &str) -> bool {
        method.starts_with("actor_")
    }

    /// The actor `name` of `project`: running here, or waited for while its job starts.
    async fn actor(&self, project: &str, name: &str) -> Result<mpsc::Sender<ActorMsg>> {
        let until = Instant::now() + STARTING;
        loop {
            let starting = self
                .jobs
                .lock()
                .unwrap()
                .values()
                .any(|j| j.project == project && j.plan.actor() == Some(name));
            let pn = self.projects.lock().await.get(project).cloned();
            if let Some(pn) = &pn
                && let Some((_, tx)) = pn.actors.get(name)
            {
                return Ok(tx);
            }
            if !starting || Instant::now() > until {
                return Err(gone(name));
            }
            match pn {
                Some(pn) => {
                    pn.actors.wait(name, None, Duration::from_millis(200)).await;
                }
                None => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }

    /// Hand one actor request to its actor; resolves to the reply.
    pub(super) async fn actor_request(&self, project: &str, frame: &Frame) -> Answer {
        let Message::Request { method, args, .. } = &frame.message else {
            return Box::pin(async { Err(Error::Protocol("not a request".into())) });
        };
        let name = args["name"].as_str().unwrap_or_default().to_string();
        let handle = args["handle"].as_str().unwrap_or_default().to_string();
        let tx = match self.actor(project, &name).await {
            Ok(tx) => tx,
            Err(e) => return Box::pin(async { Err(e) }),
        };
        let lost = move |name: &str| gone(name);
        match method.as_str() {
            "actor_call" => {
                let hash = args["hash"].as_str().and_then(Key::from_hex);
                let (Some(hash), Some(body)) = (hash, frame.body.clone()) else {
                    return Box::pin(async { Err(Error::Protocol("a bad actor call".into())) });
                };
                let (reply, rx) = oneshot::channel();
                let call = ActorCall {
                    handle,
                    client: args["client"].as_str().unwrap_or_default().to_string(),
                    index: args["index"].as_u64().unwrap_or(0),
                    method: args["method"].as_str().unwrap_or_default().to_string(),
                    args: body,
                    hash,
                    reply,
                };
                if tx.send(ActorMsg::Call(call)).await.is_err() {
                    return Box::pin(async move { Err(lost(&name)) });
                }
                Box::pin(async move {
                    let r = rx.await.map_err(|_| lost(&name))??;
                    Ok(reply_to_wire(&r))
                })
            }
            "actor_stop" => {
                let (reply, rx) = oneshot::channel();
                if tx.send(ActorMsg::Stop { handle, reply }).await.is_err() {
                    return Box::pin(async { Ok((Value::Null, None)) });
                }
                Box::pin(async move {
                    rx.await.unwrap_or(Ok(()))?;
                    Ok((Value::Null, None))
                })
            }
            "actor_flush" => {
                let (reply, rx) = oneshot::channel();
                if tx.send(ActorMsg::Flush { reply }).await.is_err() {
                    return Box::pin(async move { Err(lost(&name)) });
                }
                Box::pin(async move {
                    let n = rx.await.map_err(|_| lost(&name))??;
                    Ok((json!(n), None))
                })
            }
            "actor_detach" => {
                let _ = tx.send(ActorMsg::Detach { handle }).await;
                Box::pin(async { Ok((Value::Null, None)) })
            }
            other => {
                let e = Error::Protocol(format!("unknown actor request {other:?}"));
                Box::pin(async { Err(e) })
            }
        }
    }

    /// An actor request on a client's data connection, handed to its actor before the
    /// connection's next request is read. Returns the `(actor, handle)` of a call: its
    /// handle detaches when the connection closes.
    pub(super) async fn client_actor_request(
        &self,
        peer: &Arc<Peer>,
        project: &str,
        frame: &Frame,
    ) -> Option<(String, String)> {
        let Message::Request { seq, args, method } = &frame.message else {
            return None;
        };
        let driver = (method == "actor_call").then(|| {
            (
                args["name"].as_str().unwrap_or_default().to_string(),
                args["handle"].as_str().unwrap_or_default().to_string(),
            )
        });
        let seq = *seq;
        let answer = self.actor_request(project, frame).await;
        let peer = peer.clone();
        tokio::spawn(async move {
            let r = answer.await;
            let _ = peer.reply_frame(seq, r).await;
        });
        driver
    }

    /// A client's connection closed: its handles detach, so another may drive.
    pub(super) async fn detach_all(&self, project: &str, mut handles: Vec<(String, String)>) {
        handles.sort();
        handles.dedup();
        for (name, handle) in handles {
            if let Some(pn) = self.projects.lock().await.get(project)
                && let Some((_, tx)) = pn.actors.get(&name)
            {
                let _ = tx.send(ActorMsg::Detach { handle }).await;
            }
        }
    }

    /// An actor request the coordinator relayed: queued for one task that takes them in
    /// order, so the coordinator's other messages never wait behind an actor starting.
    pub(super) fn relay_actor_request(self: &Arc<Self>, frame: Frame) {
        static RELAYED: std::sync::OnceLock<mpsc::UnboundedSender<Frame>> =
            std::sync::OnceLock::new();
        let tx = RELAYED.get_or_init(|| {
            let (tx, mut rx) = mpsc::unbounded_channel::<Frame>();
            let me = self.clone();
            tokio::spawn(async move {
                while let Some(f) = rx.recv().await {
                    me.relayed_actor_request(f).await;
                }
            });
            tx
        });
        let _ = tx.send(frame);
    }

    /// One relayed request; the reply goes back to the coordinator.
    async fn relayed_actor_request(&self, frame: Frame) {
        let Message::Request { seq, args, .. } = &frame.message else {
            return;
        };
        let (seq, project) = (
            *seq,
            args["project"].as_str().unwrap_or_default().to_string(),
        );
        let answer = self.actor_request(&project, &frame).await;
        if seq == 0 {
            return;
        }
        let coord = self.coord.current();
        tokio::spawn(async move {
            let r = answer.await;
            let _ = coord.reply_frame(seq, r).await;
        });
    }
}
