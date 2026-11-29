//! The data port: peer and client connections, SQL streams, blobs, uploads, actor calls, edge pushes.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{FixedSizeBinaryArray, LargeBinaryArray, RecordBatch};
use bytes::Bytes;
use fg_core::{Error, Key, Result};
use fg_protocol::transport::{Address, Incoming, Lane, Peer, UploadChunk, UploadFile, dial};
use fg_protocol::{
    Body, BodyIdx, Committed, ControlPlane, Env, Frame, InputHead, Message, Params, Pipe, PipeOpts,
};
use fg_protocol::{PipeRecv, PipeSend, Retry, VersionRef, Window, parse_args};
use fg_store::auth::registry::org_of;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use crate::execution::{ActorCall, ActorMsg, Dial, reply_to_wire};
use crate::host::{CoordLink, NodeHost, ProjectNode, hello};

const STARTING: Duration = Duration::from_secs(120);
type Answer = BoxFuture<'static, Result<(Value, Option<RecordBatch>)>>;
const SMALL_FILE: u64 = 256 << 10;

fn gone(name: &str) -> Error {
    Error::NotFound(format!("actor {name:?} is not running here"))
}

#[derive(Default)]
pub(crate) struct PushStreams {
    map: Mutex<HashMap<u64, PipeRecv<PushIn>>>,
    /// One task per edge stream, so a full `Bounded` edge holds back only its own stream.
    queues: Mutex<HashMap<u64, mpsc::Sender<(Env, PushIn, u64)>>>,
}

pub(crate) struct PushIn {
    pub job: String,
    pub generation: u64,
    pub edge: fg_protocol::EdgeId,
    pub kind: fg_protocol::RowKind,
    pub end: bool,
    pub fragment: Option<fg_protocol::FragmentRef>,
    pub batch: RecordBatch,
}

impl NodeHost {
    pub(crate) async fn peer_connection(self: Arc<Self>, incoming: Incoming) {
        let Message::Hello {
            role,
            session,
            bulk,
            ..
        } = incoming.hello().clone()
        else {
            return;
        };
        if let Some(session) = session {
            if let Err(e) = self.sessions.check(&session, incoming.remote().cert.as_deref()) {
                return incoming.refuse(e).await;
            }
            let Ok((conn, _)) = incoming.accept().await else {
                return;
            };
            let _ = self.sessions.join(&session, conn, bulk);
            return;
        }
        if role == "client" {
            return self.client_connection(incoming).await;
        }
        let cert = incoming.remote().cert.clone();
        let serves = match self.check_peer(cert.as_deref(), incoming.hello()).await {
            Ok(serves) => serves,
            Err(e) => return incoming.refuse(e).await,
        };
        let sid = (role != "worker").then(|| self.sessions.reserve(cert));
        let incoming = match &sid {
            Some(id) => incoming.with_session(id.clone()),
            None => incoming,
        };
        let Ok((conn, h)) = incoming.accept().await else {
            if let Some(id) = &sid {
                self.sessions.cancel(id);
            }
            return;
        };
        if role == "worker" {
            self.worker_connection(conn, h).await
        } else {
            let (peer, rx) = Peer::start(vec![conn], h);
            if let Some(id) = sid {
                self.sessions.open_id(id, &peer);
            }
            self.node_connection(peer, rx, serves).await
        }
    }

    /// The org the peer's certificate serves (`*` = all); a worker must serve its project.
    pub(crate) async fn check_peer(&self, cert: Option<&[u8]>, hello: &Message) -> Result<String> {
        let cert = cert.ok_or_else(|| Error::PermissionDenied("no node certificate".into()))?;
        let hex: String = cert.iter().map(|b| format!("{b:02x}")).collect();
        let (v, _) = self
            .link
            .call("check_peer", json!({"cert": hex}), None)
            .await?;
        let serves = v["org"].as_str().map(str::to_string);
        let serves = serves.ok_or_else(|| {
            Error::PermissionDenied("the certificate belongs to no node token".into())
        })?;
        if let Message::Hello { role, project, .. } = hello
            && role == "worker"
            && serves != "*"
            && org_of(&self.project_key(project)?) != serves
        {
            return Err(Error::PermissionDenied(format!(
                "the worker's token does not serve project {project}"
            )));
        }
        Ok(serves)
    }

    /// `org.project` of a hand-started worker's `FG_PROJECT`.
    pub(crate) fn project_key(&self, project: &str) -> Result<String> {
        match (project.contains('.'), &self.org) {
            (true, _) => Ok(project.to_string()),
            (false, Some(org)) => Ok(format!("{org}.{project}")),
            (false, None) => Err(Error::Definition(format!(
                "this node serves every organization: name the project with its organization, FG_PROJECT=<org>.{project}"
            ))),
        }
    }

    async fn node_connection(
        self: Arc<Self>,
        peer: Arc<Peer>,
        mut rx: mpsc::Receiver<Frame>,
        serves: String,
    ) {
        // plan gap: no `Push` carries the producer's node id; the peer's `Hello.listen` (its
        // data address, as `LeaseRoute.address`) goes as `from`, and `Inbox::accepted` maps
        // it to the route's node.
        let Message::Hello { listen, .. } = &peer.hello else {
            return;
        };
        let from = listen.clone().unwrap_or_default();
        let peer_calls: Arc<Mutex<Vec<u64>>> = Arc::default();
        while let Some(frame) = rx.recv().await {
            let (me, peer, serves, from) =
                (self.clone(), peer.clone(), serves.clone(), from.clone());
            match frame.message {
                Message::Push {
                    env,
                    job,
                    generation,
                    edge,
                    kind,
                    end,
                    fragment,
                } => {
                    let bytes = frame
                        .body
                        .as_ref()
                        .map_or(0, |b| crate::execution::util::batch_bytes(b) as u64);
                    let batch = frame.body.unwrap_or_else(|| {
                        RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()))
                    });
                    let push = PushIn {
                        job,
                        generation,
                        edge,
                        kind,
                        end,
                        fragment,
                        batch,
                    };
                    let tx = {
                        let mut queues = self.pushes.queues.lock();
                        queues
                            .entry(env.pipe)
                            .or_insert_with(|| {
                                let (tx, mut q) = mpsc::channel::<(Env, PushIn, u64)>(64);
                                let pipe_id = env.pipe;
                                tokio::spawn(async move {
                                    let mut unacked: Option<u64> = None;
                                    loop {
                                        let next = match unacked {
                                            Some(_) => match tokio::time::timeout(
                                                Duration::from_millis(100),
                                                q.recv(),
                                            )
                                            .await
                                            {
                                                Ok(item) => item,
                                                Err(_) => {
                                                    if let Some(key) = unacked.take() {
                                                        let _ = peer
                                                            .send_message(Message::Ack {
                                                                pipe: pipe_id,
                                                                key,
                                                            })
                                                            .await;
                                                    }
                                                    continue;
                                                }
                                            },
                                            None => q.recv().await,
                                        };
                                        let Some((env, push, bytes)) = next else {
                                            break;
                                        };
                                        if let Err(e) = me
                                            .on_push(
                                                &peer,
                                                env,
                                                push,
                                                bytes,
                                                &serves,
                                                &from,
                                                &mut unacked,
                                            )
                                            .await
                                        {
                                            tracing::warn!("edge stream {pipe_id}: {e}");
                                        }
                                    }
                                });
                                tx
                            })
                            .clone()
                    };
                    let _ = tx.send((env, push, bytes)).await;
                }
                Message::Fetch {
                    seq,
                    hash,
                    offset,
                    len,
                    ..
                } => {
                    tokio::spawn(async move {
                        let r = me.serve_blob(seq, &hash, offset, len, &serves).await;
                        let _ = peer
                            .send(
                                r.unwrap_or_else(|e| Frame::new(Message::error(seq, &e))),
                                Lane::Bulk,
                                None,
                            )
                            .await;
                    });
                }
                Message::Request {
                    seq, method, args, ..
                } if method.starts_with("remote_stream_") => {
                    let body = frame.body;
                    let peer_calls = peer_calls.clone();
                    tokio::spawn(async move {
                        let r = me
                            .remote_stream_request(&peer, &method, &args, body, &serves, &peer_calls)
                            .await;
                        let _ = peer.reply_frame(seq, r).await;
                    });
                }
                Message::Request {
                    seq, method, args, ..
                } if method == "remote_batch" => {
                    let body = frame.body;
                    tokio::spawn(async move {
                        let r = me.remote_batch_request(&args, body, &serves).await;
                        let _ = peer.reply_frame(seq, r).await;
                    });
                }
                _ => {}
            }
        }
        let leftover: Vec<u64> = std::mem::take(&mut *peer_calls.lock());
        for id in leftover {
            let removed = self.remote_calls.lock().remove(&id);
            if let Some((job_id, c)) = removed {
                c.lock().await.abort().await;
                self.cleanup_remote_job(&job_id);
            }
        }
    }

    /// One `Push`: released in key order to `NodeRuntime::pushed`, then the `Ack` when due (7.9).
    #[allow(clippy::too_many_arguments)]
    async fn on_push(
        &self,
        peer: &Peer,
        env: Env,
        push: PushIn,
        bytes: u64,
        serves: &str,
        from: &str,
        unacked: &mut Option<u64>,
    ) -> Result<()> {
        let j = self.jobs.wait(&push.job).await?;
        if serves != "*" && org_of(&j.project) != serves {
            return Err(Error::PermissionDenied(format!(
                "this peer does not serve the project of {}",
                push.job
            )));
        }
        let pn = self
            .opened(&j.project)
            .await
            .ok_or_else(|| Error::NotFound(format!("project {}", j.project)))?;
        let released = self
            .pushes
            .map
            .lock()
            .entry(env.pipe)
            .or_insert_with(PipeRecv::new)
            .accept(env.key, env.from, push, bytes);
        for m in released {
            let msg = (!m.end).then(|| fg_protocol::Msg {
                batch: m.batch,
                kind: m.kind,
                fragment: m.fragment,
            });
            // If a lease expecting this producer generation is here (or about to arrive), wait
            // briefly while its runtime wires.
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut due = pn
                .runtime
                .pushed(&m.job, m.generation, &m.edge, from, msg.clone())
                .await;
            while matches!(due, Err(Error::NotFound(_)))
                && self.jobs.expects_generation(&m.job, m.generation)
                && !*j.cancelled.borrow()
                && Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
                due = pn
                    .runtime
                    .pushed(&m.job, m.generation, &m.edge, from, msg.clone())
                    .await;
            }
            let due = due.or_else(|e| matches!(e, Error::NotFound(_)).then_some(true).ok_or(e))?;
            let key = self
                .pushes
                .map
                .lock()
                .get(&env.pipe)
                .map_or(0, PipeRecv::released);
            if m.end {
                self.pushes.map.lock().remove(&env.pipe);
                self.pushes.queues.lock().remove(&env.pipe);
            }
            if due {
                peer.send_message(Message::Ack {
                    pipe: env.pipe,
                    key,
                })
                .await?;
                *unacked = None;
            } else if key > 0 {
                *unacked = Some(key);
            }
        }
        Ok(())
    }

    /// A blob range from this node's disk cache only, from projects the peer serves.
    async fn serve_blob(
        &self,
        seq: u64,
        hash: &Key,
        offset: u64,
        len: Option<u64>,
        serves: &str,
    ) -> Result<Frame> {
        let projects: Vec<Arc<ProjectNode>> =
            self.projects.lock().await.values().cloned().collect();
        for p in projects
            .iter()
            .filter(|p| serves == "*" || org_of(&p.name) == serves)
        {
            if let Ok(path) = p.blobs.path(hash).await {
                return Ok(blob_frame(
                    seq,
                    *hash,
                    offset,
                    read_range(&path, offset, len).await?,
                ));
            }
            if let Ok(Some(bytes)) = p.blobs.read_known_range(hash, offset, len).await {
                return Ok(blob_frame(seq, *hash, offset, bytes));
            }
        }
        Err(Error::NotFound(format!("blob {hash} is not cached here")))
    }

    /// A client's data connection; its Hello's token is the coordinator's one-time ticket.
    async fn client_connection(self: Arc<Self>, incoming: Incoming) {
        let Message::Hello { token, .. } = incoming.hello() else {
            return;
        };
        let Some(token) = token.clone().filter(|t| !t.is_empty()) else {
            return incoming
                .refuse(Error::PermissionDenied("no data ticket".into()))
                .await;
        };
        let checked = async {
            let (v, _) = self
                .link
                .call("check_ticket", json!({"ticket": token}), None)
                .await?;
            let scope: fg_store::system::Scope =
                serde_json::from_value(v["scope"].clone()).unwrap_or_default();
            let (project, store) = (
                v["project"].as_str().unwrap_or_default(),
                v["store"].as_str().unwrap_or_default(),
            );
            let pn = self
                .project(
                    project,
                    store,
                    serde_json::from_value(v["credentials"].clone()).unwrap_or_default(),
                )
                .await?;
            Ok::<_, Error>((project.to_string(), pn, scope))
        };
        let (project, pn, scope) = match checked.await {
            Ok(x) => x,
            Err(e) => return incoming.refuse(e).await,
        };
        let sid = self.sessions.reserve(incoming.remote().cert.clone());
        let Ok((conn, h)) = incoming.with_session(sid.clone()).accept().await else {
            self.sessions.cancel(&sid);
            return;
        };
        let (peer, mut rx) = Peer::start(vec![conn], h);
        self.sessions.open_id(sid, &peer);
        let (mut handles, mut queries, mut uploads) = (Vec::new(), HashMap::new(), HashMap::new());
        while let Some(frame) = rx.recv().await {
            let (peer, pn, project) = (peer.clone(), pn.clone(), project.clone());
            let seq = frame.message.request_seq().unwrap_or(0);
            match &frame.message {
                Message::Request { method, .. } if Self::is_actor_request(method) => {
                    handles.extend(self.client_actor_request(&peer, &project, &frame).await);
                }
                // The client dropped the query's reader.
                Message::SqlRows { seq, end: true, .. } => queries
                    .remove(seq)
                    .into_iter()
                    .for_each(|q: tokio::task::AbortHandle| q.abort()),
                // One upload's chunks in order on this connection; the last answered after the commit.
                Message::Request {
                    method,
                    args,
                    env: Some(env),
                    ..
                } if method == "upload" => {
                    let c = match parse_args::<UploadChunk>(args) {
                        Ok(c) => c,
                        Err(e) => {
                            let _ = peer.reply::<Value>(seq, Err(e)).await;
                            continue;
                        }
                    };
                    let bytes = frame
                        .body
                        .clone()
                        .map(Body::from_batch)
                        .transpose()
                        .ok()
                        .flatten();
                    let bytes = bytes
                        .and_then(|b| b.get(BodyIdx(0)).ok().map(Bytes::copy_from_slice))
                        .unwrap_or_default();
                    let is_end = c.end;
                    let up: &mut std::result::Result<UploadIn, String> = uploads
                        .entry(env.pipe)
                        .or_insert_with(|| Ok(UploadIn::new(pn.store.cache.dir("spill"))));
                    match up {
                        Ok(u) => match u.accept(seq, *env, c, bytes, &pn.blobs).await {
                            Ok((ack_key, end_seq)) => {
                                if ack_key > 0 {
                                    let _ = peer
                                        .send_message(Message::Ack {
                                            pipe: env.pipe,
                                            key: ack_key,
                                        })
                                        .await;
                                }
                                if let Some(end_seq) = end_seq {
                                    let Ok(u) = uploads.remove(&env.pipe).expect("inserted above")
                                    else {
                                        unreachable!("checked Ok above");
                                    };
                                    let r = u.end(&pn.blobs, &pn.link).await;
                                    let _ = peer.reply(end_seq, r.map(|()| Value::Null)).await;
                                }
                            }
                            Err(fail) => {
                                if fail.ack_key > 0 {
                                    let _ = peer
                                        .send_message(Message::Ack {
                                            pipe: env.pipe,
                                            key: fail.ack_key,
                                        })
                                        .await;
                                }
                                let msg = fail.error.to_string();
                                let _ = peer.reply::<Value>(fail.seq, Err(fail.error)).await;
                                if let Some(end_seq) = fail.end_seq {
                                    if end_seq != fail.seq {
                                        let _ = peer
                                            .reply::<Value>(end_seq, Err(Error::Protocol(msg)))
                                            .await;
                                    }
                                    uploads.remove(&env.pipe);
                                } else {
                                    *up = Err(msg);
                                }
                            }
                        },
                        Err(msg) => {
                            let _ = peer
                                .reply::<Value>(seq, Err(Error::Protocol(msg.clone())))
                                .await;
                            if is_end {
                                uploads.remove(&env.pipe);
                            }
                        }
                    }
                }
                Message::Request { method, args, .. } if method == "sql" => {
                    let args = parse_args::<Value>(args).unwrap_or_default();
                    let task =
                        tokio::spawn(
                            async move { client_sql(&peer, &pn, seq, &args, scope).await },
                        );
                    queries.insert(seq, task.abort_handle());
                }
                _ => drop(tokio::spawn(async move {
                    if let Err(e) = client_request(&peer, &pn, &project, frame).await {
                        let _ = peer.reply::<Value>(seq, Err(e)).await;
                    }
                })),
            }
        }
        queries.values().for_each(|q| q.abort());
        self.detach_all(&project, handles).await;
    }

    /// A kept mutual-TLS connection to node `node` at `addr`, for edges and blob fetches.
    pub(crate) async fn peer(self: &Arc<Self>, node: &str, addr: &str) -> Result<Arc<Peer>> {
        self.dial_peer(node, addr).await
    }

    async fn dial_peer(&self, node: &str, addr: &str) -> Result<Arc<Peer>> {
        let mut peers = self.peers.lock().await;
        if let Some(p) = peers.get(node).filter(|p| !p.is_closed()) {
            return Ok(p.clone());
        }
        let tls =
            fg_protocol::transport::tls::client_config(&self.opts.ca_pem, Some(&self.identity))?;
        let h = hello(
            &self.opts,
            self.link.process_start,
            self.listen.get().cloned(),
            None,
            vec![],
            vec![],
        );
        let parsed = Address::parse(addr)?;
        let (conn, theirs) = dial(&parsed, h.clone(), Some(tls.clone())).await?;
        let (peer, rx) = Peer::start(vec![conn], theirs.clone());
        if let Message::Hello {
            session: Some(sid), ..
        } = &theirs
        {
            crate::host::spawn_session_conns(
                &peer,
                parsed,
                tls,
                h,
                sid.clone(),
                fg_protocol::PATH_CONNS - 1,
                8,
            );
        }
        spawn_peer_reader(peer.clone(), rx, self.remote_feeds.clone());
        peers.insert(node.to_string(), peer.clone());
        Ok(peer)
    }

    fn cleanup_remote_job(self: &Arc<Self>, job_id: &str) {
        if self.remote_calls.lock().values().any(|(j, _)| j == job_id) {
            return;
        }
        if self.jobs.get(job_id).is_some_and(|j| j.remote)
            && let Some(j) = self.jobs.remove(job_id)
        {
            self.clone()
                .reap_later(j.project.clone(), self.idle_after(&j.graph));
        }
    }

    async fn remote_stream_request(
        self: &Arc<Self>,
        peer: &Arc<Peer>,
        method: &str,
        args: &serde_json::value::RawValue,
        body: Option<RecordBatch>,
        serves: &str,
        peer_calls: &Mutex<Vec<u64>>,
    ) -> Result<(Value, Option<RecordBatch>)> {
        use crate::execution::{StreamFeed, StreamRequest, StreamStart, WorkerPool};
        let args: Value = parse_args(args)?;
        match method {
            "remote_stream_start" => {
                let project = args["project"].as_str().unwrap_or_default();
                if serves != "*" && org_of(project) != serves {
                    return Err(Error::PermissionDenied(format!(
                        "this peer does not serve project {project}"
                    )));
                }
                let pn = match self.opened(project).await {
                    Some(pn) => pn,
                    None => {
                        let (v, _) = self
                            .link
                            .call("project_store", json!({"project": project}), None)
                            .await?;
                        let store = v["store"]
                            .as_str()
                            .ok_or_else(|| Error::NotFound(format!("project {project}")))?;
                        let credentials =
                            serde_json::from_value(v["credentials"].clone()).unwrap_or_default();
                        self.project(project, store, credentials).await?
                    }
                };
                let job_id = args["job_id"].as_str().unwrap_or_default();
                if self.jobs.get(job_id).is_none()
                    && !args["plan"].is_null()
                    && !args["graph"].is_null()
                    && !args["lease"].is_null()
                {
                    let plan: fg_protocol::JobPlan =
                        serde_json::from_value(args["plan"].clone()).map_err(Error::protocol)?;
                    let graph: fg_protocol::GraphSpec =
                        serde_json::from_value(args["graph"].clone()).map_err(Error::protocol)?;
                    let lease: fg_protocol::LeaseSpec =
                        serde_json::from_value(args["lease"].clone()).map_err(Error::protocol)?;
                    let secrets: std::collections::BTreeMap<String, Option<String>> =
                        serde_json::from_value(args["secrets"].clone()).unwrap_or_default();
                    let (job, inserted) = self.jobs.register_remote(
                        project,
                        Arc::new(plan),
                        Arc::new(lease),
                        Arc::new(graph),
                        secrets,
                        self.opts.policy.as_ref(),
                        &self.id,
                    )?;
                    if inserted && let Err(e) = self.start_share(&pn, &job).await {
                        self.cleanup_remote_job(job_id);
                        return Err(e);
                    }
                }
                let feed_id = args["feed_id"].as_u64().unwrap_or(0);
                let starts: Vec<StreamStart> = args["starts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| {
                        Some(StreamStart {
                            param: v["param"].as_str()?.to_string(),
                            pass: v["pass"].as_u64()?,
                            offset: v["offset"].as_u64()?,
                        })
                    })
                    .collect();
                let mut row = None;
                let mut values = None;
                let mut resume = None;
                if let Some(b) = body {
                    for (name, slot) in [
                        ("row", &mut row),
                        ("values", &mut values),
                        ("resume", &mut resume),
                    ] {
                        if let Some(c) = b.column_by_name(name)
                            && let Some(st) = c.as_any().downcast_ref::<arrow::array::StructArray>()
                        {
                            *slot = Some(RecordBatch::from(st));
                        }
                    }
                }
                let feed: Arc<dyn StreamFeed> = Arc::new(ProxyStreamFeed {
                    peer: peer.clone(),
                    call: feed_id,
                });
                let req = StreamRequest {
                    job_id: job_id.to_string(),
                    node: args["node"].as_str().unwrap_or_default().to_string(),
                    op: args["op"].as_str().unwrap_or_default().to_string(),
                    call_id: args["call_id"].as_str().unwrap_or_default().to_string(),
                    seed: args["seed"].as_u64().unwrap_or(0),
                    row,
                    values,
                    resume,
                    starts,
                    rank: args["rank"].as_u64().unwrap_or(0) as u32,
                    ranks: args["ranks"].as_u64().unwrap_or(1) as u32,
                    partition: args["partition"].as_u64().unwrap_or(0) as u32,
                    feed,
                };
                let call = match pn.pool.start_stream(req).await {
                    Ok(c) => c,
                    Err(e) => {
                        self.cleanup_remote_job(job_id);
                        return Err(e);
                    }
                };
                let id = crate::host::random_u64();
                self.remote_calls.lock().insert(
                    id,
                    (job_id.to_string(), Arc::new(tokio::sync::Mutex::new(call))),
                );
                peer_calls.lock().push(id);
                Ok((json!({"id": id}), None))
            }
            "remote_stream_next" => {
                let id = args["id"].as_u64().unwrap_or(0);
                let call = self
                    .remote_calls
                    .lock()
                    .get(&id)
                    .map(|(_, c)| c.clone())
                    .ok_or_else(|| Error::NotFound(format!("remote stream {id}")))?;
                let next = call.lock().await.next().await?;
                match next {
                    None => Ok((json!({"done": true}), None)),
                    Some(sc) => {
                        let errors: Vec<fg_protocol::WireError> = sc
                            .chunk
                            .errors
                            .into_iter()
                            .map(|e| fg_protocol::WireError {
                                row: e.row,
                                attempt: e.attempt,
                                error_type: e.error_type,
                                message: e.message,
                                traceback: e.traceback,
                                out_of_memory: e.out_of_memory,
                                ids: None,
                            })
                            .collect();
                        let logs: Vec<Value> = sc
                            .chunk
                            .logs
                            .into_iter()
                            .map(|l| json!({"stream": l.stream, "line": l.line}))
                            .collect();
                        Ok((
                            json!({
                                "done": false,
                                "errors": errors,
                                "logs": logs,
                                "worker": sc.chunk.worker,
                                "gpu_seconds": sc.chunk.gpu_seconds,
                                "positions": sc.positions,
                            }),
                            Some(sc.chunk.rows),
                        ))
                    }
                }
            }
            "remote_stream_result" => {
                let id = args["id"].as_u64().unwrap_or(0);
                let call = self.remote_calls.lock().get(&id).map(|(_, c)| c.clone());
                let res = match call {
                    Some(c) => c.lock().await.result().await?,
                    None => None,
                };
                Ok((Value::Null, res))
            }
            "remote_stream_close" => {
                let id = args["id"].as_u64().unwrap_or(0);
                peer_calls.lock().retain(|x| *x != id);
                let removed = self.remote_calls.lock().remove(&id);
                if let Some((job_id, c)) = removed {
                    c.lock().await.close().await;
                    self.cleanup_remote_job(&job_id);
                }
                Ok((Value::Null, None))
            }
            "remote_stream_abort" => {
                let id = args["id"].as_u64().unwrap_or(0);
                peer_calls.lock().retain(|x| *x != id);
                let removed = self.remote_calls.lock().remove(&id);
                if let Some((job_id, c)) = removed {
                    c.lock().await.abort().await;
                    self.cleanup_remote_job(&job_id);
                }
                Ok((Value::Null, None))
            }
            other => Err(Error::Protocol(format!("unknown remote stream call {other:?}"))),
        }
    }

    async fn remote_batch_request(
        self: &Arc<Self>,
        args: &serde_json::value::RawValue,
        body: Option<RecordBatch>,
        serves: &str,
    ) -> Result<(Value, Option<RecordBatch>)> {
        let args: Value = parse_args(args)?;
        let project = args["project"].as_str().unwrap_or_default();
        if serves != "*" && org_of(project) != serves {
            return Err(Error::PermissionDenied(format!(
                "this peer does not serve project {project}"
            )));
        }
        let pn = match self.opened(project).await {
            Some(pn) => pn,
            None => {
                let (v, _) = self
                    .link
                    .call("project_store", json!({"project": project}), None)
                    .await?;
                let store = v["store"]
                    .as_str()
                    .ok_or_else(|| Error::NotFound(format!("project {project}")))?;
                let credentials =
                    serde_json::from_value(v["credentials"].clone()).unwrap_or_default();
                self.project(project, store, credentials).await?
            }
        };
        let job_id = args["job_id"].as_str().unwrap_or_default();
        let job = match self.jobs.get(job_id) {
            Some(j) => j,
            None => {
                let plan: fg_protocol::JobPlan =
                    serde_json::from_value(args["plan"].clone()).map_err(Error::protocol)?;
                let graph: fg_protocol::GraphSpec =
                    serde_json::from_value(args["graph"].clone()).map_err(Error::protocol)?;
                let lease: fg_protocol::LeaseSpec =
                    serde_json::from_value(args["lease"].clone()).map_err(Error::protocol)?;
                let secrets: std::collections::BTreeMap<String, Option<String>> =
                    serde_json::from_value(args["secrets"].clone()).unwrap_or_default();
                let (job, inserted) = self.jobs.register_remote(
                    project,
                    Arc::new(plan),
                    Arc::new(lease),
                    Arc::new(graph),
                    secrets,
                    self.opts.policy.as_ref(),
                    &self.id,
                )?;
                if inserted && let Err(e) = self.start_share(&pn, &job).await {
                    self.cleanup_remote_job(job_id);
                    return Err(e);
                }
                job
            }
        };
        pn.pool.handle_remote_batch(&job, &args, body).await
    }
}

fn spawn_peer_reader(
    peer: Arc<Peer>,
    mut rx: mpsc::Receiver<Frame>,
    feeds: Arc<Mutex<HashMap<u64, Arc<dyn crate::execution::StreamFeed>>>>,
) {
    tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if let Message::Read {
                seq,
                call,
                param,
                pass,
                from,
                ..
            } = frame.message
            {
                let feed = feeds.lock().get(&call).cloned();
                let p = peer.clone();
                tokio::spawn(async move {
                    let reply = match feed {
                        Some(f) => match f.read(&param, pass, from).await {
                            Ok(rows) => Frame {
                                message: Message::Rows {
                                    seq,
                                    call,
                                    param,
                                    end: rows.is_none(),
                                },
                                body: rows,
                            },
                            Err(e) => Frame::new(Message::error(seq, &e)),
                        },
                        None => Frame::new(Message::error(
                            seq,
                            &Error::NotFound(format!("remote stream feed {call}")),
                        )),
                    };
                    let _ = p.send(reply, Lane::Path, None).await;
                });
            }
        }
    });
}

struct ProxyStreamFeed {
    peer: Arc<Peer>,
    call: u64,
}

impl crate::execution::StreamFeed for ProxyStreamFeed {
    fn read(
        &self,
        param: &str,
        pass: u64,
        offset: u64,
    ) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        let param = param.to_string();
        async move {
            let reply = self
                .peer
                .request(Frame::new(Message::Read {
                    seq: self.peer.seq(),
                    call: self.call,
                    param,
                    pass,
                    from: offset,
                    max_rows: 256,
                }))
                .await?;
            if let Some(e) = reply.message.as_error() {
                return Err(e);
            }
            let Message::Rows { end, .. } = reply.message else {
                return Err(Error::Protocol(format!(
                    "expected Rows, got {}",
                    reply.message.name()
                )));
            };
            Ok(if end { None } else { reply.body })
        }
        .boxed()
    }
}

impl Dial for NodeHost {
    fn dial<'a>(&'a self, node: &'a str, addr: &'a str) -> BoxFuture<'a, Result<Arc<Peer>>> {
        self.dial_peer(node, addr).boxed()
    }
}

impl NodeHost {
    pub(crate) fn is_actor_request(method: &str) -> bool {
        method.starts_with("actor_")
    }

    /// The actor's sender: running here, or waited for up to `STARTING` while its job starts.
    async fn actor(&self, project: &str, name: &str) -> Result<mpsc::Sender<ActorMsg>> {
        let starting = || {
            self.jobs
                .all()
                .iter()
                .any(|j| j.project == project && j.graph.actor() == Some(name))
        };
        let until = Instant::now() + STARTING;
        let pn = loop {
            match self.opened(project).await {
                Some(pn) => break pn,
                None if starting() && Instant::now() < until => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                None => return Err(gone(name)),
            }
        };
        match pn.actors.get(name) {
            Some((_, tx)) => Ok(tx),
            None if starting() => pn
                .actors
                .wait(name, None, STARTING)
                .await
                .ok_or_else(|| gone(name)),
            None => Err(gone(name)),
        }
    }

    /// An actor request handed to its actor in arrival order; resolves to the reply.
    async fn actor_request(&self, project: &str, frame: &Frame) -> Answer {
        let Message::Request { method, args, .. } = &frame.message else {
            return Box::pin(async { Err(Error::Protocol("not a request".into())) });
        };
        let args: Value = parse_args(args).unwrap_or_default();
        let s = |k: &str| args[k].as_str().unwrap_or_default().to_string();
        let (name, handle) = (s("name"), s("handle"));
        let tx = match self.actor(project, &name).await {
            Ok(tx) => tx,
            Err(e) => return Box::pin(async { Err(e) }),
        };
        match method.as_str() {
            "actor_call" => {
                let (reply, rx) = oneshot::channel();
                let hash = args["hash"].as_str().and_then(Key::from_hex);
                let (Some(hash), Some(batch)) = (hash, frame.body.clone()) else {
                    return Box::pin(async { Err(Error::Protocol("a bad actor call".into())) });
                };
                let batch = match unwrap_actor_args(batch) {
                    Ok(b) => b,
                    Err(e) => return Box::pin(async { Err(e) }),
                };
                let (client, index, method) = (
                    s("client"),
                    args["index"].as_u64().unwrap_or(0),
                    s("method"),
                );
                let sent = tx
                    .send(ActorMsg::Call(ActorCall {
                        handle,
                        client,
                        index,
                        method,
                        args: batch,
                        hash,
                        reply,
                    }))
                    .await;
                Box::pin(async move {
                    sent.map_err(|_| gone(&name))?;
                    Ok(reply_to_wire(&rx.await.map_err(|_| gone(&name))??))
                })
            }
            "actor_stop" => {
                let (reply, rx) = oneshot::channel();
                let _ = tx.send(ActorMsg::Stop { handle, reply }).await;
                Box::pin(async move { rx.await.unwrap_or(Ok(())).map(|()| (Value::Null, None)) })
            }
            "actor_flush" => {
                let (reply, rx) = oneshot::channel();
                let _ = tx.send(ActorMsg::Flush { reply }).await;
                Box::pin(async move { Ok((json!(rx.await.map_err(|_| gone(&name))??), None)) })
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

    /// Hands one actor request on before the next frame is read; returns a call's (actor, handle).
    async fn client_actor_request(
        &self,
        peer: &Arc<Peer>,
        project: &str,
        frame: &Frame,
    ) -> Option<(String, String)> {
        let Message::Request {
            seq, method, args, ..
        } = &frame.message
        else {
            return None;
        };
        let a: Value = parse_args(args).unwrap_or_default();
        let driver = (method == "actor_call").then(|| {
            Some((
                a["name"].as_str()?.to_string(),
                a["handle"].as_str()?.to_string(),
            ))
        });
        let (seq, answer, peer) = (*seq, self.actor_request(project, frame).await, peer.clone());
        tokio::spawn(async move { peer.reply_frame(seq, answer.await).await });
        driver.flatten()
    }

    async fn detach_all(&self, project: &str, handles: Vec<(String, String)>) {
        let Some(pn) = self.opened(project).await else {
            return;
        };
        for (name, handle) in handles {
            if let Some((_, tx)) = pn.actors.get(&name) {
                let _ = tx.send(ActorMsg::Detach { handle }).await;
            }
        }
    }
}

/// Unwraps an actor call's `Body`-wrapped Arrow IPC payload (`"b": LargeBinary`, as sent by the
/// cluster client) into its decoded `RecordBatch`, or returns a direct `RecordBatch` unchanged.
fn unwrap_actor_args(batch: RecordBatch) -> Result<RecordBatch> {
    if batch.num_columns() == 1
        && batch.schema().field(0).name() == "b"
        && matches!(
            batch.schema().field(0).data_type(),
            arrow::datatypes::DataType::LargeBinary
        )
        && batch.num_rows() == 1
    {
        let body = Body::from_batch(batch)?;
        let bytes = body.get(BodyIdx(0))?;
        return fg_protocol::ipc_decode(arrow::buffer::Buffer::from_slice_ref(bytes));
    }
    Ok(batch)
}

pub(crate) struct PeerBlobs {
    pub(crate) node: std::sync::Weak<NodeHost>,
    pub(crate) job: String,
}

impl fg_store::blobs::BlobPeer for PeerBlobs {
    fn fetch<'a>(
        &'a self,
        peer: &'a str,
        range: &'a fg_store::blobs::BlobRange,
    ) -> BoxFuture<'a, Result<Bytes>> {
        async move {
            let host = self.node.upgrade().ok_or(Error::Cancelled)?;
            let addr = if peer.contains("://") {
                peer.to_string()
            } else {
                host.jobs
                    .all()
                    .into_iter()
                    .find_map(|j| {
                        let slot = j.lease.lock();
                        let (spec, _) = slot.as_ref()?;
                        spec.routes
                            .iter()
                            .find(|r| r.node == peer && !r.address.is_empty())
                            .map(|r| r.address.clone())
                    })
                    .unwrap_or_else(|| peer.to_string())
            };
            let p = host.peer(peer, &addr).await?;
            let (hash, offset, len, loc) = (
                range.hash,
                range.offset,
                (range.len > 0).then_some(range.len),
                range.loc.clone(),
            );
            let reply = p
                .request(Frame::new(Message::Fetch {
                    seq: p.seq(),
                    hash,
                    offset,
                    len,
                    loc,
                }))
                .await?;
            if let Some(e) = reply.message.as_error() {
                return Err(e);
            }
            let batch = reply
                .body
                .ok_or_else(|| Error::Protocol("Blob without a body".into()))?;
            if batch.num_columns() == 0 || batch.num_rows() == 0 {
                return Err(Error::Protocol("Blob reply body has no bytes".into()));
            }
            let bytes = batch
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .map(|a| Bytes::copy_from_slice(a.value(0)))
                .ok_or_else(|| Error::Protocol("Blob reply body is not LargeBinary".into()))?;
            if range.offset == 0 {
                tracing::info!(
                    hash = %range.hash,
                    peer = %peer,
                    "blob from the peer that announced it"
                );
            }
            Ok(bytes)
        }
        .boxed()
    }
}

/// Single-flight background refresh of `blobs.lance` head so rapid commits never spawn
/// overlapping manifest/index opens.
pub(crate) fn schedule_blobs_head(pn: &Arc<ProjectNode>) {
    use std::sync::atomic::Ordering;
    pn.blobs_refresh_dirty.store(true, Ordering::Release);
    if pn
        .blobs_refreshing
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let pn = Arc::clone(pn);
    tokio::spawn(async move {
        struct Reset<'a>(&'a ProjectNode);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.blobs_refreshing.store(false, Ordering::Release);
            }
        }
        let _reset = Reset(&pn);
        loop {
            pn.blobs_refresh_dirty.store(false, Ordering::Release);
            ensure_blobs_head(&pn).await;
            if !pn.blobs_refresh_dirty.load(Ordering::Acquire) {
                break;
            }
        }
    });
}

pub(crate) async fn ensure_blobs_head(pn: &ProjectNode) {
    let Ok((head, body)) = ControlPlane::head(&*pn.link, "blobs.lance", None).await else {
        return;
    };
    if head.version == 0
        || head.version <= pn.blobs_version.load(std::sync::atomic::Ordering::Acquire)
    {
        return;
    }
    let opened = match pn.tables.open("blobs.lance", &head, &body).await {
        Ok(ds) => {
            use lance::index::DatasetIndexExt;
            let indexed: std::collections::HashSet<u64> = ds
                .load_indices()
                .await
                .unwrap_or_default()
                .iter()
                .filter(|m| m.name == "hash_idx")
                .flat_map(|m| m.fragment_bitmap.iter().flat_map(|b| b.iter().map(u64::from)))
                .collect();
            let unindexed = ds
                .get_fragments()
                .into_iter()
                .map(|f| f.id() as u64)
                .filter(|id| !indexed.contains(id))
                .collect();
            Some((ds, unindexed))
        }
        Err(_) => None,
    };
    let (ds, unindexed) = match opened {
        Some((ds, u)) => (Some(ds), u),
        None => (None, vec![]),
    };
    let ch = fg_protocol::CacheHead {
        version: head.version,
        manifest_size: head.manifest_size,
        unindexed,
        tail: vec![],
        manifest: None,
    };
    let ok = match ds {
        Some(ds) => pn.blobs.set_head_with_dataset(&ch, ds).is_ok(),
        None => pn.blobs.set_head(&ch, &Body::empty()).is_ok(),
    };
    if ok {
        pn.blobs_version
            .fetch_max(head.version, std::sync::atomic::Ordering::Release);
    }
}

async fn client_request(
    peer: &Arc<Peer>,
    pn: &ProjectNode,
    project: &str,
    frame: Frame,
) -> Result<()> {
    if let Message::Fetch {
        seq,
        hash,
        offset,
        len,
        ..
    } = frame.message
    {
        let path = match pn.blobs.path(&hash).await {
            Ok(p) => p,
            Err(_) => {
                ensure_blobs_head(pn).await;
                if pn.blobs.known(&[hash]).await?.first() != Some(&true) {
                    return Err(Error::PermissionDenied(format!(
                        "blob {hash} is not in project {project:?}"
                    )));
                }
                crate::processes::blob_path(&pn.blobs, &pn.store, &[], &hash).await?
            }
        };
        let bytes = read_range(&path, offset, len).await?;
        return peer
            .send(blob_frame(seq, hash, offset, bytes), Lane::Bulk, None)
            .await;
    }
    let Message::Request {
        seq, method, args, ..
    } = frame.message
    else {
        return Err(Error::Protocol("not a request".into()));
    };
    let args: Value = parse_args(&args)?;
    fn list<T: serde::de::DeserializeOwned>(args: &Value, k: &str) -> Result<T> {
        serde_json::from_value(args[k].clone()).map_err(Error::protocol)
    }
    let v = match method.as_str() {
        "sizes" => {
            pn.tables
                .sizes(&list::<Vec<String>>(&args, "tables")?)
                .await?
        }
        "storage" => pn.tables.storage().await?,
        "sample" => {
            pn.tables
                .sample(
                    args["table"].as_str().unwrap_or_default(),
                    list(&args, "columns")?,
                )
                .await?
        }
        "has_blobs" => {
            let hashes: Vec<Key> = list(&args, "hashes")?;
            ensure_blobs_head(pn).await;
            json!(pn.blobs.known(&hashes).await?)
        }
        other => {
            return Err(Error::Protocol(format!(
                "a node runtime serves no client call {other:?}"
            )));
        }
    };
    peer.reply(seq, Ok(v)).await
}

#[derive(Debug)]
pub(crate) struct UploadAcceptErr {
    pub(crate) seq: u64,
    pub(crate) ack_key: u64,
    pub(crate) end_seq: Option<u64>,
    pub(crate) error: Error,
}

pub(crate) struct UploadIn {
    recv: PipeRecv<(u64, u64, UploadChunk, Bytes)>,
    end_seq: Option<u64>,
    last_ok_key: u64,
    files: VecDeque<UploadFile>,
    small: Vec<(Key, Bytes)>,
    small_bytes: u64,
    rows: Vec<RecordBatch>,
    hashes: Vec<Key>,
    current: Option<FileIn>,
    spill: PathBuf,
}

struct FileIn {
    hash: Option<Key>,
    left: u64,
    file: tokio::fs::File,
    path: PathBuf,
}

impl Drop for FileIn {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn changed(sent: Option<Key>, key: Key) -> Result<()> {
    match sent {
        Some(h) if h != key => Err(Error::Protocol(format!(
            "file changed while it was sent: {key}"
        ))),
        _ => Ok(()),
    }
}

impl UploadIn {
    pub(crate) fn new(spill: PathBuf) -> Self {
        UploadIn {
            recv: PipeRecv::new(),
            end_seq: None,
            last_ok_key: 0,
            files: VecDeque::new(),
            small: vec![],
            small_bytes: 0,
            rows: vec![],
            hashes: vec![],
            current: None,
            spill,
        }
    }

    pub(crate) async fn accept(
        &mut self,
        seq: u64,
        env: Env,
        chunk: UploadChunk,
        bytes: Bytes,
        blobs: &fg_store::Blobs,
    ) -> std::result::Result<(u64, Option<u64>), UploadAcceptErr> {
        if chunk.end && self.end_seq.is_none() {
            self.end_seq = Some(seq);
        }
        let len = bytes.len() as u64;
        let released = self
            .recv
            .accept(env.key, env.from, (seq, env.key, chunk, bytes), len);
        let mut end_seq = None;
        for (c_seq, c_key, c, b) in released {
            self.files.extend(c.files);
            if let Err(error) = self.chunk(blobs, b).await {
                return Err(UploadAcceptErr {
                    seq: c_seq,
                    ack_key: self.last_ok_key,
                    end_seq: self.end_seq,
                    error,
                });
            }
            self.last_ok_key = c_key;
            if c.end {
                end_seq = Some(c_seq);
            }
        }
        Ok((self.recv.released(), end_seq))
    }

    /// A small file whole in this chunk joins the pack; any other goes to a spill file, then `put_file`.
    async fn chunk(&mut self, blobs: &fg_store::Blobs, mut rest: Bytes) -> Result<()> {
        loop {
            if let Some(f) = &mut self.current {
                let n = (f.left as usize).min(rest.len());
                f.file.write_all(&rest.split_to(n)).await?;
                f.left -= n as u64;
                if f.left > 0 {
                    return Ok(());
                }
                let mut f = self.current.take().expect("checked above");
                f.file.flush().await?;
                let put = blobs.put_file(&f.path).await;
                let expected = f.hash;
                drop(f);
                let (key, _, rows) = put?;
                changed(expected, key)?;
                blobs.keep(&[key]);
                self.hashes.push(key);
                if rows.num_rows() > 0 {
                    self.rows.push(rows);
                }
                continue;
            }
            let Some(f) = self.files.pop_front() else {
                return Ok(());
            };
            if f.len <= SMALL_FILE && f.len as usize <= rest.len() {
                let data = rest.split_to(f.len as usize);
                let key = Key::of(&data);
                changed(f.hash, key)?;
                let _ = blobs.cache(&key, &data).await;
                blobs.keep(&[key]);
                self.hashes.push(key);
                if self.small_bytes + f.len > fg_store::blobs::SMALL_PACK {
                    self.pack(blobs).await?;
                }
                self.small_bytes += f.len;
                self.small.push((key, data));
                continue;
            }
            tokio::fs::create_dir_all(&self.spill).await?;
            let path = self
                .spill
                .join(format!("upload-{}", fg_core::new_store_id()));
            self.current = Some(FileIn {
                hash: f.hash,
                left: f.len,
                file: tokio::fs::File::create(&path).await?,
                path,
            });
        }
    }

    async fn pack(&mut self, blobs: &fg_store::Blobs) -> Result<()> {
        let small = std::mem::take(&mut self.small);
        self.small_bytes = 0;
        let hashes = FixedSizeBinaryArray::try_from_iter(small.iter().map(|(k, _)| k.0))
            .map_err(Error::storage)?;
        let values = LargeBinaryArray::from_iter_values(small.iter().map(|(_, b)| b.as_ref()));
        self.rows.push(blobs.put_pack(&hashes, &values).await?.1);
        Ok(())
    }

    pub(crate) async fn finish_rows(
        mut self,
        blobs: &fg_store::Blobs,
    ) -> Result<(Vec<Key>, Option<RecordBatch>)> {
        if !self.small.is_empty() {
            self.pack(blobs).await?;
        }
        let rows = match self.rows.first() {
            None => None,
            Some(first) => Some(
                arrow::compute::concat_batches(&first.schema(), &self.rows)
                    .map_err(Error::storage)?,
            ),
        };
        Ok((self.hashes, rows))
    }

    // plan gap: `blob_rows(pack, rows)` names one pack, an upload makes several: one request, `pack` null.
    async fn end(self, blobs: &fg_store::Blobs, link: &CoordLink) -> Result<()> {
        let (_, Some(rows)) = self.finish_rows(blobs).await? else {
            return Ok(());
        };
        blobs.learn(&rows);
        let mut body = Body::builder();
        let idx = body.push(fg_protocol::ipc_bytes(&rows)?);
        let args = json!({"project": link.project(), "pack": null, "rows": idx});
        link.node_link()
            .call("blob_rows", args, Some(body.finish()))
            .await
            .map(drop)
    }
}

async fn client_sql(
    peer: &Arc<Peer>,
    pn: &ProjectNode,
    seq: u64,
    args: &Value,
    scope: fg_store::system::Scope,
) -> Result<()> {
    let params = match args
        .get("sql_params")
        .filter(|v| !v.is_null())
        .and_then(|v| serde_json::from_value::<Params>(v.clone()).ok())
    {
        Some(p) => p,
        None => match &args["params"] {
            Value::Object(o) => Params::Named(o.clone().into_iter().collect()),
            v => Params::Positional(v.as_array().cloned().unwrap_or_default()),
        },
    };
    let access = match scope {
        fg_store::system::Scope::Cluster => fg_store::auth::registry::Access::Token {
            id: String::new(),
            grant: fg_store::auth::registry::Grant::Owner,
        },
        fg_store::system::Scope::Org => fg_store::auth::registry::Access::Token {
            id: String::new(),
            grant: fg_store::auth::registry::Grant::Org {
                org: org_of(&pn.name).to_string(),
            },
        },
    };
    let mut sql_ctx = fg_store::sql::engine::SqlContext::with_access(access);
    let mut client_recipes: Vec<fg_store::catalog::records::RecipeRow> =
        serde_json::from_value(args["recipes"].clone()).unwrap_or_default();
    let client_kept: Vec<fg_store::catalog::records::KeptRow> =
        serde_json::from_value(args["kept"].clone()).unwrap_or_default();
    let client_views: Vec<fg_store::catalog::records::ViewRow> =
        serde_json::from_value(args["views"].clone()).unwrap_or_default();
    sql_ctx.kept_versions =
        serde_json::from_value(args["kept_versions"].clone()).unwrap_or_default();
    if let Some(map) = args["empty_tables"].as_object() {
        for (name, spec) in map {
            if let Some(hex) = spec["schema"].as_str() {
                let schema = match spec["op"].as_str() {
                    Some(op) => fg_store::tables::columns::declared_schema(op, hex),
                    None => fg_store::tables::columns::of_schema(name, hex),
                };
                if let Ok(schema) = schema {
                    sql_ctx.empty_tables.insert(name.clone(), Arc::new(schema));
                }
            } else if let Ok(raw) = serde_json::from_value::<Vec<u8>>(spec.clone())
                && let Ok(batch) = fg_protocol::ipc_decode(arrow::buffer::Buffer::from_vec(raw))
            {
                sql_ctx.empty_tables.insert(name.clone(), batch.schema());
            }
        }
    }
    sql_ctx.allowed_external_prefixes =
        serde_json::from_value(args["allowed_external_prefixes"].clone()).unwrap_or_default();
    let query = args["query"].as_str().unwrap_or_default();
    let needs_meta = match fg_store::sql::parse(query) {
        Ok(stmt) => {
            let refs = fg_store::sql::rewrite::referenced_tables(&stmt);
            !refs.is_empty() && refs.iter().any(|t| fg_store::system::system_table(t).is_none())
        }
        Err(_) => true,
    };
    if needs_meta {
        match pn
            .link
            .node_link()
            .call("sql_meta", json!({"project": pn.name}), None)
            .await
        {
            Ok((meta, _)) => {
                let mut recipes: Vec<fg_store::catalog::records::RecipeRow> =
                    serde_json::from_value(meta["recipes"].clone()).unwrap_or_default();
                let max_defined = recipes.iter().map(|r| r.defined).max().unwrap_or(0);
                for r in &mut client_recipes {
                    r.defined = r.defined.max(max_defined);
                }
                recipes.extend(client_recipes);
                sql_ctx.recipes = recipes;
                sql_ctx.recipes_complete = true;
                sql_ctx.kept = serde_json::from_value(meta["kept"].clone()).unwrap_or_default();
                sql_ctx.kept.extend(client_kept);
                sql_ctx.views = serde_json::from_value(meta["views"].clone()).unwrap_or_default();
                for v in client_views {
                    if let Some(slot) = sql_ctx.views.iter_mut().find(|x| x.name == v.name) {
                        *slot = v;
                    } else {
                        sql_ctx.views.push(v);
                    }
                }
                if let Ok(locs) = serde_json::from_value::<std::collections::BTreeMap<String, String>>(
                    meta["locations"].clone(),
                )
                    && !locs.is_empty()
                {
                    let pairs: Vec<(String, String)> = locs.into_iter().collect();
                    let _ = pn.tables.place_uris(&pairs).await;
                }
                if let Ok(empty) = serde_json::from_value::<Vec<String>>(meta["empty_tables"].clone())
                    && !empty.is_empty()
                {
                    let schema = Arc::new(arrow::datatypes::Schema::new(
                        fg_store::tables::columns::system_fields(),
                    ));
                    for name in empty {
                        sql_ctx
                            .empty_tables
                            .entry(name)
                            .or_insert_with(|| schema.clone());
                    }
                }
            }
            Err(e) => return peer.reply::<Value>(seq, Err(e)).await,
        }
    } else {
        sql_ctx.recipes = client_recipes;
        sql_ctx.recipes_complete = args["recipes_complete"]
            .as_bool()
            .unwrap_or(!sql_ctx.recipes.is_empty());
        sql_ctx.kept = client_kept;
        sql_ctx.views = client_views;
    }
    if let Some(extras) = args["recipe_extras"].as_object() {
        for (col_key, r) in extras {
            let (Some(op_name), Some(op_key), Some(rest)) = (
                r["op"].as_str(),
                r["key"].as_str(),
                r["rest"].as_str(),
            ) else {
                continue;
            };
            for k in sql_ctx
                .kept
                .iter()
                .filter(|k| k.name == op_name && k.op_key == op_key)
            {
                let old_base = Key::of(format!("call|{}|{rest}", k.keeps).as_bytes()).to_hex();
                sql_ctx
                    .kept_versions
                    .entry(col_key.clone())
                    .or_default()
                    .push(old_base);
            }
        }
    }
    let mut stream = match pn.sql.sql_with(query, &params, &sql_ctx).await {
        Ok(s) => s,
        Err(e) => return peer.reply::<Value>(seq, Err(e)).await,
    };
    let link = Arc::new(SqlStream {
        peer: peer.clone(),
        seq,
    });
    let connect = move || {
        let link = link.clone();
        async move { Ok(link) }.boxed()
    };
    let window = Window::Bytes {
        floor: 8 << 20,
        cap: u64::MAX,
    };
    let pipe = Pipe::new(
        Arc::new(connect),
        PipeOpts {
            window,
            retry: Retry::ONCE,
            start: None,
            stripe: false,
            link: "SqlStream",
        },
    );
    pipe.push((RecordBatch::new_empty(stream.schema()), false))
        .await?;
    let mut end = Ok(());
    while let Some(b) = futures::StreamExt::next(&mut stream).await {
        match b.map_err(Error::sql) {
            Ok(b) => {
                pipe.push((b, false)).await?;
            }
            Err(e) => {
                end = Err(e);
                break;
            }
        }
    }
    if let Err(e) = end {
        return peer.send_message(Message::error(seq, &e)).await;
    }
    pipe.push((RecordBatch::new_empty(stream.schema()), true))
        .await?;
    pipe.drain().await.map(drop)
}

/// One query's result stream; its pipe id is the query's request seq.
pub(crate) struct SqlStream {
    peer: Arc<Peer>,
    seq: u64,
}

impl PipeSend for SqlStream {
    type Req = (RecordBatch, bool);
    type Resp = ();

    fn bytes(&self, req: &(RecordBatch, bool)) -> u64 {
        req.0.get_array_memory_size() as u64
    }

    fn send<'a>(&'a self, key: u64, req: &'a (RecordBatch, bool)) -> BoxFuture<'a, Result<()>> {
        async move {
            let mut acked = self.peer.acked(self.seq);
            let env = Env {
                pipe: self.seq,
                key,
                from: *acked.borrow() + 1,
            };
            let frame = Frame::with_body(
                Message::SqlRows {
                    seq: self.seq,
                    env,
                    end: req.1,
                },
                req.0.clone(),
            );
            self.peer.send(frame, Lane::Bulk, Some(env)).await?;
            acked
                .wait_for(|k| *k >= key)
                .await
                .map(drop)
                .map_err(|_| Error::Cancelled)
        }
        .boxed()
    }
}

/// The (job, table) → version map from `Committed` notices (spec 7.18).
#[derive(Default)]
pub(crate) struct JobRefs {
    map: Mutex<HashMap<(String, String), u64>>,
}

impl JobRefs {
    pub fn committed(&self, c: &Committed) {
        let mut map = self.map.lock();
        for job in &c.jobs {
            let v = map.entry((job.clone(), c.table.clone())).or_insert(0);
            *v = (*v).max(c.version);
        }
    }

    pub fn resolve(&self, table: &str, at: Option<&VersionRef>) -> Option<VersionRef> {
        let v = match at? {
            VersionRef::Job(j) => self
                .map
                .lock()
                .get(&(j.clone(), table.to_string()))
                .copied(),
            _ => None,
        };
        v.map(VersionRef::Version).or_else(|| at.cloned())
    }
}

/// The data node's `CatalogView`: job refs resolved, a held head answered locally, else `head`.
pub(crate) struct NodeCatalog {
    pub(crate) refs: Arc<JobRefs>,
    pub(crate) tables: Arc<fg_store::Tables>,
    pub(crate) link: Arc<CoordLink>,
    pub(crate) reader: Option<String>,
}

impl fg_store::CatalogView for NodeCatalog {
    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>> {
        let (at, table, reader) = (
            self.refs.resolve(table, at),
            table.to_string(),
            self.reader.clone(),
        );
        async move {
            if let Some(reader) = reader {
                let args = json!({
                    "project": self.link.project(),
                    "table": table,
                    "at": at,
                    "for": reader,
                });
                let (v, body) = self.link.node_link().call("head", args, None).await?;
                return Ok((
                    serde_json::from_value(v).map_err(Error::protocol)?,
                    body.unwrap_or_else(Body::empty),
                ));
            }
            if let Some(held) = self.tables.held(&table)
                && matches!(&at, Some(VersionRef::Version(v)) if *v == held.version)
            {
                let mut body = Body::builder();
                let head = self.tables.input_head(&held, None, None, &mut body)?;
                return Ok((head, body.finish()));
            }
            ControlPlane::head(&*self.link, &table, at.as_ref()).await
        }
        .boxed()
    }

    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>> {
        ControlPlane::job_status(&*self.link, job)
    }

    fn call_rows(&self, table: &str, call: &str) -> BoxFuture<'_, Result<Option<u64>>> {
        let args = json!({"project": self.link.project(), "table": table, "call": call});
        async move {
            let (v, _) = self.link.node_link().call("call_rows", args, None).await?;
            serde_json::from_value(v).map_err(Error::protocol)
        }
        .boxed()
    }
}

async fn read_range(path: &Path, offset: u64, len: Option<u64>) -> Result<Bytes> {
    let mut f = tokio::fs::File::open(path).await?;
    f.seek(std::io::SeekFrom::Start(offset)).await?;
    let mut out = Vec::new();
    f.take(len.unwrap_or(u64::MAX))
        .read_to_end(&mut out)
        .await?;
    Ok(Bytes::from(out))
}

fn blob_frame(seq: u64, hash: Key, offset: u64, bytes: Bytes) -> Frame {
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("bytes", arrow::datatypes::DataType::LargeBinary, false),
    ]));
    let col: arrow::array::ArrayRef =
        Arc::new(LargeBinaryArray::from_iter_values([bytes.as_ref()]));
    let batch = RecordBatch::try_new(schema, vec![col]).expect("one LargeBinary column");
    Frame::with_body(
        Message::Blob {
            seq,
            hash,
            offset,
            path: None,
        },
        batch,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn committed(table: &str, version: u64, jobs: &[&str]) -> Committed {
        serde_json::from_value(json!({
            "project": "o.p", "table": table, "version": version, "ranges": [],
            "jobs": jobs, "fragments": null, "rows": null, "schema": null, "added": null
        }))
        .unwrap()
    }

    #[test]
    fn a_job_ref_resolves_to_the_version_its_notice_named() {
        let refs = JobRefs::default();
        refs.committed(&committed("t", 4, &["job-a"]));
        refs.committed(&committed("t", 6, &["job-a", "job-b"]));
        let job = |j: &str| VersionRef::Job(j.into());
        assert!(matches!(
            refs.resolve("t", Some(&job("job-a"))),
            Some(VersionRef::Version(6))
        ));
        assert!(matches!(
            refs.resolve("u", Some(&job("job-a"))),
            Some(VersionRef::Job(_))
        ));
        assert!(matches!(
            refs.resolve("t", Some(&VersionRef::Version(2))),
            Some(VersionRef::Version(2))
        ));
        assert!(refs.resolve("t", None).is_none());
    }

    #[test]
    fn only_actor_methods_are_actor_requests() {
        assert!(NodeHost::is_actor_request("actor_call"));
        assert!(!NodeHost::is_actor_request("sql"));
        assert!(gone("a").to_string().contains("not running here"));
    }

    #[test]
    fn a_changed_file_is_refused_and_a_directory_value_is_not_compared() {
        let k = Key::of(b"a");
        assert!(changed(Some(k), k).is_ok());
        assert!(changed(None, k).is_ok());
        assert!(
            changed(Some(Key::of(b"b")), k)
                .unwrap_err()
                .to_string()
                .contains("changed while it was sent")
        );
    }

    #[tokio::test]
    async fn a_range_reads_from_its_offset() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("b");
        std::fs::write(&p, b"0123456789").unwrap();
        assert_eq!(&read_range(&p, 3, Some(4)).await.unwrap()[..], b"3456");
        assert_eq!(&read_range(&p, 8, None).await.unwrap()[..], b"89");
    }

    #[tokio::test]
    async fn upload_in_out_of_order_end_chunk_returns_end_chunks_seq() {
        let dir = tempfile::tempdir().unwrap();
        let cache = fg_store::BlockCache::open(&dir.path().join("cache"), 16 << 20).unwrap();
        let store = Arc::new(
            fg_store::Store::open(dir.path().to_str().unwrap(), None, cache)
                .await
                .unwrap(),
        );
        let blobs = fg_store::Blobs::new(store, None);
        let mut up = UploadIn::new(dir.path().join("spill"));
        let part1 = Bytes::from_static(b"hello ");
        let part2 = Bytes::from_static(b"world!");
        let full = [part1.as_ref(), part2.as_ref()].concat();
        let hash = Key::of(&full);
        // Chunk 2 (end=true, seq=200) arrives before chunk 1 (end=false, seq=100).
        let (ack2, end2) = up
            .accept(
                200,
                Env {
                    pipe: 7,
                    key: 2,
                    from: 1,
                },
                UploadChunk {
                    upload: 1,
                    offset: part1.len() as u64,
                    bytes: part2.clone(),
                    end: true,
                    files: vec![],
                },
                part2,
                &blobs,
            )
            .await
            .unwrap();
        assert_eq!((ack2, end2), (0, None));
        let (ack1, end1) = up
            .accept(
                100,
                Env {
                    pipe: 7,
                    key: 1,
                    from: 1,
                },
                UploadChunk {
                    upload: 1,
                    offset: 0,
                    bytes: part1.clone(),
                    end: false,
                    files: vec![UploadFile {
                        hash: Some(hash),
                        len: full.len() as u64,
                    }],
                },
                part1,
                &blobs,
            )
            .await
            .unwrap();
        assert_eq!(ack1, 2);
        assert_eq!(end1, Some(200), "must reply to the end chunk's seq, not the arriving chunk's");
        let (hashes, rows) = up.finish_rows(&blobs).await.unwrap();
        assert_eq!(hashes, vec![hash]);
        assert!(rows.is_some());
    }

    #[tokio::test]
    async fn upload_in_error_after_out_of_order_end_reports_both_seqs() {
        let dir = tempfile::tempdir().unwrap();
        let cache = fg_store::BlockCache::open(&dir.path().join("cache"), 16 << 20).unwrap();
        let store = Arc::new(
            fg_store::Store::open(dir.path().to_str().unwrap(), None, cache)
                .await
                .unwrap(),
        );
        let blobs = fg_store::Blobs::new(store, None);
        let mut up = UploadIn::new(dir.path().join("spill"));
        let part2 = Bytes::from_static(b"tail");
        let (ack2, end2) = up
            .accept(
                200,
                Env {
                    pipe: 9,
                    key: 2,
                    from: 1,
                },
                UploadChunk {
                    upload: 1,
                    offset: 4,
                    bytes: part2.clone(),
                    end: true,
                    files: vec![],
                },
                part2,
                &blobs,
            )
            .await
            .unwrap();
        assert_eq!((ack2, end2), (0, None));
        let part1 = Bytes::from_static(b"head");
        let err = up
            .accept(
                100,
                Env {
                    pipe: 9,
                    key: 1,
                    from: 1,
                },
                UploadChunk {
                    upload: 1,
                    offset: 0,
                    bytes: part1.clone(),
                    end: false,
                    files: vec![UploadFile {
                        hash: Some(Key::of(b"wrong")),
                        len: 4,
                    }],
                },
                part1,
                &blobs,
            )
            .await
            .unwrap_err();
        assert_eq!(err.seq, 100);
        assert_eq!(err.end_seq, Some(200));
        assert!(err.error.to_string().contains("changed while it was sent"));
    }
}
