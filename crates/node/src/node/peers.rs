use super::*;

impl NodeHost {
    /// Batches from a peer node for workers placed here, or a client's data requests.
    /// A peer is checked before it gets the node's `Hello`: one that fails gets an `Error`.
    pub(super) async fn peer_connection(self: Arc<Self>, incoming: Incoming) {
        let from = match incoming.hello() {
            Message::Hello { role, .. } if role == "client" => {
                return self.client_connection(incoming).await;
            }
            Message::Hello { host, process, .. } => format!("{host}:{process}"),
            _ => return,
        };
        let (cert, hello) = (incoming.remote().cert.clone(), incoming.hello().clone());
        let serves = match self.check_peer(cert.as_deref(), &hello).await {
            Ok(serves) => serves,
            Err(e) => {
                tracing::warn!("peer {from}: {e}; closing");
                return incoming.refuse(e).await;
            }
        };
        let Ok((conn, h)) = incoming.accept().await else {
            return;
        };
        if let Message::Hello { role, .. } = &h
            && role == "worker"
        {
            return self.worker_connection(conn, h).await;
        }
        let (peer, mut incoming) = Peer::start(conn, h);
        while let Some(frame) = incoming.recv().await {
            let me = self.clone();
            let peer = peer.clone();
            let from = from.clone();
            let serves = serves.clone();
            tokio::spawn(async move {
                let seq = frame.message.request_seq().unwrap_or(0);
                let allowed = match &frame.message {
                    Message::Batch { job, .. } if serves != "*" => me
                        .jobs
                        .lock()
                        .unwrap()
                        .get(job)
                        .is_some_and(|j| fg_store::auth::org_of(&j.project) == serves),
                    _ => true,
                };
                if let Message::Batch { job, .. } = &frame.message {
                    let project = me.jobs.lock().unwrap().get(job).map(|j| j.project.clone());
                    if let (Some(project), Some((host, _))) = (project, from.rsplit_once(':')) {
                        me.announced(&project, host);
                    }
                }
                let r = if let Message::Fetch {
                    hash, offset, len, ..
                } = &frame.message
                {
                    me.serve_blob(seq, hash, *offset, *len, &serves).await
                } else if let Message::Request { method, args, .. } = &frame.message
                    && method == "push"
                {
                    me.pushed(seq, args, frame.body.clone(), &serves).await
                } else if allowed {
                    me.relay(&from, &peer, frame).await
                } else {
                    Err(Error::PermissionDenied(format!(
                        "peer {from} does not serve this job's project"
                    )))
                };
                let reply = match r {
                    Ok(f) => f,
                    Err(e) => Frame::new(Message::Error {
                        seq,
                        kind: e.kind().into(),
                        message: e.text(),
                    }),
                };
                let _ = peer.send(reply).await;
            });
        }
    }

    /// Mutual TLS: the coordinator says which projects the node behind the peer's
    /// certificate serves (`*` for all); batches of other projects' jobs are refused, and a
    /// worker must serve the project it names.
    pub(super) async fn check_peer(&self, cert: Option<&[u8]>, hello: &Message) -> Result<String> {
        let Some(cert) = cert else {
            return Err(Error::PermissionDenied("no node certificate".into()));
        };
        let hex: String = cert.iter().map(|b| format!("{b:02x}")).collect();
        let v = self.coord.call("check_peer", json!({"cert": hex})).await?;
        let serves = v["org"].as_str().map(str::to_string).ok_or_else(|| {
            Error::PermissionDenied("the certificate belongs to no node token".into())
        })?;
        if let Message::Hello { role, project, .. } = hello
            && role == "worker"
            && serves != "*"
            && fg_store::auth::org_of(&self.project_key(project)?) != serves
        {
            return Err(Error::PermissionDenied(format!(
                "the worker's token does not serve project {project}"
            )));
        }
        Ok(serves)
    }

    /// The project key (`org.project`) of a project a worker started by hand names
    /// (`FG_PROJECT`): as named, or in this node's organization.
    pub(super) fn project_key(&self, project: &str) -> Result<String> {
        match (project.contains('.'), &self.org) {
            (true, _) => Ok(project.to_string()),
            (false, Some(org)) => Ok(format!("{org}.{project}")),
            (false, None) => Err(Error::Definition(format!(
                "this node serves every organization: name the project with its organization, FG_PROJECT=<org>.{project}"
            ))),
        }
    }

    /// A client's data connection (`data_node` on the coordinator): `p.sql`, uploads and
    /// downloads of its project's blobs run here, never on the coordinator. The Hello's token
    /// is the one-time ticket the coordinator gave the client.
    pub(super) async fn client_connection(self: Arc<Self>, incoming: Incoming) {
        let Message::Hello { token, .. } = incoming.hello() else {
            return;
        };
        let ticket = token.clone().unwrap_or_default();
        let checked = self
            .coord
            .call("check_ticket", json!({"ticket": ticket}))
            .await;
        let pn = match checked {
            Ok(v) => {
                let scope: fg_store::system::Scope =
                    serde_json::from_value(v["scope"].clone()).unwrap_or_default();
                let project = v["project"].as_str().unwrap_or_default().to_string();
                let store = v["store"].as_str().unwrap_or_default().to_string();
                let credentials: Option<StoreOptions> =
                    serde_json::from_value(v["credentials"].clone()).unwrap_or_default();
                let catalog = v["catalog"].as_str().unwrap_or_default().to_string();
                self.project(&project, (store, credentials), &catalog)
                    .await
                    .map(|pn| (project, pn, scope))
            }
            Err(e) => Err(e),
        };
        let (project, pn, scope) = match pn {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("client data connection rejected: {e}");
                return incoming.refuse(e).await;
            }
        };
        let Ok((conn, h)) = incoming.accept().await else {
            return;
        };
        let (peer, mut incoming) = Peer::start(conn, h);
        let mut handles = Vec::new();
        // Each query's credit: batches it may send before the client acks more.
        let windows: Arc<Mutex<HashMap<u64, Arc<tokio::sync::Semaphore>>>> = Arc::default();
        while let Some(frame) = incoming.recv().await {
            match &frame.message {
                Message::Request { method, .. } if Self::is_actor_request(method) => {
                    handles.extend(self.client_actor_request(&peer, &project, &frame).await);
                    continue;
                }
                Message::Ack { seq } => {
                    if let Some(w) = windows.lock().unwrap().get(seq) {
                        w.add_permits(1);
                    }
                    continue;
                }
                // The client dropped the query's reader.
                Message::SqlRows { seq, end: true } => {
                    if let Some(w) = windows.lock().unwrap().remove(seq) {
                        w.close();
                    }
                    continue;
                }
                _ => {}
            }
            let seq = frame.message.request_seq().unwrap_or(0);
            let window =
                matches!(&frame.message, Message::Request { method, .. } if method == "sql").then(
                    || {
                        let w = Arc::new(tokio::sync::Semaphore::new(fg_protocol::SQL_WINDOW));
                        windows.lock().unwrap().insert(seq, w.clone());
                        w
                    },
                );
            let (peer, pn, project, windows, coord) = (
                peer.clone(),
                pn.clone(),
                project.clone(),
                windows.clone(),
                self.coord.clone(),
            );
            tokio::spawn(async move {
                let r = match (&frame.message, window) {
                    (Message::Request { args, .. }, Some(w)) => {
                        let r = client_sql(&peer, &pn, seq, args, scope, &w).await;
                        windows.lock().unwrap().remove(&seq);
                        r
                    }
                    _ => client_request(&peer, &pn, &coord, &project, frame).await,
                };
                if let Err(e) = r {
                    let _ = peer.reply(seq, Err(e)).await;
                }
            });
        }
        for w in windows.lock().unwrap().values() {
            w.close();
        }
        self.detach_all(&project, handles).await;
    }

    /// Rows a partition lease of a split job pushed to this, its home node.
    pub(super) async fn pushed(
        &self,
        seq: u64,
        args: &Value,
        body: Option<arrow::array::RecordBatch>,
        serves: &str,
    ) -> Result<Frame> {
        let job = args["job"].as_str().unwrap_or_default();
        let j = self
            .jobs
            .lock()
            .unwrap()
            .get(job)
            .cloned()
            .filter(|j| serves == "*" || fg_store::auth::org_of(&j.project) == serves)
            .ok_or_else(|| Error::NotFound(format!("job {job} is not running here")))?;
        let inbox = j
            .inbox
            .clone()
            .ok_or_else(|| Error::Protocol(format!("{job} is not split with this home node")))?;
        let msg = body.map(|b| Msg::rows(b, args["fresh"].as_bool().unwrap_or(true)));
        inbox
            .deliver(
                args["table"].as_str().unwrap_or_default(),
                args["lo"].as_u64().unwrap_or(0) as u32,
                args["generation"].as_u64().unwrap_or(0),
                msg,
            )
            .await?;
        Ok(Frame::new(Message::Reply {
            seq,
            value: Value::Null,
        }))
    }

    /// A blob this node holds, for a peer it announced it to, from the projects that peer
    /// serves. Only the disk cache: a peer that misses goes to the object store itself.
    pub(super) async fn serve_blob(
        &self,
        seq: u64,
        hash: &str,
        offset: u64,
        len: Option<u64>,
        serves: &str,
    ) -> Result<Frame> {
        let projects: Vec<Arc<ProjectNode>> = self
            .projects
            .lock()
            .await
            .iter()
            .filter(|(name, _)| serves == "*" || fg_store::auth::org_of(name) == serves)
            .map(|(_, p)| p.clone())
            .collect();
        let path = projects
            .iter()
            .find_map(|p| p.store.blobs().cached(hash))
            .ok_or_else(|| Error::NotFound(format!("blob {hash} is not cached here")))?;
        let bytes = fg_protocol::transport::read_range(&path, offset, len).await?;
        Ok(Frame::with_body(
            Message::Blob {
                seq,
                hash: hash.to_string(),
                offset,
                path: None,
            },
            fg_protocol::transport::bytes_batch(&bytes),
        ))
    }

    /// The job of a relayed `Batch`. Its lease reaches each node on its own, so a peer can
    /// relay rows before this node has the job.
    pub(super) async fn relayed_job(&self, job: &str) -> Result<Arc<JobState>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let added = self.job_added.notified();
            tokio::pin!(added);
            added.as_mut().enable();
            if let Some(j) = self.jobs.lock().unwrap().get(job).cloned() {
                return Ok(j);
            }
            if tokio::time::timeout_at(deadline, added).await.is_err() {
                return Err(Error::NotFound(format!("relayed job {job}")));
            }
        }
    }

    /// Run a peer's `Batch` / `Read` on a local process, or stop a call it relayed here
    /// (`Request` `abort`); the reply keeps the peer's seq. `back` is the connection the
    /// frame came on: a relayed call reads its stream parameters over it.
    pub(super) async fn relay(&self, from: &str, back: &Arc<Peer>, frame: Frame) -> Result<Frame> {
        let peer_seq = frame.message.request_seq().unwrap_or(0);
        let (mut reply, project) = match &frame.message {
            Message::Request { method, args, .. } if method == "abort" => {
                let call = args["call"].as_u64().unwrap_or_default();
                let r = self
                    .relayed
                    .lock()
                    .unwrap()
                    .remove(&(from.to_string(), call));
                if let Some(r) = r {
                    kill(r.proc.pid.load(Ordering::SeqCst));
                    r.release(self);
                }
                return Ok(Frame::new(Message::Reply {
                    seq: peer_seq,
                    value: Value::Null,
                }));
            }
            Message::Read { call, max_rows, .. } => {
                let (call, closing) = (*call, *max_rows == 0);
                let r = self
                    .relayed
                    .lock()
                    .unwrap()
                    .get(&(from.to_string(), call))
                    .cloned()
                    .ok_or_else(|| Error::NotFound(format!("relayed call {call}")))?;
                let mut f = frame;
                if let Message::Read { call, seq, .. } = &mut f.message {
                    *call = r.call;
                    *seq = r.proc.connected().map(|p| p.seq()).unwrap_or(0);
                }
                let out = crate::pool::exec_on(&r.proc, None, f).await;
                // Lines of relayed calls do not reach the peer: they are dropped here.
                r.proc.take_logs(&r.of);
                let ends = matches!(&out, Ok(f) if matches!(f.message, Message::Return { .. }));
                if closing || ends || out.is_err() {
                    self.relayed
                        .lock()
                        .unwrap()
                        .remove(&(from.to_string(), call));
                    r.release(self);
                }
                (out?, r.proc.project.clone())
            }
            Message::Batch {
                job,
                op,
                mode,
                process,
                ..
            } => {
                let (op, mode, process) = (op.clone(), *mode, *process);
                let of = (job.clone(), op.clone());
                let job = self.relayed_job(job).await?;
                let (proc, hold) = match (mode, process) {
                    (fg_protocol::BatchMode::Stream | fg_protocol::BatchMode::Source, Some(k)) => {
                        let worker = job
                            .workers_of(&op)
                            .into_iter()
                            .next()
                            .ok_or_else(|| Error::Planning(format!("no worker serves {op}")))?;
                        let p =
                            crate::pool::acquire_local_shared(self, &job, &op, &worker, k).await?;
                        (p, Hold::Shared)
                    }
                    (_, Some(k)) => {
                        let worker = job
                            .specs
                            .iter()
                            .find(|w| w.fused && w.ops.contains(&op))
                            .map(|w| w.name.clone())
                            .ok_or_else(|| {
                                Error::Planning(format!("no fused worker serves {op}"))
                            })?;
                        let p =
                            crate::pool::acquire_local_index(self, &job, &op, &worker, k).await?;
                        (p, Hold::Busy)
                    }
                    (_, None) => (
                        crate::pool::acquire_local(self, &job, &op).await?,
                        Hold::Busy,
                    ),
                };
                let mut f = frame;
                if let Message::Batch { seq, .. } = &mut f.message {
                    *seq = proc.connected().map(|p| p.seq()).unwrap_or(0);
                }
                if let Some(body) = &f.body {
                    let mut keys = Vec::new();
                    fg_store::batch_blobs(body, &mut keys);
                    let hashes: Vec<String> = keys.iter().map(|k| k.to_hex()).collect();
                    if let Err(e) = self.fetch_blobs(&proc.project, &hashes).await {
                        tracing::debug!("fetching blobs ahead of {op}: {e}");
                    }
                }
                let local_seq = f.message.request_seq().unwrap_or(0);
                let relayed = Relayed {
                    proc: proc.clone(),
                    call: local_seq,
                    of,
                    hold,
                };
                if mode == fg_protocol::BatchMode::Stream {
                    proc.feeds.lock().unwrap().insert(
                        local_seq,
                        Arc::new(PeerFeed {
                            peer: back.clone(),
                            call: peer_seq,
                        }),
                    );
                }
                let mut r = crate::pool::exec_on(&proc, Some(&*job), f).await;
                proc.take_logs(&relayed.of);
                // The reply crosses machines: GPU handles stay here, released by their producer.
                if let Ok(reply) = &mut r
                    && let Some(body) = &reply.body
                {
                    let (host_only, handles) = fg_protocol::split_handles(body);
                    if !handles.is_empty() {
                        for (h, _) in handles {
                            crate::pool::send_discard(&proc, h).await;
                        }
                        reply.body = Some(host_only);
                    }
                }
                let lives = matches!(
                    mode,
                    fg_protocol::BatchMode::Source | fg_protocol::BatchMode::Stream
                );
                if lives && r.is_ok() {
                    self.relayed
                        .lock()
                        .unwrap()
                        .insert((from.to_string(), peer_seq), relayed);
                } else {
                    relayed.release(self);
                }
                (r?, proc.project.clone())
            }
            other => {
                return Err(Error::Protocol(format!("peer sent {}", other.name())));
            }
        };
        // The peer commits what this reply names: blobs made here are in the store first.
        self.project_of(&project)
            .await?
            .store
            .blobs()
            .settle()
            .await?;
        set_reply_seq(&mut reply.message, peer_seq);
        Ok(reply)
    }
}

/// A client's query: result batches as DataFusion yields them, at most `SQL_WINDOW` ahead
/// of the client's acks.
pub(super) async fn client_sql(
    peer: &Peer,
    pn: &ProjectNode,
    seq: u64,
    args: &Value,
    scope: fg_store::system::Scope,
    window: &tokio::sync::Semaphore,
) -> Result<()> {
    let query = args["query"]
        .as_str()
        .ok_or_else(|| Error::Protocol("sql needs a query".into()))?;
    let params = fg_store::sql::Params::from_json(args["params"].as_str())?;
    pn.tables.load_placement(&pn.catalog).await?;
    let snap = fg_store::sql::Snapshot {
        scope,
        ..pn.sql.client_snapshot(args["recipes"].as_str()).await?
    };
    let mut stream = pn.sql.query(query, &params, &snap).await?;
    let mut batch = Some(arrow::array::RecordBatch::new_empty(stream.schema()));
    while let Some(b) = batch {
        window
            .acquire()
            .await
            .map_err(|_| Error::Cancelled)?
            .forget();
        peer.send(Frame::with_body(Message::SqlRows { seq, end: false }, b))
            .await?;
        batch = futures::StreamExt::next(&mut stream)
            .await
            .transpose()
            .map_err(Error::sql)?;
    }
    peer.send_message(Message::SqlRows { seq, end: true }).await
}

/// One request of a client's data connection; replies are sent here, errors by the caller.
pub(super) async fn client_request(
    peer: &Arc<Peer>,
    pn: &ProjectNode,
    coord: &Arc<CoordLink>,
    project: &str,
    frame: Frame,
) -> Result<()> {
    let blobs = pn.store.blobs();
    match &frame.message {
        Message::Fetch {
            seq,
            hash,
            offset,
            len,
        } => {
            if !pn.tables.blob_exists(hash).await? {
                return Err(Error::PermissionDenied(format!(
                    "blob {hash} is not in project {project:?}"
                )));
            }
            let path = pn.tables.blob_path(hash).await?;
            let bytes = fg_protocol::transport::read_range(&path, *offset, *len).await?;
            peer.send(Frame::with_body(
                Message::Blob {
                    seq: *seq,
                    hash: hash.clone(),
                    offset: *offset,
                    path: None,
                },
                fg_protocol::transport::bytes_batch(&bytes),
            ))
            .await
        }
        Message::Request { seq, method, args } => {
            let seq = *seq;
            let v = match method.as_str() {
                // `fg ui`: sizes from metadata, read here as the store is.
                "sizes" => {
                    let names: Vec<String> =
                        serde_json::from_value(args["tables"].clone()).map_err(Error::protocol)?;
                    pn.tables.sizes(&names).await?
                }
                "storage" => pn.tables.storage().await?,
                "sample" => {
                    let columns: Option<Vec<String>> =
                        serde_json::from_value(args["columns"].clone()).map_err(Error::protocol)?;
                    let table = args["table"].as_str().unwrap_or_default();
                    pn.tables.sample(table, columns).await?
                }
                "has_blob" => json!(
                    blobs
                        .exists(args["hash"].as_str().unwrap_or_default())
                        .await?
                ),
                // Kept in this node's disk cache past the job: a later job here reads the
                // client's uploads (its code bundles first) without fetching them back.
                "put_blob" => {
                    let upload = args["upload"].as_str().unwrap_or_default();
                    let part = fg_protocol::transport::batch_bytes(frame.body.as_ref())?;
                    let hash = blobs
                        .upload_part(upload, &part, args["last"] == true)
                        .await?;
                    blobs.keep(hash.clone());
                    json!(hash)
                }
                // Before the client names its uploads in a job (or an actor call).
                "settle" => {
                    blobs.settle().await?;
                    Value::Null
                }
                // Edits of editable tables: written here, committed by the coordinator.
                "sync_literal" | "append" | "update" | "delete" => {
                    let table = args["table"].as_str().unwrap_or_default();
                    let body = || {
                        frame
                            .body
                            .clone()
                            .ok_or_else(|| Error::Protocol(format!("{method} needs a body")))
                    };
                    let req = match method.as_str() {
                        "sync_literal" => fg_store::tables::EditRequest::Literal {
                            rows: body()?,
                            hash: args["hash"].as_str().unwrap_or_default().to_string(),
                        },
                        "append" => fg_store::tables::EditRequest::Append(body()?),
                        "update" => fg_store::tables::EditRequest::Update(body()?),
                        _ => fg_store::tables::EditRequest::Delete(
                            args["row_id"].as_str().unwrap_or_default().to_string(),
                        ),
                    };
                    // Arrow batches share their buffers: the copy is of pointers.
                    let batch = req.batch().cloned();
                    let ready: BoxFuture<'_, Result<()>> = Box::pin(async move {
                        pn.tables.load_placement(&pn.catalog).await?;
                        let batch: Vec<_> = batch.iter().collect();
                        pn.tables.settle_blobs(table, &batch).await
                    });
                    // An edit that reserves positions gets ready beside the reservation.
                    let reserves = matches!(
                        req,
                        fg_store::tables::EditRequest::Append(_)
                            | fg_store::tables::EditRequest::Literal { .. }
                    );
                    let ready = match reserves {
                        true => Some(ready),
                        false => {
                            ready.await?;
                            None
                        }
                    };
                    let edits = RemoteEdits {
                        coord,
                        project,
                        tables: &pn.tables,
                        ready: Mutex::new(ready),
                    };
                    json!(pn.tables.edit(&edits, table, req).await?)
                }
                other => {
                    return Err(Error::Protocol(format!(
                        "a node runtime serves no client call {other:?}"
                    )));
                }
            };
            peer.reply(seq, Ok(v)).await
        }
        other => Err(Error::Protocol(format!("client sent {}", other.name()))),
    }
}

/// The answer to a `Read` of a stream parameter: the next rows from `feed`.
pub(super) async fn rows_reply(
    feed: Option<Arc<dyn StreamFeed>>,
    seq: u64,
    call: u64,
    param: String,
    pass: u64,
    from: u64,
) -> Frame {
    let reply = match feed {
        None => Err(Error::NotFound(format!("stream of call {call}"))),
        Some(f) => f.read(&param, pass, from).await,
    };
    match reply {
        Ok(rows) => Frame {
            message: Message::Rows {
                seq,
                call,
                param,
                end: rows.is_none(),
            },
            body: rows,
        },
        Err(e) => Frame::new(Message::Error {
            seq,
            kind: e.kind().into(),
            message: e.text(),
        }),
    }
}
