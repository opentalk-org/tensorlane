use super::peers::rows_reply;
use super::*;

impl NodeHost {
    pub(super) async fn worker_connection(self: Arc<Self>, conn: Conn, h: Message) {
        let Message::Hello {
            process,
            project,
            worker,
            token,
            ops,
            code,
            language,
            ..
        } = &h
        else {
            return;
        };
        let project = match self.project_key(project) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!("worker {process}: {e}; closing");
                return;
            }
        };
        let (process, worker, token) = (
            process.clone(),
            worker.clone().unwrap_or_else(|| DEFAULT_WORKER.into()),
            token.clone(),
        );
        let found = self
            .procs
            .lock()
            .unwrap()
            .values()
            .find(|p| Some(&p.token) == token.as_ref())
            .cloned();
        let proc = match found {
            Some(p) => p,
            None => {
                // A worker started by hand (`fg worker start`): it adds a process to its worker.
                let spec = self
                    .jobs
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|j| j.project == project)
                    .find_map(|j| j.specs.iter().find(|s| s.name == worker).cloned())
                    .unwrap_or(WorkerSpec {
                        name: worker.clone(),
                        ops: vec![],
                        env: None,
                        cpu: 1.0,
                        gpu: 0.0,
                        memory: "4GB".into(),
                        count: 1,
                        hosts: vec!["*".into()],
                        fused: false,
                    });
                let p = Arc::new(Proc {
                    id: format!("{project}/{worker}/hand-{process}"),
                    project: project.clone(),
                    worker: worker.clone(),
                    spec: Mutex::new(spec),
                    token: String::new(),
                    pid: AtomicU32::new(process.parse().unwrap_or(0)),
                    peer: Mutex::new(None),
                    busy: AtomicBool::new(false),
                    logs: Arc::default(),
                    assigned: Mutex::default(),
                    wanted: AtomicBool::new(false),
                    hand_started: true,
                    running: Mutex::default(),
                    exit: tokio::sync::watch::Sender::new(None),
                    admitted: AtomicU64::new(0),
                    devices: Mutex::default(),
                    container: Mutex::default(),
                    waiting: Mutex::default(),
                    uses: Mutex::default(),
                    feeds: Mutex::default(),
                    calls: AtomicU32::new(0),
                    declared: Mutex::default(),
                });
                self.procs.lock().unwrap().insert(p.id.clone(), p.clone());
                p
            }
        };
        if let Ok(pid) = process.parse::<u32>() {
            proc.pid.store(pid, Ordering::SeqCst);
        }
        // A Python process serves its worker's ops of each job; its `Hello` lists those
        // it was started with.
        *proc.declared.lock().unwrap() = Declared {
            ops: if language == "python" {
                Vec::new()
            } else {
                ops.clone()
            },
            code: code.clone(),
        };
        // Lines and stream feeds of calls the previous connection never finished; call
        // ids restart with the connection.
        proc.logs.lock().unwrap().clear();
        proc.feeds.lock().unwrap().clear();
        let logs = proc.logs.clone();
        let (peer, mut incoming) = Peer::start_with_tap(
            conn,
            h,
            Arc::new(move |f: &Frame| {
                if let Message::Log {
                    job,
                    op,
                    stream,
                    line,
                } = &f.message
                {
                    logs.lock().unwrap().push((
                        (job.clone(), op.clone()),
                        LogLine {
                            stream: stream.clone(),
                            line: line.clone(),
                        },
                    ));
                }
            }),
        );
        let transport = peer.kind.as_str();
        // A worker on another machine (`fg worker start --connect fg://`) cannot open the node's
        // files: blobs and values travel as bytes both ways.
        let remote = peer.kind == fg_protocol::transport::TransportKind::Tcp;
        proc.assigned.lock().unwrap().clear();
        *proc.peer.lock().unwrap() = Some(peer.clone());
        self.report_worker(&proc, transport, WorkerStatus::Running, None)
            .await;
        let jobs: Vec<Arc<JobState>> = self.jobs.lock().unwrap().values().cloned().collect();
        for j in jobs.iter().filter(|j| j.project == proc.project) {
            if let Err(e) = self.assign(&proc, j).await {
                tracing::warn!("assign: {e}");
            }
        }
        self.notify.notify_waiters();

        let requests = Arc::new(tokio::sync::Semaphore::new(WORKER_REQUESTS));
        while let Some(frame) = incoming.recv().await {
            if let Message::Read {
                seq,
                call,
                param,
                pass,
                from,
                ..
            } = &frame.message
            {
                let feed = proc.feeds.lock().unwrap().get(call).cloned();
                let (peer, seq, call, param, pass, from) =
                    (peer.clone(), *seq, *call, param.clone(), *pass, *from);
                tokio::spawn(async move {
                    let _ = peer
                        .send(rows_reply(feed, seq, call, param, pass, from).await)
                        .await;
                });
            } else if matches!(
                frame.message,
                Message::Request { .. } | Message::Fetch { .. }
            ) {
                // Each in a task of its own: a slow one (a large `put_blob`) must not stop
                // this loop, whose queue also carries the log lines that results queue behind.
                let Ok(slot) = requests.clone().acquire_owned().await else {
                    break;
                };
                let (me, proc, peer) = (self.clone(), proc.clone(), peer.clone());
                tokio::spawn(async move {
                    me.worker_frame(&proc, &peer, remote, frame).await;
                    drop(slot);
                });
            }
        }
        {
            // The slot's restarted process may have connected already: leave its link alone.
            let mut link = proc.peer.lock().unwrap();
            if link.as_ref().is_some_and(|l| Arc::ptr_eq(l, &peer)) {
                *link = None;
                proc.busy.store(false, Ordering::SeqCst);
            }
        }
        let reason = match *proc.exit.borrow() {
            Some((_, Some(_))) => "out of memory: killed at its memory= limit",
            _ => "process exited",
        };
        self.report_worker(&proc, transport, WorkerStatus::Exited, Some(reason.into()))
            .await;
        if proc.hand_started {
            self.procs.lock().unwrap().remove(&proc.id);
        }
        self.notify.notify_waiters();
    }

    /// Answer a worker's `Request` or `Fetch`.
    pub(super) async fn worker_frame(&self, proc: &Proc, peer: &Peer, remote: bool, frame: Frame) {
        if let Message::Request { seq, method, args } = &frame.message {
            let r = match remote {
                false => self
                    .worker_request(proc, method, args)
                    .await
                    .map(|v| (v, None)),
                true => {
                    self.remote_worker_request(proc, method, args, frame.body.as_ref())
                        .await
                }
            };
            let _ = peer.reply_frame(*seq, r).await;
        } else if let Message::Fetch {
            seq,
            hash,
            offset,
            len,
        } = &frame.message
        {
            let r = self.fetch_for_worker(proc, hash).await;
            let reply = match r {
                Ok(path) if remote => {
                    match fg_protocol::transport::read_range(Path::new(&path), *offset, *len).await
                    {
                        Ok(bytes) => Frame::with_body(
                            Message::Blob {
                                seq: *seq,
                                hash: hash.clone(),
                                offset: *offset,
                                path: None,
                            },
                            fg_protocol::transport::bytes_batch(&bytes),
                        ),
                        Err(e) => Frame::new(Message::Error {
                            seq: *seq,
                            kind: "Storage".into(),
                            message: format!("blob {hash}: {e}"),
                        }),
                    }
                }
                Ok(path) => Frame::new(Message::Blob {
                    seq: *seq,
                    hash: hash.clone(),
                    offset: 0,
                    path: Some(path),
                }),
                Err(e) => Frame::new(Message::Error {
                    seq: *seq,
                    kind: e.kind().into(),
                    message: e.text(),
                }),
            };
            let _ = peer.send(reply).await;
        }
    }

    pub(super) async fn project_of(&self, project: &str) -> Result<Arc<ProjectNode>> {
        self.projects
            .lock()
            .await
            .get(project)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("project {project} on this node")))
    }

    pub(super) async fn fetch_for_worker(&self, proc: &Proc, hash: &str) -> Result<String> {
        self.fetch_blob(&proc.project, hash).await
    }

    /// A local path holding blob `hash` of `project`: this machine's disk cache, filled from
    /// a peer that announced the blob, else from the object store.
    pub(crate) async fn fetch_blob(&self, project: &str, hash: &str) -> Result<String> {
        let pn = self.project_of(project).await?;
        let blobs = pn.store.blobs();
        if let Some(p) = blobs.cached(hash) {
            return Ok(p.display().to_string());
        }
        for (node, addr) in self.announcer_addrs(project) {
            let fetched = async {
                let peer = self.peer(&node, &addr).await?;
                blobs
                    .cache_chunks(
                        hash,
                        fg_protocol::transport::fetch_chunks(peer, hash.to_string()),
                    )
                    .await
            };
            match fetched.await {
                Ok(p) => {
                    tracing::info!(%hash, peer = %node, "blob from the peer that announced it");
                    return Ok(p.display().to_string());
                }
                Err(e) => tracing::debug!(%hash, peer = %node, "peer fetch: {e}"),
            }
        }
        let p = pn.tables.blob_path(hash).await?;
        tracing::info!(%hash, "blob from the object store");
        Ok(p.display().to_string())
    }

    /// `host`'s node sent or answered a batch of `project`, naming blobs it holds.
    pub(crate) fn announced(&self, project: &str, host: &str) {
        self.announcers
            .lock()
            .unwrap()
            .entry(project.to_string())
            .or_default()
            .insert(host.to_string());
    }

    /// Put the blobs `hashes` of `project` in this machine's disk cache, all at once, from
    /// the peers that announced them first, as a worker's own fetches go.
    pub(crate) async fn fetch_blobs(&self, project: &str, hashes: &[String]) -> Result<()> {
        let announced = self
            .announcers
            .lock()
            .unwrap()
            .get(project)
            .is_some_and(|h| !h.is_empty());
        if announced {
            use futures::{StreamExt, TryStreamExt};
            futures::stream::iter(hashes.iter().cloned())
                .map(|h| async move { self.fetch_blob(project, &h).await })
                .buffer_unordered(fg_store::BLOB_READS)
                .try_collect::<Vec<_>>()
                .await?;
            return Ok(());
        }
        let pn = self.project_of(project).await?;
        let blobs = pn.store.blobs();
        let missing: Vec<String> = hashes
            .iter()
            .filter(|h| blobs.cached(h).is_none())
            .cloned()
            .collect();
        blobs.fetch_many(&missing).await?;
        for hash in &missing {
            tracing::info!(%hash, "blob from the object store");
        }
        Ok(())
    }

    /// Nodes that sent or answered this node's batches of `project` (by host), with their
    /// node ids and addresses.
    pub(super) fn announcer_addrs(&self, project: &str) -> Vec<(String, String)> {
        let hosts = self
            .announcers
            .lock()
            .unwrap()
            .get(project)
            .cloned()
            .unwrap_or_default();
        let jobs = self.jobs.lock().unwrap();
        hosts
            .into_iter()
            .filter_map(|host| {
                let p = jobs
                    .values()
                    .filter(|j| j.project == project)
                    .flat_map(|j| j.placement())
                    .find(|p| p.host == host && p.addr.is_some())?;
                Some((p.node.clone(), p.addr.clone()?))
            })
            .collect()
    }

    /// `worker_request` for a worker on another machine: `put_blob` carries the file's
    /// bytes, and a `value` reply carries the value's bytes (its path is the node's).
    pub(super) async fn remote_worker_request(
        &self,
        proc: &Proc,
        method: &str,
        args: &Value,
        body: Option<&arrow_array::RecordBatch>,
    ) -> Result<(Value, Option<arrow_array::RecordBatch>)> {
        match method {
            "put_blob" => {
                let upload = args["upload"].as_str().unwrap_or_default();
                let pn = self.project_of(&proc.project).await?;
                let hash = pn
                    .store
                    .blobs()
                    .upload_part(
                        upload,
                        &fg_protocol::transport::batch_bytes(body)?,
                        args["last"] == true,
                    )
                    .await?;
                Ok((json!(hash), None))
            }
            "value" => {
                let v = self.worker_request(proc, method, args).await?;
                match v.as_str() {
                    Some(path) => {
                        let bytes = tokio::fs::read(path).await?;
                        Ok((v.clone(), Some(fg_protocol::transport::bytes_batch(&bytes))))
                    }
                    None => Ok((v, None)),
                }
            }
            _ => Ok((self.worker_request(proc, method, args).await?, None)),
        }
    }

    pub(super) async fn worker_request(
        &self,
        proc: &Proc,
        method: &str,
        args: &Value,
    ) -> Result<Value> {
        let pn = self.project_of(&proc.project).await?;
        match method {
            "put_blob" => {
                let path = args["path"]
                    .as_str()
                    .ok_or_else(|| Error::Protocol("put_blob needs a path".into()))?;
                Ok(json!(
                    pn.store.blobs().put_file_later(Path::new(path)).await?
                ))
            }
            "value" => {
                let base = args["key_base"].clone();
                let call = self
                    .coord
                    .call(
                        "latest_call",
                        json!({"project": proc.project, "base": base}),
                    )
                    .await?;
                match call["result_blob"].as_str() {
                    Some(h) => Ok(json!(pn.store.blobs().path(h).await?.display().to_string())),
                    None => Ok(Value::Null),
                }
            }
            "secret" => {
                self.coord
                    .call(
                        "secret",
                        json!({"project": proc.project, "name": args["name"]}),
                    )
                    .await
            }
            other => Err(Error::Protocol(format!("unknown worker call {other:?}"))),
        }
    }

    /// A connection to the node runtime `node` at `addr` (mutual TLS), kept open.
    pub(crate) async fn peer(&self, node: &str, addr: &str) -> Result<Arc<Peer>> {
        let mut peers = self.peers.lock().await;
        if let Some(p) = peers.get(node).filter(|p| !p.is_closed()) {
            return Ok(p.clone());
        }
        let tls = client_config(&self.opts.ca_pem, Some(&self.identity))?;
        let (conn, h) = dial(
            &Address::parse(addr)?,
            hello(&self.opts, None, None),
            Some(tls),
        )
        .await?;
        let (peer, mut incoming) = Peer::start(conn, h);
        // The peer reads stream parameters of the calls this node runs on its processes.
        let (feeds, answer, node_id) = (self.peer_feeds.clone(), peer.clone(), node.to_string());
        tokio::spawn(async move {
            while let Some(f) = incoming.recv().await {
                if let Message::Read {
                    seq,
                    call,
                    param,
                    pass,
                    from,
                    ..
                } = f.message
                {
                    let feed = feeds.lock().unwrap().get(&(node_id.clone(), call)).cloned();
                    let answer = answer.clone();
                    tokio::spawn(async move {
                        let _ = answer
                            .send(rows_reply(feed, seq, call, param, pass, from).await)
                            .await;
                    });
                }
            }
        });
        peers.insert(node.to_string(), peer.clone());
        Ok(peer)
    }
}
