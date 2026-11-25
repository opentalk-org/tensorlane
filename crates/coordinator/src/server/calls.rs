use super::placement::record_failure;
use super::*;

/// The answer to `next_chunk`: a lease, `wait` (every range runs elsewhere) or none.
pub(super) fn chunk_reply(next: Option<Option<(PartitionRange, u64)>>) -> Value {
    match next {
        Some(Some((r, g))) => json!({"range": r, "generation": g}),
        Some(None) => json!({"wait": true}),
        None => Value::Null,
    }
}

impl Server {
    /// The coverage a node's end of a job or lease carries (`covered`): recorded before
    /// the end counts.
    async fn apply_covers(&self, project: &str, args: &Value) -> Result<()> {
        let Some(covers) = args.get("covered").and_then(Value::as_array) else {
            return Ok(());
        };
        if covers.is_empty() {
            return Ok(());
        }
        let job = arg_str(args, "job")?;
        let host = self.project(project).await?;
        for c in covers {
            self.check_generation(project, job, c["generation"].as_u64().unwrap_or(0))?;
            let fragments: Vec<u64> = parse(arg(c, "fragments")?)?;
            host.coordinator
                .cover(
                    job,
                    arg_str(c, "table")?,
                    c["read"].as_u64().unwrap_or(0),
                    fragments,
                    arg(c, "consumers")?.clone(),
                )
                .await?;
        }
        Ok(())
    }
}

/// How long a node's ask for a lease waits while every range runs elsewhere.
const LEASE_WAIT: std::time::Duration = std::time::Duration::from_millis(200);
/// The largest manifest a log reply carries (protobuf bytes, before compression): a
/// node's later reads of the version it describes need no request.
const MANIFEST_IN_REPLY: usize = 32 << 10;

impl Server {
    pub(super) async fn node_call(
        &self,
        access: &Access,
        method: &str,
        args: &Value,
        body: Option<RecordBatch>,
    ) -> Result<Value> {
        // Every message carries its project; a node acts only for the projects it serves.
        if let Some(p) = args.get("project").and_then(Value::as_str) {
            access.check(p)?;
        }
        let project = || arg_str(args, "project");
        match method {
            "update" => self.node_update(args),
            // A client's edit of an editable table, written by the data node (its rows never
            // come here).
            "edit_reserve" => {
                let host = self.project(project()?).await?;
                let n = args["n"].as_u64().unwrap_or(0);
                Ok(json!(host.reserve(arg_str(args, "table")?, n).await?))
            }
            "edit_commit" => {
                let host = self.project(project()?).await?;
                let edit = fg_store::tables::Edit::from_wire(&args["edit"], body)?;
                let (project, table) = (project()?, edit.table.clone());
                let announce = async |v| self.edited(project, &host, &table, v).await;
                Ok(match host.commit_edit(edit, announce).await? {
                    fg_store::tables::Committed::Version(v) => json!({"version": v}),
                    fg_store::tables::Committed::Stale => json!({"stale": true}),
                })
            }
            "ready" => {
                self.node_ready(
                    arg_str(args, "node")?,
                    args["listen"].as_str().map(str::to_string),
                )
                .await?;
                Ok(Value::Null)
            }
            "committed" => {
                let record: CommitRecord = parse(arg(args, "record")?)?;
                self.check_generation(
                    project()?,
                    &record.job_id,
                    args["generation"].as_u64().unwrap_or(0),
                )?;
                let host = self.project(project()?).await?;
                Ok(json!(host.coordinator.committed(record).await?))
            }
            "log" => {
                let host = self.project(project()?).await?;
                let project = project()?;
                let inline = match &body {
                    Some(b) => Some(bytes::Bytes::from(fg_protocol::transport::batch_bytes(
                        Some(b),
                    )?)),
                    None => None,
                };
                let results = host
                    .compact_log(
                        arg_str(args, "path")?,
                        inline,
                        |job, table, generation| {
                            // An ended job's own system records (its last calls and logs)
                            // may arrive after its end; its outputs may not.
                            if !self.jobs.lock().unwrap().contains_key(job) {
                                if table.starts_with("fg.") {
                                    return Ok(());
                                }
                                return Err(Error::PermissionDenied(format!(
                                    "lease generation {generation} of {job}: the job has ended"
                                )));
                            }
                            self.check_generation(project, job, generation)?;
                            self.progressed(job, generation);
                            Ok(())
                        },
                        |job, table| match self.jobs.lock().unwrap().get(job) {
                            Some(j) if !j.redone && j.plan.new_tables.contains(table) => {
                                fg_store::partitions::Rows::New
                            }
                            _ => fg_store::partitions::Rows::MayExist,
                        },
                    )
                    .await?;
                // The manifest of each table's newest version built here, when small: the
                // node opens it with no request.
                let names = args["tables"].as_array();
                let mut built: BTreeMap<&str, u64> = BTreeMap::new();
                for (r, t) in results.iter().zip(names.into_iter().flatten()) {
                    if let (fg_store::partitions::Built::Applied(Some(v)), Some(t)) =
                        (r, t.as_str())
                    {
                        let e = built.entry(t).or_default();
                        *e = (*e).max(*v);
                    }
                }
                let manifests: serde_json::Map<String, Value> = built
                    .into_iter()
                    .filter_map(|(t, v)| {
                        let m = host.tables.held_manifest(t, v)?;
                        (m.len() <= MANIFEST_IN_REPLY).then(|| {
                            (
                                t.to_string(),
                                json!([v, fg_protocol::encode_file(&m)]),
                            )
                        })
                    })
                    .collect();
                let entries: Vec<Value> = results
                    .into_iter()
                    .map(|r| match r {
                        fg_store::partitions::Built::Applied(v) => json!({"version": v}),
                        fg_store::partitions::Built::Refused(e) => json!({"error": e}),
                        fg_store::partitions::Built::Stale(e) => json!({"stale": e}),
                    })
                    .collect();
                Ok(json!({"entries": entries, "manifests": manifests}))
            }
            "stores" => {
                self.stores_changed(arg_str(args, "node")?, &args["seen"])
                    .await;
                Ok(Value::Null)
            }
            "next_chunk" => {
                // While every range runs elsewhere the answer waits for a lease to end or
                // come back, up to `LEASE_WAIT` (a stalled lease may then move here).
                let (job, node) = (arg_str(args, "job")?, arg_str(args, "node")?);
                // A node with ended leases' writes to send gets its answer at once.
                let hold = args.get("hold").and_then(Value::as_bool) == Some(true);
                let until = tokio::time::Instant::now() + LEASE_WAIT * u32::from(hold);
                let next = loop {
                    let changed = self.leases_changed.notified();
                    let next = self.next_chunk(job, node).await?;
                    if !matches!(next, Some(None)) || tokio::time::Instant::now() >= until {
                        break next;
                    }
                    let _ = tokio::time::timeout_at(until, changed).await;
                };
                Ok(chunk_reply(next))
            }
            "produced" => {
                let (job, table) = (arg_str(args, "job")?, arg_str(args, "table")?);
                let jobs = self.jobs.lock().unwrap();
                Ok(jobs
                    .get(job)
                    .and_then(|j| j.produced.get(table))
                    .map_or(Value::Null, |v| json!(v)))
            }
            "report_produced" => {
                let (job, table) = (arg_str(args, "job")?, arg_str(args, "table")?);
                let v = args["version"]
                    .as_u64()
                    .ok_or_else(|| Error::Protocol("report_produced needs a version".into()))?;
                let mut jobs = self.jobs.lock().unwrap();
                let Some(j) = jobs.get_mut(job) else {
                    return Ok(Value::Null);
                };
                j.produced.insert(table.to_string(), v);
                drop(jobs);
                self.save()?;
                Ok(Value::Null)
            }
            "chunk_done" => {
                self.apply_covers(project()?, args).await?;
                // The lease's last counters come with its end: they count before it ends the job.
                if let Some(deltas) = args.get("progress").and_then(Value::as_object)
                    && !deltas.is_empty()
                {
                    let host = self.project(project()?).await?;
                    for (op, d) in deltas {
                        let delta: Progress = parse(d)?;
                        host.coordinator.progress(arg_str(args, "job")?, op, delta);
                    }
                }
                self.chunk_done(
                    arg_str(args, "job")?,
                    args["generation"].as_u64().unwrap_or(0),
                    arg_str(args, "status")?,
                    args["error"].as_str().map(str::to_string),
                )
                .await?;
                Ok(Value::Null)
            }
            "find_call" => {
                let host = self.project(project()?).await?;
                let key = parse(arg(args, "key")?)?;
                Ok(serde_json::to_value(host.coordinator.find_call(key).await?)
                    .map_err(Error::protocol)?)
            }
            "latest_call" => {
                let host = self.project(project()?).await?;
                let base = parse(arg(args, "base")?)?;
                Ok(
                    serde_json::to_value(host.coordinator.latest_call(base).await?)
                        .map_err(Error::protocol)?,
                )
            }
            "record_call" => {
                let host = self.project(project()?).await?;
                let record: CallRecord = parse(arg(args, "record")?)?;
                host.coordinator.record_call(record).await?;
                Ok(Value::Null)
            }
            "progress" => {
                let host = self.project(project()?).await?;
                let delta: Progress = parse(arg(args, "delta")?)?;
                host.coordinator
                    .progress(arg_str(args, "job")?, arg_str(args, "op")?, delta);
                Ok(Value::Null)
            }
            "finished" => {
                let job = arg_str(args, "job")?;
                self.check_generation(project()?, job, args["generation"].as_u64().unwrap_or(0))?;
                self.apply_covers(project()?, args).await?;
                // A job whose entry is gone ended here (cancelled with no node running it, a
                // store or node lost): the node stopping it changes nothing.
                if !self.jobs.lock().unwrap().contains_key(job) {
                    return Ok(Value::Null);
                }
                let host = self.project(project()?).await?;
                let outcome = match arg_str(args, "status")? {
                    "succeeded" => JobOutcome::Succeeded,
                    "cancelled" => JobOutcome::Cancelled,
                    _ => JobOutcome::Failed(args["error"].as_str().unwrap_or("").to_string()),
                };
                if let (JobOutcome::Failed(e), Some(kind)) = (&outcome, args["unrecorded"].as_str())
                {
                    record_failure(&host, job, kind, e).await;
                }
                // A split job's home node finished its steps: the job ends with its leases.
                let split = {
                    let mut jobs = self.jobs.lock().unwrap();
                    jobs.get_mut(job)
                        .and_then(|j| j.chunks.as_mut())
                        .filter(|c| matches!(c.home, HomePart::Running))
                        .map(|c| {
                            let stop = !matches!(outcome, JobOutcome::Succeeded)
                                || matches!(c.end, LeasesEnd::Cancelled);
                            if stop {
                                c.cancel();
                            }
                            c.home = HomePart::Ended(outcome.clone());
                            (c.outcome(), stop)
                        })
                };
                let outcome = match split {
                    None => outcome,
                    Some((None, stop)) => {
                        if stop {
                            let nodes: Vec<String> = self
                                .project_nodes(project()?)
                                .iter()
                                .map(|n| n.id.clone())
                                .collect();
                            self.cancel_on(&nodes, job).await;
                        }
                        return Ok(Value::Null);
                    }
                    Some((Some(o), _)) => o,
                };
                host.finish(job, outcome).await?;
                self.jobs.lock().unwrap().remove(job);
                self.save()?;
                self.job_done(job).await;
                Ok(Value::Null)
            }
            "worker" => {
                let host = self.project(project()?).await?;
                let row: WorkerRow = parse(arg(args, "row")?)?;
                if let Some(code) = args.get("code") {
                    host.catalog.declare_code(&row.name, &parse(code)?).await?;
                }
                host.register_worker(&row).await?;
                Ok(Value::Null)
            }
            "secret" => {
                let host = self.project(project()?).await?;
                Ok(json!(host.secret(arg_str(args, "name")?).await?))
            }
            "store_credentials" => {
                let host = self.project(project()?).await?;
                Ok(json!(host.store.dataset_options().await?))
            }
            "project_store" => {
                // Where a project keeps its store and catalog: SQL on the node reads
                // `project.table` there for a project of organization `for`.
                let (project, reader) = (arg_str(args, "project")?, arg_str(args, "for")?);
                if fg_store::auth::org_of(project) != reader && access.check(project).is_err() {
                    return Err(Error::PermissionDenied(format!(
                        "reading {project}.{} of another organization needs a node runtime that serves both: an operator node (fg token create --node --hosts H)",
                        arg_str(args, "table")?
                    )));
                }
                access.check(&format!("{reader}.x"))?;
                let host = self
                    .readable(project, arg_str(args, "table")?, reader)
                    .await?;
                Ok(json!({
                    "store": host.store.uri(),
                    "catalog": host.catalog_url,
                    "credentials": host.store.dataset_options().await?,
                }))
            }
            "check_ticket" => {
                // A client's data connection to a node runtime: the project its ticket is
                // for, and where that project's store and catalog are.
                let ticket = arg_str(args, "ticket")?;
                let (project, scope) = {
                    let mut tickets = self.tickets.lock().unwrap();
                    tickets.retain(|_, t| t.until > std::time::Instant::now());
                    tickets.remove(ticket).map(|t| (t.project, t.scope))
                }
                .ok_or_else(|| Error::PermissionDenied("unknown or expired data ticket".into()))?;
                access.check(&project)?;
                let host = self.project(&project).await?;
                Ok(json!({
                    "project": project,
                    "scope": scope,
                    "store": host.store.uri(),
                    "catalog": host.catalog_url,
                    "credentials": host.store.dataset_options().await?,
                }))
            }
            "check_peer" => {
                // A node's data port asks which projects the node (or hand-started worker)
                // behind a certificate serves (`"*"`: every organization).
                let der = arg_str(args, "cert")?;
                let der: Vec<u8> = (0..der.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(der.get(i..i + 2).unwrap_or("zz"), 16))
                    .collect::<std::result::Result<_, _>>()
                    .map_err(Error::protocol)?;
                let open = self.registry.is_open()?;
                Ok(match self.registry.cert_token(&der)? {
                    _ if open => json!({"org": "*"}),
                    None => json!({"org": null}),
                    Some(token) => match self.registry.grant(&token)? {
                        Some(Grant::Node { org, .. }) => {
                            json!({"org": org.unwrap_or_else(|| "*".into())})
                        }
                        _ => json!({"org": null}),
                    },
                })
            }
            "fleet" => self.fleet(access, args).await,
            other => Err(Error::Protocol(format!("unknown node call {other:?}"))),
        }
    }

    /// Serve one client request: control only. Its data requests go to a node runtime
    /// (`data_node`).
    pub(super) async fn client_call(
        &self,
        project: &str,
        access: &Access,
        method: &str,
        frame: &Frame,
    ) -> Result<Value> {
        let args = frame.message_args();
        if method == "update" {
            return self.update(access, &args).await;
        }
        if method == "use_store" {
            self.project_in(project, Some(arg_str(&args, "store")?))
                .await?;
            return Ok(Value::Null);
        }
        if method == "remove_project" {
            let opened = self
                .known
                .lock()
                .unwrap()
                .get(project)
                .is_some_and(|k| k.store.is_some());
            if !opened {
                self.forget_project_record(project);
                return Err(Error::NotFound(format!(
                    "fg project rm: the cluster has no project {project:?}"
                )));
            }
        }
        let host = self.project(project).await?;
        let v: Value = match method {
            "declare" => json!(
                host.declare(
                    arg_str(&args, "table")?,
                    args["location"].as_str(),
                    args["disk_cache"].as_bool()
                )
                .await?
            ),
            "set_index" => {
                let columns: Vec<String> = serde_json::from_value(args["columns"].clone())
                    .map_err(|e| Error::Protocol(format!("set_index columns: {e}")))?;
                host.set_index(arg_str(&args, "table")?, &columns).await?;
                Value::Null
            }
            "open_store" => {
                let uri = arg_str(&args, "uri")?;
                let store = host.open_store(uri).await.map_err(|e| match e {
                    Error::Definition(_) => e,
                    e => Error::Definition(format!(
                        "the coordinator applies every commit and must see each store: {e}"
                    )),
                })?;
                if let Some(s) = &store {
                    let nodes = self.ready_nodes(project);
                    self.probe_stores(&nodes, &[s.uri().to_string()]).await;
                }
                json!(store.map(|s| s.uri().to_string()))
            }
            "define_view" => {
                host.define_view(
                    arg_str(&args, "name")?,
                    arg_str(&args, "sql")?,
                    arg_str(&args, "params")?,
                )
                .await?;
                Value::Null
            }
            "submit" => {
                // The blobs the run names that the store lacks: the client uploads them and
                // submits again.
                let req: RunRequest = parse(arg(&args, "request")?)?;
                // The blobs sent with the run wait here for their write, which goes on
                // while the job runs (`Host::plan`).
                for (hash, bytes) in &req.blobs {
                    if !host.store.blobs().held(hash).await
                        && host.store.blobs().put_bytes_later(bytes.clone()).await? != *hash
                    {
                        return Err(Error::Definition(format!(
                            "blob {hash} was sent with other bytes"
                        )));
                    }
                }
                let blobs: Vec<String> = match args.get("blobs") {
                    Some(b) => parse(b)?,
                    None => Vec::new(),
                };
                let have = futures::future::try_join_all(
                    blobs.iter().map(|h| host.store.blobs().exists(h)),
                )
                .await?;
                let missing: Vec<&String> = blobs
                    .iter()
                    .zip(have)
                    .filter(|(_, h)| !h)
                    .map(|(b, _)| b)
                    .collect();
                if !missing.is_empty() {
                    return Ok(json!({"missing": missing}));
                }
                let id = self.submit(project, &host, req).await?;
                // A job that ended at submit (every listed cell a hit) says so: its client
                // does not ask again to learn it.
                match self.jobs.lock().unwrap().contains_key(&id) {
                    true => json!(id),
                    false => json!({"id": id, "ended": "succeeded"}),
                }
            }
            "actor_open" => self.actor_open(project, &host, &args).await?,
            "status" => json!(host.status(arg_str(&args, "job")?).await?),
            "wait" => json!(
                host.wait(arg_str(&args, "job")?, args["timeout"].as_f64())
                    .await?
            ),
            "cancel" => {
                let job = arg_str(&args, "job")?;
                host.own_job(job).await?;
                host.cancel(job);
                // A job no node runs ends now; else when its nodes stop it.
                let idle = self.jobs.lock().unwrap().get_mut(job).map(|j| {
                    j.cancelled = true;
                    match j.chunks.as_mut() {
                        Some(c) => {
                            c.cancel();
                            c.running.is_empty() && !matches!(c.home, HomePart::Running)
                        }
                        None => j.home.is_none(),
                    }
                });
                self.save()?;
                // A job the catalog shows running that this coordinator does not hold (its
                // state lost it) has nothing left to stop.
                let lost = idle.is_none()
                    && matches!(host.status(job).await?.0.as_str(), "queued" | "running");
                if idle == Some(true) || lost {
                    host.finish(job, JobOutcome::Cancelled).await?;
                    self.jobs.lock().unwrap().remove(job);
                    self.save()?;
                    self.job_done(job).await;
                }
                for n in self.project_nodes(project) {
                    let _ = n
                        .peer
                        .send_message(Message::Cancel {
                            job: job.to_string(),
                        })
                        .await;
                }
                Value::Null
            }
            "pin" => {
                host.own_job(arg_str(&args, "job")?).await?;
                host.pin(arg_str(&args, "job")?).await?;
                Value::Null
            }
            "progress" => {
                host.own_job(arg_str(&args, "job")?).await?;
                json!(host.progress(arg_str(&args, "job")?).await?)
            }
            "draw" => {
                let rows = args["rows"].as_u64().unwrap_or(2) as usize;
                host.draw(arg_str(&args, "graph")?, rows).await?
            }
            "graph" => {
                let job = args["job"].as_str();
                if let Some(j) = job {
                    host.own_job(j).await?;
                }
                let rows = args["rows"].as_u64().unwrap_or(2) as usize;
                host.graph(job, rows).await?
            }
            "data_node" => json!(self.data_node(project, access).await?),
            "call_blob" => json!(host.call_blob(arg_str(&args, "key_base")?).await?),
            "table_version" => json!(host.table_version(arg_str(&args, "table")?).await?),
            "table_kind" => json!(host.table_kind(arg_str(&args, "table")?).await?),
            "register_worker" => {
                host.register_worker(&parse(arg(&args, "row")?)?).await?;
                Value::Null
            }
            "secret" => json!(host.secret(arg_str(&args, "name")?).await?),
            "share" => {
                let (table, to) = (arg_str(&args, "table")?, arg_str(&args, "to")?);
                if to != "public" {
                    fg_store::auth::check_name("organization", to)?;
                }
                if host.catalog.table(table).await?.is_none()
                    && host.catalog.view(table).await?.is_none()
                {
                    return Err(Error::NotFound(format!(
                        "no table {table:?} in project {project:?}"
                    )));
                }
                match args["revoke"].as_bool().unwrap_or(false) {
                    true => host.catalog.unshare(table, to).await?,
                    false => host.catalog.share(table, to).await?,
                }
                Value::Null
            }
            "set_secret" => {
                host.set_secret(arg_str(&args, "name")?, arg_str(&args, "value")?)
                    .await?;
                Value::Null
            }
            "remove_project" => {
                host.remove_project().await?;
                self.projects.lock().await.remove(project);
                self.forget_project_record(project);
                let cache = self.opts.cache_dir.join(project);
                match std::fs::remove_dir_all(&cache) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e)?,
                    _ => {}
                }
                Value::Null
            }
            "remove_secret" => {
                host.remove_secret(arg_str(&args, "name")?).await?;
                Value::Null
            }
            "job_graph" => json!(host.job_graph(arg_str(&args, "job")?).await?),
            "job_code" => {
                let job = arg_str(&args, "job")?;
                host.own_job(job).await?;
                json!(host.job_code(job).await?)
            }
            "drop_table" => {
                host.drop_table(arg_str(&args, "name")?).await?;
                Value::Null
            }
            "delete_recipe" => {
                host.delete_recipe(arg_str(&args, "table")?, arg_str(&args, "column")?)
                    .await?;
                Value::Null
            }
            "table_uri" => json!(host.table_uri(arg_str(&args, "table")?)),
            "store_uri" => json!(host.store.uri()),
            "gc" => {
                let retention = fg_store::cache::retention(args["retention"].as_str())?;
                host.collect_now(retention, args["target"].as_str())
                    .await?
                    .to_json()
            }
            "stop_worker" => json!(self.stop_worker(project, arg_str(&args, "worker")?).await?),
            other => return Err(Error::Protocol(format!("unknown call {other:?}"))),
        };
        Ok(v)
    }

    /// Tell every node runtime about an edit, so jobs reading the table live see it.
    pub(super) async fn edited(
        &self,
        project: &str,
        host: &ProjectHost,
        table: &str,
        version: u64,
    ) {
        let Some(c) = host.tables.changes_since(table, version.saturating_sub(1)) else {
            return;
        };
        let msg = Message::Request {
            seq: 0,
            method: "edit".into(),
            args: json!({
                "project": project,
                "table": table,
                "version": c.version,
                "written": c.written,
                "deleted": c.deleted,
            }),
        };
        for n in self.project_nodes(project) {
            let _ = n.peer.send_message(msg.clone()).await;
        }
    }

    /// A client's query that reads only catalog-backed system tables (`fg_store::sql::table_data`
    /// is empty): answered from the catalog here, so it needs no node runtime. Its rows are
    /// the catalog's records, in one batch. Every other query runs on a node (`data_node`).
    pub(super) async fn catalog_sql(
        &self,
        project: &str,
        args: &Value,
    ) -> Result<(Value, Option<RecordBatch>)> {
        let params = fg_store::sql::Params::from_json(args["params"].as_str())?;
        let query = fg_store::sql::bind(arg_str(args, "query")?, &params)?;
        let data = fg_store::sql::table_data(&query)?;
        if !data.is_empty() {
            return Err(Error::Planning(format!(
                "the coordinator answers queries of fg.jobs, fg.ops, fg.recipes, fg.tables and fg.workers only; {} run on a node runtime (`data_node`)",
                data.join(", ")
            )));
        }
        let host = self.project(project).await?;
        let stream = host
            .sql
            .query(
                &query,
                &fg_store::sql::Params::None,
                &fg_store::sql::Snapshot::default(),
            )
            .await?;
        let schema = stream.schema();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(stream)
            .await
            .map_err(Error::sql)?;
        let batch =
            datafusion::arrow::compute::concat_batches(&schema, &batches).map_err(Error::sql)?;
        Ok((Value::Null, Some(batch)))
    }

    /// A node runtime for a client's data requests (`p.sql`, uploads, `p.get` of files and
    /// values), so table and blob bytes never pass through the coordinator: the project's
    /// ready nodes in turn, with a one-time ticket the node checks with `check_ticket`.
    /// With none connected, it waits for one up to `FG_REJOIN_GRACE_MS` (node runtimes
    /// rejoin a restarted coordinator within it).
    pub(super) async fn data_node(&self, project: &str, access: &Access) -> Result<Value> {
        let deadline = std::time::Instant::now() + rejoin_grace();
        // Queries, uploads and downloads may touch any of the project's store roots.
        let host = self.project(project).await?;
        let stores: BTreeMap<String, fg_protocol::StoreUse> = host
            .tables
            .other_stores()
            .iter()
            .map(|s| {
                let id = s.id().to_string();
                (
                    s.uri().to_string(),
                    fg_protocol::StoreUse {
                        id,
                        datasets: BTreeSet::new(),
                    },
                )
            })
            .collect();
        self.ensure_seen(project, &stores).await;
        let roots: Vec<(&str, &fg_protocol::StoreUse)> =
            stores.iter().map(|(u, s)| (u.as_str(), s)).collect();
        let nodes = loop {
            let ready = self.ready_nodes(project);
            let nodes: Vec<Arc<NodeEntry>> =
                ready.iter().filter(|n| sees(n, &roots)).cloned().collect();
            if !nodes.is_empty() {
                break nodes;
            }
            if !ready.is_empty() {
                return Err(Error::Planning(format!(
                    "no node runtime of project {project:?} sees all its stores, and queries and uploads run on one: {}",
                    roots
                        .iter()
                        .map(|(u, s)| {
                            let why: Vec<String> = ready
                                .iter()
                                .filter_map(|n| {
                                    unseen(n, u, &s.id).map(|w| format!("{}: {w}", n.host))
                                })
                                .collect();
                            format!("{u} ({})", why.join("; "))
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            if std::time::Instant::now() >= deadline {
                return Err(Error::Planning(format!(
                    "no node runtime serving project {project:?} is connected (start `fg node`): queries of tables, views, fg.calls, fg.errors, fg.logs, fg.edges, fg.nodes and fg.projects, and uploads and downloads, run on one"
                )));
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        let scope = match access.sees_cluster() {
            true => fg_store::system::Scope::Cluster,
            false => fg_store::system::Scope::Org,
        };
        // A client that sees the cluster gets its fleet rows only through a node serving
        // every organization.
        let operators: Vec<Arc<NodeEntry>> = nodes
            .iter()
            .filter(|n| fleet::serves_every_org(&n.access))
            .cloned()
            .collect();
        let nodes = match scope {
            fg_store::system::Scope::Cluster if !operators.is_empty() => operators,
            _ => nodes,
        };
        let n = &nodes[self.next_data_node.fetch_add(1, Ordering::Relaxed) as usize % nodes.len()];
        let addr = n.addr.as_deref().unwrap_or_default();
        Ok(json!({"addr": addr, "ticket": self.ticket(project, addr, scope)?}))
    }

    pub(super) async fn submit(
        &self,
        project: &str,
        host: &Arc<ProjectHost>,
        mut req: RunRequest,
    ) -> Result<String> {
        fg_store::sql::resolve_writers(&host.catalog, &mut req.graph).await?;
        // Workers must fit the cluster before anything is recorded.
        let probe = JobPlan {
            job_id: String::new(),
            graph: req.graph.clone(),
            listed: Default::default(),
            live_tables: Default::default(),
            fixed: Default::default(),
            recipes: Default::default(),
            refresh: Default::default(),
            slices: Default::default(),
            limit: None,
            codes: Default::default(),
            follow: false,
            calls: Default::default(),
            loops: Default::default(),
            bundle: req.bundle.clone(),
            code: None,
            declared: Default::default(),
            partition: None,
            split_rows: false,
            cache_versions: Default::default(),
            heads: Default::default(),
            sizes: Default::default(),
            manifests: Default::default(),
            files: Default::default(),
            blobs: Default::default(),
            coverage: Default::default(),
            partitions: 1024,
            new_tables: Default::default(),
            split: None,
            idle_ms: None,
            stores: host.plan_stores(&req.graph).await?,
        };
        self.ensure_seen(project, &probe.stores).await;
        // Nodes updating to the cluster's version take the job once they run it.
        self.plan_placement(project, &probe, self.ready_nodes(project))?;
        let plan = host.plan(req).await?;
        let id = plan.job_id.clone();
        self.jobs.lock().unwrap().insert(
            id.clone(),
            JobEntry {
                project: project.to_string(),
                plan,
                generation: 0,
                home: None,
                redone: false,
                chunks: None,
                placed: Vec::new(),
                produced: BTreeMap::new(),
                cancelled: false,
            },
        );
        // Every listed cell is a hit at the planned heads: no node runs it.
        if host.coordinator.end_noop(&id).await? {
            host.finish(&id, JobOutcome::Succeeded).await?;
            self.jobs.lock().unwrap().remove(&id);
            self.save()?;
            self.job_done(&id).await;
            return Ok(id);
        }
        if let Err(e) = self.lease(&id).await {
            host.finish(&id, JobOutcome::Failed(e.to_string())).await?;
            self.jobs.lock().unwrap().remove(&id);
            self.save()?;
            return Err(e);
        }
        Ok(id)
    }
}
