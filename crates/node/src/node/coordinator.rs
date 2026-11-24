use super::*;

impl NodeHost {
    /// What this node sees at a store root: its store_id after a probe write, or why not.
    pub(super) async fn see_store(uri: &str) -> Value {
        match fg_store::Store::see(uri).await {
            Ok(id) => json!({"id": id}),
            Err(why) => json!({"unseen": why.to_string()}),
        }
    }

    /// Probe `uris` and keep probing every store root asked about, reporting each change
    /// to the coordinator (design §7: a node that loses a store stops reporting it).
    pub(super) fn watch_stores(self: Arc<Self>, uris: Vec<String>) {
        let every = Duration::from_millis(
            std::env::var("FG_STORE_PROBE_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2000),
        );
        tokio::spawn(async move {
            {
                let mut stores = self.stores.lock().await;
                for u in uris {
                    stores.entry(u).or_insert(Value::Null);
                }
            }
            loop {
                let uris: Vec<String> = self.stores.lock().await.keys().cloned().collect();
                let mut changed = serde_json::Map::new();
                for u in uris {
                    let seen = NodeHost::see_store(&u).await;
                    let mut stores = self.stores.lock().await;
                    if stores.get(&u) != Some(&seen) {
                        stores.insert(u.clone(), seen.clone());
                        changed.insert(u, seen);
                    }
                }
                if !changed.is_empty() {
                    let report = json!({"node": self.id, "seen": changed});
                    if let Err(e) = self.coord.call("stores", report).await {
                        tracing::warn!("reporting store roots: {e}");
                    }
                }
                tokio::time::sleep(every).await;
            }
        });
    }

    /// Ask the coordinator every `UPDATE_POLL` which fieldgraph version the cluster runs
    /// (`fg update`); on another one, once this node holds no work, stop its workers,
    /// install that version and restart on it. A failed update is tried again after
    /// `UPDATE_RETRY`.
    pub(super) fn follow_version(self: Arc<Self>) {
        use fg_core::update::{VERSION, update_to};
        tokio::spawn(async move {
            let mut failed: Option<(String, std::time::Instant)> = None;
            loop {
                tokio::time::sleep(UPDATE_POLL).await;
                let Ok(r) = self.coord.call("update", json!({"node": self.id})).await else {
                    continue;
                };
                let Some(v) = r["version"].as_str().filter(|v| *v != VERSION) else {
                    continue;
                };
                let retry = failed
                    .as_ref()
                    .is_none_or(|(f, at)| f != v || at.elapsed() >= UPDATE_RETRY);
                if !retry || r["now"] != true || !self.jobs.lock().unwrap().is_empty() {
                    continue;
                }
                tracing::info!("the cluster runs fieldgraph {v}, this node {VERSION}: updating");
                self.stop_idle_processes();
                let version = v.to_string();
                let e = match tokio::task::spawn_blocking(move || update_to(&version)).await {
                    Ok(Ok(never)) => match never {},
                    Ok(Err(e)) => e,
                    Err(e) => Error::Worker(e.to_string()),
                };
                tracing::error!("staying on fieldgraph {VERSION}: {e}");
                failed = Some((v.to_string(), std::time::Instant::now()));
            }
        });
    }

    /// The coordinator asks what this node sees at store roots: probed now, and watched
    /// from now on.
    pub(super) async fn probe_stores(&self, uris: Vec<String>) -> Value {
        let mut out = serde_json::Map::new();
        for u in uris {
            let seen = NodeHost::see_store(&u).await;
            self.stores.lock().await.insert(u.clone(), seen.clone());
            out.insert(u, seen);
        }
        Value::Object(out)
    }

    /// Dial the coordinator until it answers, rejoin under this node's id with the jobs it
    /// runs, and swap the connection in.
    pub(super) async fn rejoin(&self, addr: &str) -> tokio::sync::mpsc::Receiver<Frame> {
        let mut delay = Duration::from_millis(100);
        loop {
            let jobs: Vec<(String, u64)> = self
                .jobs
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, j)| j.whole.load(Ordering::SeqCst))
                .map(|(id, j)| (id.clone(), j.generation.load(Ordering::SeqCst)))
                .collect();
            match join_coordinator(&self.opts, Some(&self.id), jobs).await {
                Ok((peer, incoming, _)) => {
                    match peer
                        .call("ready", json!({"node": self.id, "listen": addr}))
                        .await
                    {
                        Ok(_) => {
                            self.coord.replace(peer);
                            tracing::info!(node = %self.id, "rejoined the coordinator");
                            if let Err(e) = self.catch_up_edits().await {
                                tracing::warn!("catching up live tables after rejoin: {e}");
                            }
                            return incoming;
                        }
                        Err(e) => tracing::warn!("rejoining: {e}"),
                    }
                }
                Err(e) => tracing::debug!("coordinator not back yet: {e}"),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(2));
        }
    }

    /// Edits of live tables made while the coordinator could not forward them: the
    /// difference between the version each running job last saw and the store's latest.
    pub(super) async fn catch_up_edits(&self) -> Result<()> {
        let live: Vec<(String, String)> = self
            .jobs
            .lock()
            .unwrap()
            .values()
            .flat_map(|j| {
                j.plan
                    .live_tables
                    .iter()
                    .map(|t| (j.project.clone(), t.clone()))
            })
            .collect();
        for (project, table) in live {
            let Some(pn) = self.projects.lock().await.get(&project).cloned() else {
                continue;
            };
            let seen = *pn.tables.subscribe(&table).borrow();
            let Some(latest) = pn.tables.latest_version(&table).await? else {
                continue;
            };
            if latest <= seen || seen == 0 {
                continue;
            }
            let old = pn.tables.at(&table, seen).await?;
            let new = pn.tables.at(&table, latest).await?;
            match fg_store::tables::diff_versions(
                &old,
                &new,
                fg_store::cache::hash_row_values,
                DIFF_ROWS,
            )
            .await?
            {
                Diff::Rows(d) => pn.tables.record_edit(&table, latest, d.changed, d.deleted),
                Diff::TooLarge => pn.tables.record_reset(&table, latest),
            }
        }
        Ok(())
    }

    pub(super) async fn handle_coordinator(self: Arc<Self>, frame: Frame) {
        let node = self;
        {
            match frame.message {
                Message::Lease {
                    project,
                    store,
                    catalog,
                    home,
                    placement,
                    plan,
                    generation,
                    credentials,
                    chunked,
                    given,
                } => {
                    // Registered in frame order, so a `Cancel` sent after the lease finds it.
                    let whole = home == node.id && !chunked && plan.split.is_none();
                    let registered = node.register(
                        &project, &plan, placement, generation, whole, chunked, given,
                    );
                    let me = node.clone();
                    tokio::spawn(async move {
                        let (p, job) = (project.clone(), plan.job_id.clone());
                        let lease = Leased {
                            project,
                            store,
                            credentials,
                            catalog,
                            home,
                            chunked,
                        };
                        let leased = match registered {
                            Ok(r) => me.clone().lease(lease, r, *plan).await,
                            Err(e) => Err(e),
                        };
                        if let Err(e) = leased {
                            // A job this node cannot take (its workers' env does not build,
                            // its policy rejects a step) fails instead of waiting.
                            tracing::error!("lease of {job} failed: {e}");
                            me.jobs.lock().unwrap().remove(&job);
                            let _ = me
                                .coord
                                .call(
                                    "finished",
                                    json!({
                                        "project": p,
                                        "job": job,
                                        "generation": generation,
                                        "status": "failed",
                                        "error": e.to_string(),
                                        // No steps ran to record why in `fg.errors`.
                                        "unrecorded": e.kind(),
                                    }),
                                )
                                .await;
                        }
                    });
                }
                Message::Cancel { job } => node.cancel(&job).await,
                Message::Request { seq, method, args } if method == "probe_stores" => {
                    let me = node.clone();
                    tokio::spawn(async move {
                        let uris = serde_json::from_value(args["uris"].clone()).unwrap_or_default();
                        let seen = me.probe_stores(uris).await;
                        let _ = me.coord.current().reply(seq, Ok(seen)).await;
                    });
                }
                Message::Request { seq, method, args }
                    if method == "worker_jobs" || method == "stop_worker" =>
                {
                    let project = args["project"].as_str().unwrap_or_default();
                    let worker = args["worker"].as_str().unwrap_or_default();
                    let held = node.worker_jobs(project, worker);
                    let v = match method.as_str() {
                        "stop_worker" if held.is_empty() => {
                            Ok(json!(node.stop_worker(project, worker)))
                        }
                        "stop_worker" => Err(Error::Worker(format!(
                            "worker {worker} runs jobs {}",
                            held.join(", ")
                        ))),
                        _ => Ok(json!(held)),
                    };
                    let _ = node.coord.current().reply(seq, v).await;
                }
                Message::Request { method, args, .. } if method == "job_done" => {
                    let job = args["job"].as_str().unwrap_or_default().to_string();
                    let gone = node.jobs.lock().unwrap().remove(&job);
                    if let Some(j) = gone {
                        node.clone().job_ended(j.project.clone(), &j.plan);
                    }
                }
                Message::Request { method, args, .. } if method == "edit" => {
                    let project = args["project"].as_str().unwrap_or_default();
                    if let Some(pn) = node.projects.lock().await.get(project) {
                        let ids = |k: &str| -> Vec<String> {
                            serde_json::from_value(args[k].clone()).unwrap_or_default()
                        };
                        pn.tables.record_edit(
                            args["table"].as_str().unwrap_or_default(),
                            args["version"].as_u64().unwrap_or(0),
                            ids("written"),
                            ids("deleted"),
                        );
                    }
                }
                _ => {}
            }
        }
    }

    pub(super) async fn project(
        self: &Arc<Self>,
        name: &str,
        (store, credentials): (String, Option<StoreOptions>),
        catalog: &str,
    ) -> Result<Arc<ProjectNode>> {
        let mut projects = self.projects.lock().await;
        if let Some(p) = projects.get(name) {
            return Ok(p.clone());
        }
        let cache = self.opts.run_dir.join("cache").join(name);
        let credentials = credentials.map(|first| {
            Arc::new(Credentials::new(Arc::new(LeasedCredentials {
                coord: self.coord.clone(),
                project: name.to_string(),
                first: Mutex::new(Some(first)),
            })))
        });
        let store = Store::open_with(&store, &cache, credentials).await?;
        store.lance().name_versions();
        let cat = Catalog::open(catalog, name, store.uri()).await?;
        let tables = Arc::new(Tables::new(store.clone()));
        tables.load_placement(&cat).await?;
        let sql = Arc::new(SqlEngine::new(
            tables.clone(),
            cat.clone(),
            self.memory.clone(),
        ));
        sql.serve_fleet(Arc::new(CoordFleet {
            coord: self.coord.clone(),
            project: name.to_string(),
        }));
        sql.serve_projects(Arc::new(Siblings {
            node: Arc::downgrade(self),
            org: fg_store::auth::org_of(name).to_string(),
        }));
        let log = NodeLog::start(
            name.to_string(),
            self.id.clone(),
            store.clone(),
            tables.clone(),
            self.coord.clone(),
            self.opts.config.commit_interval,
            self.opts.config.commit_bytes,
            &self.memory,
        );
        let p = Arc::new(ProjectNode {
            tables,
            catalog: cat,
            sql,
            store,
            log,
            actors: Arc::default(),
        });
        projects.insert(name.to_string(), p.clone());
        Ok(p)
    }

    /// Start this machine's share of a job's workers.
    pub(super) async fn start_share(
        self: &Arc<Self>,
        job: &Arc<JobState>,
        pn: &ProjectNode,
    ) -> Result<()> {
        for p in job.placement().iter().filter(|p| p.node == self.id) {
            let spec = job
                .specs
                .iter()
                .find(|s| s.name == p.worker)
                .cloned()
                .ok_or_else(|| {
                    Error::Planning(format!("placement names unknown worker {}", p.worker))
                })?;
            self.ensure_workers(&job.project, &spec, p.count, pn, &job.plan)
                .await?;
        }
        self.assign_all(job).await;
        Ok(())
    }
}
