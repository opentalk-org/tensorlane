use super::placement::record_failure;
use super::stores::lease_roots;
use super::*;

impl Server {
    pub(super) async fn join(
        &self,
        peer: &Arc<Peer>,
        args: &Value,
        access: &Access,
    ) -> Result<Value> {
        let j: Join = parse(args)?;
        // A node token decides the host labels and the policy; the node's own policy file
        // applies when its token has none.
        let (labels, policy) = match access {
            Access::Token {
                grant: Grant::Node { hosts, policy, .. },
                ..
            } => (
                if hosts.is_empty() {
                    j.labels
                } else {
                    hosts.clone()
                },
                policy.clone().or(j.policy),
            ),
            _ => (j.labels, j.policy),
        };
        // A node runtime rejoining after a coordinator restart keeps its id, and the jobs it
        // still runs stay its own under their generation (lease clocks paused meanwhile). A
        // restarted node runtime keeps its id too, with no jobs: the leases it held went back
        // to the queue when it left.
        let previous = args["node"]
            .as_str()
            .filter(|id| {
                id.strip_prefix(&format!("node-{}-", j.host))
                    .is_some_and(|n| n.parse::<u64>().is_ok())
            })
            .filter(|id| !self.nodes.lock().unwrap().contains_key(*id))
            .map(str::to_string);
        let id = previous.clone().unwrap_or_else(|| {
            loop {
                let n = self.next_node.fetch_add(1, Ordering::Relaxed);
                let id = format!("node-{}-{n}", j.host);
                if !self.nodes.lock().unwrap().contains_key(&id) {
                    break id;
                }
            }
        });
        if previous.is_some() {
            let running: Vec<(String, u64)> =
                serde_json::from_value(args["jobs"].clone()).unwrap_or_default();
            let mut adopted = Vec::new();
            let mut cancelled = Vec::new();
            let mut ended = Vec::new();
            {
                let mut jobs = self.jobs.lock().unwrap();
                for (job, generation) in running {
                    let Some(e) = jobs
                        .get_mut(&job)
                        .filter(|e| e.generation == generation && e.home.is_none())
                    else {
                        // Ended meanwhile, or leased again elsewhere: the node stops it.
                        ended.push(job);
                        continue;
                    };
                    if e.cancelled {
                        cancelled.push((job.clone(), e.project.clone(), e.plan.clone()));
                        jobs.remove(&job);
                        continue;
                    }
                    tracing::info!(%job, node = %id, generation, "adopted after rejoin");
                    e.home = Some(id.clone());
                    adopted.push((e.project.clone(), e.plan.clone()));
                }
            }
            for job in ended {
                tracing::info!(%job, node = %id, "ended while its node was away");
                let _ = peer.send_message(Message::Cancel { job }).await;
            }
            for (project, plan) in adopted {
                self.project(&project)
                    .await?
                    .coordinator
                    .adopt(&plan)
                    .await?;
            }
            // A cancel the node may have missed while it was away: it ends the job now.
            if !cancelled.is_empty() {
                self.save()?;
            }
            for (job, project, plan) in cancelled {
                let _ = peer
                    .send_message(Message::Cancel { job: job.clone() })
                    .await;
                let host = self.project(&project).await?;
                host.coordinator.adopt(&plan).await?;
                host.finish(&job, JobOutcome::Cancelled).await?;
                self.job_done(&job).await;
            }
        }
        let identity = self.authority.issue(
            &id,
            &local_names(&[j.names.as_slice(), std::slice::from_ref(&j.host)].concat()),
        )?;
        if let Some(token) = access.token_id() {
            self.registry
                .bind_cert(&cert_der(&identity.cert_pem)?, token)?;
        }
        let addr = args["listen"].as_str().map(str::to_string);
        tracing::info!(node = %id, host = %j.host, ?labels, policy = policy.is_some(), "node joined");
        self.rejoined(&j.host);
        self.nodes.lock().unwrap().insert(
            id.clone(),
            Arc::new(NodeEntry {
                id: id.clone(),
                host: j.host,
                labels: labels.clone(),
                resources: j.resources,
                addr,
                peer: peer.clone(),
                access: access.clone(),
                policy,
                stores: Arc::default(),
                started: now_micros(),
                memory: j.memory,
                version: j.version,
                sent_blobs: Arc::default(),
            }),
        );
        // The store roots of the projects it serves: it probes them and reports what it sees.
        let mut stores: BTreeSet<String> = BTreeSet::new();
        for (name, host) in self.projects.lock().await.iter() {
            if access.allows(name) {
                stores.extend(
                    host.tables
                        .other_stores()
                        .iter()
                        .map(|s| s.uri().to_string()),
                );
            }
        }
        Ok(json!({
            "node": id,
            "cert": identity.cert_pem,
            "key": identity.key_pem,
            "ca": self.authority.cert_pem,
            "labels": labels,
            "stores": stores,
            "org": access.org(),
        }))
    }

    /// A node reports where peers reach it; then it gets work.
    pub(super) async fn node_ready(&self, node: &str, listen: Option<String>) -> Result<()> {
        {
            let mut nodes = self.nodes.lock().unwrap();
            let e = nodes
                .get(node)
                .ok_or_else(|| Error::NotFound(format!("node {node}")))?;
            let updated = NodeEntry {
                addr: listen,
                ..NodeEntry::clone(e)
            };
            nodes.insert(node.to_string(), Arc::new(updated));
        }
        self.lease_waiting().await;
        // A node runtime that joins takes part in the partitioned jobs under way.
        let chunked: Vec<String> = self
            .jobs
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, j)| {
                j.chunks
                    .as_ref()
                    .is_some_and(|c| !c.stopping() && matches!(c.home, HomePart::None))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for job in chunked {
            if let Err(e) = self.join_chunked(&job, node).await {
                tracing::warn!(%job, %node, "cannot add node to partitioned job: {e}");
            }
        }
        Ok(())
    }

    /// Send one node runtime the lease of a partitioned job.
    pub(super) async fn join_chunked(&self, job: &str, node: &str) -> Result<()> {
        let Some((project, plan, generation)) = self
            .jobs
            .lock()
            .unwrap()
            .get(job)
            .map(|j| (j.project.clone(), j.plan.clone(), j.generation))
        else {
            return Ok(());
        };
        let host = self.project(&project).await?;
        let nodes = self.working_nodes(&project);
        let Some(n) = nodes.iter().find(|n| n.id == node) else {
            return Ok(());
        };
        self.ensure_seen(&project, &plan.stores).await;
        if !sees(n, &lease_roots(&plan)) {
            return Ok(());
        }
        let placement = self.place(&plan, n, &nodes)?;
        let credentials = host.store.dataset_options().await?;
        n.peer
            .send_message(Message::Lease {
                project,
                credentials,
                store: host.store.uri().to_string(),
                catalog: host.catalog_url.clone(),
                home: n.id.clone(),
                placement,
                plan: Box::new(plan),
                generation,
                chunked: true,
                given: vec![],
            })
            .await
    }

    pub(super) async fn node_left(&self, node: &str) {
        let left = self.nodes.lock().unwrap().remove(node);
        if let Some(n) = left {
            self.depart(&n);
        }
        tracing::warn!(%node, "node left; re-leasing its jobs");
        let affected = {
            let mut jobs = self.jobs.lock().unwrap();
            // Partition leases of the lost node go back to the queue, under new generations
            // when they are handed out again.
            for j in jobs.values_mut() {
                if let Some(c) = j.chunks.as_mut() {
                    let (lost, kept): (Vec<_>, Vec<_>) =
                        c.running.drain(..).partition(|l| l.node == node);
                    c.running = kept;
                    j.redone |= !lost.is_empty();
                    for l in lost.into_iter().rev() {
                        c.queue.push_front(l.range);
                    }
                    self.leases_changed.notify_waiters();
                }
            }
            // A split job's home node holds the merge of every lease's rows: the job fails.
            let orphaned: Vec<(String, String)> = jobs
                .iter()
                .filter(|(_, j)| {
                    j.home.as_deref() == Some(node)
                        && j.chunks
                            .as_ref()
                            .is_some_and(|c| matches!(c.home, HomePart::Running))
                })
                .map(|(id, j)| (id.clone(), j.project.clone()))
                .collect();
            for (id, _) in &orphaned {
                jobs.remove(id);
            }
            let affected = jobs
                .iter_mut()
                .filter(|(_, j)| j.chunks.is_none() && j.home.as_deref() == Some(node))
                .map(|(id, j)| {
                    j.home = None;
                    id.clone()
                })
                .collect();
            let replace: Vec<String> = jobs
                .iter()
                .filter(|(_, j)| j.home.is_some() && j.placed.iter().any(|n| n == node))
                .map(|(id, _)| id.clone())
                .collect();
            (affected, replace, orphaned)
        };
        let (affected, replace, orphaned): (Vec<String>, Vec<String>, _) = affected;
        for (id, project) in orphaned {
            tracing::warn!(job = %id, %node, "the home node of a split job was lost");
            let _ = self.save();
            if let Ok(host) = self.project(&project).await {
                let lost =
                    format!("the node runtime running its non-per-row steps ({node}) was lost");
                record_failure(&host, &id, "NodeLost", &lost).await;
                let _ = host.finish(&id, JobOutcome::Failed(lost)).await;
            }
            self.job_done(&id).await;
        }
        for id in replace {
            if let Err(e) = self.place_again(&id).await {
                tracing::warn!(job = %id, "placing workers again: {e}");
            }
        }
        if !affected.is_empty() {
            self.lease_waiting().await;
        }
    }

    /// Lease every job without a live home node to the nodes now connected.
    pub(super) async fn lease_waiting(&self) {
        let waiting: Vec<String> = self
            .jobs
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, j)| j.home.is_none())
            .filter(|(id, j)| {
                j.generation == 0
                    || !self.reloaded.contains(*id)
                    || std::time::Instant::now() >= self.rejoin_until
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in waiting {
            if let Err(e) = self.lease(&id).await {
                tracing::warn!(job = %id, "cannot lease yet: {e}");
            }
        }
    }

    /// `fg worker stop`: stop `project`'s worker `worker` on every node now, unless a job
    /// holds its processes. How many processes stopped.
    pub(super) async fn stop_worker(&self, project: &str, worker: &str) -> Result<u64> {
        let nodes: Vec<Arc<NodeEntry>> = self
            .project_nodes(project)
            .into_iter()
            .filter(|n| !n.peer.is_closed())
            .collect();
        let args = json!({"project": project, "worker": worker});
        let mut held = BTreeSet::new();
        for n in &nodes {
            let jobs: Vec<String> =
                serde_json::from_value(n.peer.call("worker_jobs", args.clone()).await?)
                    .map_err(Error::protocol)?;
            held.extend(jobs);
        }
        if !held.is_empty() {
            return Err(Error::Worker(format!(
                "worker {worker:?} of project {project:?} runs for jobs {}: cancel them first",
                held.into_iter().collect::<Vec<_>>().join(", ")
            )));
        }
        let mut stopped = 0;
        for n in &nodes {
            stopped += n
                .peer
                .call("stop_worker", args.clone())
                .await?
                .as_u64()
                .unwrap_or(0);
        }
        Ok(stopped)
    }

    /// Nodes that are up and serve `project`.
    pub(super) fn ready_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| n.addr.is_some() && !n.peer.is_closed() && n.access.allows(project))
            .cloned()
            .collect()
    }

    /// Ready nodes that take new work: those on the cluster's version (`fg update`). The
    /// others still serve queries and uploads, and finish what they run.
    pub(super) fn working_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        let mut nodes = self.ready_nodes(project);
        nodes.retain(|n| self.current(n));
        nodes
    }

    /// Nodes that serve `project`, up or not (they learn about its edits and jobs).
    pub(super) fn project_nodes(&self, project: &str) -> Vec<Arc<NodeEntry>> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| n.access.allows(project))
            .cloned()
            .collect()
    }
}
