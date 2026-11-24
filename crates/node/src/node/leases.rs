use super::*;

impl NodeHost {
    /// Take a leased job into `jobs`: a new one, or one this node runs already (a re-lease
    /// moves its generation and placement).
    pub(super) fn register(
        &self,
        project: &str,
        plan: &JobPlan,
        placement: Vec<Placement>,
        generation: u64,
        whole: bool,
        chunked: bool,
        given: Vec<serde_json::Value>,
    ) -> Result<Registered> {
        let job_id = &plan.job_id;
        let mut jobs = self.jobs.lock().unwrap();
        if let Some(j) = jobs.get(job_id) {
            j.given.lock().unwrap().extend(given);
            j.generation.store(generation, Ordering::SeqCst);
            j.whole.store(whole, Ordering::SeqCst);
            *j.placement.lock().unwrap() = placement;
            if chunked && !j.leasing.swap(true, Ordering::SeqCst) {
                return Ok(Registered::Leasing(j.clone()));
            }
            return Ok(Registered::Running(j.clone()));
        }
        let specs = worker_specs(plan);
        if let Some(policy) = &self.opts.policy {
            for p in placement.iter().filter(|p| p.node == self.id) {
                if let Some(spec) = specs.iter().find(|s| s.name == p.worker)
                    && let Some(why) = policy_rejects(&Some(policy.clone()), spec, plan)
                {
                    return Err(Error::PermissionDenied(format!(
                        "host policy rejects worker {:?} of {job_id}: {why}",
                        spec.name
                    )));
                }
            }
        }
        let job = Arc::new(JobState {
            project: project.to_string(),
            plan: plan.clone(),
            generation: AtomicU64::new(generation),
            whole: AtomicBool::new(whole),
            leasing: AtomicBool::new(chunked),
            given: Mutex::new(given.into()),
            covers: Mutex::default(),
            placement: Mutex::new(placement),
            specs,
            cancelled: AtomicBool::new(false),
            inbox: plan
                .split
                .as_ref()
                .filter(|s| s.home == self.id)
                .map(|_| Arc::new(Inbox::new(&self.memory))),
        });
        jobs.insert(job_id.clone(), job.clone());
        drop(jobs);
        self.job_added.notify_waiters();
        Ok(Registered::New(job))
    }

    pub(super) async fn lease(
        self: Arc<Self>,
        lease: Leased,
        registered: Registered,
        plan: JobPlan,
    ) -> Result<()> {
        let Leased {
            project,
            store,
            credentials,
            catalog,
            home,
            chunked,
        } = lease;
        let store = (store, credentials);
        let job_id = plan.job_id.clone();
        let job = match registered {
            Registered::Running(j) => {
                let pn = self.project(&project, store, &catalog).await?;
                return self.start_share(&j, &pn).await;
            }
            Registered::New(j) | Registered::Leasing(j) => j,
        };
        let pn = self.project(&project, store, &catalog).await?;
        // Where the coordinator placed the plan's datasets as it planned the job: only a job
        // with datasets in other store roots, or a node that placed some, asks the catalog.
        if !plan.stores.is_empty() || pn.tables.has_placement() {
            pn.tables.load_placement(&pn.catalog).await?;
        }
        // Edits of live tables reach this node from the coordinator from now on; the
        // journal starts at the version the table has now.
        for t in &plan.live_tables {
            if let Some(v) = pn.tables.latest_version(t).await? {
                pn.tables.record_edit(t, v, vec![], vec![]);
            }
        }

        self.start_share(&job, &pn).await?;

        // The home node runs the job's steps (all of them, or a split job's non-per-row
        // ones); partition leases run on every node told so.
        let whole = home == self.id && (!chunked || plan.split.is_some());
        if !whole && !chunked {
            return Ok(());
        }
        // Progress goes to the coordinator, all of it before `finished`.
        let progress = Arc::new(ProgressReports {
            coord: self.coord.clone(),
            project: project.clone(),
            job: job_id.clone(),
            pending: Mutex::default(),
            wake: Notify::new(),
            sending: tokio::sync::Mutex::new(()),
        });
        let reporter = tokio::spawn({
            let progress = progress.clone();
            async move {
                loop {
                    progress.wake.notified().await;
                    progress.send().await;
                }
            }
        });
        let _stop_reporter = AbortOnDrop(reporter);
        let flush = progress.clone();
        let control: Arc<dyn ControlPlane> = Arc::new(RemoteControl {
            node: self.clone(),
            project: project.clone(),
            job: job.clone(),
            progress,
        });
        let runtime = |partitions: Option<PartitionRange>,
                       lease: Option<u64>,
                       split: Option<SplitSide>,
                       end: Option<LeaseEnd>| NodeRuntime {
            tables: pn.tables.clone(),
            sql: pn.sql.clone(),
            workers: Arc::new(JobPool::new(self.clone(), job.clone())),
            config: self.opts.config.clone(),
            memory: self.memory.clone(),
            actors: pn.actors.clone(),
            log: Some(Arc::new(JobLog {
                log: pn.log.clone(),
                job: job.clone(),
                partitions,
                generation: lease,
                end,
            })),
            split,
        };
        let leases = async {
            if !chunked {
                return Ok::<_, Error>(());
            }
            let _done = Leasing(&job);
            // A split job's leases run its per-row part and push its rows to the home node.
            let part = plan.producer_part().unwrap_or_else(|| plan.clone());
            // Partition leases until the coordinator has none left for us. A lease's last
            // writes wait for the node's next tick while the next lease runs; the log goes
            // at once when the coordinator has no next lease for this node, or when three
            // leases ended within one interval.
            let more = Arc::new(AtomicBool::new(true));
            let mut ending: std::collections::VecDeque<AbortOnDrop<Result<()>>> =
                Default::default();
            // Leases that ran and whose end is on its way to the coordinator: the next one
            // starts meanwhile.
            let mut reporting: Vec<AbortOnDrop<Result<()>>> = Vec::new();
            loop {
                let asked = job.generation.load(Ordering::SeqCst);
                let given = job.given.lock().unwrap().pop_front();
                let next = match given {
                    Some(next) => next,
                    None => {
                        self.coord
                            .call(
                                "next_chunk",
                                // Ended leases' writes go once no lease is left: the answer
                                // waits for one only when none waits to be sent.
                                json!({
                                    "project": project,
                                    "job": job_id,
                                    "node": self.id,
                                    "hold": ending.is_empty(),
                                }),
                            )
                            .await?
                    }
                };
                // Under the lock `register` takes: a lease of the job after this either
                // finds the loop running or starts it again.
                let over = job.cancelled.load(Ordering::SeqCst)
                    || (next.is_null() && {
                        let _jobs = self.jobs.lock().unwrap();
                        let ended = job.generation.load(Ordering::SeqCst) == asked;
                        if ended {
                            job.leasing.store(false, Ordering::SeqCst);
                        }
                        ended
                    });
                let wait = next["wait"].as_bool() == Some(true);
                if over || wait {
                    end_now(&more, &pn.log, &mut ending).await?;
                    if over {
                        break;
                    }
                    // The coordinator held the answer until a lease changed: ask again.
                    continue;
                }
                more.store(true, Ordering::SeqCst);
                let range: PartitionRange =
                    serde_json::from_value(next["range"].clone()).map_err(Error::protocol)?;
                let lease = next["generation"].as_u64().unwrap_or(0);
                let outlet = plan.split.as_ref().map(|split| {
                    Arc::new(PushOutlet {
                        node: self.clone(),
                        job: job.clone(),
                        home: split.home.clone(),
                        home_addr: split.home_addr.clone(),
                        lo: range.lo,
                        generation: lease,
                    })
                });
                let mut run = part.clone();
                run.partition = Some(range);
                let side = outlet
                    .clone()
                    .map(|o| SplitSide::Lease(o as Arc<dyn Outlet>));
                let waiting = Arc::new(Notify::new());
                let ran = Arc::new(Notify::new());
                let ran_tx = ran.clone();
                let end = LeaseEnd {
                    more: more.clone(),
                    waiting: waiting.clone(),
                };
                let rt = runtime(Some(range), Some(lease), side, Some(end));
                let (coord, control, flush) = (self.coord.clone(), control.clone(), flush.clone());
                let split_tables = plan.split.as_ref().map(|s| s.tables.clone());
                let (project, job_id, state) = (project.clone(), job_id.clone(), job.clone());
                let task = AbortOnDrop(tokio::spawn(async move {
                    let mut r = rt.run(run, control).await;
                    // Its rows are committed: the home node may count this lease's stream done.
                    if let (Ok(()), Some(o), Some(tables)) = (&r, &outlet, &split_tables) {
                        for t in tables {
                            if let Err(e) = o.push(t, None).await {
                                r = Err(e);
                                break;
                            }
                        }
                    }
                    ran_tx.notify_one();
                    // Its counters come with its end: the last lease to end may end the job.
                    let progress = flush.take().await;
                    let (status, error) = outcome(&r, &state);
                    coord
                        .call(
                            "chunk_done",
                            json!({
                                "project": project,
                                "job": job_id,
                                "generation": lease,
                                "status": status,
                                "error": error,
                                "progress": progress,
                                "covered": state.take_covers(),
                            }),
                        )
                        .await?;
                    Ok(())
                }));
                let mut task = task;
                tokio::select! {
                    r = &mut task.0 => r.map_err(|e| Error::Worker(format!("a partition lease panicked: {e}")))??,
                    () = waiting.notified() => ending.push_back(task),
                    () = ran.notified() => reporting.push(task),
                }
                if ending.len() > 2 {
                    end_now(&more, &pn.log, &mut ending).await?;
                }
            }
            for task in reporting {
                task.join().await?;
            }
            Ok(())
        };
        let steps = async {
            if !whole {
                return Ok::<_, Error>(());
            }
            let side = job.inbox.clone().map(SplitSide::Home);
            let r = runtime(None, None, side, None)
                .run(plan.clone(), control.clone())
                .await;
            flush.send().await;
            let (status, error) = outcome(&r, &job);
            self.coord
                .call(
                    "finished",
                    json!({
                        "project": project,
                        "job": job_id,
                        "generation": job.generation.load(Ordering::SeqCst),
                        "status": status,
                        "error": error,
                        "covered": job.take_covers(),
                    }),
                )
                .await?;
            Ok(())
        };
        let (a, b) = tokio::join!(leases, steps);
        flush.send().await;
        if whole {
            self.jobs.lock().unwrap().remove(&job_id);
            self.clone().job_ended(project.clone(), &job.plan);
        }
        a.and(b)
    }

    /// How long a project's processes stay after this job ends: `worker_idle`, or nothing
    /// after an actor, whose stop frees its processes (design §3.11).
    pub(super) fn idle_after(&self, plan: &JobPlan) -> Duration {
        match plan.actor() {
            Some(_) => Duration::ZERO,
            None => self.opts.worker_idle,
        }
    }

    /// After a job of `project` ends here, its processes stay `idle_after` without a job of
    /// the project, for the next job to reuse; admission stops them sooner when it needs
    /// the room (`stop_idle_processes`).
    pub(super) fn job_ended(self: Arc<Self>, project: String, plan: &JobPlan) {
        let after = self.idle_after(plan);
        self.reap_later(project, after);
    }

    /// Stop a project's worker processes once it has had no job here for `after`. With no
    /// job of the project running, its blobs that no `disk_cache=True` table or call value
    /// named go now.
    pub(super) fn reap_later(self: Arc<Self>, project: String, after: Duration) {
        tokio::spawn(async move {
            let idle = |node: &Self| {
                !node
                    .jobs
                    .lock()
                    .unwrap()
                    .values()
                    .any(|j| j.project == project)
            };
            if idle(&self)
                && let Ok(pn) = self.project_of(&project).await
                && let Err(e) = pn.store.release_disk_cache()
            {
                tracing::warn!("dropping cached blobs of {project}: {e}");
            }
            tokio::time::sleep(after).await;
            if !idle(&self) {
                return;
            }
            let procs: Vec<Arc<Proc>> = {
                let mut all = self.procs.lock().unwrap();
                let ids: Vec<String> = all
                    .values()
                    .filter(|p| p.project == project && !p.hand_started)
                    .map(|p| p.id.clone())
                    .collect();
                ids.iter().filter_map(|id| all.remove(id)).collect()
            };
            stop_processes(procs);
        });
    }

    /// Stop a job here: its stages end, every process running a call of it is killed, and
    /// the processes of its workers that no other job here uses stop for good.
    pub(super) async fn cancel(&self, job_id: &str) {
        let job = self.jobs.lock().unwrap().get(job_id).cloned();
        if let Some(j) = &job {
            j.cancelled.store(true, Ordering::SeqCst);
        }
        let procs: Vec<Arc<Proc>> = self.procs.lock().unwrap().values().cloned().collect();
        for p in procs.iter().filter(|p| p.runs_job(job_id)) {
            // A process the node started (or its container) dies at once, unless it also
            // runs a call of another job; that one, and one started by hand, gets `Cancel`
            // and exits if it is running a batch of the job.
            let only_this = p.running.lock().unwrap().iter().all(|j| j == job_id);
            if !p.hand_started && only_this {
                p.kill();
            }
            if let Some(peer) = p.connected() {
                let _ = peer
                    .send_message(Message::Cancel {
                        job: job_id.to_string(),
                    })
                    .await;
            }
        }
        if let Some(j) = &job {
            let used: HashSet<String> = self
                .jobs
                .lock()
                .unwrap()
                .values()
                .filter(|o| o.project == j.project && !o.cancelled.load(Ordering::SeqCst))
                .flat_map(|o| o.specs.iter().map(|s| s.name.clone()))
                .collect();
            let unused: Vec<Arc<Proc>> = {
                let mut all = self.procs.lock().unwrap();
                let ids: Vec<String> = all
                    .values()
                    .filter(|p| {
                        p.project == j.project
                            && !p.hand_started
                            && j.specs.iter().any(|s| s.name == p.worker)
                            && !used.contains(&p.worker)
                    })
                    .map(|p| p.id.clone())
                    .collect();
                ids.iter().filter_map(|id| all.remove(id)).collect()
            };
            stop_processes(unused);
            self.rebudget();
        }
        self.notify.notify_waiters();
    }
}
