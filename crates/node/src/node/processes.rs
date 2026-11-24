use super::*;

impl NodeHost {
    pub(super) fn code_dir(&self, code: &CodeRef, bundle: &str) -> PathBuf {
        if code.host == self.opts.host && Path::new(&code.root).is_dir() {
            PathBuf::from(&code.root)
        } else {
            self.opts.run_dir.join("bundles").join(bundle)
        }
    }

    /// The env a worker definition runs in on this machine.
    pub(super) async fn resolve_env(
        &self,
        project: &str,
        spec: &WorkerSpec,
        pn: &ProjectNode,
        plan: &JobPlan,
    ) -> Result<env::Env> {
        // The blobs sent with the job (its code bundle) are read from the plan: they may
        // not be in the store yet.
        for (hash, bytes) in &plan.blobs {
            if pn.store.blobs().cached(hash).is_none() {
                pn.store.blobs().cache_bytes(hash, bytes).await?;
            }
        }
        let own = env::Env {
            python: self.opts.python.clone(),
            dir: None,
            rootfs: None,
        };
        if self.opts.mode == Mode::Process
            && let Some(image) = spec.env.as_deref().map(docker_image).transpose()?.flatten()
        {
            return self.image_env(&image).await;
        }
        // On a policy host, code and packages come from the node's own env.
        let Some(code) = plan.code.as_ref().filter(|_| self.opts.policy.is_none()) else {
            return Ok(own);
        };
        let dir = self.code_dir(code, &plan.bundle);
        // A bundle is named by its content: one unpacked before (`bundle::unpack` marks it
        // done) needs no fetch from the store.
        let unpacked = dir.join(bundle::UNPACKED).exists();
        if !unpacked && (!dir.is_dir() || dir.starts_with(self.opts.run_dir.join("bundles"))) {
            let archive = pn.store.blobs().path(&plan.bundle).await?;
            let d = dir.clone();
            tokio::task::spawn_blocking(move || bundle::unpack(&archive, &d))
                .await
                .map_err(Error::worker)??;
        }
        let python = if code.python == self.python {
            env::Python::Own(self.opts.python.clone())
        } else {
            env::Python::Version(code.python.clone())
        };
        let root = self.opts.cache_root.clone();
        let project_dir = match &spec.env {
            Some(e) if docker_image(e)?.is_some() => return Ok(own),
            Some(e) => dir.join(e),
            None if dir.join("uv.lock").exists() => dir.clone(),
            None => {
                let env::Python::Version(v) = python else {
                    return Ok(own);
                };
                return tokio::task::spawn_blocking(move || env::bare(&root, &v))
                    .await
                    .map_err(Error::worker)?;
            }
        };
        let project = project.to_string();
        tokio::task::spawn_blocking(move || env::build(&root, &project, &project_dir, &python))
            .await
            .map_err(Error::worker)?
    }

    /// A `docker://` env in `process` mode: the image unpacked on this machine, with the
    /// worker's packages installed for its Python.
    pub(super) async fn image_env(&self, image: &str) -> Result<env::Env> {
        let (root, config) = crate::image::unpack(&self.opts.cache_root, image).await?;
        let python = crate::image::python_in(&root, &config)?;
        let uv = std::env::var_os("PATH")
            .and_then(|p| {
                std::env::split_paths(&p)
                    .map(|d| d.join("uv"))
                    .find(|u| u.exists())
            })
            .ok_or_else(|| Error::Worker("unpacking a docker:// env needs uv on PATH".into()))?;
        let uv = uv.canonicalize()?;
        let cache = self.opts.cache_root.join("uv");
        let r = root.clone();
        let py =
            tokio::task::spawn_blocking(move || crate::image::worker_env(&r, &python, &uv, &cache))
                .await
                .map_err(Error::worker)??;
        Ok(env::Env {
            python: PathBuf::from(py),
            dir: None,
            rootfs: Some(root),
        })
    }

    pub(super) async fn ensure_workers(
        self: &Arc<Self>,
        project: &str,
        spec: &WorkerSpec,
        count: u32,
        pn: &ProjectNode,
        plan: &JobPlan,
    ) -> Result<()> {
        let env = self.resolve_env(project, spec, pn, plan).await?;
        let uses: Vec<PathBuf> = env
            .dir
            .iter()
            .chain(
                env.rootfs
                    .as_ref()
                    .and_then(|r| r.parent())
                    .map(Path::to_path_buf)
                    .iter(),
            )
            .cloned()
            .collect();
        for u in &uses {
            crate::budget::touch(&u.join(".fg-ready"));
            crate::budget::touch(&u.join("rootfs"));
        }
        for index in 0..count {
            let id = format!("{project}/{}/{index}", spec.name);
            let existing = self.procs.lock().unwrap().get(&id).cloned();
            if let Some(p) = existing {
                let same = {
                    let s = p.spec.lock().unwrap();
                    s.env == spec.env
                        && s.cpu == spec.cpu
                        && s.gpu == spec.gpu
                        && s.memory == spec.memory
                };
                if same {
                    *p.spec.lock().unwrap() = spec.clone();
                    *p.uses.lock().unwrap() = uses.clone();
                    continue;
                }
                p.wanted.store(false, Ordering::SeqCst);
                kill(p.pid.load(Ordering::SeqCst));
            }
            let proc = Arc::new(Proc {
                id: id.clone(),
                project: project.to_string(),
                worker: spec.name.clone(),
                spec: Mutex::new(spec.clone()),
                token: fg_core::new_job_id().replace("job-", "w-"),
                pid: AtomicU32::new(0),
                peer: Mutex::new(None),
                busy: AtomicBool::new(false),
                logs: Arc::default(),
                assigned: Mutex::default(),
                wanted: AtomicBool::new(true),
                hand_started: false,
                running: Mutex::default(),
                exit: tokio::sync::watch::Sender::new(None),
                admitted: AtomicU64::new(0),
                devices: Mutex::default(),
                container: Mutex::default(),
                waiting: Mutex::default(),
                uses: Mutex::new(uses.clone()),
                feeds: Mutex::default(),
                calls: AtomicU32::new(0),
                declared: Mutex::default(),
            });
            self.procs.lock().unwrap().insert(id, proc.clone());
            let launch = self.launch_spec(&proc, spec, index, count, &env)?;
            self.clone().supervise(proc, launch);
        }
        Ok(())
    }

    pub(super) fn launch_spec(
        &self,
        proc: &Proc,
        spec: &WorkerSpec,
        index: u32,
        count: u32,
        env: &env::Env,
    ) -> Result<Launch> {
        let overlay: Vec<String> = self
            .overlay
            .iter()
            .map(|p| p.display().to_string())
            .collect();
        let boot = format!(
            "import sys; sys.path.extend({}); from fieldgraph.workers.process import main; main()",
            serde_json::to_string(&overlay).unwrap_or_default()
        );
        let mut vars = BTreeMap::new();
        vars.insert("FG_NODE_SOCKET".into(), self.socket.display().to_string());
        vars.insert("FG_PROJECT".into(), proc.project.clone());
        vars.insert("FG_WORKER_NAME".into(), proc.worker.clone());
        vars.insert("FG_WORKER_TOKEN".into(), proc.token.clone());
        vars.insert("FG_WORKER_INDEX".into(), index.to_string());
        vars.insert("FG_WORKER_COUNT".into(), count.to_string());
        vars.insert("FG_HOST_ID".into(), self.opts.host.clone());
        vars.insert("FG_WORKER_ENV".into(), spec.env.clone().unwrap_or_default());
        vars.insert("PYTHONUNBUFFERED".into(), "1".into());
        // Thread pools size to the worker's `cpu=`, not the machine's cores; a variable set
        // on the node wins.
        let threads = (spec.cpu.ceil() as u64).max(1).to_string();
        for k in THREAD_VARS {
            if std::env::var_os(k).is_none() {
                vars.insert(k.into(), threads.clone());
            }
        }
        if self.opts.policy.is_some() {
            vars.insert("FG_HOST_POLICY".into(), "1".into());
        }
        let memory_bytes = parse_memory(&spec.memory)?;
        // For its `Hello`.
        vars.insert(
            "FG_WORKER_OPS".into(),
            serde_json::to_string(&spec.ops).unwrap_or_default(),
        );
        let resources = fg_protocol::Resources {
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory_bytes,
            gpu_memory: vec![],
        };
        vars.insert(
            "FG_WORKER_RESOURCES".into(),
            serde_json::to_string(&resources).unwrap_or_default(),
        );
        if memory_bytes > 0 {
            vars.insert("FG_ARENA_BYTES".into(), (memory_bytes / 2).to_string());
        }
        for k in [
            "FG_TRANSPORTS",
            "FG_SHM_DIR",
            "PYTHONPATH",
            "PATH",
            "HOME",
            "XDG_CACHE_HOME",
            "XDG_RUNTIME_DIR",
            "DBUS_SESSION_BUS_ADDRESS",
        ] {
            if let Ok(v) = std::env::var(k) {
                vars.insert(k.into(), v);
            }
        }
        Ok(Launch {
            id: crate::launch::launch_id(&proc.id),
            argv: vec![env.python.display().to_string(), "-c".into(), boot],
            env: vars,
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory_bytes,
            uv_cache: self.opts.cache_root.join("uv"),
            envs: self.opts.cache_root.join("envs"),
            socket_dir: self.opts.run_dir.clone(),
            image: spec.env.as_deref().map(docker_image).transpose()?.flatten(),
            rootfs: env.rootfs.clone(),
            binds: self.image_binds(&overlay),
            slice: self.slice.clone(),
        })
    }

    /// Host paths a worker inside an unpacked image sees: in `process` mode it runs on this
    /// machine's files with the image's userland, so the fieldgraph package and the project
    /// code it imports (under `/home`, `/tmp` or `PYTHONPATH`), this node's sockets and
    /// caches, and `/nix` (uv and the extension's libraries).
    pub(super) fn image_binds(&self, overlay: &[String]) -> Vec<PathBuf> {
        let mut b: Vec<PathBuf> = overlay.iter().map(PathBuf::from).collect();
        b.extend(["/home", "/tmp"].map(PathBuf::from));
        if let Some(pp) = std::env::var_os("PYTHONPATH") {
            b.extend(std::env::split_paths(&pp));
        }
        b.push(self.opts.run_dir.clone());
        b.push(self.opts.cache_root.clone());
        if let Some(dir) = self.socket.parent() {
            b.push(dir.to_path_buf());
        }
        if let Some(home) = std::env::var_os("HOME") {
            b.push(PathBuf::from(home).join(".cache"));
        }
        b.push(PathBuf::from("/nix"));
        b.retain(|p| p.exists());
        b.sort();
        b.dedup();
        b
    }

    /// Start a worker process and restart it whenever it exits while still wanted.
    pub(super) fn supervise(self: Arc<Self>, proc: Arc<Proc>, launch: Launch) {
        tokio::spawn(async move {
            let mut backoff = Duration::from_millis(100);
            while proc.wanted.load(Ordering::SeqCst) {
                let Some(gpus) = self.admit(&proc, launch.memory_bytes).await else {
                    return;
                };
                let mut launch = launch.clone();
                if !gpus.is_empty() {
                    let list: Vec<String> = gpus.iter().map(usize::to_string).collect();
                    launch
                        .env
                        .insert("CUDA_VISIBLE_DEVICES".into(), list.join(","));
                }
                let started = tokio::time::Instant::now();
                match self.start_process(&launch).await {
                    Ok(Some(mut child)) => {
                        let pid = child.id().unwrap_or(0);
                        proc.pid.store(pid, Ordering::SeqCst);
                        self.report_worker(&proc, "", WorkerStatus::Starting, None)
                            .await;
                        let status = child.wait().await;
                        proc.admitted.store(0, Ordering::SeqCst);
                        proc.devices.lock().unwrap().clear();
                        self.rebudget();
                        self.notify.notify_waiters();
                        tracing::warn!(worker = %proc.id, ?status, "worker process exited");
                        // Read while the scope still holds its result (`reset_unit` below
                        // clears it; its cgroup and memory.events are already gone).
                        let oom = match self.opts.mode {
                            Mode::Process => crate::launch::oom_killed(&launch).await,
                            _ => None,
                        };
                        proc.exit.send_replace(Some((pid, oom)));
                        if self.opts.mode == Mode::Process {
                            crate::launch::kill_scope(&launch).await;
                        }
                        // A child the process forked may still hold its socket: its
                        // requests fail now, so their batches go to another process.
                        let link = proc.peer.lock().unwrap().clone();
                        if let Some(peer) = link {
                            peer.abort();
                        }
                    }
                    Ok(None) => {
                        *proc.container.lock().unwrap() = Some(match self.opts.mode {
                            Mode::K3s => Container::Pod(crate::kube::pod_name(&launch.id)),
                            _ => Container::Docker(crate::docker::container_name(&launch.id)),
                        });
                        return;
                    }
                    Err(e) => tracing::error!(worker = %proc.id, "cannot start worker: {e}"),
                }
                if started.elapsed() > Duration::from_secs(10) {
                    backoff = Duration::from_millis(100);
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(5));
                if self.opts.mode == Mode::Process {
                    crate::launch::reset_unit(&launch);
                }
            }
        });
    }

    /// Wait until `bytes` of the node limit are free next to the running workers and the
    /// minimum for buffers, and in `process` mode until GPUs for its `gpu=` are free, then
    /// hold them; reports the process as waiting meanwhile, with the reason. The GPUs it got
    /// (empty for none); `None`: the process is no longer wanted.
    pub(super) async fn admit(&self, proc: &Proc, bytes: u64) -> Option<Vec<usize>> {
        let limit = self.opts.resources.memory_bytes;
        let gpus = match self.opts.mode {
            Mode::Process => self.opts.resources.gpu_memory.len(),
            _ => 0,
        };
        let gpu = proc.spec.lock().unwrap().gpu;
        let mut reported = String::new();
        let mut waiting = crate::wait::LongWait::start();
        loop {
            if !proc.wanted.load(Ordering::SeqCst) {
                return None;
            }
            let notified = self.notify.notified();
            let (free, devices) = {
                let procs = self.procs.lock().unwrap();
                let held: u64 = procs
                    .values()
                    .map(|p| p.admitted.load(Ordering::SeqCst))
                    .sum();
                let mut used = vec![0.0; gpus];
                for p in procs.values() {
                    for &(d, f) in p.devices.lock().unwrap().iter() {
                        if let Some(u) = used.get_mut(d) {
                            *u += f;
                        }
                    }
                }
                let free = limit.saturating_sub(
                    held + fg_core::headroom(limit as usize) as u64 + fg_core::MIN_BUFFERS,
                );
                let devices = match gpus {
                    0 => Some(vec![]),
                    _ => pick_gpus(&used, gpu),
                };
                if bytes <= free
                    && let Some(d) = &devices
                {
                    proc.admitted.store(bytes.max(1), Ordering::SeqCst);
                    *proc.devices.lock().unwrap() = d.clone();
                }
                (free, devices)
            };
            if let Some(d) = devices.as_ref().filter(|_| bytes <= free) {
                *proc.waiting.lock().unwrap() = None;
                self.rebudget();
                return Some(d.iter().map(|(i, _)| *i).collect());
            }
            // Released processes only wait to be reaped: they go first.
            if self.stop_idle_processes() {
                continue;
            }
            let reason = if bytes > free {
                format!(
                    "memory: needs {}, {} free on {}",
                    fg_store::system::gigabytes(bytes),
                    fg_store::system::gigabytes(free),
                    self.opts.host
                )
            } else {
                format!("gpu: needs {gpu}, every GPU of {} is held", self.opts.host)
            };
            *proc.waiting.lock().unwrap() = Some(reason.clone());
            if reason != reported {
                self.report_worker(proc, "", WorkerStatus::Waiting, Some(reason.clone()))
                    .await;
                reported = reason.clone();
            }
            waiting.round(|| format!("worker process {} waits for {reason}", proc.id));
            let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
        }
    }

    /// The jobs on this node that hold or may soon hold processes of `project`'s worker
    /// `worker`: those that defined it (a process not yet sent `Assign` is theirs too), and
    /// those its processes were assigned to.
    pub(super) fn worker_jobs(&self, project: &str, worker: &str) -> Vec<String> {
        let jobs = self.jobs.lock().unwrap();
        let mut held: Vec<String> = self
            .procs
            .lock()
            .unwrap()
            .values()
            .filter(|p| p.project == project && p.worker == worker)
            .flat_map(|p| p.assigned.lock().unwrap().clone())
            .filter(|j| jobs.get(j).is_some_and(|j| j.project == project))
            .chain(
                jobs.iter()
                    .filter(|(_, j)| {
                        j.project == project && j.specs.iter().any(|s| s.name == worker)
                    })
                    .map(|(id, _)| id.clone()),
            )
            .collect();
        held.sort();
        held.dedup();
        held
    }

    /// Stop the processes of `project`'s worker `worker` now (`fg worker stop`), those
    /// started by hand too; a later job starts them again. How many stopped.
    pub(super) fn stop_worker(&self, project: &str, worker: &str) -> usize {
        let procs: Vec<Arc<Proc>> = {
            let mut all = self.procs.lock().unwrap();
            let ids: Vec<String> = all
                .values()
                .filter(|p| p.project == project && p.worker == worker)
                .map(|p| p.id.clone())
                .collect();
            ids.iter().filter_map(|id| all.remove(id)).collect()
        };
        let n = procs.len();
        stop_processes(procs);
        self.rebudget();
        n
    }

    /// Stop the released processes: idle ones whose worker no job on this node lists, of
    /// any project (`reap_later` would stop them after `worker_idle`). `true` when one held
    /// memory.
    pub(super) fn stop_idle_processes(&self) -> bool {
        let wanted: HashSet<(String, String)> = self
            .jobs
            .lock()
            .unwrap()
            .values()
            .flat_map(|j| j.specs.iter().map(|s| (j.project.clone(), s.name.clone())))
            .collect();
        let idle: Vec<Arc<Proc>> = {
            let mut all = self.procs.lock().unwrap();
            let ids: Vec<String> = all
                .values()
                .filter(|p| {
                    !p.hand_started
                        && p.running.lock().unwrap().is_empty()
                        && !wanted.contains(&(p.project.clone(), p.worker.clone()))
                })
                .map(|p| p.id.clone())
                .collect();
            ids.iter().filter_map(|id| all.remove(id)).collect()
        };
        let freed = idle.iter().any(|p| {
            p.admitted.load(Ordering::SeqCst) > 0 || !p.devices.lock().unwrap().is_empty()
        });
        stop_processes(idle);
        freed
    }

    /// Set the buffer budget from the memory the running workers hold.
    pub(super) fn rebudget(&self) {
        let held: u64 = self
            .procs
            .lock()
            .unwrap()
            .values()
            .map(|p| p.admitted.load(Ordering::SeqCst))
            .sum();
        self.memory
            .set_limit(buffers(self.opts.resources.memory_bytes, held) as usize);
    }

    /// Launch one process in this machine's mode. Container modes return `None`: the
    /// container runtime owns the process, and its worker dials back like any other.
    pub(super) async fn start_process(&self, l: &Launch) -> Result<Option<tokio::process::Child>> {
        match self.opts.mode {
            Mode::Process => {
                let mut argv = cgroup_wrapper(l).unwrap_or_default();
                argv.extend(oom_score_wrapper());
                match &l.rootfs {
                    Some(root) => argv.extend(crate::image::chroot_argv(root, &l.binds, &l.argv)),
                    None => argv.extend(l.argv.iter().cloned()),
                }
                let mut cmd = tokio::process::Command::new(&argv[0]);
                // A worker sees the node's environment (`fg.secret` reads it there), less the
                // node's own `FG_*` settings, cloud credentials and memory settings; on a
                // policy host, only the variables the policy names.
                let policy = self.opts.policy.as_ref();
                cmd.args(&argv[1..])
                    .env_clear()
                    .envs(std::env::vars().filter(|(k, v)| match policy {
                        Some(p) => p.variables.contains(k),
                        None => {
                            !k.starts_with("FG_")
                                && !is_cloud_credential(k)
                                && !fg_core::MEMORY_SETTINGS.contains(&(k.as_str(), v.as_str()))
                        }
                    }))
                    .envs(&l.env)
                    .current_dir(&self.opts.run_dir)
                    .kill_on_drop(true);
                Ok(Some(cmd.spawn().map_err(|e| {
                    Error::Worker(format!("starting {}: {e}", argv[0]))
                })?))
            }
            Mode::Docker => {
                crate::docker::run(&docker_create(l)).await?;
                Ok(None)
            }
            Mode::K3s => {
                let node = std::env::var("FG_NODE_NAME").unwrap_or_else(|_| self.opts.host.clone());
                crate::kube::create_pod(&k3s_pod(l, &node, "fieldgraph")).await?;
                Ok(None)
            }
        }
    }

    /// Send `Assign` for every op of `job` a connected local process serves.
    pub(super) async fn assign_all(&self, job: &Arc<JobState>) {
        let procs: Vec<Arc<Proc>> = self
            .procs
            .lock()
            .unwrap()
            .values()
            .filter(|p| p.project == job.project)
            .cloned()
            .collect();
        for p in procs {
            if let Err(e) = self.assign(&p, job).await {
                tracing::warn!(worker = %p.id, "assign failed: {e}");
            }
        }
        self.notify.notify_waiters();
    }

    pub(super) async fn assign(&self, p: &Arc<Proc>, job: &JobState) -> Result<()> {
        let Some(peer) = p.connected() else {
            return Ok(());
        };
        let Some(spec) = job.specs.iter().find(|s| s.name == p.worker) else {
            return Ok(());
        };
        if job.cancelled.load(Ordering::SeqCst)
            || p.assigned.lock().unwrap().contains(&job.plan.job_id)
        {
            return Ok(());
        }
        let workdir = job
            .plan
            .code
            .as_ref()
            .filter(|_| self.opts.policy.is_none())
            .map(|c| {
                json!({
                    "root": c.root,
                    "paths": c.paths,
                    "local": c.host == self.opts.host && Path::new(&c.root).is_dir(),
                })
                .to_string()
            });
        for op in &spec.ops {
            let Some(o) = job.plan.graph.op(op) else {
                continue;
            };
            peer.send_message(Message::Assign {
                job: job.plan.job_id.clone(),
                op: op.clone(),
                op_key: o.op_key.to_hex(),
                bundle: job.plan.code.as_ref().map(|_| job.plan.bundle.clone()),
                entry: job
                    .plan
                    .code
                    .as_ref()
                    .map(|c| c.entry.clone())
                    .unwrap_or_default(),
                init: o.init.clone(),
                batch: o.options.batch.clone(),
                workdir: workdir.clone(),
            })
            .await?;
        }
        p.assigned.lock().unwrap().insert(job.plan.job_id.clone());
        Ok(())
    }

    pub(super) async fn report_worker(
        &self,
        p: &Proc,
        transport: &str,
        status: WorkerStatus,
        reason: Option<String>,
    ) {
        let spec = p.spec.lock().unwrap().clone();
        let row = WorkerRow {
            name: p.worker.clone(),
            process: p.pid.load(Ordering::SeqCst).to_string(),
            host: self.opts.host.clone(),
            env: spec.env.clone(),
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory: spec.memory.clone(),
            ops: serde_json::to_string(&spec.ops).unwrap_or_default(),
            transport: transport.into(),
            started: now_micros(),
            alive: status == WorkerStatus::Running,
            status,
            reason,
        };
        let mut args = json!({"project": p.project, "row": row});
        let declared = p.declared.lock().unwrap().code.clone();
        if status == WorkerStatus::Running && !declared.is_empty() {
            args["code"] = json!(declared);
        }
        if let Err(e) = self.coord.call("worker", args).await {
            tracing::warn!("reporting worker {}: {e}", p.id);
        }
    }
}

/// The GPUs a process of `gpu=` takes, given what each device's processes hold (fractions
/// of it): `gpu >= 1` whole devices no process holds; a fraction the fullest device it fits
/// next to, so fractions pack into few devices. `None`: none free now.
pub(crate) fn pick_gpus(used: &[f64], gpu: f64) -> Option<Vec<(usize, f64)>> {
    if gpu <= 0.0 {
        return Some(vec![]);
    }
    if gpu >= 1.0 {
        let free: Vec<(usize, f64)> = (0..used.len())
            .filter(|&d| used[d] <= 1e-9)
            .take(gpu.ceil() as usize)
            .map(|d| (d, 1.0))
            .collect();
        return (free.len() == gpu.ceil() as usize).then_some(free);
    }
    (0..used.len())
        .filter(|&d| used[d] + gpu <= 1.0 + 1e-9)
        .max_by(|&a, &b| used[a].total_cmp(&used[b]).then(b.cmp(&a)))
        .map(|d| vec![(d, gpu)])
}

#[cfg(test)]
mod tests {
    use super::pick_gpus;

    #[test]
    fn whole_gpus_take_free_devices_and_fractions_pack() {
        let mut used = vec![0.0; 2];
        let mut take = |gpu: f64| {
            let got = pick_gpus(&used, gpu)?;
            for &(d, f) in &got {
                used[d] += f;
            }
            Some(got.iter().map(|(d, _)| *d).collect::<Vec<_>>())
        };
        assert_eq!(take(0.5), Some(vec![0]));
        assert_eq!(take(0.5), Some(vec![0]), "a fraction packs next to another");
        assert_eq!(take(0.5), Some(vec![1]));
        assert_eq!(take(1.0), None, "no device is free whole");
        assert_eq!(take(0.25), Some(vec![1]));
        assert_eq!(take(0.0), Some(vec![]));
        assert_eq!(
            pick_gpus(&[0.0, 0.0, 0.5], 2.0),
            Some(vec![(0, 1.0), (1, 1.0)])
        );
        assert_eq!(pick_gpus(&[0.0, 0.5], 2.0), None);
        assert_eq!(pick_gpus(&[], 1.0), None);
    }
}
