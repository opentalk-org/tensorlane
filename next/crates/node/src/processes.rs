//! Worker processes on this machine: ensure, admit, supervise, assign, reap; serve their requests.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use arrow::array::{Array, BinaryArray, LargeBinaryArray, RecordBatch};
use fg_core::{Error, Key, Result};
use fg_protocol::transport::{Conn, Lane, Peer, TransportKind};
use fg_protocol::{CodeRef, DEFAULT_WORKER, Frame, Message, Placement, WorkerSpec};
use fg_store::blobs::{BlobRange, Blobs};
use fg_store::catalog::db::now_micros;
use fg_store::catalog::records::{WorkerRow, WorkerStatus};
use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::execution::{LogLine, StreamFeed};
use crate::host::{JobState, NodeHost, ProjectNode, buffers};
use crate::launch::{
    Launch, Mode, cgroup_wrapper, docker_create, docker_image, k3s_pod, oom_score_wrapper,
};
use crate::pool::{WorkerBatch, op_timeout, worker_pipe};
use crate::{bundle, env};

const STOP_GRACE: Duration = Duration::from_secs(30);
const WORKER_REQUESTS: usize = 64;
#[rustfmt::skip]
const THREAD_VARS: [&str; 7] = ["OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS", "RAYON_NUM_THREADS", "POLARS_MAX_THREADS"];

pub(crate) type JobOp = (String, String);

pub(crate) struct Proc {
    pub id: String,
    pub project: String,
    pub worker: String,
    pub spec: Mutex<WorkerSpec>,
    pub token: String,
    pub pid: AtomicU32,
    pub peer: Mutex<Option<Arc<Peer>>>,
    pub batches: Mutex<Option<Arc<fg_protocol::Pipe<WorkerBatch>>>>,
    pub logs: Arc<Mutex<Vec<(JobOp, LogLine)>>>,
    pub assigned: Mutex<HashSet<(String, String)>>,
    pub ended: Mutex<HashSet<(String, String)>>,
    pub wanted: AtomicBool,
    pub hand_started: bool,
    pub admitted: AtomicU64,
    pub devices: Mutex<Vec<(usize, f64)>>,
    pub uses: Mutex<Vec<PathBuf>>,
    pub waiting: Mutex<Option<String>>,
    pub container: Mutex<Option<Container>>,
    pub running: Mutex<Vec<(String, Option<String>)>>,
    pub exit: tokio::sync::watch::Sender<Option<(u32, Option<u64>)>>,
    pub feeds: Mutex<HashMap<u64, Arc<dyn StreamFeed>>>,
    pub calls: AtomicU32,
    pub declared: Mutex<Declared>,
    pub draining: AtomicBool,
    pub fast_restart: AtomicBool,
    pub orphaned: AtomicU32,
}

#[derive(Clone)]
pub(crate) enum Container {
    Docker(String),
    Pod(String),
}

#[derive(Clone, Default)]
pub(crate) struct Declared {
    pub ops: Vec<String>,
    pub code: BTreeMap<String, String>,
}

impl Declared {
    pub fn runs(&self, op: &str) -> Option<Option<&str>> {
        if self.ops.is_empty() {
            return Some(None);
        }
        self.ops
            .iter()
            .any(|o| o == op)
            .then(|| self.code.get(op).map(String::as_str))
    }
}

impl Proc {
    pub(crate) fn new(
        id: String,
        project: &str,
        spec: WorkerSpec,
        token: String,
        hand_started: bool,
    ) -> Proc {
        let (project, worker, wanted) = (
            project.to_string(),
            spec.name.clone(),
            AtomicBool::new(!hand_started),
        );
        let spec = Mutex::new(spec);
        #[rustfmt::skip]
        let p = Proc { id, project, worker, spec, token, pid: AtomicU32::new(0), peer: Mutex::default(),
            batches: Mutex::default(), logs: Arc::default(), assigned: Mutex::default(), ended: Mutex::default(),
            wanted, hand_started, admitted: AtomicU64::new(0), devices: Mutex::default(), uses: Mutex::default(),
            waiting: Mutex::default(), container: Mutex::default(), running: Mutex::default(), exit: Default::default(),
            feeds: Mutex::default(), calls: AtomicU32::new(0), declared: Mutex::default(),
            draining: AtomicBool::new(false), fast_restart: AtomicBool::new(false), orphaned: AtomicU32::new(0) };
        p
    }

    pub fn begin(&self, job: &str, call: Option<&str>) {
        self.running
            .lock()
            .push((job.to_string(), call.map(str::to_string)));
    }

    pub fn end(&self, job: &str, call: Option<&str>) {
        let mut running = self.running.lock();
        if let Some(i) = running
            .iter()
            .position(|(j, c)| j == job && c.as_deref() == call)
        {
            running.swap_remove(i);
        }
    }

    pub fn runs(&self, job: &str, calls: Option<&[String]>) -> bool {
        self.running
            .lock()
            .iter()
            .any(|(j, c)| j == job && of_calls(c, calls))
    }

    pub fn kill(&self) {
        kill(self.pid.load(Ordering::SeqCst));
        let container = self.container.lock().clone();
        tokio::spawn(async move {
            let stopped = match container {
                Some(Container::Docker(name)) => crate::docker::kill(&name).await,
                Some(Container::Pod(name)) => crate::kube::delete_pod("fieldgraph", &name).await,
                None => Ok(()),
            };
            if let Err(e) = stopped {
                tracing::warn!("stopping a worker container: {e}");
            }
        });
    }

    pub fn kill_fast(&self) {
        self.fast_restart.store(true, Ordering::SeqCst);
        self.draining.store(true, Ordering::SeqCst);
        if let Some(peer) = self.peer.lock().take() {
            *self.batches.lock() = None;
            peer.abort();
        }
        self.kill();
    }

    pub fn connected(&self) -> Option<Arc<Peer>> {
        self.peer.lock().clone().filter(|p| !p.is_closed())
    }

    pub fn take_logs(&self, of: &JobOp) -> Vec<LogLine> {
        let mut all = self.logs.lock();
        let (mine, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|(k, _)| k == of);
        *all = rest;
        mine.into_iter().map(|(_, l)| l).collect()
    }
}

fn of_calls(c: &Option<String>, calls: Option<&[String]>) -> bool {
    calls.is_none_or(|cs| c.as_ref().is_some_and(|c| cs.contains(c)))
}

// plan gap: `JobState` has no `placement`, `workers_of`, `placed`: free helpers here (pool.rs too).

pub(crate) fn placement(job: &JobState) -> Vec<Placement> {
    job.lease
        .lock()
        .as_ref()
        .map(|(l, _)| l.placement.clone())
        .unwrap_or_default()
}

pub(crate) fn workers_of(job: &JobState, op: &str) -> Vec<String> {
    job.specs
        .iter()
        .filter(|w| w.ops.iter().any(|o| o == op))
        .map(|w| w.name.clone())
        .collect()
}
pub(crate) fn placed(job: &JobState, op: &str) -> Result<()> {
    let names = workers_of(job, op);
    match placement(job)
        .into_iter()
        .find_map(|p| p.unplaced.filter(|_| names.contains(&p.worker)))
    {
        Some(why) => Err(Error::Planning(why)),
        None => Ok(()),
    }
}

pub(crate) fn is_cancelled(job: &JobState) -> bool {
    *job.cancelled.borrow()
}
pub(crate) fn job_peers(job: &JobState, me: &str) -> Vec<String> {
    let lease = job.lease.lock();
    let routes = lease
        .as_ref()
        .map(|(l, _)| l.routes.as_slice())
        .unwrap_or_default();
    routes
        .iter()
        .filter(|r| r.node != me && !r.address.is_empty())
        .map(|r| r.address.clone())
        .collect()
}

/// Ensures `hash` is cached on disk under `store.cache` and returns its path.
/// Blobs larger than `BLOB_CHUNK` are streamed chunk by chunk to a temp file so multi-GB
/// blobs never load whole into memory.
pub(crate) async fn blob_path(
    blobs: &Arc<Blobs>,
    store: &fg_store::Store,
    peers: &[String],
    hash: &Key,
) -> Result<PathBuf> {
    if let Ok(p) = blobs.path(hash).await {
        return Ok(p);
    }
    if let Some(p) = blobs.fetch_from_peers(peers, hash).await {
        return Ok(p);
    }
    let gone = || Error::BlobGone {
        ids: vec![hash.to_hex()],
    };
    let loc = blobs
        .locate(&[*hash])
        .await?
        .pop()
        .flatten()
        .ok_or_else(gone)?;
    let chunk = fg_core::BLOB_CHUNK as u64;
    if loc.len <= chunk {
        let range = BlobRange {
            hash: *hash,
            offset: 0,
            len: loc.len,
            loc: Some(loc),
        };
        let bytes = blobs.fetch(peers).call(range).await?;
        return match blobs.path(hash).await {
            Ok(p) => Ok(p),
            Err(_) => blobs.cache(hash, &bytes).await,
        };
    }
    let graphs = store.cache.dir("graphs");
    let dir = graphs
        .parent()
        .map(|p| p.join("blobs"))
        .unwrap_or_else(|| graphs.join("blobs"));
    let dest = dir.join(hash.to_hex());
    if tokio::fs::try_exists(&dest).await? {
        return Ok(dest);
    }
    let reserved = store.cache.reserve(loc.len).await?;
    tokio::fs::create_dir_all(&dir).await?;
    let tmp = dir.join(format!(".{}.{}", hash.to_hex(), fg_core::new_store_id()));
    let pipe = blobs.fetch(peers);
    let write_res: Result<()> = async {
        use tokio::io::AsyncWriteExt;
        let mut f = tokio::fs::File::create(&tmp).await?;
        let mut offset = 0u64;
        while offset < loc.len {
            let len = chunk.min(loc.len - offset);
            let bytes = pipe
                .call(BlobRange {
                    hash: *hash,
                    offset,
                    len,
                    loc: Some(loc.clone()),
                })
                .await?;
            f.write_all(&bytes).await?;
            offset += bytes.len() as u64;
            if bytes.is_empty() {
                return Err(Error::Storage(format!(
                    "short read fetching blob {hash} at {offset}/{}",
                    loc.len
                )));
            }
        }
        f.flush().await?;
        Ok(())
    }
    .await;
    if let Err(e) = write_res {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(e);
    }
    if let Err(e) = tokio::fs::rename(&tmp, &dest).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        if tokio::fs::try_exists(&dest).await? {
            return Ok(dest);
        }
        return Err(e.into());
    }
    reserved.keep_at(dest.clone());
    Ok(dest)
}

impl NodeHost {
    fn held_jobs(&self) -> Vec<Arc<JobState>> {
        self.jobs
            .all()
            .into_iter()
            .filter(|j| j.generation().is_some())
            .collect()
    }
    fn take_procs(&self, pick: impl Fn(&Proc) -> bool) -> Vec<Arc<Proc>> {
        let mut all = self.procs.lock();
        let ids: Vec<String> = all
            .values()
            .filter(|p| pick(p))
            .map(|p| p.id.clone())
            .collect();
        ids.iter().filter_map(|id| all.remove(id)).collect()
    }

    fn code_dir(&self, code: &CodeRef, bundle: &Key) -> PathBuf {
        if code.host == self.opts.host && Path::new(&code.root).is_dir() {
            PathBuf::from(&code.root)
        } else {
            self.opts.run_dir.join("bundles").join(bundle.to_hex())
        }
    }

    async fn resolve_env(
        &self,
        pn: &ProjectNode,
        spec: &WorkerSpec,
        job: &JobState,
    ) -> Result<env::Env> {
        let own = env::Env {
            python: self.opts.python.clone(),
            dir: None,
            rootfs: None,
        };
        let image = spec.env.as_deref().map(docker_image).transpose()?.flatten();
        if self.opts.mode == Mode::Process
            && let Some(image) = &image
        {
            return self.image_env(image).await;
        }
        let Some(code) = job
            .plan
            .code
            .as_ref()
            .filter(|_| self.opts.policy.is_none())
        else {
            return Ok(own);
        };
        let bundle_key = job.plan.bundle;
        let dir = self.code_dir(code, &bundle_key);
        let bundles = self.opts.run_dir.join("bundles");
        if !dir.join(bundle::UNPACKED).exists() && (!dir.is_dir() || dir.starts_with(&bundles)) {
            let sent = job
                .lease
                .lock()
                .as_ref()
                .and_then(|(l, body)| l.bundle.map(|i| body.get(i).map(<[u8]>::to_vec)));
            let archive = match sent {
                Some(bytes) => pn.blobs.cache(&bundle_key, &bytes?).await?,
                None => {
                    if pn.blobs.path(&bundle_key).await.is_err()
                        && pn.blobs.locate(&[bundle_key]).await?.pop().flatten().is_none()
                    {
                        pn.blobs_version.store(0, Ordering::Release);
                        crate::peers::ensure_blobs_head(pn).await;
                    }
                    blob_path(&pn.blobs, &pn.store, &job_peers(job, &self.id), &bundle_key).await?
                }
            };
            let d = dir.clone();
            tokio::task::spawn_blocking(move || bundle::unpack(&archive, &d))
                .await
                .map_err(Error::worker)??;
        }
        let python = if code.python == self.python {
            env::Python::Own {
                path: self.opts.python.clone(),
                version: self.python.clone(),
            }
        } else {
            env::Python::Version(code.python.clone())
        };
        let root = self.opts.cache_root.clone();
        let project_dir = match &spec.env {
            Some(_) if image.is_some() => return Ok(own),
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
        let project = pn.name.clone();
        tokio::task::spawn_blocking(move || env::build(&root, &project, &project_dir, &python))
            .await
            .map_err(Error::worker)?
    }

    async fn image_env(&self, image: &str) -> Result<env::Env> {
        let (root, config) = crate::image::unpack(&self.opts.cache_root, image).await?;
        let python = crate::image::python_in(&root, &config)?;
        let uv = crate::launch::which("uv")
            .ok_or_else(|| Error::Worker("unpacking a docker:// env needs uv on PATH".into()))?
            .canonicalize()?;
        let (r, cache) = (root.clone(), self.opts.cache_root.join("uv"));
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

    pub(crate) async fn ensure_workers(
        self: &Arc<Self>,
        pn: &ProjectNode,
        spec: &WorkerSpec,
        count: u32,
        job: &JobState,
    ) -> Result<()> {
        let env = self.resolve_env(pn, spec, job).await?;
        let image_dir = env
            .rootfs
            .as_ref()
            .and_then(|r| r.parent())
            .map(Path::to_path_buf);
        let uses: Vec<PathBuf> = env.dir.iter().cloned().chain(image_dir).collect();
        for u in &uses {
            crate::budget::touch(&u.join(".fg-ready"));
            crate::budget::touch(&u.join("rootfs"));
        }
        let devices: Vec<(usize, f64)> = placement(job)
            .iter()
            .find(|p| p.node == self.id && p.worker == spec.name)
            .map(|p| {
                let share = (spec.gpu / p.devices.len().max(1) as f64).min(1.0);
                p.devices.iter().map(|d| (*d as usize, share)).collect()
            })
            .unwrap_or_default();
        for index in 0..count {
            let id = format!("{}/{}/{index}", pn.name, spec.name);
            let proc = {
                let mut procs = self.procs.lock();
                if let Some(p) = procs.get(&id).cloned() {
                    let same = {
                        let s = p.spec.lock();
                        s.env == spec.env
                            && s.cpu == spec.cpu
                            && s.gpu == spec.gpu
                            && s.memory == spec.memory
                    };
                    if same {
                        *p.spec.lock() = spec.clone();
                        *p.uses.lock() = uses.clone();
                        continue;
                    }
                    p.wanted.store(false, Ordering::SeqCst);
                    p.kill();
                }
                let token = fg_core::new_job_id().replace("job-", "w-");
                let proc = Arc::new(Proc::new(id.clone(), &pn.name, spec.clone(), token, false));
                *proc.uses.lock() = uses.clone();
                *proc.devices.lock() = devices.clone();
                procs.insert(id, proc.clone());
                proc
            };
            let launch = self.launch_spec(&proc, spec, index, count, &env)?;
            self.clone().supervise(proc, launch);
        }
        Ok(())
    }
    pub(crate) async fn start_share(
        self: &Arc<Self>,
        pn: &ProjectNode,
        job: &Arc<JobState>,
    ) -> Result<()> {
        for p in placement(job)
            .iter()
            .filter(|p| p.node == self.id && p.start)
        {
            let unknown =
                || Error::Planning(format!("placement names unknown worker {}", p.worker));
            let spec = job
                .specs
                .iter()
                .find(|s| s.name == p.worker)
                .cloned()
                .ok_or_else(unknown)?;
            self.ensure_workers(pn, &spec, p.count, job).await?;
        }
        self.assign_all(job).await;
        Ok(())
    }

    fn launch_spec(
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
            "import sys; sys.path.extend({}); from fieldgraph.workers.worker import main; main()",
            serde_json::to_string(&overlay).unwrap_or_default()
        );
        let memory_bytes = fg_core::parse_memory(&spec.memory)?;
        let resources = fg_protocol::Resources {
            cpu: spec.cpu,
            gpu: spec.gpu,
            memory_bytes,
            gpus: vec![],
        };
        let mut vars: BTreeMap<String, String> = [
            ("FG_NODE_SOCKET", self.socket.display().to_string()),
            ("FG_PROJECT", proc.project.clone()),
            ("FG_WORKER_NAME", proc.worker.clone()),
            ("FG_WORKER_TOKEN", proc.token.clone()),
            ("FG_WORKER_INDEX", index.to_string()),
            ("FG_WORKER_COUNT", count.to_string()),
            ("FG_HOST_ID", self.opts.host.clone()),
            ("FG_WORKER_ENV", spec.env.clone().unwrap_or_default()),
            (
                "FG_WORKER_OPS",
                serde_json::to_string(&spec.ops).unwrap_or_default(),
            ),
            (
                "FG_WORKER_RESOURCES",
                serde_json::to_string(&resources).unwrap_or_default(),
            ),
            ("PYTHONUNBUFFERED", "1".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let threads = (spec.cpu.ceil() as u64).max(1).to_string();
        for k in THREAD_VARS.iter().filter(|k| std::env::var_os(k).is_none()) {
            vars.insert(k.to_string(), threads.clone());
        }
        let devices: Vec<String> = proc
            .devices
            .lock()
            .iter()
            .map(|(d, _)| d.to_string())
            .collect();
        if !devices.is_empty() {
            vars.insert("CUDA_VISIBLE_DEVICES".into(), devices.join(","));
        }
        let k = Key::of(format!("{}/{}", proc.project, proc.worker).as_bytes()).0;
        vars.insert(
            "MASTER_PORT".into(),
            (20_000 + (u32::from(k[0]) * 256 + u32::from(k[1])) % 20_000).to_string(),
        );
        if self.opts.policy.is_some() {
            vars.insert("FG_HOST_POLICY".into(), "1".into());
        }
        if memory_bytes > 0 {
            vars.insert("FG_ARENA_BYTES".into(), (memory_bytes / 2).to_string());
        }
        let passed = [
            "FG_TRANSPORTS",
            "FG_SHM_DIR",
            "PYTHONPATH",
            "PATH",
            "HOME",
            "XDG_CACHE_HOME",
        ];
        for k in passed
            .into_iter()
            .chain(["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"])
        {
            if is_cloud_credential(k) {
                continue;
            }
            if let Ok(v) = std::env::var(k) {
                vars.insert(k.into(), v);
            }
        }
        let (root, image) = (
            &self.opts.cache_root,
            spec.env.as_deref().map(docker_image).transpose()?.flatten(),
        );
        #[rustfmt::skip]
        let l = Launch { id: crate::launch::launch_id(&proc.id), argv: vec![env.python.display().to_string(), "-c".into(), boot],
            env: vars, cpu: spec.cpu, gpu: spec.gpu, memory_bytes, uv_cache: root.join("uv"), envs: root.join("envs"),
            socket_dir: self.opts.run_dir.clone(), image, rootfs: env.rootfs.clone(), binds: self.image_binds(&overlay),
            slice: self.slice.clone() };
        Ok(l)
    }

    fn image_binds(&self, overlay: &[String]) -> Vec<PathBuf> {
        let mut b: Vec<PathBuf> = overlay.iter().map(PathBuf::from).collect();
        b.extend(["/tmp", "/nix"].map(PathBuf::from));
        if let Some(pp) = std::env::var_os("PYTHONPATH") {
            b.extend(std::env::split_paths(&pp));
        }
        b.extend([self.opts.run_dir.clone(), self.opts.cache_root.clone()]);
        b.extend(self.socket.parent().map(Path::to_path_buf));
        if self.opts.policy.is_none() {
            b.extend(std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cache")));
        }
        b.retain(|p| p.exists());
        b.sort();
        b.dedup();
        b
    }
    fn supervise(self: Arc<Self>, proc: Arc<Proc>, mut launch: Launch) {
        tokio::spawn(async move {
            let mut attempt = 1u32;
            while proc.wanted.load(Ordering::SeqCst) {
                if self.admit(&proc, launch.memory_bytes).await.is_none() {
                    return;
                }
                let started = tokio::time::Instant::now();
                match self.start_process(&launch).await {
                    Ok(Some(mut child)) => {
                        let pid = child.id().unwrap_or(0);
                        proc.pid.store(pid, Ordering::SeqCst);
                        self.report_worker(&proc, "", WorkerStatus::Starting, None);
                        let status = child.wait().await;
                        proc.admitted.store(0, Ordering::SeqCst);
                        self.rebudget();
                        self.notify.notify_waiters();
                        tracing::warn!(worker = %proc.id, ?status, "worker process exited");
                        let process_mode = self.opts.mode == Mode::Process;
                        let oom = if process_mode {
                            crate::launch::oom_killed(&launch).await
                        } else {
                            None
                        };
                        proc.exit.send_replace(Some((pid, oom)));
                        if process_mode {
                            crate::launch::kill_scope(&launch).await;
                        }
                        if let Some(peer) = proc.peer.lock().clone() {
                            peer.abort();
                        }
                    }
                    Ok(None) => {
                        *proc.container.lock() = Some(match self.opts.mode {
                            Mode::K3s => Container::Pod(crate::kube::pod_name(&launch.id)),
                            _ => Container::Docker(crate::docker::container_name(&launch.id)),
                        });
                        self.report_worker(&proc, "", WorkerStatus::Starting, None);
                        // Wait for the container/pod worker to connect, then supervise until disconnect.
                        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
                        let peer = loop {
                            if !proc.wanted.load(Ordering::SeqCst) {
                                break None;
                            }
                            if let Some(p) = proc.connected() {
                                break Some(p);
                            }
                            let woken = self.notify.notified();
                            if tokio::time::timeout_at(deadline, woken).await.is_err() {
                                break None;
                            }
                        };
                        if let Some(peer) = peer {
                            peer.wait_closed().await;
                        } else if proc.wanted.load(Ordering::SeqCst) {
                            tracing::warn!(worker = %proc.id, "container worker did not connect in time");
                        }
                        proc.admitted.store(0, Ordering::SeqCst);
                        self.rebudget();
                        self.notify.notify_waiters();
                        proc.kill();
                        *proc.container.lock() = None;
                        launch.id = crate::launch::launch_id(&proc.id);
                    }
                    Err(e) => {
                        proc.admitted.store(0, Ordering::SeqCst);
                        self.rebudget();
                        self.notify.notify_waiters();
                        tracing::error!(worker = %proc.id, "cannot start worker: {e}");
                    }
                }
                if self.opts.mode == Mode::Process {
                    let l = launch.clone();
                    let _ = tokio::task::spawn_blocking(move || crate::launch::reset_unit(&l)).await;
                }
                if !proc.wanted.load(Ordering::SeqCst) {
                    break;
                }
                if proc.fast_restart.swap(false, Ordering::SeqCst) {
                    attempt = 1;
                    continue;
                }
                if started.elapsed() > Duration::from_secs(10) {
                    attempt = 1;
                }
                tokio::time::sleep(fg_protocol::Retry::PUBLISH.delay(attempt)).await;
                attempt += 1;
            }
        });
    }

    async fn admit(&self, proc: &Proc, bytes: u64) -> Option<Vec<usize>> {
        let limit = self.opts.resources.memory_bytes;
        let mut reported = String::new();
        let mut waiting = crate::wait::LongWait::start();
        loop {
            if !proc.wanted.load(Ordering::SeqCst) {
                return None;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let free = {
                let procs = self.procs.lock();
                let held: u64 = procs
                    .values()
                    .map(|p| p.admitted.load(Ordering::SeqCst))
                    .sum();
                let free = limit.saturating_sub(
                    held + fg_core::headroom(limit as usize) as u64 + fg_core::MIN_BUFFERS,
                );
                if bytes <= free {
                    proc.admitted.store(bytes.max(1), Ordering::SeqCst);
                }
                free
            };
            if bytes <= free {
                *proc.waiting.lock() = None;
                self.rebudget();
                return Some(proc.devices.lock().iter().map(|(d, _)| *d).collect());
            }
            if self.stop_idle_processes() {
                continue;
            }
            let gb = (1u64 << 30) as f64;
            let (need, have) = (bytes as f64 / gb, free as f64 / gb);
            let reason = format!(
                "memory: needs {need:.1} GB, {have:.1} GB free on {}",
                self.opts.host
            );
            *proc.waiting.lock() = Some(reason.clone());
            if reason != reported {
                self.report_worker(proc, "", WorkerStatus::Waiting, Some(reason.clone()));
                reported = reason.clone();
            }
            waiting.round(|| format!("worker process {} waits for {reason}", proc.id));
            let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
        }
    }

    #[allow(unsafe_code)]
    async fn start_process(&self, l: &Launch) -> Result<Option<tokio::process::Child>> {
        match self.opts.mode {
            Mode::Process => {
                let mut argv = cgroup_wrapper(l).unwrap_or_default();
                argv.extend(oom_score_wrapper());
                match &l.rootfs {
                    Some(root) => argv.extend(crate::image::chroot_argv(root, &l.binds, &l.argv)),
                    None => argv.extend(l.argv.iter().cloned()),
                }
                let policy = self.opts.policy.as_ref();
                let passed = |k: &str, v: &str| match policy {
                    Some(p) => p.variables.contains(k),
                    None => {
                        !k.starts_with("FG_")
                            && !is_cloud_credential(k)
                            && k != "LANCE_MEM_POOL_SIZE"
                            && !k.starts_with("MIMALLOC_")
                            && !k.starts_with("MALLOC_")
                            && !fg_core::MEMORY_SETTINGS.contains(&(k, v))
                    }
                };
                let mut cmd = tokio::process::Command::new(&argv[0]);
                cmd.args(&argv[1..])
                    .stdin(std::process::Stdio::null())
                    .env_clear()
                    .envs(std::env::vars().filter(|(k, v)| passed(k, v)))
                    .envs(l.env.iter().filter(|(k, _)| !is_cloud_credential(k)))
                    .current_dir(&self.opts.run_dir)
                    .kill_on_drop(true)
                    .process_group(0);
                // SAFETY: prctl is async-signal-safe; the process dies with the node (spec 7.25).
                unsafe {
                    cmd.pre_exec(
                        || match libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) {
                            0 => Ok(()),
                            _ => Err(std::io::Error::last_os_error()),
                        },
                    );
                }
                let child = cmd
                    .spawn()
                    .map_err(|e| Error::Worker(format!("starting {}: {e}", argv[0])))?;
                if let Some(pid) = child.id() {
                    record_pid(&self.opts.run_dir, pid);
                }
                Ok(Some(child))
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

    pub(crate) async fn assign_all(&self, job: &JobState) {
        let procs: Vec<Arc<Proc>> = self
            .procs
            .lock()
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

    pub(crate) async fn assign(&self, p: &Arc<Proc>, job: &JobState) -> Result<()> {
        send_assigns(
            p,
            job,
            self.opts
                .policy
                .is_none()
                .then_some(self.opts.host.as_str()),
        )
        .await
    }

    pub(crate) fn worker_jobs(&self, project: &str, worker: &str) -> Vec<String> {
        let jobs: Vec<Arc<JobState>> = self
            .held_jobs()
            .into_iter()
            .filter(|j| j.project == project)
            .collect();
        let mut held: Vec<String> = self
            .procs
            .lock()
            .values()
            .filter(|p| p.project == project && p.worker == worker)
            .flat_map(|p| {
                p.assigned
                    .lock()
                    .iter()
                    .map(|(j, _)| j.clone())
                    .collect::<Vec<_>>()
            })
            .filter(|j| jobs.iter().any(|x| &x.job == j))
            .chain(
                jobs.iter()
                    .filter(|j| j.specs.iter().any(|s| s.name == worker))
                    .map(|j| j.job.clone()),
            )
            .collect();
        held.sort();
        held.dedup();
        held
    }

    pub(crate) fn stop_worker(&self, project: &str, worker: &str) -> usize {
        let procs = self.take_procs(|p| p.project == project && p.worker == worker);
        let n = procs.len();
        stop_processes(procs);
        self.rebudget();
        n
    }
    pub(crate) fn stop_idle_processes(&self) -> bool {
        let held = self.held_jobs();
        let held_ids: HashSet<&str> = held.iter().map(|j| j.job.as_str()).collect();
        let idle = self.take_procs(|p| {
            if p.hand_started || !p.running.lock().is_empty() {
                return false;
            }
            let mut ended = p.ended.lock();
            ended.retain(|(j, _)| held_ids.contains(j.as_str()));
            let wanted = held.iter().any(|j| {
                j.project == p.project
                    && j.specs.iter().any(|s| {
                        s.name == p.worker
                            && (s.ops.is_empty()
                                || s.ops.iter().any(|op| !ended.contains(&(j.job.clone(), op.clone()))))
                    })
            });
            !wanted
        });
        let freed = idle
            .iter()
            .any(|p| p.admitted.load(Ordering::SeqCst) > 0 || !p.devices.lock().is_empty());
        stop_processes(idle);
        freed
    }
    pub(crate) fn input_ended(self: &Arc<Self>, job: &str, op: &str) {
        let Some(j) = self.jobs.get(job) else {
            return;
        };
        if j.plan.follow || !j.plan.loops.is_empty() || j.graph.actor().is_some() {
            return;
        }
        let names = workers_of(&j, op);
        let key = (job.to_string(), op.to_string());
        let procs = self.procs.lock();
        let mut changed = false;
        for p in procs.values() {
            if p.project != j.project || p.hand_started || !names.contains(&p.worker) {
                continue;
            }
            p.ended.lock().insert(key.clone());
            changed = true;
        }
        drop(procs);
        if changed {
            self.notify.notify_waiters();
            let me = self.clone();
            let after = self.opts.worker_idle;
            tokio::spawn(async move {
                tokio::time::sleep(after).await;
                if me.stop_idle_processes() {
                    me.rebudget();
                }
            });
        }
    }

    pub(crate) fn rebudget(&self) {
        let held: u64 = self
            .procs
            .lock()
            .values()
            .map(|p| p.admitted.load(Ordering::SeqCst))
            .sum();
        self.memory
            .set_limit(buffers(self.opts.resources.memory_bytes, held) as usize);
    }

    // plan gap: "release its disk-cache pins" names no fg-store call; nothing is released.
    pub(crate) fn reap_later(self: Arc<Self>, project: String, after: Duration) {
        tokio::spawn(async move {
            tokio::time::sleep(after).await;
            if self.jobs.project_idle(&project) {
                stop_processes(self.take_procs(|p| p.project == project && !p.hand_started));
                self.rebudget();
            } else if self.stop_idle_processes() {
                self.rebudget();
            }
        });
    }

    pub(crate) async fn cancel(&self, job: &str, calls: Option<&[String]>) {
        let procs: Vec<Arc<Proc>> = self.procs.lock().values().cloned().collect();
        for p in procs.iter().filter(|p| p.runs(job, calls)) {
            let only_this = p
                .running
                .lock()
                .iter()
                .all(|(j, c)| j == job && of_calls(c, calls));
            if !p.hand_started && only_this {
                p.kill_fast();
                continue;
            }
            if let Some(peer) = p.connected() {
                let m = Message::Cancel {
                    env: None,
                    job: job.to_string(),
                    calls: calls.map(<[String]>::to_vec),
                    lease: None,
                };
                let _ = peer.send(Frame::new(m), Lane::Path, None).await;
            }
        }
        if calls.is_none()
            && let Some(j) = self.jobs.get(job)
        {
            let used: HashSet<String> = self
                .held_jobs()
                .iter()
                .filter(|o| o.project == j.project && o.job != j.job && !is_cancelled(o))
                .flat_map(|o| o.specs.iter().map(|s| s.name.clone()).collect::<Vec<_>>())
                .collect();
            stop_processes(self.take_procs(|p| {
                p.project == j.project
                    && !p.hand_started
                    && j.specs.iter().any(|s| s.name == p.worker)
                    && !used.contains(&p.worker)
            }));
        }
        self.rebudget();
        self.notify.notify_waiters();
    }

    pub(crate) fn report_worker(
        &self,
        p: &Proc,
        transport: &str,
        status: WorkerStatus,
        reason: Option<String>,
    ) {
        let spec = p.spec.lock().clone();
        let (process, ops) = (
            p.pid.load(Ordering::SeqCst).to_string(),
            serde_json::to_string(&spec.ops).unwrap_or_default(),
        );
        #[rustfmt::skip]
        let row = WorkerRow { name: p.worker.clone(), process, host: self.opts.host.clone(), env: spec.env.clone(),
            cpu: spec.cpu, gpu: spec.gpu, memory: spec.memory.clone(), ops, transport: transport.into(),
            started: now_micros(), alive: status == WorkerStatus::Running, status, reason };
        let mut args = json!({"project": p.project, "row": row});
        let declared = p.declared.lock().code.clone();
        if status == WorkerStatus::Running && !declared.is_empty() {
            args["code"] = json!(declared);
        }
        let _ = self.worker_rows.send(args);
    }

    pub(crate) async fn worker_connection(self: Arc<Self>, conn: Conn, h: Message) {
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
            Err(e) => return tracing::warn!("worker {process}: {e}; closing"),
        };
        let worker = worker.clone().unwrap_or_else(|| DEFAULT_WORKER.into());
        let jobs: Vec<Arc<JobState>> = self
            .held_jobs()
            .into_iter()
            .filter(|j| j.project == project)
            .collect();
        let found = token
            .as_deref()
            .filter(|t| !t.is_empty())
            .and_then(|t| {
                self.procs
                    .lock()
                    .values()
                    .find(|p| !p.token.is_empty() && p.token == t)
                    .cloned()
            });
        let proc = found.unwrap_or_else(|| {            let spec = jobs.iter().find_map(|j| j.specs.iter().find(|s| s.name == worker).cloned());
            #[rustfmt::skip]
            let spec = spec.unwrap_or(WorkerSpec { name: worker.clone(), ops: vec![], env: None, cpu: 1.0, gpu: 0.0,
                memory: "4GB".into(), count: 1, hosts: vec!["*".into()], fused: false });
            let id = format!("{project}/{worker}/hand-{process}");
            let p = Arc::new(Proc::new(id.clone(), &project, spec, String::new(), true));
            self.procs.lock().insert(id, p.clone());
            p
        });
        if let Ok(pid) = process.parse::<u32>() {
            proc.pid.store(pid, Ordering::SeqCst);
        }
        let ops = if language == "python" {
            Vec::new()
        } else {
            ops.clone()
        };
        *proc.declared.lock() = Declared {
            ops,
            code: code.clone(),
        };
        proc.logs.lock().clear();
        proc.feeds.lock().clear();
        let (peer, mut incoming) = Peer::start_with_tap(vec![conn], h.clone(), log_tap(&proc));
        let transport = peer.kind.as_str();
        let remote = peer.kind == TransportKind::Tcp;
        let spec = proc.spec.lock().clone();
        let timeout = jobs
            .iter()
            .any(|j| spec.ops.iter().any(|o| op_timeout(j, o)));
        proc.assigned.lock().clear();
        proc.draining.store(false, Ordering::SeqCst);
        proc.orphaned.store(0, Ordering::SeqCst);
        *proc.batches.lock() = Some(worker_pipe(peer.clone(), timeout));
        *proc.peer.lock() = Some(peer.clone());
        self.report_worker(&proc, transport, WorkerStatus::Running, None);
        for j in &jobs {
            if let Err(e) = self.assign(&proc, j).await {
                tracing::warn!("assign: {e}");
            }
        }
        self.notify.notify_waiters();
        let requests = Arc::new(tokio::sync::Semaphore::new(WORKER_REQUESTS));
        let mut uploads: HashMap<u64, std::result::Result<crate::peers::UploadIn, String>> =
            HashMap::new();
        loop {
            let frame = tokio::select! {
                biased;
                f = incoming.recv() => f,
                _ = peer.wait_closed() => incoming.try_recv().ok(),
            };
            let Some(frame) = frame else { break };
            if answer_read(&proc, &peer, &frame) {
                continue;
            }
            if let Message::Request {
                seq,
                method,
                args,
                env: Some(env),
            } = &frame.message
                && remote
                && method == "upload"
            {
                let (seq, env) = (*seq, *env);
                let chunk = match fg_protocol::parse_args::<fg_protocol::transport::UploadChunk>(args) {
                    Ok(c) => c,
                    Err(e) => {
                        let _ = peer.reply::<Value>(seq, Err(e)).await;
                        continue;
                    }
                };
                let bytes = frame
                    .body
                    .clone()
                    .and_then(|b| fg_protocol::Body::from_batch(b).ok())
                    .and_then(|b| {
                        b.get(fg_protocol::BodyIdx(0))
                            .ok()
                            .map(bytes::Bytes::copy_from_slice)
                    })
                    .unwrap_or_default();
                let pn = match self.project_of(&proc.project).await {
                    Ok(pn) => pn,
                    Err(e) => {
                        let _ = peer.reply::<Value>(seq, Err(e)).await;
                        continue;
                    }
                };
                let is_end = chunk.end;
                let up = uploads
                    .entry(env.pipe)
                    .or_insert_with(|| Ok(crate::peers::UploadIn::new(pn.store.cache.dir("spill"))));
                match up {
                    Ok(u) => match u.accept(seq, env, chunk, bytes, &pn.blobs).await {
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
                                let res = async {
                                    let (hashes, rows) = u.finish_rows(&pn.blobs).await?;
                                    if let Some(rows) = rows {
                                        pn.blobs.learn(&rows);
                                        if let Ok(job) = self.request_job(&proc, &Value::Null) {
                                            let _ = pn.runtime.add_blobs(
                                                &job.job,
                                                job.generation_or_0(),
                                                rows.clone(),
                                            );
                                        } else {
                                            let mut body = fg_protocol::Body::builder();
                                            let idx = body.push(fg_protocol::ipc_bytes(&rows)?);
                                            let args = json!({
                                                "project": pn.link.project(),
                                                "pack": null,
                                                "rows": idx
                                            });
                                            pn.link
                                                .node_link()
                                                .call("blob_rows", args, Some(body.finish()))
                                                .await?;
                                        }
                                    }
                                    let hexes: Vec<String> =
                                        hashes.iter().map(Key::to_hex).collect();
                                    Ok::<_, Error>(json!(hexes))
                                }
                                .await;
                                let _ = peer.reply(end_seq, res).await;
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
                continue;
            }
            if !matches!(
                frame.message,
                Message::Request { .. } | Message::Fetch { .. }
            ) {
                continue;
            }
            let Ok(slot) = requests.clone().acquire_owned().await else {
                break;
            };
            let (me, proc, peer) = (self.clone(), proc.clone(), peer.clone());
            tokio::spawn(async move {
                me.worker_frame(&proc, &peer, remote, frame).await;
                drop(slot);
            });
        }
        drop(uploads);
        {
            let mut link = proc.peer.lock();
            if link.as_ref().is_some_and(|l| Arc::ptr_eq(l, &peer)) {
                *link = None;
                *proc.batches.lock() = None;
            }
        }
        let reason = match *proc.exit.borrow() {
            Some((_, Some(_))) => "out of memory: killed at its memory= limit",
            _ => "process exited",
        };
        self.report_worker(&proc, transport, WorkerStatus::Exited, Some(reason.into()));
        if proc.hand_started {
            self.procs.lock().remove(&proc.id);
        }
        self.notify.notify_waiters();
    }

    async fn worker_frame(&self, proc: &Proc, peer: &Peer, remote: bool, frame: Frame) {
        match &frame.message {
            Message::Request {
                seq, method, args, ..
            } => {
                let args: Value = serde_json::from_str(args.get()).unwrap_or(Value::Null);
                let r = match remote {
                    false => self
                        .worker_request(proc, method, &args)
                        .await
                        .map(|v| (v, None)),
                    true => {
                        self.remote_worker_request(proc, method, &args, frame.body.as_ref())
                            .await
                    }
                };
                let _ = peer.reply_frame(*seq, r).await;
            }
            Message::Fetch {
                seq,
                hash,
                offset,
                len,
                ..
            } => {
                let path = self.worker_blob(proc, hash).await;
                let reply = blob_reply(*seq, *hash, *offset, *len, remote, path).await;
                let _ = peer.send(reply, Lane::Path, None).await;
            }
            _ => {}
        }
    }

    /// Peers of this node's held jobs of `project` (where a blob may be fetched from first).
    fn project_peers(&self, project: &str) -> Vec<String> {
        let jobs = self.held_jobs();
        jobs.iter()
            .filter(|j| j.project == project)
            .flat_map(|j| job_peers(j, &self.id))
            .collect()
    }

    async fn worker_blob(&self, proc: &Proc, hash: &Key) -> Result<PathBuf> {
        let pn = self.project_of(&proc.project).await?;
        let peers = self.project_peers(&proc.project);
        if pn.blobs.path(hash).await.is_err()
            && pn.blobs.locate(&[*hash]).await?.pop().flatten().is_none()
        {
            pn.blobs_version.store(0, Ordering::Release);
            crate::peers::ensure_blobs_head(&pn).await;
        }
        blob_path(&pn.blobs, &pn.store, &peers, hash).await
    }

    pub(crate) async fn project_of(&self, project: &str) -> Result<Arc<ProjectNode>> {
        let pn = self.projects.lock().await.get(project).cloned();
        pn.ok_or_else(|| Error::NotFound(format!("project {project} on this node")))
    }
    async fn worker_request(&self, proc: &Proc, method: &str, args: &Value) -> Result<Value> {
        let job = self.request_job(proc, args)?;
        let pn = self.project_of(&proc.project).await?;
        let peers = self.project_peers(&proc.project);
        if method == "put_blob" {
            let path = args["path"]
                .as_str()
                .ok_or_else(|| Error::Protocol("put_blob without path".into()))?;
            let safe = validate_put_blob_path(
                Path::new(path),
                &self.opts.run_dir,
                &self.opts.cache_root,
                self.opts.policy.is_some(),
            )?;
            if job.remote {
                return Ok(json!(
                    put_blob_remote(&pn, &safe, fg_store::blobs::CacheOnWrite::Yes)
                        .await?
                        .to_hex()
                ));
            }
            let add =
                |rows: RecordBatch| pn.runtime.add_blobs(&job.job, job.generation_or_0(), rows);
            return Ok(json!(put_blob_with(&pn.blobs, &safe, &add).await?.to_hex()));
        }
        if method == "value" {
            let name = args["name"].as_str().unwrap_or_default();
            let key = match job.value(name) {
                Ok(k) => k,
                Err(_) => {
                    let k = pn.runtime.resolve_value(&job.job, name).await?;
                    job.record_value(name, k);
                    k
                }
            };
            if pn.blobs.path(&key).await.is_err()
                && pn.blobs.locate(&[key]).await?.pop().flatten().is_none()
            {
                pn.blobs_version.store(0, Ordering::Release);
                crate::peers::ensure_blobs_head(&pn).await;
            }
        }
        let add = |rows: RecordBatch| pn.runtime.add_blobs(&job.job, job.generation_or_0(), rows);
        local_worker_request(&job, &pn.blobs, &pn.store, &peers, method, args, &add).await
    }
    fn request_job(&self, proc: &Proc, args: &Value) -> Result<Arc<JobState>> {
        let job_id = request_job_id(proc, args);
        self.jobs
            .get(&job_id)
            .ok_or_else(|| Error::NotFound(format!("job {job_id} on this node")))
    }

    /// Multiple blob files a worker of `job` made, batched into inline small blobs or packs.
    pub(crate) async fn put_blob_files(
        &self,
        project: &str,
        job: &JobState,
        paths: &[&Path],
        cache_mode: fg_store::blobs::CacheOnWrite,
    ) -> Result<Vec<Key>> {
        let owned: Vec<PathBuf> = paths.iter().map(|p| p.to_path_buf()).collect();
        let safe = validate_put_blob_paths(
            owned,
            self.opts.run_dir.clone(),
            self.opts.cache_root.clone(),
            self.opts.policy.is_some(),
        )
        .await?;
        let pn = self.project_of(project).await?;
        let refs: Vec<&Path> = safe.iter().map(PathBuf::as_path).collect();
        if job.remote {
            return put_blobs_remote(&pn, &refs, cache_mode).await;
        }
        let add = |rows: RecordBatch| pn.runtime.add_blobs(&job.job, job.generation_or_0(), rows);
        put_blobs_with_cache(&pn.blobs, &refs, &add, cache_mode).await
    }

    /// A blob file a worker of `job` made, put into the project's store and published with
    /// the job's lease (spec 7.13, 7.23).
    pub(crate) async fn put_blob_file(
        &self,
        project: &str,
        job: &JobState,
        path: &Path,
    ) -> Result<Key> {
        let safe = validate_put_blob_path(
            path,
            &self.opts.run_dir,
            &self.opts.cache_root,
            self.opts.policy.is_some(),
        )?;
        let pn = self.project_of(project).await?;
        if job.remote {
            return put_blob_remote(&pn, &safe, fg_store::blobs::CacheOnWrite::Yes).await;
        }
        let add = |rows: RecordBatch| pn.runtime.add_blobs(&job.job, job.generation_or_0(), rows);
        put_blob_with(&pn.blobs, &safe, &add).await
    }

    async fn remote_worker_request(
        &self,
        proc: &Proc,
        method: &str,
        args: &Value,
        body: Option<&RecordBatch>,
    ) -> Result<(Value, Option<RecordBatch>)> {
        match method {
            "put_blob" => {
                let job = self.request_job(proc, args)?;
                let spill = self
                    .project_of(&proc.project)
                    .await?
                    .store
                    .cache
                    .dir("spill");
                tokio::fs::create_dir_all(&spill).await?;
                let path = spill.join(format!("put-blob-{}", fg_core::new_store_id()));
                tokio::fs::write(&path, batch_bytes(body)?).await?;
                let put = self.put_blob_file(&proc.project, &job, &path).await;
                let _ = tokio::fs::remove_file(&path).await;
                Ok((json!(put?.to_hex()), None))
            }
            "value" => {
                let v = self.worker_request(proc, method, args).await?;
                let bytes = match v.as_str() {
                    Some(path) => Some(bytes_batch(&tokio::fs::read(path).await?)),
                    None => None,
                };
                Ok((v, bytes))
            }
            _ => Ok((self.worker_request(proc, method, args).await?, None)),
        }
    }
}
/// Where the blobs a worker puts go: the lease publisher's `blobs.lance` part (spec 7.13).
pub(crate) type AddBlobs<'a> = dyn Fn(RecordBatch) -> Result<()> + Send + Sync + 'a;

/// The job a worker request names (`job`), else the first one its process runs.
pub(crate) fn request_job_id(proc: &Proc, args: &Value) -> String {
    let named = args["job"].as_str().map(str::to_string);
    named
        .or_else(|| proc.running.lock().first().map(|(j, _)| j.clone()))
        .unwrap_or_default()
}

/// One blob file into the store: small files (`<= INLINE_BLOB`, spec 5.37) go inline to the
/// coordinator for packing; larger files stream directly to a pack object.
pub(crate) async fn put_blob_with(blobs: &Blobs, path: &Path, add: &AddBlobs<'_>) -> Result<Key> {
    let mut keys = put_blobs_with(blobs, &[path], add).await?;
    Ok(keys.pop().expect("one path"))
}

/// Multiple blob files into the store (spec 5.37) with bounded memory: stats all paths first
/// (metadata only). Small inline-eligible batches (every packable blob `<= INLINE_BLOB` and total
/// `<= INLINE_BLOB_BATCH_MAX`) ride inline as `(hash, bytes)` for coordinator packing; larger
/// batches partition files `<= PACK_BLOB_MAX` (4 MiB) into `SMALL_PACK` (32 MiB) groups and stream
/// at most `MAX_CONCURRENT_PACKS` groups concurrently via `Blobs::pack_permit()` so peak node RAM
/// stays bounded even when a single 1→N op returns tens of thousands of files. Files above
/// `PACK_BLOB_MAX` stream concurrently via `put_file`.
pub(crate) async fn put_blobs_with(
    blobs: &Blobs,
    paths: &[&Path],
    add: &AddBlobs<'_>,
) -> Result<Vec<Key>> {
    put_blobs_with_cache(blobs, paths, add, fg_store::blobs::CacheOnWrite::Yes).await
}

pub(crate) async fn put_blobs_with_cache(
    blobs: &Blobs,
    paths: &[&Path],
    add: &AddBlobs<'_>,
    cache_mode: fg_store::blobs::CacheOnWrite,
) -> Result<Vec<Key>> {
    use arrow::array::{ArrayRef, FixedSizeBinaryArray, LargeBinaryArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use futures::stream::{self, StreamExt, TryStreamExt};

    const INLINE_BLOB_BATCH_MAX: u64 = 2 << 20;
    const PACK_CONCURRENCY: usize = fg_store::blobs::PACK_CONCURRENCY;
    const MAX_CONCURRENT_PACKS: usize = fg_store::blobs::MAX_CONCURRENT_PACKS;

    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let owned: Vec<(usize, PathBuf)> = paths
        .iter()
        .enumerate()
        .map(|(i, p)| (i, p.to_path_buf()))
        .collect();
    let mut sizes: Vec<(usize, PathBuf, u64)> = stream::iter(owned)
        .map(|(i, path)| async move {
            let size = tokio::fs::metadata(&path).await?.len();
            Ok::<_, Error>((i, path, size))
        })
        .buffer_unordered(PACK_CONCURRENCY)
        .try_collect()
        .await?;
    sizes.sort_unstable_by_key(|(i, _, _)| *i);

    let mut small: Vec<(usize, PathBuf, u64)> = Vec::new();
    let mut large: Vec<usize> = Vec::new();
    let mut small_total: u64 = 0;
    let mut all_inline = true;
    for (i, path, size) in sizes {
        if size <= fg_store::blobs::PACK_BLOB_MAX {
            if size > fg_store::blobs::INLINE_BLOB {
                all_inline = false;
            }
            small_total = small_total.saturating_add(size);
            small.push((i, path, size));
        } else {
            large.push(i);
        }
    }

    let mut keys: Vec<Option<Key>> = vec![None; paths.len()];
    let cache_packs =
        blobs.is_local_store() || cache_mode == fg_store::blobs::CacheOnWrite::Yes;

    if !small.is_empty() {
        if all_inline && small_total <= INLINE_BLOB_BATCH_MAX {
            let read: Vec<(usize, Key, Vec<u8>)> = tokio::task::spawn_blocking(
                move || -> Result<Vec<(usize, Key, Vec<u8>)>> {
                    let mut out = Vec::with_capacity(small.len());
                    for (i, path, _) in small {
                        let bytes = std::fs::read(&path)?;
                        let key = Key::of(&bytes);
                        out.push((i, key, bytes));
                    }
                    Ok(out)
                },
            )
            .await
            .map_err(|e| Error::Storage(format!("reading inline blobs: {e}")))??;
            let mut unique: Vec<(Key, Vec<u8>)> = Vec::with_capacity(read.len());
            let mut seen = HashSet::with_capacity(read.len());
            for (i, k, b) in read {
                keys[i] = Some(k);
                if seen.insert(k) {
                    unique.push((k, b));
                }
            }
            let probe: Vec<Key> = unique.iter().map(|(k, _)| *k).collect();
            let known = blobs.known(&probe).await?;
            let to_cache: Vec<&(Key, Vec<u8>)> = unique.iter().collect();
            stream::iter(to_cache)
                .for_each_concurrent(16, |(k, b)| async move {
                    let _ = blobs.cache(k, b).await;
                })
                .await;
            let mut missing_keys: Vec<[u8; 32]> = Vec::new();
            let mut missing_bytes: Vec<Vec<u8>> = Vec::new();
            for ((k, b), is_known) in unique.into_iter().zip(known) {
                if !is_known {
                    missing_keys.push(k.0);
                    missing_bytes.push(b);
                }
            }
            if !missing_keys.is_empty() {
                let schema = Arc::new(Schema::new(vec![
                    Field::new("hash", DataType::FixedSizeBinary(32), false),
                    Field::new("bytes", DataType::LargeBinary, false),
                ]));
                let hash_col: ArrayRef = Arc::new(
                    FixedSizeBinaryArray::try_from_iter(missing_keys.iter())
                        .map_err(Error::storage)?,
                );
                let bytes_col: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(
                    missing_bytes.iter().map(|b| b.as_slice()),
                ));
                let batch = RecordBatch::try_new(schema, vec![hash_col, bytes_col])
                    .map_err(Error::storage)?;
                add(batch)?;
            }
        } else {
            let mut groups: Vec<Vec<(usize, PathBuf)>> = Vec::new();
            let mut cur: Vec<(usize, PathBuf)> = Vec::new();
            let mut cur_bytes: u64 = 0;
            for (i, path, size) in small {
                if !cur.is_empty() && cur_bytes + size > fg_store::blobs::SMALL_PACK {
                    groups.push(std::mem::take(&mut cur));
                    cur_bytes = 0;
                }
                cur.push((i, path));
                cur_bytes += size;
            }
            if !cur.is_empty() {
                groups.push(cur);
            }

            let _batch_permit = if groups.len() > 1 {
                Some(blobs.batch_permit().await)
            } else {
                None
            };
            let mut results = stream::iter(groups)
                .map(|group| async move {
                    let _permit = blobs.pack_permit().await;
                    let read: Vec<(usize, Key, Vec<u8>)> = tokio::task::spawn_blocking(
                        move || -> Result<Vec<(usize, Key, Vec<u8>)>> {
                            let mut out = Vec::with_capacity(group.len());
                            for (i, path) in group {
                                let bytes = std::fs::read(&path)?;
                                let key = Key::of(&bytes);
                                out.push((i, key, bytes));
                            }
                            Ok(out)
                        },
                    )
                    .await
                    .map_err(|e| Error::Storage(format!("reading blob pack: {e}")))??;
                    let mut group_keys = Vec::with_capacity(read.len());
                    let mut unique: Vec<(Key, Vec<u8>)> = Vec::with_capacity(read.len());
                    let mut seen = HashSet::with_capacity(read.len());
                    for (i, k, b) in read {
                        group_keys.push((i, k));
                        if seen.insert(k) {
                            unique.push((k, b));
                        }
                    }
                    let probe: Vec<Key> = unique.iter().map(|(k, _)| *k).collect();
                    let known = blobs.known(&probe).await?;
                    if cache_packs {
                        let to_cache: Vec<&(Key, Vec<u8>)> = unique.iter().collect();
                        stream::iter(to_cache)
                            .for_each_concurrent(16, |(k, b)| async move {
                                let _ = blobs.cache(k, b).await;
                            })
                            .await;
                    }
                    let total_unknown: usize = unique
                        .iter()
                        .zip(&known)
                        .filter(|(_, is_known)| !**is_known)
                        .map(|((_, b), _)| b.len())
                        .sum();
                    let mut entries: Vec<(Key, u64, u64)> = Vec::new();
                    let mut pack_buf: Vec<u8> = Vec::with_capacity(total_unknown);
                    for ((k, b), is_known) in unique.into_iter().zip(known) {
                        if is_known {
                            continue;
                        }
                        let offset = pack_buf.len() as u64;
                        let len = b.len() as u64;
                        pack_buf.extend_from_slice(&b);
                        entries.push((k, offset, len));
                    }
                    let rows = if entries.is_empty() {
                        None
                    } else {
                        let (_pack, rows) =
                            blobs.put_pack_bytes(&entries, Bytes::from(pack_buf)).await?;
                        Some(rows)
                    };
                    Ok::<_, Error>((group_keys, rows))
                })
                .buffer_unordered(MAX_CONCURRENT_PACKS);

            while let Some((group_keys, rows)) = results.try_next().await? {
                for (i, k) in group_keys {
                    keys[i] = Some(k);
                }
                if let Some(rows) = rows
                    && rows.num_rows() > 0
                {
                    blobs.learn(&rows);
                    add(rows)?;
                }
            }
        }
    }
    if large.len() <= 1 {
        for i in large {
            let _permit = blobs.pack_permit().await;
            let (key, _pack, rows) = blobs.put_file_with_cache(paths[i], cache_mode).await?;
            keys[i] = Some(key);
            if rows.num_rows() > 0 {
                blobs.learn(&rows);
                add(rows)?;
            }
        }
    } else {
        let _batch_permit = blobs.batch_permit().await;
        let mut uploaded = stream::iter(large)
            .map(|i| async move {
                let _permit = blobs.pack_permit().await;
                let (key, _pack, rows) = blobs.put_file_with_cache(paths[i], cache_mode).await?;
                Ok::<_, Error>((i, key, rows))
            })
            .buffer_unordered(MAX_CONCURRENT_PACKS);
        while let Some((i, key, rows)) = uploaded.try_next().await? {
            keys[i] = Some(key);
            if rows.num_rows() > 0 {
                blobs.learn(&rows);
                add(rows)?;
            }
        }
    }
    Ok(keys.into_iter().map(|k| k.expect("filled")).collect())
}

async fn put_blobs_remote(
    pn: &ProjectNode,
    paths: &[&Path],
    cache_mode: fg_store::blobs::CacheOnWrite,
) -> Result<Vec<Key>> {
    let (keys, _packs, rows) = pn.blobs.put_files_with_cache(paths, cache_mode).await?;
    if let Some(rows) = rows
        && rows.num_rows() > 0
    {
        pn.blobs.learn(&rows);
        let mut body = fg_protocol::Body::builder();
        let idx = body.push(fg_protocol::ipc_bytes(&rows)?);
        let args = json!({
            "project": pn.link.project(),
            "pack": null,
            "rows": idx
        });
        pn.link
            .node_link()
            .call("blob_rows", args, Some(body.finish()))
            .await?;
    }
    Ok(keys)
}

async fn put_blob_remote(
    pn: &ProjectNode,
    path: &Path,
    cache_mode: fg_store::blobs::CacheOnWrite,
) -> Result<Key> {
    let mut keys = put_blobs_remote(pn, &[path], cache_mode).await?;
    Ok(keys.pop().expect("one path"))
}

/// A local worker's `value`, `secret` and `put_blob` (spec 3.33, 6.47), answered from the
/// lease on a node and in test mode alike: `value` → the committed blob's cached path,
/// `secret` → the lease's unsealed copy, `put_blob` → the stored file's hash.
pub(crate) async fn local_worker_request(
    job: &JobState,
    blobs: &Arc<Blobs>,
    store: &fg_store::Store,
    peers: &[String],
    method: &str,
    args: &Value,
    add: &AddBlobs<'_>,
) -> Result<Value> {
    let name = args["name"].as_str().unwrap_or_default();
    match method {
        "value" => {
            let path = blob_path(blobs, store, peers, &job.value(name)?).await?;
            Ok(json!(path.display().to_string()))
        }
        "secret" => Ok(json!(job.secret(name)?)),
        "put_blob" => {
            let path = args["path"]
                .as_str()
                .ok_or_else(|| Error::Protocol("put_blob without path".into()))?;
            Ok(json!(put_blob_with(blobs, Path::new(path), add).await?.to_hex()))
        }
        other => Err(Error::Protocol(format!("unknown worker call {other:?}"))),
    }
}

/// The `Blob` answer to a worker's `Fetch`: the cached file's path, or over TCP the bytes of
/// one range ≤ `BLOB_CHUNK`; an `Error` when the blob cannot be had.
pub(crate) async fn blob_reply(
    seq: u64,
    hash: Key,
    offset: u64,
    len: Option<u64>,
    remote: bool,
    path: Result<PathBuf>,
) -> Frame {
    let reply = match path {
        Ok(path) if remote => read_range(&path, offset, len).await.map(|bytes| {
            Frame::with_body(
                Message::Blob {
                    seq,
                    hash,
                    offset,
                    path: None,
                },
                bytes_batch(&bytes),
            )
        }),
        Ok(path) => Ok(Frame::new(Message::Blob {
            seq,
            hash,
            offset: 0,
            path: Some(path.display().to_string()),
        })),
        Err(e) => Err(e),
    };
    reply.unwrap_or_else(|e| Frame::new(Message::error(seq, &e)))
}

fn listed_ops(job: &JobState) -> HashSet<&str> {
    let listed: HashSet<&str> = job.plan.listed.iter().map(String::as_str).collect();
    job.graph
        .nodes
        .iter()
        .filter(|n| listed.contains(n.id.as_str()))
        .filter_map(|n| match &n.kind {
            fg_protocol::NodeKind::Call { op, .. } => Some(op.as_str()),
            _ => None,
        })
        .collect()
}

pub(crate) async fn send_assigns(p: &Proc, job: &JobState, host: Option<&str>) -> Result<()> {
    let (Some(peer), Some(spec)) = (p.connected(), job.specs.iter().find(|s| s.name == p.worker))
    else {
        return Ok(());
    };
    if is_cancelled(job) || p.assigned.lock().iter().any(|(j, _)| j == &job.job) {
        return Ok(());
    }
    let active_ops = listed_ops(job);
    let code = job.plan.code.as_ref();
    let workdir = code.zip(host).map(|(c, host)| {
        json!({"root": c.root, "paths": c.paths, "local": c.host == host && Path::new(&c.root).is_dir()}).to_string()
    });
    let entry = code
        .and_then(|c| Key::from_hex(&c.entry))
        .unwrap_or(Key([0; 32]));
    for op in &spec.ops {
        if !active_ops.contains(op.as_str()) {
            continue;
        }
        let Some(o) = job.graph.op(op) else {
            continue;
        };
        #[rustfmt::skip]
        let m = Message::Assign { job: job.job.clone(), op: op.clone(), op_key: o.op_key, bundle: code.map(|_| job.plan.bundle),
            entry, init: o.init.clone(), batch: o.options.batch.clone(), workdir: workdir.clone() };
        peer.send(Frame::new(m), Lane::Path, None).await?;
        p.assigned.lock().insert((job.job.clone(), op.clone()));
    }
    Ok(())
}
pub(crate) fn log_tap(proc: &Proc) -> Arc<dyn Fn(&Frame) + Send + Sync> {
    let logs = proc.logs.clone();
    Arc::new(move |f: &Frame| {
        if let Message::Log {
            job,
            op,
            stream,
            line,
        } = &f.message
        {
            logs.lock().push((
                (job.clone(), op.clone()),
                LogLine {
                    stream: stream.clone(),
                    line: line.clone(),
                },
            ));
        }
    })
}
// plan gap: today's `peers.rs::rows_reply` has no home in the new plan; it lives here.
pub(crate) fn answer_read(proc: &Proc, peer: &Arc<Peer>, frame: &Frame) -> bool {
    let Message::Read {
        seq,
        call,
        param,
        pass,
        from,
        ..
    } = &frame.message
    else {
        return false;
    };
    let feed = proc.feeds.lock().get(call).cloned();
    let (peer, seq, call, param, pass, from) =
        (peer.clone(), *seq, *call, param.clone(), *pass, *from);
    tokio::spawn(async move {
        let rows = match feed {
            None => Err(Error::NotFound(format!("stream of call {call}"))),
            Some(f) => f.read(&param, pass, from).await,
        };
        let reply = match rows {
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
        };
        let _ = peer.send(reply, Lane::Path, None).await;
    });
    true
}

/// Encodes raw bytes as a single-row FGP control `Body` (`"b": LargeBinary`), matching
/// `apps/py/src/link.rs` (`Body::from_batch`) and `fetch_to` (`LargeBinaryArray`).
fn bytes_batch(bytes: &[u8]) -> RecordBatch {
    let mut b = fg_protocol::Body::builder();
    b.push(bytes.to_vec());
    b.finish().into_batch()
}

fn batch_bytes(body: Option<&RecordBatch>) -> Result<Vec<u8>> {
    let col = body
        .filter(|b| b.num_columns() > 0 && b.num_rows() > 0)
        .map(|b| b.column(0).clone());
    let col = col.ok_or_else(|| Error::Protocol("missing bytes body".into()))?;
    if let Some(a) = col.as_any().downcast_ref::<BinaryArray>() {
        return Ok(a.value(0).to_vec());
    }
    match col.as_any().downcast_ref::<LargeBinaryArray>() {
        Some(a) => Ok(a.value(0).to_vec()),
        None => Err(Error::Protocol(format!(
            "bytes body column is {}",
            col.data_type()
        ))),
    }
}
async fn read_range(path: &Path, offset: u64, len: Option<u64>) -> Result<Vec<u8>> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut f = tokio::fs::File::open(path).await?;
    let size = f.metadata().await?.len();
    let start = offset.min(size);
    let n = len
        .unwrap_or(u64::MAX)
        .min(fg_core::BLOB_CHUNK as u64)
        .min(size - start);
    f.seek(std::io::SeekFrom::Start(start)).await?;
    let mut out = vec![0; n as usize];
    f.read_exact(&mut out).await?;
    Ok(out)
}

pub(crate) fn stop_processes(procs: Vec<Arc<Proc>>) {
    for p in procs {
        p.wanted.store(false, Ordering::SeqCst);
        let peer = p.connected();
        if p.hand_started {
            if let Some(peer) = peer {
                tokio::spawn(async move { peer.close().await });
            }
            continue;
        }
        let pid = p.pid.load(Ordering::SeqCst);
        let contained = p.container.lock().is_some();
        tokio::spawn(async move {
            let alive = || {
                contained
                    || (pid > 0
                        && std::fs::read_to_string(format!("/proc/{pid}/stat"))
                            .ok()
                            .and_then(|s| {
                                s.rsplit_once(')')
                                    .and_then(|(_, r)| r.split_whitespace().next())
                                    .map(|st| st != "Z")
                            })
                            .unwrap_or(false))
            };
            if p.orphaned.load(Ordering::SeqCst) > 0 || p.draining.load(Ordering::SeqCst) {
                if let Some(peer) = peer {
                    peer.abort();
                }
                if alive() {
                    p.kill();
                }
                return;
            }
            if let Some(peer) = peer {
                peer.close().await;
                let until = tokio::time::Instant::now() + STOP_GRACE;
                while alive() && tokio::time::Instant::now() < until {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            if alive() {
                p.kill();
            }
        });
    }
}

pub(crate) fn kill(pid: u32) {
    if pid > 0 {
        // Kill the whole process group first (start_process sets process_group(0)), then pid.
        let _ = std::process::Command::new("kill")
            .args(["-KILL", "--", &format!("-{pid}")])
            .status();
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
    }
}

pub(crate) fn is_cloud_credential(name: &str) -> bool {
    name.starts_with("AWS_")
        || name.starts_with("GOOGLE_")
        || name.starts_with("AZURE_")
        || name.starts_with("R2_")
        || name.starts_with("S3_")
        || matches!(name, "HF_TOKEN" | "GH_TOKEN" | "FG_TOKEN")
}

pub(crate) fn strip_sensitive_env(cmd: &mut std::process::Command) {
    for (k, _) in std::env::vars() {
        if is_cloud_credential(&k) {
            cmd.env_remove(&k);
        }
    }
}

/// Batch path validation on a blocking thread, canonicalizing `run_dir` and policy prefixes
/// once per batch instead of once per file on the Tokio async runtime.
pub(crate) async fn validate_put_blob_paths(
    paths: Vec<PathBuf>,
    run_dir: PathBuf,
    cache_root: PathBuf,
    under_policy: bool,
) -> Result<Vec<PathBuf>> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    tokio::task::spawn_blocking(move || -> Result<Vec<PathBuf>> {
        let denied_prefixes = ["/etc", "/proc", "/sys", "/root/.ssh", "/var/run/secrets"];
        let home_denied: Vec<PathBuf> = std::env::var("HOME")
            .ok()
            .map(|home| {
                let home = PathBuf::from(home);
                [".ssh", ".aws", ".gnupg", ".kube", ".config/gcloud"]
                    .into_iter()
                    .map(|sub| home.join(sub))
                    .collect()
            })
            .unwrap_or_default();
        let forbidden_run: Vec<PathBuf> = std::fs::canonicalize(&run_dir)
            .ok()
            .map(|rd| vec![rd.join("identity.json"), rd.join("pids")])
            .unwrap_or_default();
        let allowed: Vec<PathBuf> = if under_policy {
            [std::env::temp_dir(), cache_root, run_dir]
                .into_iter()
                .map(|p| std::fs::canonicalize(&p).unwrap_or(p))
                .collect()
        } else {
            Vec::new()
        };
        let mut out = Vec::with_capacity(paths.len());
        for path in paths {
            let canon = std::fs::canonicalize(&path).map_err(|e| {
                Error::PermissionDenied(format!(
                    "put_blob path {} is not readable: {e}",
                    path.display()
                ))
            })?;
            if denied_prefixes.iter().any(|p| canon.starts_with(p)) {
                return Err(Error::PermissionDenied(format!(
                    "put_blob refuses system path {}",
                    canon.display()
                )));
            }
            if home_denied.iter().any(|p| canon.starts_with(p)) {
                return Err(Error::PermissionDenied(format!(
                    "put_blob refuses credential path {}",
                    canon.display()
                )));
            }
            if forbidden_run.iter().any(|p| canon == *p) {
                return Err(Error::PermissionDenied(format!(
                    "put_blob refuses node state file {}",
                    canon.display()
                )));
            }
            if under_policy && !allowed.iter().any(|a| canon.starts_with(a)) {
                return Err(Error::PermissionDenied(format!(
                    "put_blob refuses path {} outside worker directories",
                    canon.display()
                )));
            }
            out.push(canon);
        }
        Ok(out)
    })
    .await
    .map_err(|e| Error::Storage(format!("validating put_blob paths: {e}")))?
}

/// Validates a worker-supplied `put_blob { path }`, rejecting sensitive system/node files
/// and (under `--policy`) paths outside worker temp/cache/work directories.
pub(crate) fn validate_put_blob_path(
    path: &Path,
    run_dir: &Path,
    cache_root: &Path,
    under_policy: bool,
) -> Result<PathBuf> {
    let canon = std::fs::canonicalize(path).map_err(|e| {
        Error::PermissionDenied(format!("put_blob path {} is not readable: {e}", path.display()))
    })?;
    let denied_prefixes = ["/etc", "/proc", "/sys", "/root/.ssh", "/var/run/secrets"];
    if denied_prefixes.iter().any(|p| canon.starts_with(p)) {
        return Err(Error::PermissionDenied(format!(
            "put_blob refuses system path {}",
            canon.display()
        )));
    }
    if let Ok(home) = std::env::var("HOME") {
        let home = PathBuf::from(home);
        for sub in [".ssh", ".aws", ".gnupg", ".kube", ".config/gcloud"] {
            if canon.starts_with(home.join(sub)) {
                return Err(Error::PermissionDenied(format!(
                    "put_blob refuses credential path {}",
                    canon.display()
                )));
            }
        }
    }
    if let Ok(rd) = std::fs::canonicalize(run_dir) {
        for forbidden in ["identity.json", "pids"] {
            if canon == rd.join(forbidden) {
                return Err(Error::PermissionDenied(format!(
                    "put_blob refuses node state file {}",
                    canon.display()
                )));
            }
        }
    }
    if under_policy {
        let mut allowed: Vec<PathBuf> = Vec::new();
        for p in [std::env::temp_dir(), cache_root.to_path_buf(), run_dir.to_path_buf()] {
            if let Ok(c) = std::fs::canonicalize(&p) {
                allowed.push(c);
            } else {
                allowed.push(p);
            }
        }
        if !allowed.iter().any(|a| canon.starts_with(a)) {
            return Err(Error::PermissionDenied(format!(
                "put_blob path {} is outside permitted worker directories under --policy",
                canon.display()
            )));
        }
    }
    Ok(canon)
}
fn start_time(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(19)?
        .parse()
        .ok()
}

fn record_pid(run_dir: &Path, pid: u32) {
    use std::io::Write;
    let Some(start) = start_time(pid) else {
        return;
    };
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(run_dir.join("pids"))
    {
        let _ = writeln!(f, "{pid} {start}");
    }
}
pub(crate) fn kill_orphans(run_dir: &Path) {
    let path = run_dir.join("pids");
    let Ok(text) = std::fs::read_to_string(&path) else {
        return;
    };
    for line in text.lines() {
        let mut it = line.split_whitespace().map(str::parse::<u64>);
        if let (Some(Ok(pid)), Some(Ok(start))) = (it.next(), it.next())
            && pid > 0
            && start_time(pid as u32) == Some(start)
        {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", "--", &format!("-{pid}")])
                .status();
        }
    }
    let _ = std::fs::write(&path, "");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> WorkerSpec {
        WorkerSpec {
            name: "w".into(),
            ops: vec![],
            env: None,
            cpu: 1.0,
            gpu: 0.0,
            memory: "1GB".into(),
            count: 1,
            hosts: vec![],
            fused: false,
        }
    }

    #[test]
    fn a_python_process_runs_every_op_and_others_only_their_declared_ones() {
        assert_eq!(Declared::default().runs("embed"), Some(None));
        let rust = Declared {
            ops: vec!["embed".into(), "tag".into()],
            code: [("embed".to_string(), "v2".to_string())].into(),
        };
        assert_eq!(rust.runs("embed"), Some(Some("v2")));
        assert_eq!(rust.runs("tag"), Some(None));
        assert_eq!(rust.runs("other"), None);
    }

    #[test]
    fn a_call_ends_only_its_own_entry() {
        let p = Proc::new("p/w/0".into(), "p", spec(), "t".into(), false);
        p.begin("j1", None);
        p.begin("j1", Some("c1"));
        assert!(p.runs("j1", Some(&["c1".to_string()])));
        assert!(!p.runs("j1", Some(&["c2".to_string()])));
        p.end("j1", Some("c1"));
        assert!(!p.runs("j1", Some(&["c1".to_string()])));
        assert!(p.runs("j1", None));
        p.end("j1", None);
        assert!(!p.runs("j1", None));
    }

    #[test]
    fn credentials_and_their_prefixes_are_recognised() {
        assert!(is_cloud_credential("AWS_SECRET_ACCESS_KEY"));
        assert!(is_cloud_credential("AZURE_CLIENT_ID"));
        assert!(!is_cloud_credential("HOME"));
    }

    #[test]
    fn orphans_file_is_truncated_and_dead_pids_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("pids"), "999999999 1\nnot a line\n").unwrap();
        kill_orphans(dir.path());
        assert_eq!(
            std::fs::read_to_string(dir.path().join("pids")).unwrap(),
            ""
        );
    }

    #[tokio::test]
    async fn medium_blobs_above_inline_threshold_pack_together() {
        use arrow::array::AsArray;
        use std::collections::HashSet;

        let dir = tempfile::tempdir().unwrap();
        let store = fg_store::Store::open(
            dir.path().join("store").to_str().unwrap(),
            None,
            fg_store::BlockCache::open(&dir.path().join("cache"), 64 << 20).unwrap(),
        )
        .await
        .unwrap();
        let blobs = fg_store::Blobs::new(Arc::new(store), None);

        // 4 distinct 300 KiB files: > INLINE_BLOB (256 KiB) and <= PACK_BLOB_MAX (4 MiB).
        let files: Vec<PathBuf> = (0u8..4)
            .map(|i| {
                let p = dir.path().join(format!("blob_{i}.flac"));
                let mut buf = vec![i.wrapping_add(1); 300 * 1024];
                buf[0] = i;
                std::fs::write(&p, &buf).unwrap();
                p
            })
            .collect();
        let refs: Vec<&Path> = files.iter().map(PathBuf::as_path).collect();
        let batches: Mutex<Vec<RecordBatch>> = Mutex::default();
        let add = |b: RecordBatch| {
            batches.lock().push(b);
            Ok(())
        };

        let keys = put_blobs_with(&blobs, &refs, &add).await.unwrap();
        assert_eq!(keys.len(), 4);
        let recorded = batches.lock();
        assert_eq!(recorded.len(), 1, "all 4 medium blobs should land in 1 pack");
        let b = &recorded[0];
        assert_eq!(b.num_rows(), 4);
        let packs: HashSet<&str> = b
            .column_by_name("pack")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(packs.len(), 1, "expected 1 shared pack object, got {packs:?}");
    }

    #[tokio::test]
    async fn streaming_pack_splits_across_small_pack_boundary_and_dedups() {
        use arrow::array::AsArray;
        use std::collections::HashSet;

        let dir = tempfile::tempdir().unwrap();
        let store = fg_store::Store::open(
            dir.path().join("store").to_str().unwrap(),
            None,
            fg_store::BlockCache::open(&dir.path().join("cache"), 128 << 20).unwrap(),
        )
        .await
        .unwrap();
        let blobs = fg_store::Blobs::new(Arc::new(store), None);

        // 10 distinct 4 MiB files (= 40 MiB > SMALL_PACK 32 MiB) + 1 duplicate of file 0.
        let mut files: Vec<PathBuf> = (0u8..10)
            .map(|i| {
                let p = dir.path().join(format!("clip_{i}.flac"));
                let mut buf = vec![i.wrapping_add(1); 4 * 1024 * 1024];
                buf[0] = i;
                std::fs::write(&p, &buf).unwrap();
                p
            })
            .collect();
        files.push(files[0].clone());
        let refs: Vec<&Path> = files.iter().map(PathBuf::as_path).collect();
        let batches: Mutex<Vec<RecordBatch>> = Mutex::default();
        let add = |b: RecordBatch| {
            batches.lock().push(b);
            Ok(())
        };

        let keys = put_blobs_with(&blobs, &refs, &add).await.unwrap();
        assert_eq!(keys.len(), 11);
        assert_eq!(keys[0], keys[10], "duplicate file should return identical key");

        let recorded = batches.lock();
        assert_eq!(recorded.len(), 2, "40 MiB should stream into 2 packs (32 MiB + 8 MiB)");
        let total_rows: usize = recorded.iter().map(|b| b.num_rows()).sum();
        assert!(
            total_rows == 10 || total_rows == 11,
            "expected 10 unique rows (or 11 if duplicate raced in another group), got {total_rows}"
        );
        let packs: HashSet<String> = recorded
            .iter()
            .flat_map(|b| {
                b.column_by_name("pack")
                    .unwrap()
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(packs.len(), 2, "expected 2 distinct pack objects, got {packs:?}");
    }

    #[tokio::test]
    async fn validate_put_blob_paths_accepts_temp_files_and_rejects_system_paths() {
        let dir = tempfile::tempdir().unwrap();
        let f1 = dir.path().join("a.opus");
        let f2 = dir.path().join("b.opus");
        std::fs::write(&f1, b"hello").unwrap();
        std::fs::write(&f2, b"world").unwrap();
        let ok = validate_put_blob_paths(
            vec![f1.clone(), f2.clone()],
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(ok.len(), 2);
        let err = validate_put_blob_paths(
            vec![PathBuf::from("/proc/self/cmdline")],
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::PermissionDenied(_)));
        let id_file = dir.path().join("identity.json");
        std::fs::write(&id_file, b"{}").unwrap();
        let err2 = validate_put_blob_paths(
            vec![id_file],
            dir.path().to_path_buf(),
            dir.path().to_path_buf(),
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(err2, Error::PermissionDenied(_)));
    }
}
