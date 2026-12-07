//! Node server (contracts §2.2, §2.5): coordinator `node`/`notice`/`lease/*` streams and peer data server.

use crate::budget::{Disk, Gate, Limits, Watched};
use crate::env::{EnvSpec, Envs, Held, Launch};
use crate::tmpdir::{Tmp, with_lease_logs};
use crate::{Launcher, Node};
use fg_link::{Link, Listener, Stream};
use fg_logic::ir::OpSpec;
use fg_model::Result;
use fg_model::config::{Backoff, Config};
use fg_model::ids::GenId;
use fg_model::wire::{
    Beat, Carried, Ended, Env, Hello, LeaseLoad, Msg, NodeLoad, Notice, Outcome, Subscribe,
};
use fg_store::objstore::Store;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

const QUEUE: usize = 64;

pub struct NodeConfig {
    pub store: Store,
    pub launchers: Vec<Launcher>,
    pub id: String,
    pub labels: Vec<String>,
    pub memory: Option<u64>,
    pub dir: PathBuf,
    pub guard: crate::env::Guard,
    pub backoff: Backoff,
    pub runtime: Config,
}

impl NodeConfig {
    pub fn new(store: Store, launchers: Vec<Launcher>, dir: PathBuf, runtime: Config) -> NodeConfig {
        let (id, labels, memory, guard, backoff) =
            (hostname(), vec![], None, Default::default(), Backoff::default());
        NodeConfig { store, launchers, id, labels, memory, dir, guard, backoff, runtime }
    }
}

pub(crate) struct Host {
    pub(crate) id: String,
    labels: Vec<String>,
    pub(crate) guard: crate::env::Guard,
    pub(crate) limits: Limits,
    pub(crate) budget: u64,
    pub(crate) tmp: Arc<Tmp>,
    pub(crate) gate: Gate,
    pub(crate) actors: crate::serve::Actors,
    pub(crate) disk: Disk,
    pub(crate) data: Mutex<String>,
    pub(crate) gens: Mutex<BTreeMap<GenId, Option<crate::serve::LiveTx>>>,
    pub(crate) started: watch::Sender<()>,
    pub(crate) envs: Arc<Envs>,
    pub(crate) stop: watch::Sender<bool>,
}

impl Host {
    pub(crate) fn new(config: &NodeConfig) -> Result<Host> {
        let (limits, info) = Limits::host(crate::gpu::count());
        if let Some(info) = info {
            eprintln!("{info}");
        }
        let budget = config.memory.unwrap_or(limits.memory).min(limits.memory.max(1));
        let tmp = Arc::new(Tmp::open(config.dir.join("tmp").join(&config.id))?);
        let disk = Disk::open(tmp.root())?;
        let (id, labels, guard) = (config.id.clone(), config.labels.clone(), config.guard.clone());
        let (gate, actors, data, gens) = Default::default();
        let (started, envs, stop) =
            (watch::Sender::new(()), Arc::new(Envs::new(&config.dir)), watch::channel(false).0);
        Ok(Host {
            id,
            labels,
            guard,
            limits,
            budget,
            tmp,
            gate,
            actors,
            disk,
            data,
            gens,
            started,
            envs,
            stop,
        })
    }

    pub(crate) async fn launch(
        &self,
        store: &Store,
        env: &Env,
        op: &OpSpec,
        client: &str,
    ) -> Result<(Launch, Vec<Held>)> {
        self.guard.admit(&op.name, &op.op_key)?;
        let def = crate::env::select(&env.workers, &op.name)?;
        let mut held: Vec<Held> = vec![];
        let mut bundle_path: Option<PathBuf> = None;
        if let Some(hash) = &env.bundle {
            let bytes = env.bundle_bytes.as_ref().map(|(Carried::Read(b) | Carried::Put(b))| b);
            let bundle = self.envs.bundle(store, hash, env.bundle_at, bytes).await?;
            held.push(self.envs.hold(bundle.clone()));
            prewarm_envs(self.envs.clone(), Some(bundle.clone()), &env.workers, client);
            bundle_path = Some(bundle);
        } else {
            prewarm_envs(self.envs.clone(), None, &env.workers, client);
        }
        let python = match EnvSpec::parse(def.and_then(|d| d.env.as_deref()))? {
            EnvSpec::Client => None,
            EnvSpec::Dir(dir) => {
                let resolved = if !dir.join("uv.lock").is_file()
                    && let Some(tar) = bundle_path.as_deref()
                {
                    self.envs.bundle_env(tar, &dir).await?
                } else {
                    dir
                };
                Some(self.envs.python(&EnvSpec::Dir(resolved), client).await?)
            }
        };
        let env_dir = python.as_ref().and_then(|p| Some(p.parent()?.parent()?.to_owned()));
        held.extend(env_dir.map(|d| self.envs.hold(d)));
        let (name, hidden) = (def.map(|d| d.name.clone()), self.guard.hidden());
        let mut launch = Launch { python, name, hidden, op: Some(op.name.clone()), ..Launch::default() };
        if let Some(packs) = store.local_packs() {
            launch.vars.push(("FG_PACK_DIR".into(), packs.display().to_string()));
        }
        if let Some(bundle) = bundle_path {
            launch.bundle = Some(bundle.display().to_string());
        }
        match (def, &op.exec.profile) {
            (Some(d), profile) => {
                let gpu = d.gpu > 0.0
                    || d.vram.is_some()
                    || (d.name.starts_with("auto_") && self.limits.gpus > 0)
                    || profile.as_deref().is_some_and(|p| {
                        p.parse::<crate::budget::Profile>().ok() == Some(crate::budget::Profile::Gpu)
                    });
                if let Some(vram) = &d.vram {
                    let vbytes = crate::env::bytes(vram)?;
                    launch.vars.push(("FG_VRAM_BYTES".into(), vbytes.to_string()));
                }
                let mem = if d.memory.is_empty() { 0 } else { crate::env::bytes(&d.memory)? };
                (launch.memory, launch.gpu) = (mem, gpu);
            }
            (None, profile) => {
                let parsed = crate::budget::default_profile(profile.as_deref(), self.limits.gpus)?;
                let sized = crate::budget::size(parsed, &self.limits, self.budget)?;
                (launch.memory, launch.gpu, launch.name) =
                    (0, parsed == crate::budget::Profile::Gpu, Some(op.name.clone()));
                launch.vars.extend(sized.env);
            }
        }
        Ok((launch, held))
    }

    fn hello(&self) -> Hello {
        Hello {
            node: self.id.clone(),
            host: hostname(),
            version: env!("CARGO_PKG_VERSION").into(),
            labels: self.labels.clone(),
            cpu: self.limits.cpus,
            gpu: self.limits.gpus as f64,
            memory: self.limits.memory,
            budget: self.budget,
            data: self.data.lock().unwrap().clone(),
            runtime: "process".into(),
        }
    }
}

impl Node {
    pub async fn serve(self: Arc<Self>, coordinator: Link) -> Result<()> {
        let host = self.host.clone();
        *self.procs.shared.watched.lock().unwrap() = Watched {
            budget: host.budget,
            gate: host.gate.clone(),
            disk: Some(host.disk.clone()),
            window: Some(self.window.clone()),
        };
        let link = Arc::new(coordinator);
        let node = link.open("node").await?;
        node.send(Msg::Hello(host.hello())).await?;
        let notices = broadcast::channel(QUEUE).0;
        let notice = link.open("notice").await?;
        notice.send(Msg::Subscribe(Subscribe { from_round: 0, tables: vec![], jobs: vec![] })).await?;
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(control(self.clone(), host.clone(), node));
        tasks.spawn(forward(notice, notices.clone(), self.store.clone()));
        let (mut leases, mut stop) = (tokio::task::JoinSet::new(), host.stop.subscribe());
        loop {
            let draining = *stop.borrow_and_update();
            if draining && leases.is_empty() {
                break;
            }
            tokio::select! {
                stream = link.accept(), if !draining => match stream {
                    Some(s) if s.name().starts_with("lease/") => {
                        leases.spawn(lease(self.clone(), host.clone(), link.clone(), s, notices.subscribe()));
                    }
                    Some(_) => {}
                    None => break,
                },
                Some(_) = leases.join_next() => {}
                _ = stop.changed() => {}
            }
        }
        tasks.abort_all();
        Ok(())
    }

    pub fn serve_data(self: Arc<Self>, peers: Listener) -> impl Future<Output = Result<()>> + use<> {
        *self.host.data.lock().unwrap() = peers.addr();
        let host = self.host.clone();
        crate::serve::serve(self, host, peers)
    }
}

async fn control(node: Arc<Node>, host: Arc<Host>, stream: Stream) {
    let stream = Arc::new(stream);
    let mut beats = tokio::task::JoinSet::new();
    while let Ok(Some(msg)) = stream.recv().await {
        match msg {
            Msg::Welcome(w) => {
                let every = Duration::from_millis(w.beat_ms.max(1));
                beats.abort_all();
                beats.spawn(beat(node.clone(), host.clone(), stream.clone(), every));
            }
            Msg::Drain(_) => _ = host.stop.send_replace(true),
            Msg::Scale(s) => scale(&node, &host, &s.worker, s.count).await,
            Msg::Gc => {
                let host = host.clone();
                let gone = tokio::task::spawn_blocking(move || gc(&host)).await.unwrap_or_default();
                let gone = serde_json::to_string(&gone).unwrap_or_default();
                drop(stream.send(Msg::Reply(fg_model::rpc::Reply::Json(gone))).await);
            }
            _ => {}
        }
    }
}

async fn beat(node: Arc<Node>, host: Arc<Host>, stream: Arc<Stream>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            () = node.procs.shared.started.notified() => {}
        }
        let workers = node.procs.workers();
        let pids: Vec<u32> = workers.iter().map(|w| w.process).collect();
        let used: u64 = crate::budget::session_rss(&pids).values().sum();
        let load = NodeLoad { cpu: 0.0, gpu: 0.0, memory: used, budget_used: used };
        let gens = host.gens.lock().unwrap().keys().copied().collect::<Vec<_>>();
        let leases =
            gens.into_iter().map(|generation| LeaseLoad { generation, rows: 0, queued: 0 }).collect();
        if stream.send(Msg::Beat(Beat { load, leases, workers })).await.is_err() {
            return;
        }
    }
}

async fn forward(stream: Stream, to: broadcast::Sender<Notice>, store: Store) {
    while let Ok(Some(msg)) = stream.recv().await {
        if let Msg::Notice(mut n) = msg {
            let held = fg_store::tables::hold_manifests(&store, &std::mem::take(&mut n.manifests)).await;
            n.lance.iter().for_each(|&(t, v)| store.release_manifests(t, v));
            drop((held, to.send(n)));
        }
    }
}

async fn lease(
    node: Arc<Node>,
    host: Arc<Host>,
    link: Arc<Link>,
    stream: Stream,
    notices: broadcast::Receiver<Notice>,
) {
    let Ok(Some(Msg::Lease(lease))) = stream.recv().await else { return };
    let _pins = node.store.pin_manifests(&lease.lance);
    drop(fg_store::tables::hold_manifests(&node.store, &lease.state.manifests).await);
    let generation = lease.generation;
    let (input, events) = mpsc::channel(QUEUE);
    let live = (!lease.inputs.is_empty() || crate::ranks::dealt(&lease)).then_some(input);
    host.gens.lock().unwrap().insert(generation, live.clone());
    host.started.send_replace(());
    let (out, mut computed) = mpsc::channel(QUEUE);
    tokio::spawn(async move { while computed.recv().await.is_some() {} });
    let ((control, orders), (replies, answers)) = (mpsc::channel(QUEUE), mpsc::channel(QUEUE));
    let run = with_lease_logs(node.run_replying(*lease, events, (orders, Some(replies)), &link, out));
    let outcome = tokio::select! {
        done = run => match done {
            Ok(last) => Some((last, Outcome::Done)),
            Err(e) => Some((vec![], Outcome::Failed(e.failure()))),
        },
        () = listen(&stream, (generation, live), notices, (control, answers)) => None,
    };
    host.gens.lock().unwrap().remove(&generation);
    host.actors.close(generation);
    if let Some((last, outcome)) = outcome {
        drop(stream.send(Msg::Ended(Ended { generation, last, outcome })).await);
    }
}

async fn listen(
    stream: &Stream,
    (generation, live): (GenId, Option<crate::serve::LiveTx>),
    notices: broadcast::Receiver<Notice>,
    (control, mut answers): (mpsc::Sender<Msg>, mpsc::Receiver<Msg>),
) {
    let mut notices = Some(notices);
    loop {
        let next = async {
            match notices.as_mut() {
                Some(n) => n.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            msg = stream.recv() => match msg {
                Ok(Some(Msg::Fence(f))) if f.generation == generation => return,
                Ok(Some(Msg::Fence(f))) => crate::serve::tell(&live, (f.generation, None), Msg::Fence(f)).await,
                Ok(Some(m @ (Msg::Followers(_) | Msg::Steal(_)))) => drop(control.send(m).await),
                Ok(Some(Msg::Push(p))) => crate::serve::tell(&live, (p.writer, Some(p.table)), Msg::Push(p)).await,
                Ok(Some(Msg::Ended(e))) => crate::serve::tell(&live, (e.generation, None), Msg::Ended(e)).await,
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return,
            },
            Some(answer) = answers.recv() => drop(stream.send(answer).await),
            notice = next => match notice {
                Ok(n) => drop(control.try_send(Msg::Notice(n))),
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => notices = None,
            },
        }
    }
}

async fn scale(node: &Node, host: &Host, worker: &str, count: u32) {
    node.procs.scale(worker, count as usize).await;
    let hand = host.labels.iter().any(|l| l.strip_prefix("worker:") == Some(worker));
    (count == 0 && hand).then(|| host.stop.send_replace(true));
}

pub(crate) fn gc(host: &Host) -> Vec<PathBuf> {
    let swept = host.tmp.sweep();
    let mut gone = host.envs.gc();
    gone.extend((swept > 0).then(|| host.tmp.root().to_owned()));
    gone
}

pub(crate) fn prewarm_envs(
    envs: Arc<Envs>,
    bundle: Option<PathBuf>,
    workers: &[fg_model::rpc::WorkerDef],
    client: &str,
) {
    let client = client.to_owned();
    let spawn = |envs: &Arc<Envs>, dir: PathBuf, client: &str| {
        let (envs, client) = (envs.clone(), client.to_owned());
        tokio::spawn(async move {
            let _ = envs.python(&EnvSpec::Dir(dir), &client).await;
        });
    };
    for dir in workers
        .iter()
        .filter_map(|w| w.env.as_deref().map(PathBuf::from))
        .filter(|d| d.join("uv.lock").is_file())
    {
        spawn(&envs, dir, &client);
    }
    if let Some(tar) = bundle {
        tokio::spawn(async move {
            let _hold = envs.hold(tar.clone());
            let Ok(root) = envs.bundle_env(&tar, std::path::Path::new("_fg_envs")).await else { return };
            for dir in std::fs::read_dir(&root)
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| e.path())
                .filter(|d| d.join("uv.lock").is_file())
            {
                spawn(&envs, dir, &client);
            }
        });
    }
}

fn hostname() -> String {
    let kernel = || std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
    match std::env::var("FG_HOST").unwrap_or_else(|_| kernel()).trim() {
        "" => "localhost".into(),
        name => name.into(),
    }
}

pub fn check() -> Vec<String> {
    let mut missing = crate::env::check();
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, std::process::id(), 0) };
    match pidfd >= 0 {
        true => drop(unsafe { libc::close(pidfd as i32) }),
        false => missing.push("pidfd_open: needs Linux 5.3 or later".into()),
    }
    if !std::path::Path::new("/proc/self/stat").exists() {
        missing.push("/proc: not mounted; workers cannot be watched".into());
    }
    missing
}
