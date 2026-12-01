//! The node server (contracts §2.2, §2.5): on the coordinator link a node opens `node` (Hello, then
//! a Beat every `beat_ms` once Welcome names it; Drain and Scale come back) and `notice`, and
//! accepts `lease/<gen>` streams. Each lease runs in the engine and publishes on
//! `publish/<gen>/<table>`; its stream ends with `Ended`. A `Fence` for the gen drops its run,
//! which kills the run's worker processes and removes their call directories. A lease failure
//! never fails the node.

use crate::budget::{Disk, Gate, Limits, Watched};
use crate::env::{EnvSpec, Envs, Held, Launch};
use crate::procs::{Slots, Start};
use crate::tmpdir::{Tmp, with_lease_logs};
use crate::{Launcher, Node};
use fg_link::{Link, Listener, Stream};
use fg_logic::ir::OpSpec;
use fg_model::Result;
use fg_model::config::{Backoff, Config};
use fg_model::ids::GenId;
use fg_model::wire::{Beat, Ended, Env, Hello, Lease, LeaseLoad, Msg, NodeLoad, Notice, Outcome, Subscribe};
use fg_store::objstore::Store;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

/// Edge events and notices queued per lease.
const QUEUE: usize = 64;

/// A node's setup.
pub struct NodeConfig {
    pub store: Store,
    pub launchers: Vec<Launcher>,
    pub id: String,
    pub labels: Vec<String>,
    /// The node's memory budget; the cgroup or host memory when `None`.
    pub memory: Option<u64>,
    /// Envs, bundles and per-call temporary directories.
    pub dir: PathBuf,
    /// What its workers may run and see.
    pub guard: crate::env::Guard,
    pub backoff: Backoff,
    /// The commit interval and `lease_deadline`.
    pub runtime: Config,
}

impl NodeConfig {
    /// A node on this machine named after its host, under `dir`.
    pub fn new(store: Store, launchers: Vec<Launcher>, dir: PathBuf, runtime: Config) -> NodeConfig {
        let id = hostname();
        let (labels, memory, guard, backoff) = (vec![], None, Default::default(), Backoff::default());
        NodeConfig { store, launchers, id, labels, memory, dir, guard, backoff, runtime }
    }
}

/// The host side of a node: identity, budget, temporary directories and the gens it runs.
pub(crate) struct Host {
    pub(crate) id: String,
    labels: Vec<String>,
    pub(crate) guard: crate::env::Guard,
    pub(crate) limits: Limits,
    pub(crate) budget: u64,
    pub(crate) tmp: Arc<Tmp>,
    pub(crate) gate: Gate,
    pub(crate) actors: crate::serve::Actors,
    /// The temporary disk the gate reads.
    pub(crate) disk: Disk,
    /// The data endpoint peers dial, once `serve_data` listens.
    pub(crate) data: Mutex<String>,
    /// Running gens and the sender of their live edge events and writer gen (for `edge/`).
    pub(crate) gens: Mutex<BTreeMap<GenId, Option<crate::serve::LiveTx>>>,
    pub(crate) envs: Arc<Envs>,
    /// Set by `Drain`: take no new lease, and end `serve` once the running ones ended.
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
        Ok(Host {
            id: config.id.clone(),
            labels: config.labels.clone(),
            guard: config.guard.clone(),
            limits,
            budget,
            tmp,
            gate: Gate::default(),
            actors: Default::default(),
            disk,
            data: Mutex::default(),
            gens: Mutex::default(),
            envs: Arc::new(Envs::new(&config.dir)),
            stop: watch::channel(false).0,
        })
    }

    /// How `op`'s workers start under a lease's `env`: its worker definition's env (built once
    /// per machine) and `memory=`, else for a `profile=` op the sized pools. `client` is the
    /// launcher's interpreter. The job's bundle, read once from `store`, is `FG_BUNDLE`.
    pub(crate) async fn launch(
        &self,
        store: &Store,
        env: &Env,
        op: &OpSpec,
        client: &str,
    ) -> Result<(Launch, Vec<Held>)> {
        self.guard.admit(&op.name, &op.op_key)?;
        let def = crate::env::select(&env.workers, &op.name)?;
        let python = match EnvSpec::parse(def.and_then(|d| d.env.as_deref()))? {
            EnvSpec::Client => None,
            spec => Some(self.envs.python(&spec, client).await?),
        };
        let mut held: Vec<Held> = python
            .as_ref()
            .and_then(|p| Some(self.envs.hold(p.parent()?.parent()?.to_owned())))
            .into_iter()
            .collect();
        let (name, hidden) = (def.map(|d| d.name.clone()), self.guard.hidden());
        let mut launch = Launch { python, name, hidden, ..Launch::default() };
        if let Some((hash, at)) = crate::env::placed(env)? {
            let bundle = self.envs.bundle(store, hash, at, env.bundle_bytes.as_ref()).await?;
            launch.vars.push(("FG_BUNDLE".into(), bundle.display().to_string()));
            held.push(self.envs.hold(bundle));
        }
        match (def, &op.exec.profile) {
            (Some(d), _) => launch.memory = crate::env::bytes(&d.memory)?,
            (None, Some(profile)) => {
                let sized = crate::budget::size(profile.parse()?, &self.limits, self.budget)?;
                let named = Some(op.name.clone()); // its implicit worker, named after it
                (launch.memory, launch.op, launch.name) = (sized.memory, named.clone(), named);
                launch.vars.extend(sized.env);
            }
            (None, None) => {}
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
    /// Serves the coordinator link: `node`, `lease/*`, `publish/*` and `notice`. Returns when the
    /// coordinator goes away; the node's runs stop with it.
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
        let subscribe = Subscribe { from_round: 0, tables: vec![], jobs: vec![] };
        let notice = link.open("notice").await?;
        notice.send(Msg::Subscribe(subscribe)).await?;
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
                        let (node, host, link) = (self.clone(), host.clone(), link.clone());
                        leases.spawn(lease(node, host, link, s, notices.subscribe()));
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

    /// Serves peers: `edge/`, `blob/`, `actor/` and `rpc/` SQL.
    pub fn serve_data(self: Arc<Self>, peers: Listener) -> impl Future<Output = Result<()>> + use<> {
        *self.host.data.lock().unwrap() = peers.addr(); // `Hello.data`: call this before `serve`
        let host = self.host.clone();
        crate::serve::serve(self, host, peers)
    }
}

impl Node {
    /// `n` worker slots for `op` under the lease's `env` (and rank, `drivers::ranks`): processes
    /// started as `Host::launch` says, at most `concurrency` × 4 open calls each, a `TMPDIR` per
    /// call, new calls held while the node is over its budget, and a lost worker replaced.
    pub(crate) async fn worker_slots(&self, lease: &Lease, op: &OpSpec, n: usize) -> Result<Slots<'static>> {
        let (host, client) = (self.host.clone(), self.procs.interpreter(&op.lang));
        let (mut launch, held) = host.launch(&self.store, &lease.env, op, &client).await?;
        launch.vars.extend(crate::drivers::ranks(&lease.region));
        let (procs, lang, held, name) =
            (self.procs.clone(), op.lang.clone(), Arc::new(held), launch.name.clone());
        let start: Start = Box::new(move || {
            let (procs, lang, launch, _held) = (procs.clone(), lang.clone(), launch.clone(), held.clone());
            Box::pin(async move { procs.take_in(&lang, &launch).await })
        });
        let depth = op.exec.concurrency.max(1) * 4; // the workers start while the lease reads its input
        let slots =
            Slots::starting(n.max(1), start).depth(depth).blobs(self.store.clone(), self.puts.clone());
        Ok(slots.tmp(host.tmp.clone()).gate(host.gate.clone()).scaled(self.procs.shared.clone(), name))
    }
}

/// The `node` stream: Welcome starts the beats; Drain, Scale and Gc are control commands.
async fn control(node: Arc<Node>, host: Arc<Host>, stream: Stream) {
    let stream = Arc::new(stream);
    let mut beats = tokio::task::JoinSet::new(); // its beats end with it, even when it is aborted
    while let Ok(Some(msg)) = stream.recv().await {
        match msg {
            Msg::Welcome(w) => {
                let every = Duration::from_millis(w.beat_ms.max(1));
                let (node, host, stream) = (node.clone(), host.clone(), stream.clone());
                beats.abort_all();
                beats.spawn(beat(node, host, stream, every));
            }
            Msg::Drain(_) => drain(&node, &host).await,
            Msg::Scale(s) => scale(&node, &host, &s.worker, s.count).await,
            Msg::Gc => {
                let host = host.clone();
                let gone = tokio::task::spawn_blocking(move || gc(&host)).await.unwrap_or_default();
                let gone = serde_json::to_string(&gone).unwrap_or_default(); // the paths removed
                drop(stream.send(Msg::Reply(fg_model::rpc::Reply::Json(gone))).await);
            }
            _ => {}
        }
    }
}

async fn beat(node: Arc<Node>, host: Arc<Host>, stream: Arc<Stream>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        let workers = node.procs.workers();
        let pids: Vec<u32> = workers.iter().map(|w| w.process).collect();
        let used: u64 = crate::budget::session_rss(&pids).values().sum();
        let load = NodeLoad { cpu: 0.0, gpu: 0.0, memory: used, budget_used: used };
        let gens = host.gens.lock().unwrap().keys().copied().collect::<Vec<_>>();
        let leases = gens.into_iter().map(|generation| LeaseLoad { generation, rows: 0, queued: 0 });
        let beat = Beat { load, leases: leases.collect(), workers };
        if stream.send(Msg::Beat(beat)).await.is_err() {
            return;
        }
    }
}

/// Forwards notices to every running lease, holding the manifest files they carry.
async fn forward(stream: Stream, to: broadcast::Sender<Notice>, store: fg_store::objstore::Store) {
    while let Ok(Some(msg)) = stream.recv().await {
        if let Msg::Notice(n) = msg {
            let held = fg_store::tables::hold_manifests(&store, &n.manifests).await;
            n.lance.iter().for_each(|&(t, v)| store.release_manifests(t, v)); // older ones not pinned
            drop((held, to.send(n)));
        }
    }
}

/// Runs one `lease/<gen>` stream: its lease, until it ends or is fenced.
async fn lease(
    node: Arc<Node>,
    host: Arc<Host>,
    link: Arc<Link>,
    stream: Stream,
    notices: broadcast::Receiver<Notice>,
) {
    let Ok(Some(Msg::Lease(lease))) = stream.recv().await else { return };
    let _pins = node.store.pin_manifests(&lease.lance);
    drop(fg_store::tables::hold_manifests(&node.store, &lease.state.manifests).await); // else it GETs them
    let generation = lease.generation;
    let (input, events) = mpsc::channel(QUEUE);
    let live = (!lease.inputs.is_empty()).then_some(input);
    host.gens.lock().unwrap().insert(generation, live.clone());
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

/// Passes the gen's `Followers` and `Steal` and every notice to the run, and its `Stolen` answers
/// back; returns once the gen is fenced or its lease stream is gone. A notice is dropped when the
/// run is behind: notices only ever prune work early.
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

// Control (core-model §5 "Control commands"): a drain lets running gens finish, then `serve`
// returns; a scale-down marks the newest excess processes draining; growth needs no node action
// (the coordinator grants slots and spreads leases by steal); `gc` is `fg cache gc`.

/// `Drain`: no new lease is taken; `serve` returns once every running gen ended.
async fn drain(_node: &Node, host: &Host) {
    host.stop.send_replace(true);
}

/// `Scale { worker, count }` on this node; a hand-started worker's node leaves at count 0.
async fn scale(node: &Node, host: &Host, worker: &str, count: u32) {
    node.procs.scale(worker, count as usize).await;
    let hand = host.labels.iter().any(|l| l.strip_prefix("worker:") == Some(worker));
    (count == 0 && hand).then(|| host.stop.send_replace(true));
}

/// `fg cache gc` on this node: what it removed.
pub(crate) fn gc(host: &Host) -> Vec<PathBuf> {
    let swept = host.tmp.sweep();
    let mut gone = host.envs.gc();
    gone.extend((swept > 0).then(|| host.tmp.root().to_owned()));
    gone
}

/// `FG_HOST` (several nodes on one machine), else the kernel's hostname.
fn hostname() -> String {
    let kernel = || std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
    let name = std::env::var("FG_HOST").unwrap_or_else(|_| kernel());
    match name.trim() {
        "" => "localhost".into(),
        name => name.into(),
    }
}

/// `fg node --check`: the dependencies this machine lacks, one line each.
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
