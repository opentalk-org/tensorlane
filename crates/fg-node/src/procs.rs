//! The process table (core-model §5): worker slots as plain OS processes, launched by language tag.
//!
//! A launcher row maps a language tag to the argv that starts a worker; Python is one row. Each
//! spawn binds a fresh unix socket (memfd carrier) and passes its path in `fg_link::WORKER_ENV`;
//! the worker dials it and serves calls on the streams the node opens. Workers lead their own
//! session (`setsid`), die with the spawning thread (`PDEATHSIG`), are the first OOM victims
//! (`oom_score_adj=1000`), and the node is their subreaper: every second it reaps the orphans of
//! its workers' sessions. Idle workers are reused across leases and exit after `idle`. A stage's
//! `Slots` and their call streams are in `tmpdir`.

use crate::budget::Watched;
use crate::env::Launch;
pub(crate) use crate::slots::{Slots, Start, Use};
pub(crate) use crate::tmpdir::CallStream;
use crate::tmpdir::{WorkerOut, capture};
use fg_link::{Carrier, Link, Listener};
use fg_model::wire::WorkerState;
use fg_model::{Error, Result};
use std::collections::BTreeSet;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::io::unix::AsyncFd;
/// Time a stopped worker gets between SIGTERM and SIGKILL.
const GRACE: Duration = Duration::from_secs(2);
/// How long a lost call waits for its worker's exit status (the stream closes as it exits).
const EXIT_WAIT: Duration = Duration::from_millis(500);

/// One row of the launcher table.
#[derive(Clone, Debug)]
pub struct Launcher {
    pub lang: String,
    pub argv: Vec<String>,
}

impl Launcher {
    /// The Python row: `interpreter` from the worker's uv environment.
    pub fn python(interpreter: &str) -> Launcher {
        let argv = [interpreter, "-m", "fieldgraph.worker"].map(str::to_owned).to_vec();
        Launcher { lang: "python".into(), argv }
    }
}

/// A running worker process and its link; its pidfd turns readable when it exits.
pub struct Worker {
    child: Child,
    exited: AsyncFd<OwnedFd>,
    pub(crate) link: Arc<Link>,
    pub(crate) tag: Arc<Tag>,
}

/// What the node tracks of a live worker, shared by its `Worker`, `Procs` and the memory monitor.
pub(crate) struct Tag {
    /// The worker definition's name, else the language tag.
    pub(crate) name: String,
    pub(crate) lang: String,
    /// What it serves now: its op (`fg.workers.ops`) and job bundle; an idle process goes to any
    /// op and job of the same launch. Each call names its bundle (`Slots`).
    pub(crate) serving: Mutex<Launch>,
    pub(crate) pid: u32,
    /// `memory=` in bytes; 0 for none.
    pub(crate) limit: AtomicU64,
    /// The memory monitor killed it.
    pub(crate) oom: AtomicBool,
    /// It takes no new call and exits after its open ones (live scaling).
    pub(crate) draining: AtomicBool,
    pub(crate) using: Mutex<Use>,
    /// The node signalled it (stop, drop, drain); any other SIGKILL is an OOM kill.
    killed: AtomicBool,
    /// It died of a SIGKILL the node did not send.
    foreign: AtomicBool,
    /// A pidfd of the process, for its exit status.
    exit: OwnedFd,
    /// Its last stderr lines, and where its output lines go.
    pub(crate) out: Arc<WorkerOut>,
    /// The process was reaped: its pid (and group id) may belong to another process now. Signals
    /// and the reap hold this lock, so no signal goes out after the reap.
    reaped: Mutex<bool>,
}

impl Tag {
    /// Sends `sig` to the worker (through its pidfd) and its process group, unless it was reaped;
    /// whether it was sent. The group only while the pidfd still reaches the worker: once something
    /// else reaped it, its pid may name a new worker, which must never get the signal.
    pub(crate) fn signal(&self, sig: i32) -> bool {
        let reaped = self.reaped.lock().unwrap();
        let (fd, null) = (self.exit.as_raw_fd(), std::ptr::null::<()>());
        if !*reaped && unsafe { libc::syscall(libc::SYS_pidfd_send_signal, fd, sig, null, 0) } == 0 {
            unsafe { libc::kill(-(self.pid as i32), sig) };
        }
        !*reaped
    }

    /// Reaps the worker once it exited; true when it was.
    fn reap(&self, child: &mut Child) -> bool {
        let mut reaped = self.reaped.lock().unwrap();
        *reaped |= !matches!(child.try_wait(), Ok(None));
        *reaped
    }

    /// The worker's last stderr lines, for an error message.
    pub(crate) fn tail(&self) -> String {
        let tail = Vec::from(self.out.tail.lock().unwrap().clone()).join("\n");
        if tail.is_empty() { tail } else { format!("; its stderr ended:\n{tail}") }
    }

    /// Completes once the process exited (its pidfd turns readable), reaped or not.
    pub(crate) async fn exited(&self) {
        match self.exit.try_clone().ok().and_then(|fd| unsafe { AsyncFd::register(fd) }.ok()) {
            Some(fd) => drop(fd.readable().await),
            None => std::future::pending().await,
        }
    }

    /// The worker died of a SIGKILL the node did not send: the kernel's or the cgroup's OOM killer.
    /// Waits a moment for the exit, since a call stream closes as its process exits.
    pub(crate) async fn killed_elsewhere(&self) -> bool {
        let fd = self.exit.try_clone().ok().and_then(|fd| unsafe { AsyncFd::register(fd) }.ok());
        if let Some(fd) = fd.filter(|_| !self.foreign.load(Relaxed)) {
            drop(tokio::time::timeout(EXIT_WAIT, fd.readable()).await);
            self.settle();
        }
        self.foreign.load(Relaxed)
    }

    /// Reads the exit status without reaping, once the process exited, and records a foreign
    /// SIGKILL; false while it runs (or once reaped).
    fn settle(&self) -> bool {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let (id, flags) =
            (self.exit.as_raw_fd() as libc::id_t, libc::WEXITED | libc::WNOWAIT | libc::WNOHANG);
        if unsafe { libc::waitid(libc::P_PIDFD, id, &mut info, flags) } != 0 || unsafe { info.si_pid() } == 0
        {
            return false;
        }
        let sigkill = info.si_code == libc::CLD_KILLED && unsafe { info.si_status() } == libc::SIGKILL;
        self.foreign.fetch_or(sigkill && !self.killed.load(Relaxed), Relaxed);
        true
    }

    /// Before the node signals it: false when it already died, and then how is recorded.
    pub(crate) fn kill_mark(&self) -> bool {
        !self.settle() && !self.killed.swap(true, Relaxed)
    }
}

pub struct Procs {
    launchers: Vec<Launcher>,
    idle: Duration,
    dir: tempfile::TempDir,
    spawned: AtomicU64,
    pool: Mutex<Vec<(Instant, Worker)>>,
    /// Live workers past which idle ones exit (`capped`).
    cap: usize,
    /// The worker name whose idle processes the reaper spares (`Node::keep_worker`).
    kept: std::sync::OnceLock<String>,
    pub(crate) shared: Arc<Shared>,
}

/// What the memory monitor and the orphan reaper watch.
#[derive(Default)]
pub(crate) struct Shared {
    pub(crate) tags: Mutex<Vec<Weak<Tag>>>,
    /// The sessions of spawned workers (each worker leads its own) that may still hold a process.
    pub(crate) sessions: Mutex<BTreeSet<u32>>,
    pub(crate) watched: Mutex<Watched>,
    /// Live scaling targets by worker name (`fg worker scale`): slots grow to them.
    pub(crate) scales: Mutex<std::collections::HashMap<String, usize>>,
    /// A worker started: the node beats at once, so `fg.workers` lists it (`host::beat`).
    pub(crate) started: tokio::sync::Notify,
}

impl Procs {
    /// Makes this process the subreaper of the workers it spawns, and reaps their orphans every
    /// `REAP`; it needs a tokio runtime.
    pub fn new(launchers: Vec<Launcher>, idle: Duration) -> Result<Procs> {
        if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1) } != 0 {
            return Err(Error::Failed(format!("subreaper: {}", std::io::Error::last_os_error())));
        }
        let dir = tempfile::Builder::new().prefix("fgw").tempdir_in(fg_link::socket_dir()?);
        let dir = dir.map_err(|e| Error::Failed(format!("worker sockets: {e}")))?;
        let (spawned, pool, shared) = <(AtomicU64, _, Arc<Shared>)>::default();
        tokio::spawn(crate::budget::watch(Arc::downgrade(&shared)));
        Ok(Procs { launchers, idle, dir, spawned, pool, cap: usize::MAX, kept: Default::default(), shared })
    }

    /// At most `n` live workers: a new one first stops the oldest idle ones, and one given back
    /// while the node is past `n` exits. Workers in use are never stopped.
    pub(crate) fn capped(mut self, n: usize) -> Procs {
        self.cap = n.max(1);
        self
    }

    /// The live workers, newest last; those the cap stopped (`tend`) are gone.
    pub(crate) fn tags(&self) -> Vec<Arc<Tag>> {
        let mut tags = self.shared.tags.lock().unwrap();
        tags.retain(|t| t.strong_count() > 0);
        let up = |t: &Arc<Tag>| !matches!(*t.using.lock().unwrap(), Use::Stopped);
        tags.iter().filter_map(Weak::upgrade).filter(up).collect()
    }

    /// The workers for a `Beat`.
    pub(crate) fn workers(&self) -> Vec<WorkerState> {
        let idle: BTreeSet<u32> = self.pool.lock().unwrap().iter().map(|(_, w)| w.pid()).collect();
        let state = |t: &Tag| match () {
            _ if t.draining.load(Relaxed) => "draining",
            _ if idle.contains(&t.pid) => "idle",
            _ => "running",
        };
        let tags = self.tags().into_iter();
        tags.map(|t| WorkerState {
            name: t.name.clone(),
            process: t.pid,
            alive: true,
            status: state(&t).into(),
            ops: t.serving.lock().unwrap().op.iter().cloned().collect(),
        })
        .collect()
    }

    /// Live scaling: the slots of `name` grow to `count` on their next call, and the newest
    /// workers beyond it take no new call and exit after their open ones; idle ones exit now.
    pub(crate) async fn scale(&self, name: &str, count: usize) {
        self.shared.scales.lock().unwrap().insert(name.to_owned(), count);
        let tags: Vec<Arc<Tag>> = self.tags().into_iter().filter(|t| t.name == name).collect();
        let excess: BTreeSet<u32> = tags.iter().skip(count).map(|t| t.pid).collect();
        tags.iter().filter(|t| excess.contains(&t.pid)).for_each(|t| t.draining.store(true, Relaxed));
        self.stop(|_, w| excess.contains(&w.pid())).await;
    }

    /// Spares idle workers named `name` from the reaper.
    pub(crate) fn keep(&self, name: &str) {
        drop(self.kept.set(name.into()));
    }

    /// Stops the pooled workers `which` picks.
    async fn stop(&self, which: impl Fn(&Instant, &Worker) -> bool) {
        let gone: Vec<Worker> = {
            let mut pool = self.pool.lock().unwrap();
            let (gone, kept) = std::mem::take(&mut *pool).into_iter().partition(|(at, w)| which(at, w));
            *pool = kept;
            gone.into_iter().map(|(_, w)| w).collect()
        };
        futures::future::join_all(gone.into_iter().map(Worker::kill)).await;
    }

    /// The interpreter `lang`'s launcher row starts.
    pub(crate) fn interpreter(&self, lang: &str) -> String {
        let row = self.launchers.iter().find(|l| l.lang == lang);
        row.and_then(|l| l.argv.first().cloned()).unwrap_or_default()
    }

    /// An idle worker of `lang`, or a new one.
    pub async fn take(&self, lang: &str) -> Result<Worker> {
        self.take_in(lang, &Launch::default()).await
    }

    /// An idle worker of `lang` started as `launch` says (env, variables, `memory=`), or a new one.
    pub(crate) async fn take_in(&self, lang: &str, launch: &Launch) -> Result<Worker> {
        let reused = {
            let mut pool = self.pool.lock().unwrap();
            let bare = |l: &Launch| Launch { op: None, bundle: None, ..l.clone() };
            let same =
                |w: &Worker| w.tag.lang == lang && bare(&w.tag.serving.lock().unwrap()) == bare(launch);
            pool.iter().position(|(_, w)| same(w)).map(|i| pool.swap_remove(i).1)
        };
        if let Some(w) = reused {
            w.tag.serving.lock().unwrap().clone_from(launch);
            return Ok(w);
        }
        let all = crate::budget::nodes(); // the process's nodes share its cap (`budget::tend_every`)
        let mut nodes: Vec<&Procs> = all.iter().map(|n| &**n).filter(|n| !std::ptr::eq(*n, self)).collect();
        nodes.push(self);
        tend(&nodes, self.cap - 1).await;
        self.spawn(lang, launch).await
    }

    /// Returns a healthy worker to the pool; one the cap stopped in its slot exits.
    pub fn give(&self, w: Worker) {
        let stopped = matches!(std::mem::take(&mut *w.tag.using.lock().unwrap()), Use::Stopped);
        match stopped || w.tag.draining.load(Relaxed) || self.tags().len() > self.cap {
            true => drop(tokio::spawn(w.kill())),
            false => self.pool.lock().unwrap().push((Instant::now(), w)),
        }
    }

    /// Stops the workers idle for `idle` or longer.
    pub async fn reap(&self) {
        self.stop(|at, w| at.elapsed() >= self.idle && self.kept.get() != Some(&w.tag.name)).await;
    }

    async fn spawn(&self, lang: &str, launch: &Launch) -> Result<Worker> {
        let launcher = self.launchers.iter().find(|l| l.lang == lang);
        let launcher = launcher.ok_or_else(|| Error::Invalid(format!("no worker launcher for {lang:?}")))?;
        let socket = self.dir.path().join(format!("w{}.sock", self.spawned.fetch_add(1, Relaxed)));
        let listener = Listener::bind(&socket, Carrier::Memfd).await?;
        let mut cmd = Command::new(launch.python.as_deref().unwrap_or(launcher.argv[0].as_ref()));
        for k in &launch.hidden {
            cmd.env_remove(k);
        }
        cmd.args(&launcher.argv[1..]).envs(launch.vars.iter().cloned()).env(fg_link::WORKER_ENV, &socket);
        cmd.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        unsafe { cmd.pre_exec(crate::budget::isolate) };
        let failed = |e: &dyn std::fmt::Display| Error::Failed(format!("worker {lang}: {e}"));
        let mut child = cmd.spawn().map_err(|e| failed(&e))?;
        let (name, tail) =
            (launch.name.clone().unwrap_or_else(|| lang.to_owned()), Arc::<WorkerOut>::default());
        let who = (name.clone(), child.id());
        let stdout = child.stdout.take().map(|o| capture(o.into(), "stdout", who.clone(), tail.clone()));
        let err = child.stderr.take().map(|e| capture(e.into(), "stderr", who, tail.clone()));
        let (_, err) = (stdout.map(tokio::spawn), err.map(tokio::spawn));
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, child.id(), 0) };
        let fd = (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd as i32) });
        let fd = fd.ok_or_else(|| failed(&std::io::Error::last_os_error()))?;
        self.shared.sessions.lock().unwrap().insert(child.id());
        let exited = unsafe { AsyncFd::register(fd) }.map_err(|e| failed(&e))?;
        let link = tokio::select! {
            link = listener.accept() => link,
            _ = exited.readable() => {
                drop(tokio::time::timeout(EXIT_WAIT, async { if let Some(e) = err { drop(e.await) } }).await);
                let tail = Vec::from(tail.tail.lock().unwrap().clone()).join("\n");
                let status = child.try_wait().ok().flatten().map_or("exited".into(), |s| s.to_string());
                Err(failed(&format!("{status} before dialing; its stderr ended:\n{tail}")))
            }
        };
        drop(std::fs::remove_file(&socket));
        let (pid, lang, limit, out) = (child.id(), lang.to_owned(), launch.memory.into(), tail);
        let (oom, draining, using, killed, foreign, reaped) = Default::default();
        let exit = exited.get_ref().try_clone().map_err(|e| failed(&e))?;
        let serving = Mutex::new(launch.clone());
        let tag =
            Tag { name, lang, serving, pid, limit, oom, draining, using, killed, foreign, exit, out, reaped };
        let tag = Arc::new(tag);
        self.shared.tags.lock().unwrap().push(Arc::downgrade(&tag));
        self.shared.started.notify_one();
        Ok(Worker { child, exited, link: Arc::new(link?), tag })
    }
}

/// Stops the oldest idle workers of `nodes` (pooled, or in a slot with no call) past `cap` live ones.
pub(crate) async fn tend(nodes: &[&Procs], cap: usize) {
    let tags: Vec<Arc<Tag>> = nodes.iter().flat_map(|n| n.tags()).collect();
    let idle = |n: &&Procs| n.pool.lock().unwrap().iter().map(|(at, w)| (*at, w.pid())).collect::<Vec<_>>();
    let slotted = tags.iter().filter_map(|t| Some((t.using.lock().unwrap().idle()?, t.pid)));
    let mut idle: Vec<(Instant, u32)> = nodes.iter().flat_map(idle).chain(slotted).collect();
    idle.sort();
    let gone: BTreeSet<u32> = idle.into_iter().take(tags.len().saturating_sub(cap)).map(|w| w.1).collect();
    tags.iter().filter(|t| gone.contains(&t.pid)).for_each(|t| t.stop_idle());
    futures::future::join_all(nodes.iter().map(|n| n.stop(|_, w| gone.contains(&w.pid())))).await;
}

impl Worker {
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn link(&self) -> &Link {
        &self.link
    }

    /// SIGTERM to the worker's process group, then SIGKILL after the grace time; reaps it.
    pub async fn kill(mut self) {
        if self.tag.kill_mark() {
            self.tag.signal(libc::SIGTERM);
        }
        if tokio::time::timeout(GRACE, self.exited.readable()).await.is_err() {
            self.tag.signal(libc::SIGKILL);
            drop(self.exited.readable().await);
        }
        self.tag.reap(&mut self.child);
    }
}

/// A worker dropped without `kill`, as when a fence drops its run, dies at once and is reaped.
impl Drop for Worker {
    fn drop(&mut self) {
        let ours = self.tag.kill_mark(); // false once it exited or the node already killed it
        if !self.tag.reap(&mut self.child) && ours {
            self.tag.signal(libc::SIGKILL);
            let tag = self.tag.clone();
            std::thread::spawn(move || {
                let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                let (fd, flags) = (tag.exit.as_raw_fd() as libc::id_t, libc::WEXITED | libc::WNOWAIT);
                unsafe { libc::waitid(libc::P_PIDFD, fd, &mut info, flags) }; // exited, not reaped
                let mut reaped = tag.reaped.lock().unwrap();
                unsafe { libc::waitpid(tag.pid as i32, std::ptr::null_mut(), libc::WNOHANG) };
                *reaped = true;
            });
        }
    }
}

#[cfg(test)]
#[path = "tests/procs.rs"]
mod tests;
