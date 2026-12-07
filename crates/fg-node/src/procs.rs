//! Worker process table (core-model §5): plain OS processes with pidfds, pooling, and scaling.

use crate::budget::Watched;
use crate::env::Launch;
pub(crate) use crate::slots::{Slots, Start};
pub(crate) use crate::tmpdir::CallStream;
use crate::tmpdir::{WorkerOut, capture};
use fg_link::{Carrier, Link, Listener};
use fg_model::wire::WorkerState;
use fg_model::{Error, Result};
use std::collections::BTreeSet;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::io::unix::AsyncFd;
use tokio::sync::Semaphore;

const GRACE: Duration = Duration::from_secs(2);
const EXIT_WAIT: Duration = Duration::from_millis(500);

#[derive(Default)]
pub(crate) enum Use {
    #[default]
    Taken,
    Slot(Option<(Weak<Semaphore>, usize)>, Instant),
    Stopped,
}

impl Use {
    pub(crate) fn idle(&self) -> Option<Instant> {
        let Use::Slot(room, since) = self else { return None };
        let free = |r: &(Weak<Semaphore>, usize)| r.0.upgrade().is_none_or(|s| s.available_permits() == r.1);
        room.as_ref().is_none_or(free).then_some(*since)
    }
}

#[derive(Clone, Debug)]
pub struct Launcher {
    pub lang: String,
    pub argv: Vec<String>,
}

impl Launcher {
    pub fn python(interpreter: &str) -> Launcher {
        let argv = [interpreter, "-m", "fieldgraph.worker"].map(str::to_owned).to_vec();
        Launcher { lang: "python".into(), argv }
    }
}

pub struct Worker {
    child: Child,
    exited: AsyncFd<OwnedFd>,
    pub(crate) link: Arc<Link>,
    pub(crate) tag: Arc<Tag>,
}

pub(crate) struct Tag {
    pub(crate) name: String,
    pub(crate) lang: String,
    pub(crate) serving: Mutex<Launch>,
    pub(crate) pid: u32,
    pub(crate) limit: AtomicU64,
    pub(crate) rss: AtomicU64,
    pub(crate) oom: AtomicBool,
    pub(crate) draining: AtomicBool,
    pub(crate) using: Mutex<Use>,
    killed: AtomicBool,
    foreign: AtomicBool,
    exit: OwnedFd,
    pub(crate) out: Arc<WorkerOut>,
    reaped: Mutex<bool>,
}

impl Tag {
    pub(crate) fn enter(&self, room: Option<(&Arc<Semaphore>, u32)>) -> bool {
        let mut using = self.using.lock().unwrap();
        let up = !matches!(*using, Use::Stopped);
        if up {
            *using = Use::Slot(room.map(|(s, n)| (Arc::downgrade(s), n as usize)), Instant::now());
        }
        up
    }

    pub(crate) fn stop_idle(&self) {
        let mut using = self.using.lock().unwrap();
        if using.idle().is_some() && (*using = Use::Stopped, self.kill_mark()).1 {
            self.signal(libc::SIGKILL);
        }
    }

    pub(crate) fn signal(&self, sig: i32) -> bool {
        let reaped = self.reaped.lock().unwrap();
        let (fd, null) = (self.exit.as_raw_fd(), std::ptr::null::<()>());
        if !*reaped && unsafe { libc::syscall(libc::SYS_pidfd_send_signal, fd, sig, null, 0) } == 0 {
            unsafe { libc::kill(-(self.pid as i32), sig) };
        }
        !*reaped
    }

    fn reap(&self, child: &mut Child) -> bool {
        let mut reaped = self.reaped.lock().unwrap();
        *reaped |= !matches!(child.try_wait(), Ok(None));
        *reaped
    }

    pub(crate) fn tail(&self) -> String {
        let tail = Vec::from(self.out.tail.lock().unwrap().clone()).join("\n");
        if tail.is_empty() { tail } else { format!("; its stderr ended:\n{tail}") }
    }

    fn watch(&self) -> Option<AsyncFd<OwnedFd>> {
        self.exit.try_clone().ok().and_then(|fd| unsafe { AsyncFd::register(fd) }.ok())
    }

    pub(crate) async fn exited(&self) {
        match self.watch() {
            Some(fd) => drop(fd.readable().await),
            None => std::future::pending().await,
        }
    }

    pub(crate) async fn killed_elsewhere(&self) -> bool {
        if let Some(fd) = self.watch().filter(|_| !self.foreign.load(Relaxed)) {
            drop(tokio::time::timeout(EXIT_WAIT, fd.readable()).await);
            self.settle();
        }
        self.foreign.load(Relaxed)
    }

    fn settle(&self) -> bool {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let (id, fl) = (self.exit.as_raw_fd() as libc::id_t, libc::WEXITED | libc::WNOWAIT | libc::WNOHANG);
        if unsafe { libc::waitid(libc::P_PIDFD, id, &mut info, fl) != 0 || info.si_pid() == 0 } {
            return false;
        }
        let sigkill = info.si_code == libc::CLD_KILLED && unsafe { info.si_status() } == libc::SIGKILL;
        self.foreign.fetch_or(sigkill && !self.killed.load(Relaxed), Relaxed);
        true
    }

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
    pub(crate) cap: usize,
    kept: std::sync::OnceLock<String>,
    pub(crate) shared: Arc<Shared>,
}

#[derive(Default)]
pub(crate) struct Shared {
    pub(crate) tags: Mutex<Vec<Weak<Tag>>>,
    pub(crate) sessions: Mutex<BTreeSet<u32>>,
    pub(crate) watched: Mutex<Watched>,
    pub(crate) scales: Mutex<std::collections::HashMap<String, usize>>,
    pub(crate) started: tokio::sync::Notify,
    pub(crate) starting: AtomicUsize,
}

impl Procs {
    pub fn new(launchers: Vec<Launcher>, idle: Duration) -> Result<Procs> {
        if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1) } != 0 {
            return Err(Error::Failed(format!("subreaper: {}", std::io::Error::last_os_error())));
        }
        let dir = tempfile::Builder::new()
            .prefix("fgw")
            .tempdir_in(fg_link::socket_dir()?)
            .map_err(|e| Error::Failed(format!("worker sockets: {e}")))?;
        let (spawned, pool, shared) = <(AtomicU64, _, Arc<Shared>)>::default();
        tokio::spawn(crate::budget::watch(Arc::downgrade(&shared)));
        Ok(Procs { launchers, idle, dir, spawned, pool, cap: usize::MAX, kept: Default::default(), shared })
    }

    pub(crate) fn capped(mut self, n: usize) -> Procs {
        (self.cap = n.max(1), self).1
    }

    pub(crate) fn tags(&self) -> Vec<Arc<Tag>> {
        let mut tags = self.shared.tags.lock().unwrap();
        tags.retain(|t| t.strong_count() > 0);
        let up = |t: &Arc<Tag>| !matches!(*t.using.lock().unwrap(), Use::Stopped);
        tags.iter().filter_map(Weak::upgrade).filter(up).collect()
    }

    pub(crate) fn workers(&self) -> Vec<WorkerState> {
        let idle: BTreeSet<u32> = self.pool.lock().unwrap().iter().map(|(_, w)| w.pid()).collect();
        self.tags()
            .into_iter()
            .map(|t| {
                let status = if t.draining.load(Relaxed) {
                    "draining"
                } else if idle.contains(&t.pid) {
                    "idle"
                } else {
                    "running"
                };
                let ops = t.serving.lock().unwrap().op.iter().cloned().collect();
                WorkerState { name: t.name.clone(), process: t.pid, alive: true, status: status.into(), ops }
            })
            .collect()
    }

    pub(crate) async fn scale(&self, name: &str, count: usize) {
        self.shared.scales.lock().unwrap().insert(name.to_owned(), count);
        let tags: Vec<Arc<Tag>> = self.tags().into_iter().filter(|t| t.name == name).collect();
        let excess: BTreeSet<u32> = tags.iter().skip(count).map(|t| t.pid).collect();
        tags.iter().filter(|t| excess.contains(&t.pid)).for_each(|t| t.draining.store(true, Relaxed));
        self.stop(|_, w| excess.contains(&w.pid())).await;
    }

    pub(crate) fn keep(&self, name: &str) {
        drop(self.kept.set(name.into()));
    }

    async fn stop(&self, which: impl Fn(&Instant, &Worker) -> bool) {
        let gone: Vec<Worker> = {
            let mut pool = self.pool.lock().unwrap();
            let (gone, kept) = std::mem::take(&mut *pool).into_iter().partition(|(at, w)| which(at, w));
            *pool = kept;
            gone.into_iter().map(|(_, w)| w).collect()
        };
        futures::future::join_all(gone.into_iter().map(Worker::kill)).await;
    }

    pub(crate) fn interpreter(&self, lang: &str) -> String {
        self.launchers
            .iter()
            .find(|l| l.lang == lang)
            .and_then(|l| l.argv.first().cloned())
            .unwrap_or_default()
    }

    pub async fn take(&self, lang: &str) -> Result<Worker> {
        self.take_in(lang, &Launch::default()).await
    }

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
        let in_flight = self.shared.starting.fetch_add(1, Relaxed) + 1;
        struct Starting<'a>(&'a AtomicUsize);
        impl Drop for Starting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        let _guard = Starting(&self.shared.starting);
        let all = crate::budget::nodes();
        let mut nodes: Vec<&Procs> = all.iter().map(|n| &**n).filter(|n| !std::ptr::eq(*n, self)).collect();
        nodes.push(self);
        tend(&nodes, self.cap.saturating_sub(in_flight)).await;
        self.spawn(lang, launch).await
    }

    pub fn give(&self, w: Worker) {
        let stopped = matches!(std::mem::take(&mut *w.tag.using.lock().unwrap()), Use::Stopped);
        match stopped || w.tag.draining.load(Relaxed) || self.tags().len() > self.cap {
            true => drop(tokio::spawn(w.kill())),
            false => self.pool.lock().unwrap().push((Instant::now(), w)),
        }
    }

    pub async fn reap(&self) {
        let idle = |w: &Worker| crate::gpu::idle_timeout(self.idle, w.tag.serving.lock().unwrap().gpu);
        self.stop(|at, w| at.elapsed() >= idle(w) && self.kept.get() != Some(&w.tag.name)).await;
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
        let _ =
            child.stdout.take().map(|o| tokio::spawn(capture(o.into(), "stdout", who.clone(), tail.clone())));
        let err = child.stderr.take().map(|e| tokio::spawn(capture(e.into(), "stderr", who, tail.clone())));
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, child.id(), 0) };
        let fd = (fd >= 0)
            .then(|| unsafe { OwnedFd::from_raw_fd(fd as i32) })
            .ok_or_else(|| failed(&std::io::Error::last_os_error()))?;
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
        let (rss, oom, draining, using, killed, foreign, reaped) = Default::default();
        let (exit, serving) =
            (exited.get_ref().try_clone().map_err(|e| failed(&e))?, Mutex::new(launch.clone()));
        let tag = Arc::new(Tag {
            name,
            lang,
            serving,
            pid,
            limit,
            rss,
            oom,
            draining,
            using,
            killed,
            foreign,
            exit,
            out,
            reaped,
        });
        self.shared.tags.lock().unwrap().push(Arc::downgrade(&tag));
        self.shared.started.notify_one();
        Ok(Worker { child, exited, link: Arc::new(link?), tag })
    }
}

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

impl Drop for Worker {
    fn drop(&mut self) {
        let ours = self.tag.kill_mark();
        if !self.tag.reap(&mut self.child) && ours {
            self.tag.signal(libc::SIGKILL);
            let tag = self.tag.clone();
            std::thread::spawn(move || {
                let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                let (fd, flags) = (tag.exit.as_raw_fd() as libc::id_t, libc::WEXITED | libc::WNOWAIT);
                unsafe { libc::waitid(libc::P_PIDFD, fd, &mut info, flags) };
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
