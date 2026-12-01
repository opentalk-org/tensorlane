//! The node's budget (core-model §5, workers.md "Resource sizing requirements"): cgroup v1/v2
//! limits read once, `profile=` sizing, the 80% throttle on new concurrency, and the process-tree
//! RSS reading the memory monitor enforces `memory=` with.
//!
//! Limits take the tightest ancestor: every cgroup from the node's own up to the root caps it. A
//! machine without a writable cgroup subtree still starts (one INFO line); `memory=` is then
//! enforced by the monitor, which kills a worker's session over its limit, and the call reports
//! `Error::Oom` like a kernel OOM kill.

use crate::procs::{Procs, Shared, Tag};
use crate::upload::Window;
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, Weak};
use tokio::sync::watch;

const GB: u64 = 1 << 30;
/// The memory monitor reads worker RSS this often.
const TICK: std::time::Duration = std::time::Duration::from_millis(250);
/// The orphans of killed workers are reaped every this many ticks.
const REAP_EVERY: u64 = 4;
/// Pressure above this share of a target throttles new concurrency.
const THROTTLE: f64 = 0.8;
/// The variables a worker's thread pools read; set to its CPUs.
const THREAD_VARS: [&str; 5] = [
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "RAYON_NUM_THREADS",
];

/// What this node may use.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) struct Limits {
    /// Effective CPUs: the cgroup quota, else the host's threads.
    pub cpus: f64,
    pub memory: u64,
    pub gpus: u32,
    /// The node can create child cgroups for its workers.
    pub writable: bool,
}

impl Limits {
    /// Reads the cgroup limits under `root` ("/" outside tests), capped by the host's `threads` and
    /// `memory`. The second value is the INFO line to log when no cgroup subtree is writable.
    pub(crate) fn read(root: &Path, threads: usize, memory: u64) -> (Limits, Option<String>) {
        let membership = std::fs::read_to_string(root.join("proc/self/cgroup")).unwrap_or_default();
        let base = root.join("sys/fs/cgroup");
        let (mut cpus, mut mem, mut writable) = (threads as f64, memory, false);
        for line in membership.lines() {
            let mut parts = line.splitn(3, ':');
            let (Some(_), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next()) else {
                continue;
            };
            let path = path.trim_start_matches('/');
            let v2 = controllers.is_empty();
            let has = |c: &str| v2 || controllers.split(',').any(|x| x == c);
            if has("cpu") {
                let dir = if v2 { base.clone() } else { base.join(controllers) };
                cpus = ancestors(&dir, path).filter_map(|d| quota(&d, v2)).fold(cpus, f64::min);
            }
            if has("memory") {
                let (dir, file) = match v2 {
                    true => (base.clone(), "memory.max"),
                    false => (base.join("memory"), "memory.limit_in_bytes"),
                };
                let limits = ancestors(&dir, path).filter_map(|d| number(&d.join(file)));
                mem = limits.fold(mem, u64::min);
            }
            writable |= v2 && access(&base.join(path).join("cgroup.subtree_control"));
        }
        let info = (!writable).then(|| {
            "INFO no writable cgroup: memory= is enforced by watching worker process trees".to_owned()
        });
        (Limits { cpus, memory: mem, gpus: 0, writable }, info)
    }

    /// This machine's limits.
    pub(crate) fn host(gpus: u32) -> (Limits, Option<String>) {
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let total = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"));
        let total = total.and_then(|t| t.trim().trim_end_matches("kB").trim().parse::<u64>().ok());
        let (limits, info) = Limits::read(Path::new("/"), threads, total.unwrap_or(0) * 1024);
        (Limits { gpus, ..limits }, info)
    }
}

/// `dir/path`, then each parent up to `dir`.
fn ancestors(dir: &Path, path: &str) -> impl Iterator<Item = PathBuf> {
    let mut at = Some(dir.join(path));
    let dir = dir.to_owned();
    std::iter::from_fn(move || {
        let here = at.take()?;
        at = (here != dir).then(|| here.parent().map(Path::to_owned)).flatten();
        Some(here)
    })
}

/// CPUs of a quota: v2 `cpu.max` ("<quota> <period>" or "max ..."), v1 `cfs_quota_us/period_us`.
fn quota(dir: &Path, v2: bool) -> Option<f64> {
    let (q, p) = match v2 {
        true => {
            let text = std::fs::read_to_string(dir.join("cpu.max")).ok()?;
            let mut it = text.split_whitespace();
            (it.next()?.parse::<f64>().ok()?, it.next()?.parse::<f64>().ok()?)
        }
        false => {
            let q = std::fs::read_to_string(dir.join("cpu.cfs_quota_us")).ok()?.trim().parse::<f64>().ok()?;
            (q, number(&dir.join("cpu.cfs_period_us"))? as f64)
        }
    };
    (q > 0.0 && p > 0.0).then_some(q / p)
}

/// A limit file's number; "max" and v1's near-`i64::MAX` "unlimited" are none.
fn number(file: &Path) -> Option<u64> {
    let n = std::fs::read_to_string(file).ok()?.trim().parse::<u64>().ok()?;
    (n < 1 << 62).then_some(n)
}

fn access(file: &Path) -> bool {
    let Ok(c) = std::ffi::CString::new(file.as_os_str().as_encoded_bytes()) else { return false };
    unsafe { libc::access(c.as_ptr(), libc::W_OK) == 0 }
}

/// A `profile=` (`Exec.profile`): how an op's implicit worker is sized. Never keyed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Profile {
    Io,
    Cpu,
    Gpu,
}

impl FromStr for Profile {
    type Err = Error;
    fn from_str(s: &str) -> Result<Profile> {
        match s.trim_start_matches("auto-") {
            "io" => Ok(Profile::Io),
            "cpu" => Ok(Profile::Cpu),
            "gpu" => Ok(Profile::Gpu),
            other => Err(Error::Invalid(format!("profile {other:?}: expected \"io\", \"cpu\" or \"gpu\""))),
        }
    }
}

/// An implicit worker's size on this node.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Sizing {
    pub processes: u32,
    /// Per process.
    pub memory: u64,
    pub cpus: f64,
    /// Thread-pool variables.
    pub env: Vec<(String, String)>,
}

/// Sizes a `profile` worker on a node with `limits`, where the job's other workers left `left`
/// bytes of memory.
pub(crate) fn size(profile: Profile, limits: &Limits, left: u64) -> Result<Sizing> {
    let cpus = limits.cpus.max(1.0);
    let (processes, cap) = match profile {
        Profile::Io => (((2.0 * cpus) as u32).min(128), 2 * GB),
        Profile::Cpu => (cpus as u32, 4 * GB),
        Profile::Gpu if limits.gpus == 0 => {
            return Err(Error::Invalid("profile \"gpu\" on a node with no GPU".into()));
        }
        Profile::Gpu => (limits.gpus, left),
    };
    let processes = processes.max(1);
    let memory = cap.min(left / processes as u64);
    let per = limits.cpus / processes as f64;
    let threads = (per.floor() as u64).max(1).to_string();
    let env = THREAD_VARS.iter().map(|v| (v.to_string(), threads.clone())).collect();
    Ok(Sizing { processes, memory, cpus: per, env })
}

/// The readings the throttle compares with their targets.
#[derive(Clone, Copy, PartialEq, Debug, Default)]
pub(crate) struct Pressure {
    pub rss: u64,
    pub budget: u64,
    pub disk_used: u64,
    pub disk_total: u64,
    pub queued: u64,
    pub queue_target: u64,
}

impl Pressure {
    /// Why new concurrency must wait, if it must.
    fn why(&self) -> Option<String> {
        let over = |used: u64, target: u64| target > 0 && used as f64 > THROTTLE * target as f64;
        let (rss, disk) = (over(self.rss, self.budget), over(self.disk_used, self.disk_total));
        let queue = over(self.queued, self.queue_target);
        match () {
            _ if rss => Some(format!("memory: {} of {} bytes in use", self.rss, self.budget)),
            _ if disk => Some(format!("temporary disk: {} of {} bytes", self.disk_used, self.disk_total)),
            _ if queue => {
                Some(format!("ingest queue: {} of {} bytes unacked", self.queued, self.queue_target))
            }
            _ => None,
        }
    }
}

/// The temporary disk the throttle reads: of the space free under `root` when the node started,
/// how much is used since. The whole filesystem is not the target: a disk already 90% full when
/// the node starts would otherwise throttle it from the first call.
#[derive(Clone, Debug)]
pub(crate) struct Disk {
    root: PathBuf,
    free: u64,
}

impl Disk {
    pub(crate) fn open(root: &Path) -> Result<Disk> {
        Ok(Disk { root: root.to_owned(), free: free(root)? })
    }

    /// (used, target) in bytes.
    pub(crate) fn reading(&self) -> (u64, u64) {
        (self.free.saturating_sub(free(&self.root).unwrap_or(self.free)), self.free)
    }
}

/// The bytes an unprivileged process may still write under `root`.
fn free(root: &Path) -> Result<u64> {
    let c = std::ffi::CString::new(root.as_os_str().as_encoded_bytes())
        .map_err(|_| Error::Invalid(format!("{} holds a NUL", root.display())))?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        let e = std::io::Error::last_os_error();
        return Err(Error::Failed(format!("free space of {}: {e}", root.display())));
    }
    Ok(st.f_bavail as u64 * st.f_frsize as u64)
}

/// What the monitor reads: the node's memory budget (0: none), the gate its readings feed, the
/// temporary disk and the upload window (the ingest queue: bytes of files not yet acked).
#[derive(Clone, Default)]
pub(crate) struct Watched {
    pub(crate) budget: u64,
    pub(crate) gate: Gate,
    pub(crate) disk: Option<Disk>,
    pub(crate) window: Option<Window>,
}

/// Admits new concurrency while the node is under its targets; calls already running continue.
#[derive(Clone)]
pub(crate) struct Gate(Arc<watch::Sender<Option<String>>>);

impl Default for Gate {
    fn default() -> Gate {
        Gate(Arc::new(watch::channel(None).0))
    }
}

impl Gate {
    pub(crate) fn set(&self, p: &Pressure) {
        self.0.send_if_modified(|why| std::mem::replace(why, p.why()) != *why);
    }

    /// Waits until a new call may start.
    pub(crate) async fn admit(&self) {
        drop(self.0.subscribe().wait_for(Option::is_none).await);
    }
}

/// The memory monitor and orphan reaper of one process table; ends with it.
pub(crate) async fn watch(shared: Weak<Shared>) {
    let mut every = tokio::time::interval(TICK);
    for n in 0u64.. {
        every.tick().await;
        let Some(shared) = shared.upgrade() else { return };
        if n % REAP_EVERY == 0 && !shared.sessions.lock().unwrap().is_empty() {
            reap_orphans(&shared.sessions);
        }
        let tags: Vec<Arc<Tag>> = shared.tags.lock().unwrap().iter().filter_map(Weak::upgrade).collect();
        let pids: Vec<u32> = tags.iter().map(|t| t.pid).collect();
        let rss = if pids.is_empty() { BTreeMap::new() } else { session_rss(&pids) };
        let limits = tags.iter().map(|t| (t.pid, t.limit.load(Relaxed))).collect();
        let Watched { budget, gate, disk, window } = shared.watched.lock().unwrap().clone();
        let (disk_used, disk_total) = disk.as_ref().map_or((0, 0), Disk::reading);
        let (queued, queue_target) =
            window.as_ref().map_or((0, 0), |w| ((w.depth() * 1e6) as u64, 1_000_000));
        gate.set(&Pressure { rss: rss.values().sum(), budget, disk_used, disk_total, queued, queue_target });
        for pid in victims(&rss, &limits, budget) {
            for t in tags.iter().filter(|t| t.pid == pid) {
                t.oom.store(true, Relaxed);
                t.signal(libc::SIGKILL);
            }
        }
    }
}

/// The sessions to kill: each over its own limit (0: none), then the largest of the rest while
/// they hold more than `budget` (0: none).
/// The nodes of this process: they share the machine, so one worker cap.
static NODES: Mutex<Vec<Weak<Procs>>> = Mutex::new(vec![]);

/// Tends `procs` every second while it lives: its workers idle past `idle` exit though no lease
/// ends, and so do the oldest idle workers of any node of this process past `cap` (`tend`).
pub(crate) fn tend_every(procs: &Arc<Procs>, cap: usize) {
    let weak = Arc::downgrade(procs);
    NODES.lock().unwrap().retain(|n| n.strong_count() > 0);
    NODES.lock().unwrap().push(weak.clone());
    tokio::spawn(async move {
        let mut every = tokio::time::interval(TICK * REAP_EVERY as u32);
        while let (_, Some(procs)) = (every.tick().await, weak.upgrade()) {
            procs.reap().await;
            let nodes: Vec<Arc<Procs>> = NODES.lock().unwrap().iter().filter_map(Weak::upgrade).collect();
            crate::procs::tend(&nodes, cap).await;
        }
    });
}

pub(crate) fn victims(rss: &BTreeMap<u32, u64>, limits: &BTreeMap<u32, u64>, budget: u64) -> Vec<u32> {
    let over = |pid: &u32, used: &u64| limits.get(pid).is_some_and(|l| *l > 0 && used > l);
    let mut kill: Vec<u32> = rss.iter().filter(|(p, u)| over(p, u)).map(|(p, _)| *p).collect();
    let mut rest: Vec<(u64, u32)> =
        rss.iter().filter(|(p, _)| !kill.contains(p)).map(|(p, u)| (*u, *p)).collect();
    rest.sort();
    let mut total: u64 = rest.iter().map(|r| r.0).sum();
    while budget > 0 && total > budget {
        let Some((used, pid)) = rest.pop() else { break };
        (total, _) = (total - used, kill.push(pid));
    }
    kill
}

/// Reaps the zombies the node inherited as subreaper from the sessions of its workers: the orphans
/// of killed workers. Workers themselves (session leaders) are reaped by `Worker::kill`, and other
/// children of this process are never touched. A session with no process left is forgotten.
fn reap_orphans(sessions: &Mutex<BTreeSet<u32>>) {
    let me = std::process::id().to_string();
    let mut live = BTreeSet::new();
    let mut sessions = sessions.lock().unwrap();
    for (pid, session, stat) in procs().filter(|p| sessions.contains(&p.1)) {
        live.insert(session);
        let mut fields = stat.split(' ');
        if (fields.next(), fields.next()) == (Some("Z"), Some(me.as_str())) && pid != session {
            unsafe { libc::waitpid(pid as i32, std::ptr::null_mut(), libc::WNOHANG) };
        }
    }
    sessions.retain(|s| live.contains(s));
}

/// Runs in the child between fork and exec, so it only makes async-signal-safe calls.
pub(crate) fn isolate() -> std::io::Result<()> {
    let err = std::io::Error::last_os_error;
    unsafe {
        if libc::setsid() < 0 || libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
            return Err(err());
        }
        let fd = libc::open(c"/proc/self/oom_score_adj".as_ptr(), libc::O_WRONLY);
        if fd < 0 || libc::write(fd, b"1000".as_ptr().cast(), 4) != 4 {
            return Err(err());
        }
        libc::close(fd);
    }
    Ok(())
}

/// The resident bytes of each of `sessions` (a worker leads its own), summed over its processes.
pub(crate) fn session_rss(sessions: &[u32]) -> BTreeMap<u32, u64> {
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64;
    let mut rss = BTreeMap::new();
    for (_, session, stat) in procs() {
        if sessions.contains(&session) {
            // Fields after the command: rss is the 22nd.
            let pages = stat.split(' ').nth(21).and_then(|p| p.parse::<u64>().ok()).unwrap_or(0);
            *rss.entry(session).or_default() += pages * page;
        }
    }
    rss
}

/// Every process: its pid, its session and the `/proc/<pid>/stat` fields after its command name
/// (state, ppid, process group, session, ...).
pub(crate) fn procs() -> impl Iterator<Item = (u32, u32, String)> {
    let entries = std::fs::read_dir("/proc").into_iter().flatten().flatten();
    entries.filter_map(|e| {
        let pid = e.file_name().to_str()?.parse::<u32>().ok()?;
        let stat = std::fs::read_to_string(e.path().join("stat")).ok()?;
        let fields = stat.rsplit_once(") ")?.1.to_owned();
        Some((pid, fields.split(' ').nth(3)?.parse().ok()?, fields))
    })
}

#[cfg(test)]
#[path = "tests/budget.rs"]
mod tests;
