//! Node resource budget (core-model §5): cgroup limits, `profile=` sizing, pressure gate, RSS monitor.

use crate::procs::{Procs, Shared, Tag};
use crate::upload::Window;
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex, Weak, atomic::Ordering::Relaxed};
use tokio::sync::watch;

const GB: u64 = 1 << 30;
const TICK: std::time::Duration = std::time::Duration::from_millis(250);
const REAP_EVERY: u64 = 4;
const THROTTLE: f64 = 0.8;
const THREAD_VARS: [&str; 5] = [
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "RAYON_NUM_THREADS",
];

#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) struct Limits {
    pub cpus: f64,
    pub memory: u64,
    pub gpus: u32,
    pub writable: bool,
}

impl Limits {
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
                mem = ancestors(&dir, path).filter_map(|d| number(&d.join(file))).fold(mem, u64::min);
            }
            writable |= v2 && access(&base.join(path).join("cgroup.subtree_control"));
        }
        let info = (!writable).then(|| {
            "INFO no writable cgroup: ram= is enforced by watching worker process trees".to_owned()
        });
        (Limits { cpus, memory: mem, gpus: 0, writable }, info)
    }

    pub(crate) fn host(gpus: u32) -> (Limits, Option<String>) {
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let total = meminfo
            .lines()
            .find_map(|l| l.strip_prefix("MemTotal:"))
            .and_then(|t| t.trim().trim_end_matches("kB").trim().parse::<u64>().ok());
        let (limits, info) = Limits::read(Path::new("/"), threads, total.unwrap_or(0) * 1024);
        (Limits { gpus, ..limits }, info)
    }
}

fn ancestors(dir: &Path, path: &str) -> impl Iterator<Item = PathBuf> {
    let (mut at, dir) = (Some(dir.join(path)), dir.to_owned());
    std::iter::from_fn(move || {
        let here = at.take()?;
        at = (here != dir).then(|| here.parent().map(Path::to_owned)).flatten();
        Some(here)
    })
}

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

fn number(file: &Path) -> Option<u64> {
    let n = std::fs::read_to_string(file).ok()?.trim().parse::<u64>().ok()?;
    (n < 1 << 62).then_some(n)
}

fn access(file: &Path) -> bool {
    let Ok(c) = std::ffi::CString::new(file.as_os_str().as_encoded_bytes()) else { return false };
    unsafe { libc::access(c.as_ptr(), libc::W_OK) == 0 }
}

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

#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Sizing {
    pub processes: u32,
    pub memory: u64,
    pub cpus: f64,
    pub env: Vec<(String, String)>,
}

pub(crate) fn default_profile(explicit: Option<&str>, gpus: u32) -> Result<Profile> {
    match explicit {
        Some(p) => p.parse(),
        None if gpus > 0 => Ok(Profile::Gpu),
        None => Ok(Profile::Cpu),
    }
}

pub(crate) fn rss_cap(budget: u64, observed_rss: u64) -> usize {
    if budget == 0 || observed_rss == 0 {
        return usize::MAX;
    }
    ((((budget as f64) * THROTTLE) as u64) / observed_rss).max(1) as usize
}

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
    let (memory, per) = (cap.min(left / processes as u64), limits.cpus / processes as f64);
    let threads = (per.floor() as u64).max(1).to_string();
    let env = THREAD_VARS.iter().map(|v| (v.to_string(), threads.clone())).collect();
    Ok(Sizing { processes, memory, cpus: per, env })
}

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
    fn why(&self) -> Option<String> {
        let over = |used: u64, target: u64| target > 0 && used as f64 > THROTTLE * target as f64;
        match () {
            _ if over(self.rss, self.budget) => {
                Some(format!("memory: {} of {} bytes in use", self.rss, self.budget))
            }
            _ if over(self.disk_used, self.disk_total) => {
                Some(format!("temporary disk: {} of {} bytes", self.disk_used, self.disk_total))
            }
            _ if over(self.queued, self.queue_target) => {
                Some(format!("ingest queue: {} of {} bytes unacked", self.queued, self.queue_target))
            }
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Disk {
    root: PathBuf,
    free: u64,
}

impl Disk {
    pub(crate) fn open(root: &Path) -> Result<Disk> {
        Ok(Disk { root: root.to_owned(), free: free(root)? })
    }

    pub(crate) fn reading(&self) -> (u64, u64) {
        (self.free.saturating_sub(free(&self.root).unwrap_or(self.free)), self.free)
    }
}

fn free(root: &Path) -> Result<u64> {
    let c = std::ffi::CString::new(root.as_os_str().as_encoded_bytes())
        .map_err(|_| Error::Invalid(format!("{} holds a NUL", root.display())))?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return Err(Error::Failed(format!(
            "free space of {}: {}",
            root.display(),
            std::io::Error::last_os_error()
        )));
    }
    Ok(st.f_bavail as u64 * st.f_frsize as u64)
}

#[derive(Clone, Default)]
pub(crate) struct Watched {
    pub(crate) budget: u64,
    pub(crate) gate: Gate,
    pub(crate) disk: Option<Disk>,
    pub(crate) window: Option<Window>,
}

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

    pub(crate) async fn admit(&self) {
        drop(self.0.subscribe().wait_for(Option::is_none).await);
    }
}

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
        tags.iter().for_each(|t| t.rss.store(rss.get(&t.pid).copied().unwrap_or(0), Relaxed));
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

static NODES: Mutex<Vec<Weak<Procs>>> = Mutex::new(vec![]);

pub(crate) fn tend_every(procs: &Arc<Procs>, cap: usize) {
    let weak = Arc::downgrade(procs);
    NODES.lock().unwrap().retain(|n| n.strong_count() > 0);
    NODES.lock().unwrap().push(weak.clone());
    tokio::spawn(async move {
        let mut every = tokio::time::interval(TICK * REAP_EVERY as u32);
        while let (_, Some(procs)) = (every.tick().await, weak.upgrade()) {
            procs.reap().await;
            let nodes = nodes();
            crate::procs::tend(&nodes.iter().map(|n| &**n).collect::<Vec<_>>(), cap).await;
        }
    });
}

pub(crate) fn nodes() -> Vec<Arc<Procs>> {
    NODES.lock().unwrap().iter().filter_map(Weak::upgrade).collect()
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

fn reap_orphans(sessions: &Mutex<BTreeSet<u32>>) {
    let mut sessions = sessions.lock().unwrap();
    let (me, mut live) = (std::process::id().to_string(), BTreeSet::new());
    for (pid, session, stat) in procs(&[]).filter(|p| sessions.contains(&p.1)) {
        live.insert(session);
        let mut fields = stat.split(' ');
        if (fields.next(), fields.next()) == (Some("Z"), Some(me.as_str())) && pid != session {
            unsafe { libc::waitpid(pid as i32, std::ptr::null_mut(), libc::WNOHANG) };
        }
    }
    sessions.retain(|s| live.contains(s));
}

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

pub(crate) fn session_rss(sessions: &[u32]) -> BTreeMap<u32, u64> {
    let (page, mut rss) = (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64, BTreeMap::new());
    for (_, session, stat) in procs(sessions).filter(|p| sessions.contains(&p.1)) {
        let pages = stat.split(' ').nth(21).and_then(|p| p.parse::<u64>().ok()).unwrap_or(0);
        *rss.entry(session).or_default() += pages * page;
    }
    rss
}

pub(crate) fn procs(extra: &[u32]) -> impl Iterator<Item = (u32, u32, String)> {
    let mut stack: Vec<u32> = [std::process::id()].into_iter().chain(extra.iter().copied()).collect();
    let mut seen = BTreeSet::new();
    while let Some(pid) = stack.pop() {
        if seen.insert(pid) {
            for t in std::fs::read_dir(format!("/proc/{pid}/task")).into_iter().flatten().flatten() {
                let text = std::fs::read_to_string(t.path().join("children")).unwrap_or_default();
                stack.extend(text.split_whitespace().filter_map(|p| p.parse::<u32>().ok()));
            }
        }
    }
    seen.into_iter().filter_map(|pid| {
        let fields =
            std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?.rsplit_once(") ")?.1.to_owned();
        Some((pid, fields.split(' ').nth(3)?.parse().ok()?, fields))
    })
}

#[cfg(test)]
#[path = "tests/budget.rs"]
mod tests;
