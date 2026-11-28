//! The node's memory for buffered batches (design §7): one budget that every edge, live log
//! and reorder buffer of the node runtime draws from.
//!
//! - **Floors.** A holder always keeps its next [`FLOOR_BATCHES`] batches in memory,
//!   whatever their size. Floor bytes count against the budget but are never refused, so a
//!   batch can always move.
//! - **Above the floor** a holder takes bytes while the budget has room; read batches give
//!   theirs back. A holder that gets no room spills (stored edges, live logs, reorder
//!   buffers) or waits for room (`store=False` edges).
//! - **Stored queues** (stored edges, live logs) hold at most [`STORED_WINDOW`] bytes, floors
//!   aside: a producer that runs ahead of its readers runs ahead on disk.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Notify;

/// Batches each edge keeps in memory whatever their size.
pub const FLOOR_BATCHES: usize = 4;

/// Bytes a stored queue keeps in memory (its floor aside); the rest spills to local disk.
pub const STORED_WINDOW: usize = 64 << 20;

/// Variables `fg` sets before it starts, by executing itself again with them (each one the
/// environment does not set already): the allocators and Lance read them only at start.
/// Workers do not inherit them.
/// - `LANCE_MEM_POOL_SIZE`: bytes a Lance index build sorts in memory before it spills.
///   Its upstream default, 150 MB per core, made a node's peak grow with the rows of the op cache
///   it indexes, whereas 64 MB exhausted DataFusion's non-spillable `ExternalSorterMerge` during
///   multi-hundred-thousand-row BTree tier merges. 512 MB keeps peak memory bounded while giving
///   `ExternalSorter` + `ExternalSorterMerge` ample headroom.
/// - mimalloc (release builds) returns freed pages to the system only after a delay (1 s
///   in the version `fg` builds in), and glibc (debug builds) raises its mmap threshold up
///   to 32 MB as large buffers are freed, keeping them in per-thread arenas after that. With either default, a coordinator's anonymous
///   memory peaked at 3–4x its heap peak (benches/README.md, "Allocator and memory at
///   volume").
pub const MEMORY_SETTINGS: &[(&str, &str)] = &[
    ("LANCE_MEM_POOL_SIZE", "536870912"),
    #[cfg(not(debug_assertions))]
    ("MIMALLOC_PURGE_DELAY", "0"),
    #[cfg(debug_assertions)]
    ("MALLOC_MMAP_THRESHOLD_", "131072"),
];

/// The NVIDIA GPUs of this machine, each by its memory in bytes: from `nvidia-smi`, else
/// one entry of unknown memory (0) per `/dev/nvidia<N>`.
pub fn machine_gpus() -> Vec<u64> {
    static GPUS: std::sync::OnceLock<Vec<u64>> = std::sync::OnceLock::new();
    GPUS.get_or_init(detect_gpus).clone()
}

fn detect_gpus() -> Vec<u64> {
    let smi = nvidia_smi(&["--query-gpu=memory.total", "--format=csv,noheader,nounits"]).and_then(
        |out| {
            out.lines()
                .map(|l| l.trim().parse::<u64>().ok().map(|mib| mib << 20))
                .collect::<Option<Vec<u64>>>()
        },
    );
    if let Some(gpus) = smi.filter(|g| !g.is_empty()) {
        return gpus;
    }
    let n = std::fs::read_dir("/dev")
        .map(|d| {
            d.flatten()
                .filter(|e| {
                    let n = e.file_name().to_string_lossy().into_owned();
                    n.strip_prefix("nvidia")
                        .is_some_and(|r| !r.is_empty() && r.chars().all(|c| c.is_ascii_digit()))
                })
                .count()
        })
        .unwrap_or(0);
    vec![0; n]
}

/// What `nvidia-smi args` prints, within 10 s: on a GPU in a bad state it can hang, and the
/// node then counts `/dev/nvidia<N>` instead.
fn nvidia_smi(args: &[&str]) -> Option<String> {
    let mut child = std::process::Command::new("nvidia-smi")
        .args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match child.try_wait().ok()? {
            Some(status) if status.success() => break,
            Some(_) => return None,
            None if std::time::Instant::now() > until => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            None => std::thread::sleep(std::time::Duration::from_millis(20)),
        }
    }
    let mut out = String::new();
    std::io::Read::read_to_string(&mut child.stdout.take()?, &mut out).ok()?;
    Some(out)
}

/// The CPUs available to this process: `std::thread::available_parallelism()` clamped by any
/// cgroup v2 (`cpu.max`) or cgroup v1 (`cpu.cfs_quota_us` / `cpu.cfs_period_us`) CPU quota.
pub fn machine_cpus() -> usize {
    let host = std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .max(1);
    let mut limit = host;
    if let Some(v2) = cgroup_v2_cpu_quota() {
        limit = limit.min(v2);
    }
    if let Some(v1) = cgroup_v1_cpu_quota() {
        limit = limit.min(v1);
    }
    limit.max(1)
}

/// Tokio worker thread count: `TOKIO_WORKER_THREADS` when set to a positive integer, else
/// [`machine_cpus`].
pub fn tokio_worker_threads() -> usize {
    std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(machine_cpus)
}

fn parse_cpu_max(s: &str) -> Option<usize> {
    let mut parts = s.split_whitespace();
    let quota = parts.next()?.parse::<u64>().ok()?;
    let period = parts.next()?.parse::<u64>().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }
    Some((quota.div_ceil(period) as usize).max(1))
}

fn cgroup_v2_cpu_quota() -> Option<usize> {
    let rel = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("0::").map(str::to_string))
        })
        .unwrap_or_default();
    let mut cur = std::path::PathBuf::from("/sys/fs/cgroup");
    let trimmed = rel.trim().trim_matches('/');
    if !trimmed.is_empty() {
        cur.push(trimmed);
    }
    let root = std::path::Path::new("/sys/fs/cgroup");
    let mut min_cpus: Option<usize> = None;
    loop {
        if let Ok(text) = std::fs::read_to_string(cur.join("cpu.max"))
            && let Some(n) = parse_cpu_max(&text)
        {
            min_cpus = Some(min_cpus.map_or(n, |m| m.min(n)));
        }
        if cur == root || !cur.pop() || !cur.starts_with(root) {
            break;
        }
    }
    min_cpus
}

fn cgroup_v1_cpu_quota() -> Option<usize> {
    for dir in ["/sys/fs/cgroup/cpu", "/sys/fs/cgroup/cpu,cpuacct"] {
        let base = std::path::Path::new(dir);
        let Ok(q) = std::fs::read_to_string(base.join("cpu.cfs_quota_us")) else {
            continue;
        };
        let Ok(p) = std::fs::read_to_string(base.join("cpu.cfs_period_us")) else {
            continue;
        };
        let (Ok(quota), Ok(period)) = (q.trim().parse::<i64>(), p.trim().parse::<i64>()) else {
            continue;
        };
        if quota > 0 && period > 0 {
            return Some(((quota as u64).div_ceil(period as u64) as usize).max(1));
        }
    }
    None
}

/// The memory of the machine a node runs on: its cgroup's `memory.max` when set, else
/// `MemTotal`.
pub fn machine_memory() -> usize {
    let cgroup = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("0::").map(str::to_string))
        });
    let limited = cgroup.and_then(|path| {
        std::fs::read_to_string(format!(
            "/sys/fs/cgroup{}/memory.max",
            path.trim_end_matches('/')
        ))
        .ok()?
        .trim()
        .parse::<usize>()
        .ok()
    });
    limited.unwrap_or_else(|| {
        std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|m| {
                m.lines()
                    .find_map(|l| l.strip_prefix("MemTotal:"))
                    .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<usize>().ok())
            })
            .map(|kb| kb << 10)
            .unwrap_or(8 << 30)
    })
}

/// Bytes in a size like `4GB`, `512MB` or `1.5TB`.
pub fn parse_size(s: &str) -> crate::Result<u64> {
    let t = s.trim().to_ascii_uppercase();
    let (num, mult) = [
        ("TB", 1u64 << 40),
        ("GB", 1 << 30),
        ("MB", 1 << 20),
        ("KB", 1 << 10),
        ("B", 1),
    ]
    .iter()
    .find_map(|(suf, m)| t.strip_suffix(suf).map(|n| (n.trim().to_string(), *m)))
    .unwrap_or((t.clone(), 1));
    match num.parse::<f64>() {
        Ok(n) if n >= 0.0 && n.is_finite() => Ok((n * mult as f64) as u64),
        _ => Err(crate::Error::Definition(format!(
            "{s:?} is not a size like \"4GB\""
        ))),
    }
}

/// A node's memory limit, `fg node --memory`: a size or a percent of `machine` bytes.
pub fn parse_limit(s: &str, machine: u64) -> crate::Result<u64> {
    let bad = |why: &str| crate::Error::Definition(format!("--memory {s:?}: {why}"));
    let limit = match s.trim().strip_suffix('%') {
        Some(p) => match p.trim().parse::<f64>() {
            Ok(p) if p > 0.0 && p <= 100.0 => (machine as f64 * p / 100.0) as u64,
            Ok(_) => return Err(bad("a percent must be over 0 and at most 100")),
            Err(_) => return Err(bad("expected a size like 64GB or a percent like 80%")),
        },
        None => {
            parse_size(s).map_err(|_| bad("expected a size like 64GB or a percent like 80%"))?
        }
    };
    if limit == 0 {
        return Err(bad("the limit is zero"));
    }
    Ok(limit)
}

/// Bytes of a node's limit no worker may take: the buffers' minimum, enough for the floors
/// of a node's edges.
pub const MIN_BUFFERS: u64 = 256 << 20;

/// What a node keeps out of its limit: min(10%, 4 GB).
pub fn headroom(limit: usize) -> usize {
    (limit / 10).min(4 << 30)
}

/// The node's budget. Clones share it.
#[derive(Clone)]
pub struct Budget(Arc<Shared>);

struct Shared {
    limit: AtomicUsize,
    used: AtomicUsize,
    /// Signalled whenever bytes are given back or the limit grows.
    room: Notify,
}

/// What one edge, live log or reorder buffer holds of the budget.
pub struct Holder {
    budget: Budget,
    held: AtomicUsize,
    /// Bytes `try_take` grants this holder at most.
    cap: usize,
}

impl Budget {
    pub fn new(limit: usize) -> Budget {
        Budget(Arc::new(Shared {
            limit: AtomicUsize::new(limit),
            used: AtomicUsize::new(0),
            room: Notify::new(),
        }))
    }

    /// The budget of a process given no limit: the machine's memory less its headroom.
    pub fn of_machine() -> Budget {
        let machine = machine_memory();
        Budget::new(machine - headroom(machine))
    }

    pub fn limit(&self) -> usize {
        self.0.limit.load(Ordering::SeqCst)
    }

    pub fn used(&self) -> usize {
        self.0.used.load(Ordering::SeqCst)
    }

    /// A new limit (worker processes started or stopped).
    pub fn set_limit(&self, limit: usize) {
        self.0.limit.store(limit, Ordering::SeqCst);
        self.0.room.notify_waiters();
    }

    pub fn holder(&self) -> Holder {
        self.holder_within(usize::MAX)
    }

    /// A holder that `try_take` grants at most `cap` bytes in all.
    pub fn holder_within(&self, cap: usize) -> Holder {
        Holder {
            budget: self.clone(),
            held: AtomicUsize::new(0),
            cap,
        }
    }
}

impl Holder {
    /// Bytes of a floor batch: always granted.
    pub fn take_floor(&self, bytes: usize) {
        let _ = self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |h| {
                Some(h.saturating_add(bytes))
            });
        let _ = self
            .budget
            .0
            .used
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |u| {
                Some(u.saturating_add(bytes))
            });
    }

    /// Bytes above the floor: granted when they fit under the limit.
    pub fn try_take(&self, bytes: usize) -> bool {
        let mut h = self.held.load(Ordering::Acquire);
        loop {
            let Some(next_h) = h.checked_add(bytes) else {
                return false;
            };
            if next_h > self.cap {
                return false;
            }
            match self.held.compare_exchange_weak(
                h,
                next_h,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => h = actual,
            }
        }
        let shared = &self.budget.0;
        let limit = shared.limit.load(Ordering::SeqCst);
        let granted = shared
            .used
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |u| {
                u.checked_add(bytes).filter(|&next| next <= limit)
            })
            .is_ok();
        if !granted {
            let _ = self
                .held
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(bytes))
                });
        }
        granted
    }

    pub fn held(&self) -> usize {
        self.held.load(Ordering::Acquire)
    }

    /// Bytes no longer held: a batch read or spilled.
    pub fn release(&self, bytes: usize) {
        let mut h = self.held.load(Ordering::Acquire);
        let released = loop {
            let take = bytes.min(h);
            match self.held.compare_exchange_weak(
                h,
                h - take,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break take,
                Err(actual) => h = actual,
            }
        };
        if released > 0 {
            let _ = self
                .budget
                .0
                .used
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |u| {
                    Some(u.saturating_sub(released))
                });
            self.budget.0.room.notify_waiters();
        }
    }

    /// The registration for "bytes were given back", made before checking the budget so
    /// that a release in between is not missed.
    pub fn room(&self) -> tokio::sync::futures::Notified<'_> {
        self.budget.0.room.notified()
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        let held = self.held.swap(0, Ordering::AcqRel);
        if held > 0 {
            let _ = self
                .budget
                .0
                .used
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |u| {
                    Some(u.saturating_sub(held))
                });
            self.budget.0.room.notify_waiters();
        }
    }
}

/// Bytes in a memory string like `4GB` or `512MB`.
pub fn parse_memory(s: &str) -> crate::Result<u64> {
    parse_size(s).map_err(|_| crate::Error::Definition(format!("memory={s:?} is not like \"4GB\"")))
}

/// The thread stack this process needs when `GLIBC_TUNABLES=glibc.rtld.optional_static_tls=N`
/// reserves N bytes of static TLS inside every thread's stack: Rust's 2 MiB plus N (with N
/// above 2 MiB, every thread overflowed its stack at start). `None` without the tunable.
pub fn thread_stack() -> Option<usize> {
    let tls = std::env::var("GLIBC_TUNABLES").ok().and_then(|t| {
        t.split(':')
            .find_map(|kv| kv.strip_prefix("glibc.rtld.optional_static_tls="))
            .and_then(|n| parse_tunable(n.trim()))
    })?;
    Some((2 << 20) + tls)
}

/// A glibc tunable's number: decimal or `0x` hexadecimal.
fn parse_tunable(n: &str) -> Option<usize> {
    match n.strip_prefix("0x") {
        Some(hex) => usize::from_str_radix(hex, 16).ok(),
        None => n.parse().ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floors_are_granted_and_takes_above_them_fit_the_limit() {
        let b = Budget::new(1000);
        let h = b.holder();
        h.take_floor(800);
        h.take_floor(800);
        assert_eq!(b.used(), 1600, "floors are never refused");
        assert!(!h.try_take(1));
        h.release(1600);
        assert!(h.try_take(900));
        assert!(!h.try_take(200));
        h.release(900);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn limits_are_sizes_or_percents_of_the_machine() {
        assert_eq!(parse_limit("64GB", 1 << 40).unwrap(), 64 << 30);
        assert_eq!(parse_limit("512mb", 1 << 40).unwrap(), 512 << 20);
        assert_eq!(parse_limit("80%", 1000).unwrap(), 800);
        for bad in ["120%", "0%", "x", "-1GB", "0"] {
            assert!(parse_limit(bad, 1000).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_holder_within_a_cap_takes_no_more_than_it() {
        let b = Budget::new(1000);
        let h = b.holder_within(300);
        assert!(h.try_take(200));
        assert!(!h.try_take(200), "past the cap with room in the budget");
        h.take_floor(500);
        assert_eq!(b.used(), 700, "floors are never refused");
        assert!(b.holder().try_take(300));
    }

    #[test]
    fn dropping_a_holder_gives_its_bytes_back() {
        let b = Budget::new(100);
        {
            let h = b.holder();
            h.take_floor(60);
            assert!(h.try_take(40));
        }
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn try_take_overflow_and_release_underflow_are_safe() {
        let b = Budget::new(1000);
        let h = b.holder_within(1000);
        assert!(h.try_take(100));
        assert!(!h.try_take(usize::MAX));
        assert_eq!(h.held(), 100);
        assert_eq!(b.used(), 100);
        h.release(500);
        assert_eq!(h.held(), 0);
        assert_eq!(b.used(), 0);
    }

    #[test]
    fn parse_cpu_max_handles_quotas_and_max() {
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max("4900000 100000\n"), Some(49));
        assert_eq!(parse_cpu_max("50000 100000\n"), Some(1));
        assert_eq!(parse_cpu_max("250000 100000\n"), Some(3));
        assert_eq!(parse_cpu_max("0 100000\n"), None);
        assert_eq!(parse_cpu_max("bad"), None);
        assert!(machine_cpus() >= 1);
    }
}
