//! All interpreters of one assignment share a memory and scratch budget.
//! Sample only their process trees. Never signal an observed numeric PID.
//! Returning an error drops the actual child handles and revokes their I/O.
use crate::assigned::activity;
use rustix::fs::{Mode, OFlags, openat};
use std::cell::RefCell;
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tl_core::{Map, Result, Set, runtime};
use tl_job::Capacity;

#[derive(Clone)]
struct Root {
    process: Arc<File>,
    scratch: Arc<File>,
}

#[derive(Default)]
struct Active {
    roots: Map<u32, Root>,
    pressure: bool,
}

impl Active {
    fn sample(&mut self, free: &Capacity, limit: &Capacity) {
        // Start reducing work above 80% occupancy. Wait until both resources
        // fall to 75% before using every reserved process again.
        let divisor = if self.pressure { 4 } else { 5 };
        self.pressure = free.ram_bytes < limit.ram_bytes.div_ceil(divisor)
            || free.disk_bytes < limit.disk_bytes.div_ceil(divisor);
    }
}

tokio::task_local! { static ACTIVE: RefCell<Active>; }

pub(super) fn width(admitted: usize) -> usize {
    if ACTIVE.try_with(|s| s.borrow().pressure).unwrap_or(false) { 1 } else { admitted }
}

pub(super) struct Charge(u32);
impl Charge {
    pub(super) fn start(pid: u32, scratch: &Path) -> Result<Option<Self>> {
        ACTIVE
            .try_with(|active| {
                let process = File::open(format!("/proc/{pid}")).map_err(runtime)?;
                let scratch = File::open(scratch).map_err(runtime)?;
                active
                    .borrow_mut()
                    .roots
                    .insert(pid, Root { process: Arc::new(process), scratch: Arc::new(scratch) });
                Ok(Some(Self(pid)))
            })
            .unwrap_or(Ok(None))
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        let _ = ACTIVE.try_with(|active| active.borrow_mut().roots.remove(&self.0));
    }
}

/// Scratch for one assignment: the reservation, raised to an equal share of
/// this node's free scratch for each default reservation it spans, since one
/// value can outgrow a small reservation. Shares split the node's disk across
/// its execution slots, so raised grants together stay within it.
fn scratch_budget(mut cap: Capacity, node: &Capacity) -> Capacity {
    let share = node.disk_bytes / node.compute_slots().max(1) as u64;
    let quanta = cap.disk_bytes.div_ceil(Capacity::DEFAULT_DISK);
    cap.disk_bytes = cap.disk_bytes.max(share.saturating_mul(quanta));
    cap
}

/// Runs `work` under the lease's limits. Job futures are megabytes: the work
/// is boxed once here, before any wrapper holds it by value. Held inline, every
/// poll probed a multi-megabyte stack frame page by page (parity R2: 45% of
/// the host's CPU at one poll per worker frame).
pub(crate) fn enforce<T>(
    cap: Capacity,
    work: impl Future<Output = Result<T>>,
) -> impl Future<Output = Result<T>> {
    let work = Box::pin(work);
    async move {
        let cap = scratch_budget(cap, &crate::capacity::local_capacity(&std::env::temp_dir())?);
        let work = super::gpu::scoped(cap.gpu_millis, cap.vram_bytes, work);
        ACTIVE
            .scope(
                RefCell::default(),
                activity::scope(async {
                    tokio::select! {
                        result=work => result,
                        result=monitor(cap) => result,
                    }
                }),
            )
            .await
    }
}

async fn monitor<T>(limit: Capacity) -> Result<T> {
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let active = ACTIVE.with(|p| p.borrow().roots.clone());
        if active.is_empty() {
            ACTIVE.with(|p| p.borrow_mut().pressure = false);
            continue;
        }
        let mut budget = limit.clone();
        let (remaining, vram) = tokio::task::spawn_blocking(move || {
            let mut seen = Set::new();
            for (pid, root) in active {
                inspect(pid, &root.process, &mut seen, &mut budget.ram_bytes)?;
                scratch(&root.scratch, 0, &mut budget.disk_bytes)?;
            }
            let vram = (budget.gpu_millis != 0).then(|| video_memory(&seen)).flatten();
            Ok::<_, tl_core::Error>((budget, vram))
        })
        .await
        .map_err(runtime)??;
        ACTIVE.with(|p| p.borrow_mut().sample(&remaining, &limit));
        activity::peaks(limit.ram_bytes - remaining.ram_bytes, vram);
    }
}

// On Linux DRM drivers that expose client counters, inherited handles
// share a client ID on one device. Count that client's memory only once.
fn video_memory(processes: &Set<u32>) -> Option<u64> {
    let mut clients = Set::new();
    let mut bytes = 0u64;
    let mut files = 8192usize;
    for pid in processes {
        let Ok(entries) = fs::read_dir(format!("/proc/{pid}/fdinfo")) else { continue };
        for entry in entries.flatten() {
            files = files.checked_sub(1)?;
            let Ok(info) = fs::read_to_string(entry.path()) else { continue };
            let value = |field: &str| info.lines().find_map(|s| s.strip_prefix(field)).map(str::trim);
            let Some(vram) = value("drm-memory-vram:") else { continue };
            let key = (value("drm-pdev:")?.to_owned(), value("drm-client-id:")?.to_owned());
            if clients.insert(key) {
                let kb: u64 = vram.strip_suffix(" KiB")?.trim().parse().ok()?;
                bytes = bytes.checked_add(kb.checked_mul(1024)?)?;
            }
        }
    }
    (!clients.is_empty()).then_some(bytes)
}

fn fd(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

// Threads, children and temporary files may disappear between syscalls.
fn existing<T>(read: io::Result<T>) -> Result<Option<T>> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()) =>
        {
            Ok(None)
        }
        Err(error) => Err(runtime(error)),
    }
}

fn inspect(pid: u32, root: &File, seen: &mut Set<u32>, ram: &mut u64) -> Result<()> {
    let mut pending = vec![(pid, fd(root))];
    while let Some((id, path)) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let Some(status) = existing(fs::read_to_string(path.join("status")))? else { continue };
        if let Some(value) = status.lines().find_map(|line| line.strip_prefix("VmRSS:")) {
            let kb =
                value.trim().strip_suffix(" kB").ok_or_else(|| runtime("invalid worker memory sample"))?;
            let bytes = kb.trim().parse::<u64>().map_err(runtime)?.saturating_mul(1024);
            *ram = ram.checked_sub(bytes).ok_or_else(|| runtime("worker exceeded assigned memory"))?;
        }
        let Some(threads) = existing(fs::read_dir(path.join("task")))? else { continue };
        for thread in threads {
            let Some(thread) = existing(thread)? else { continue };
            let Some(children) = existing(File::open(thread.path().join("children")))? else { continue };
            let mut list = String::new();
            existing(children.take(65536).read_to_string(&mut list))?;
            if list.len() == 65536 {
                return Err(runtime("worker child list exceeds capacity"));
            }
            for child in list.split_whitespace() {
                if pending.len() + seen.len() >= 4096 {
                    return Err(runtime("worker process count exceeds capacity"));
                }
                let child = child.parse::<u32>().map_err(runtime)?;
                pending.push((child, PathBuf::from(format!("/proc/{child}"))));
            }
        }
    }
    Ok(())
}

fn scratch(root: &File, depth: u32, disk: &mut u64) -> Result<()> {
    if depth > 128 {
        return Err(runtime("worker scratch tree exceeds capacity"));
    }
    for entry in fs::read_dir(fd(root)).map_err(runtime)? {
        let Some(entry) = existing(entry)? else { continue };
        let Some(meta) = existing(entry.metadata())? else { continue };
        let charge = meta.len().max(meta.blocks().saturating_mul(512)).max(512);
        *disk = disk.checked_sub(charge).ok_or_else(|| runtime("worker exceeded assigned scratch space"))?;
        if meta.is_dir() {
            let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::DIRECTORY | OFlags::CLOEXEC;
            if let Some(child) =
                existing(openat(root, entry.file_name(), flags, Mode::empty()).map_err(Into::into))?
            {
                scratch(&File::from(child), depth + 1, disk)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readings_bind_to_open_roots_and_charge_all_projections() -> Result<()> {
        let temp = tempfile::tempdir().map_err(runtime)?;
        let dir = File::open(temp.path()).map_err(runtime)?;
        let data = temp.path().join("nested");
        fs::create_dir(&data).map_err(runtime)?;
        File::create(data.join("bytes")).map_err(runtime)?.set_len(1 << 20).map_err(runtime)?;
        assert!(scratch(&dir, 0, &mut (1 << 20)).is_err());
        let mut available = 2 << 20;
        scratch(&dir, 0, &mut available)?;
        assert!(available < 1 << 20);

        let process = File::open("/proc/self").map_err(runtime)?;
        let mut ram = 0;
        let error = inspect(std::process::id(), &process, &mut Set::new(), &mut ram).unwrap_err();
        assert_eq!(error, runtime("worker exceeded assigned memory"));
        Ok(())
    }

    #[test]
    fn scratch_budget_shares_free_node_disk_per_reserved_slot() {
        let node =
            Capacity { cpu_millis: 5000, ram_bytes: 8 << 30, disk_bytes: 40 << 30, ..Default::default() };
        let slots = node.compute_slots() as u64;
        assert_eq!(slots, 4);
        let one = Capacity { disk_bytes: Capacity::DEFAULT_DISK, ..Default::default() };
        // A 9 GiB value fits a single slot's share of a 40 GiB disk.
        assert_eq!(scratch_budget(one.clone(), &node).disk_bytes, (40 << 30) / slots);
        let two = Capacity { disk_bytes: 2 * Capacity::DEFAULT_DISK, ..Default::default() };
        assert_eq!(scratch_budget(two, &node).disk_bytes, 2 * ((40 << 30) / slots));
        // A nearly full disk never shrinks the reservation.
        let full = Capacity { disk_bytes: 1 << 20, ..node };
        assert_eq!(scratch_budget(one, &full).disk_bytes, Capacity::DEFAULT_DISK);
    }

    #[tokio::test]
    async fn pressure_limits_new_replica_calls_without_stopping_the_last_reader() {
        let limit = Capacity { ram_bytes: 100, disk_bytes: 200, ..Default::default() };
        ACTIVE
            .scope(RefCell::default(), async {
                for (ram, disk, n) in [
                    (20, 40, 4),
                    (19, 200, 1),
                    (24, 200, 1),
                    (25, 50, 4),
                    (100, 39, 1),
                    (100, 41, 1),
                    (100, 50, 4),
                ] {
                    let free = Capacity { ram_bytes: ram, disk_bytes: disk, ..Default::default() };
                    ACTIVE.with(|p| p.borrow_mut().sample(&free, &limit));
                    assert_eq!(width(4), n);
                    assert_eq!(width(1), 1);
                }
            })
            .await;
    }
}
