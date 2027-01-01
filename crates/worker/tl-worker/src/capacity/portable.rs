//! Other systems have neither `/proc` nor cgroups, and only unsafe calls for memory, which two crates wrap:
//! `sysinfo` that of the host and worker process trees, and `memory-stats` that of this process, for which
//! `sysinfo` would list all others.
use std::path::Path;

use sysinfo::{MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tl_core::{Map, Result, Set, invalid, runtime};

use super::{GpuCapacity, HostCapacity};
use crate::AdmissionBudget;

pub(super) fn sample(scratch: &Path, gpu: GpuCapacity) -> Result<HostCapacity> {
    let disk = rustix::fs::statvfs(scratch).map_err(runtime)?;
    let cpus = std::thread::available_parallelism().map_err(runtime)?;
    let mut system = System::new().map_err(runtime)?;
    system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
    let process =
        memory_stats::memory_stats().ok_or_else(|| runtime("the system does not report this process"))?;
    let budget = AdmissionBudget {
        cpu_millis: u32::try_from(cpus.get()).map_err(runtime)?.saturating_mul(1000),
        // What macOS calls available includes the pages that programs use right now.
        ram_bytes: system.total_memory().saturating_sub(system.used_memory()),
        gpu_millis: gpu.gpu_millis,
        vram_bytes: gpu.vram_bytes,
        disk_bytes: disk.f_bavail.saturating_mul(disk.f_frsize),
    };
    Ok(HostCapacity { budget, resident_bytes: process.physical_mem as u64, ..HostCapacity::default() })
}

/// Memory of a process and all its descendants, and which ones these are.
pub(crate) fn family(root: u32, max_processes: usize) -> Result<(u64, Set<u32>)> {
    let mut system = System::new().map_err(runtime)?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    let mut children: Map<u32, Vec<u32>> = Map::new();
    for (pid, process) in system.processes() {
        if let Some(parent) = process.parent() {
            children.entry(parent.as_u32()).or_default().push(pid.as_u32());
        }
    }
    let (mut pending, mut seen, mut bytes) = (vec![root], Set::new(), 0_u64);
    while let Some(pid) = pending.pop() {
        if !seen.insert(pid) {
            continue;
        }
        if let Some(process) = system.process(Pid::from_u32(pid)) {
            bytes = bytes.saturating_add(process.memory());
        }
        if let Some(kids) = children.get(&pid) {
            pending.extend(kids.iter().copied());
        }
        if pending.len() + seen.len() > max_processes {
            return Err(invalid("the worker started too many processes"));
        }
    }
    Ok((bytes, seen))
}
