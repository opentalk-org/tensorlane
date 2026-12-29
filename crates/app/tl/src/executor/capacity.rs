//! What this machine has, and what an operation asks of it.
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use tl_core::{Result, invalid, runtime};
use tl_graph::{OpKind, TuneHints};
use tl_worker::{AdmissionBudget, GpuCapacity};

/// RAM of a worker process that names none.
const PROCESS: u64 = 1 << 30;
/// Scratch space of a worker process that names none.
const SCRATCH: u64 = 4 << 30;

fn hint<T: std::str::FromStr>(hints: &TuneHints, name: &str) -> Result<Option<T>> {
    let value = hints
        .get(name)
        .map(|value| value.parse().map_err(|_| invalid(format!("invalid tune {name} = {value}"))));
    value.transpose()
}

fn millis(share: f64) -> u32 {
    // The compiler checked the range.
    (share * 1000.0).round() as u32
}

/// Memory that a process of the operation may use.
pub fn memory(hints: &TuneHints) -> Result<u64> {
    Ok(hint(hints, "ram")?.unwrap_or(PROCESS))
}

/// Scratch space that a process of the operation may use: what it names, or a fair share of what is free.
pub fn scratch(hints: &TuneHints, total: &AdmissionBudget) -> Result<u64> {
    let named = hint(hints, "disk")?.unwrap_or(SCRATCH);
    let share = total.disk_bytes / u64::from((total.cpu_millis / 1000).max(1));
    Ok(named.max(share.saturating_mul(named.div_ceil(SCRATCH))))
}

pub fn timeout(hints: &TuneHints) -> Result<Option<Duration>> {
    let seconds = hint::<f64>(hints, "timeout")?;
    seconds.map(Duration::try_from_secs_f64).transpose().map_err(runtime)
}

/// What a unit reserves for each of its processes. The worker adds the RAM of processes and queries that name none.
pub fn needs(kind: &OpKind, hints: &TuneHints, total: &AdmissionBudget) -> Result<AdmissionBudget> {
    let usual = if matches!(kind, OpKind::Input(_)) { 100 } else { 1000 };
    let process = matches!(kind, OpKind::Compute { .. });
    let cpu = hint(hints, "cpu")?.map(millis);
    Ok(AdmissionBudget {
        // A small machine still runs what asks for nothing special.
        cpu_millis: cpu.unwrap_or(usual.min(total.cpu_millis)),
        ram_bytes: if process { 0 } else { hint(hints, "ram")?.unwrap_or_default() },
        gpu_millis: hint(hints, "gpus")?.map(millis).unwrap_or_default(),
        vram_bytes: hint(hints, "vram")?.unwrap_or_default(),
        disk_bytes: hint(hints, "disk")?.unwrap_or_default(),
    })
}

/// The GPUs of this machine. Asking takes a while, so this happens once, and only where a driver is loaded.
pub fn gpus() -> GpuCapacity {
    static FOUND: OnceLock<GpuCapacity> = OnceLock::new();
    *FOUND.get_or_init(|| {
        if !std::path::Path::new("/proc/driver/nvidia/gpus").exists() {
            return GpuCapacity::default();
        }
        let query = ["--query-gpu=memory.free", "--format=csv,noheader,nounits"];
        let output = Command::new("nvidia-smi").args(query).output();
        let text = output.map(|output| output.stdout).unwrap_or_default();
        listed(&String::from_utf8_lossy(&text))
    })
}

/// Free memory of each GPU in MiB, one per line.
fn listed(text: &str) -> GpuCapacity {
    let free = text.lines().filter_map(|line| line.trim().parse::<u64>().ok());
    free.fold(GpuCapacity::default(), |sum, free| GpuCapacity {
        gpu_millis: sum.gpu_millis + 1000,
        vram_bytes: sum.vram_bytes + (free << 20),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hints_become_reservations() {
        let total = AdmissionBudget { cpu_millis: 500, ..AdmissionBudget::default() };
        let hints = TuneHints::from([("gpus".into(), "0.25".into()), ("timeout".into(), "1.5".into())]);
        let needed = needs(&OpKind::Union, &hints, &total).unwrap();
        assert_eq!((needed.cpu_millis, needed.gpu_millis), (500, 250));
        assert_eq!(timeout(&hints).unwrap(), Some(Duration::from_millis(1500)));
        assert_eq!(memory(&TuneHints::new()).unwrap(), PROCESS);
        assert!(memory(&TuneHints::from([("ram".into(), "much".into())])).is_err());
    }

    #[test]
    fn scratch_space_is_a_share_of_the_free_disk() {
        let total =
            |disk_bytes| AdmissionBudget { cpu_millis: 4000, disk_bytes, ..AdmissionBudget::default() };
        let (none, named) = (TuneHints::new(), TuneHints::from([("disk".into(), (8u64 << 30).to_string())]));
        assert_eq!(scratch(&none, &total(1 << 30)).unwrap(), SCRATCH);
        assert_eq!(scratch(&none, &total(40 << 30)).unwrap(), 10 << 30);
        assert_eq!(scratch(&named, &total(40 << 30)).unwrap(), 20 << 30);
    }

    #[test]
    fn every_gpu_counts() {
        let found = listed("1024\n2048\n");
        assert_eq!((found.gpu_millis, found.vram_bytes), (2000, 3 << 30));
        assert_eq!(listed("No devices were found\n"), GpuCapacity::default());
    }
}
