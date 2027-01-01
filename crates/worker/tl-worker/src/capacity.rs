//! What this host can offer: its hardware, less what every enclosing cgroup allows and already uses.
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use tl_core::Result;
use tl_types::PeerInfo;

use crate::AdmissionBudget;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(not(target_os = "linux"))]
mod portable;
#[cfg(target_os = "linux")]
use linux as system;
#[cfg(target_os = "linux")]
pub(crate) use linux::kilobytes;
#[cfg(not(target_os = "linux"))]
use portable as system;
#[cfg(not(target_os = "linux"))]
pub(crate) use portable::family;

/// GPUs are not visible in `/proc` beyond their number, so the host states them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GpuCapacity {
    pub gpu_millis: u32,
    pub vram_bytes: u64,
}

/// One sample of the host. Takes no lock and runs no process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostCapacity {
    /// Free resources, the start value of an `AdmissionController`.
    pub budget: AdmissionBudget,
    /// Memory of this process.
    pub resident_bytes: u64,
    /// Counters of the innermost cgroup, where it has any.
    pub cpu_time_us: Option<u64>,
    pub throttled_us: Option<u64>,
}

impl HostCapacity {
    /// Sample the host. `scratch` lies on the disk that spools use.
    pub fn sample(scratch: &Path, gpu: GpuCapacity) -> Result<Self> {
        system::sample(scratch, gpu)
    }

    /// Fill the resources and the time of a heartbeat, which peers ignore once it is too old.
    pub fn advertise(&self, info: PeerInfo) -> PeerInfo {
        let AdmissionBudget { cpu_millis, ram_bytes, gpu_millis, vram_bytes, disk_bytes } = self.budget;
        PeerInfo {
            cpu_millis,
            ram_bytes,
            gpu_millis,
            vram_bytes: (gpu_millis > 0).then_some(vram_bytes),
            free_disk_bytes: disk_bytes,
            heartbeat_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |time| u64::try_from(time.as_millis()).unwrap_or(u64::MAX)),
            ..info
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sample_of_this_host_has_real_values() {
        let gpu = GpuCapacity { gpu_millis: 500, vram_bytes: 7 };
        let host = HostCapacity::sample(&std::env::temp_dir(), gpu).unwrap();
        assert!(host.budget.cpu_millis > 0 && host.budget.ram_bytes > 0 && host.budget.disk_bytes > 0);
        // A test process takes more than a megabyte and less than a terabyte, in whatever unit the system counts.
        assert!((1 << 20..1 << 40).contains(&host.resident_bytes), "{}", host.resident_bytes);
        assert_eq!((host.budget.gpu_millis, host.budget.vram_bytes), (500, 7));
        assert!(HostCapacity::sample(Path::new("/does/not/exist"), gpu).is_err());
    }
}
