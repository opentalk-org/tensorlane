//! Inventory the physical devices accessible to this node before joining.
//! The child sees only devices reserved by its active assignment. Never
//! inherit a launcher-provided device list or mount the whole /dev tree.
use super::stage::allow;
use std::{
    fs,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex},
};
use tl_core::{Map, Result, invalid};
use tokio::{process::Command, sync::Notify};

struct Device {
    uuid: String,
    path: PathBuf,
    /// Total memory, or zero when the driver does not report it.
    vram: u64,
}

fn accessible(path: &Path) -> bool {
    path.symlink_metadata().is_ok_and(|s| s.file_type().is_char_device())
        && rustix::fs::access(path, rustix::fs::Access::READ_OK | rustix::fs::Access::WRITE_OK).is_ok()
}

const DRIVER: [&str; 2] = ["/dev/nvidiactl", "/dev/nvidia-uvm"];

fn discover() -> Vec<Device> {
    if !DRIVER.iter().all(|p| accessible(Path::new(p))) {
        return Vec::new();
    }
    let Ok(devices) = fs::read_dir("/proc/driver/nvidia/gpus") else { return Vec::new() };
    let mut available = Map::new();
    for device in devices.flatten() {
        let Ok(data) = fs::read_to_string(device.path().join("information")) else { continue };
        let field = |key: &str| data.lines().find_map(|line| line.strip_prefix(key)).map(str::trim);
        let Some(minor) = field("Device Minor:").and_then(|v| v.parse::<u32>().ok()) else { continue };
        let Some(id) = field("GPU UUID:") else { continue };
        let path = PathBuf::from(format!("/dev/nvidia{minor}"));
        if accessible(&path)
            && id
                .strip_prefix("GPU-")
                .is_some_and(|s| s.len() == 36 && s.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'))
        {
            available.insert(minor, Device { uuid: id.into(), path, vram: 0 });
        }
    }
    let mut devices = match std::env::var("CUDA_VISIBLE_DEVICES") {
        Ok(mask) => select(available, &mask),
        Err(std::env::VarError::NotPresent) => available.into_values().collect(),
        Err(std::env::VarError::NotUnicode(_)) => Vec::new(),
    };
    if !devices.is_empty() {
        let totals = memory_totals();
        for device in &mut devices {
            device.vram = totals.get(&device.uuid).copied().unwrap_or(0);
        }
    }
    devices
}

/// Device memory by UUID from the driver's query tool. Without it, VRAM
/// reservations cannot be admitted on this node.
fn memory_totals() -> Map<String, u64> {
    let query = std::process::Command::new("nvidia-smi")
        .args(["--query-gpu=uuid,memory.total", "--format=csv,noheader,nounits"])
        .output();
    let Ok(output) = query else { return Map::new() };
    parse_totals(&String::from_utf8_lossy(&output.stdout))
}

fn parse_totals(text: &str) -> Map<String, u64> {
    text.lines()
        .filter_map(|line| {
            let (uuid, mib) = line.split_once(',')?;
            Some((uuid.trim().to_owned(), mib.trim().parse::<u64>().ok()?.checked_mul(1 << 20)?))
        })
        .collect()
}

fn select(mut devices: Map<u32, Device>, mask: &str) -> Vec<Device> {
    let mut selected = Vec::new();
    for label in mask.split(',') {
        let minor = label.parse::<u32>().ok().or_else(|| {
            let mut matching = devices
                .iter()
                .filter(|(_, device)| label.starts_with("GPU-") && device.uuid.starts_with(label));
            let (minor, _) = matching.next()?;
            matching.next().is_none().then_some(*minor)
        });
        let Some(device) = minor.and_then(|m| devices.remove(&m)) else { break };
        selected.push(device);
    }
    selected
}

static DEVICES: LazyLock<Vec<Device>> = LazyLock::new(discover);
/// Thousandths of each device and bytes of its memory held by leases.
type Held = Map<usize, (u32, u64)>;
static HELD: Mutex<Held> = Mutex::new(Map::new());
static RELEASED: Notify = Notify::const_new();
tokio::task_local! { static CURRENT: Lease; }

/// Devices a lease uses, with its share and memory on each.
struct Lease(Vec<(usize, u32, u64)>);
impl Drop for Lease {
    fn drop(&mut self) {
        if let Ok(mut held) = HELD.lock() {
            for (n, share, vram) in &self.0 {
                if let Some(used) = held.get_mut(n) {
                    used.0 -= share;
                    used.1 -= vram;
                    if *used == (0, 0) {
                        held.remove(n);
                    }
                }
            }
        }
        RELEASED.notify_waiters();
    }
}

pub(crate) fn count() -> u32 {
    DEVICES.len() as u32
}

/// Memory over all devices; zero unless every device reports it.
pub(crate) fn vram() -> u64 {
    if DEVICES.iter().any(|d| d.vram == 0) { 0 } else { DEVICES.iter().map(|d| d.vram).sum() }
}

/// Whole devices first, then the fractional rest on the fullest device that
/// still fits. Each device used holds an equal part of `vram`.
fn place(held: &Held, totals: &[u64], share: u32, vram: u64) -> Option<Vec<(usize, u32, u64)>> {
    let whole = (share / 1000) as usize;
    let rest = share % 1000;
    let each = vram.div_ceil((whole + usize::from(rest != 0)) as u64);
    let used = |i: usize| held.get(&i).copied().unwrap_or((0, 0));
    let fits = |i: usize, part: u32| {
        let (s, v) = used(i);
        s + part <= 1000 && v.saturating_add(each) <= totals[i]
    };
    let mut lease: Vec<_> =
        (0..totals.len()).filter(|&i| used(i).0 == 0 && fits(i, 1000)).take(whole).collect();
    if lease.len() < whole {
        return None;
    }
    let mut placed: Vec<_> = lease.drain(..).map(|i| (i, 1000, each)).collect();
    if rest != 0 {
        let i = (0..totals.len())
            .filter(|i| !placed.iter().any(|(j, ..)| j == i) && fits(*i, rest))
            .max_by_key(|&i| (used(i).0, std::cmp::Reverse(i)))?;
        placed.push((i, rest, each));
    }
    Some(placed)
}

pub(super) async fn scoped<T>(share: u32, vram: u64, work: impl Future<Output = Result<T>>) -> Result<T> {
    if share == 0 {
        return if vram == 0 { work.await } else { Err(invalid("a VRAM reservation needs a GPU share")) };
    }
    // Unreported device memory admits no VRAM reservation (`vram`).
    let totals: Vec<u64> = DEVICES.iter().map(|d| if vram == 0 { u64::MAX } else { d.vram }).collect();
    if place(&Held::new(), &totals, share, vram).is_none() {
        return Err(invalid("worker requires unavailable GPU capacity"));
    }
    let devices = loop {
        let released = RELEASED.notified();
        {
            let mut held = HELD.lock().map_err(|_| tl_core::Error::PlanStale)?;
            if let Some(placed) = place(&held, &totals, share, vram) {
                for &(i, part, bytes) in &placed {
                    let used = held.entry(i).or_default();
                    used.0 += part;
                    used.1 += bytes;
                }
                break Lease(placed);
            }
        }
        released.await;
    };
    CURRENT.scope(devices, work).await
}

pub(super) fn configure(command: &mut Command) -> Result<()> {
    CURRENT
        .try_with(|lease| {
            let rights = "read-file,write-file,ioctl-dev";
            for path in DRIVER {
                allow(command, Path::new(path), rights)?
            }
            let mut visible = Vec::new();
            for &(index, ..) in &lease.0 {
                let device = &DEVICES[index];
                allow(command, &device.path, rights)?;
                visible.push(device.uuid.as_str());
            }
            let libs = Path::new("/run/opengl-driver/lib");
            if libs.is_dir() {
                allow(command, libs, super::stage::EXEC)?;
                command.env("LD_LIBRARY_PATH", libs);
            }
            command.env("CUDA_VISIBLE_DEVICES", visible.join(","));
            Ok(())
        })
        .unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn visibility_mask_preserves_order_and_stops_at_unknown_devices() {
        let ids = |mask: &str| {
            let devices = (0..3)
                .map(|i| (i, Device { uuid: format!("GPU-{i}"), path: PathBuf::new(), vram: 0 }))
                .collect();
            select(devices, mask).into_iter().map(|d| d.uuid).collect::<Vec<_>>()
        };
        assert_eq!(ids("2,GPU-0,4,1"), ["GPU-2", "GPU-0"]);
        assert!(ids("").is_empty());
        assert!(ids("-1").is_empty());
        assert!(ids("GPU-").is_empty());
    }

    #[test]
    fn fractional_shares_pack_devices_and_whole_shares_take_free_ones() {
        let totals = [16 << 30, 16 << 30];
        let mut held = Held::new();
        // A half share goes to a free device, a second half joins it.
        let a = place(&held, &totals, 500, 4 << 30).unwrap();
        assert_eq!(a, [(0, 500, 4 << 30)]);
        held.insert(0, (500, 4 << 30));
        assert_eq!(place(&held, &totals, 500, 0).unwrap(), [(0, 500, 0)]);
        // A whole device skips the shared one; memory must fit too.
        assert_eq!(place(&held, &totals, 1000, 0).unwrap(), [(1, 1000, 0)]);
        assert!(place(&held, &totals, 600, 13 << 30).is_some_and(|p| p == [(1, 600, 13 << 30)]));
        assert_eq!(place(&held, &totals, 1500, 0).unwrap(), [(1, 1000, 0), (0, 500, 0)]);
        assert!(place(&held, &totals, 2000, 0).is_none());
        assert_eq!(
            place(&Held::new(), &totals, 1500, 2 << 30).unwrap(),
            [(0, 1000, 1 << 30), (1, 500, 1 << 30)]
        );
    }

    #[test]
    fn device_memory_parses_from_the_query_tool() {
        let totals = parse_totals("GPU-a, 16384\nGPU-b, x\n");
        assert_eq!(totals.get("GPU-a"), Some(&(16 << 30)));
        assert!(!totals.contains_key("GPU-b"));
    }
}
