//! What this host can offer: its hardware, less what every enclosing cgroup allows and already uses.
use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStringExt;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use tl_core::{Result, invalid, runtime};
use tl_types::PeerInfo;

use crate::AdmissionBudget;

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
        let disk = rustix::fs::statvfs(scratch).map_err(runtime)?;
        let memory = proc_file("/proc/meminfo")?;
        let status = proc_file("/proc/self/status")?;
        // `available_parallelism` rounds quotas to whole cores. Count the affinity mask instead, so that a
        // fractional quota survives.
        let mask = field(&status, "Cpus_allowed:")?;
        let mut cpus = 0;
        for word in mask.split(',') {
            cpus += u32::from_str_radix(word, 16).map_err(runtime)?.count_ones();
        }
        let budget = AdmissionBudget {
            cpu_millis: cpus * 1000,
            ram_bytes: kilobytes(field(&memory, "MemAvailable:")?)?,
            gpu_millis: gpu.gpu_millis,
            vram_bytes: gpu.vram_bytes,
            disk_bytes: disk.f_bavail.saturating_mul(disk.f_frsize),
        };
        let resident_bytes = kilobytes(field(&status, "VmRSS:")?)?;
        let mut host = Self { budget, resident_bytes, ..Self::default() };
        host.constrain(&proc_file("/proc/self/mountinfo")?, &proc_file("/proc/self/cgroup")?)?;
        Ok(host)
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

    /// Apply the limits of the cgroups in `groups` and of all their ancestors, for v1 and v2 hierarchies.
    fn constrain(&mut self, mounts: &str, groups: &str) -> Result<()> {
        for record in groups.lines() {
            let mut parts = record.splitn(3, ':').skip(1);
            let (Some(controllers), Some(member)) = (parts.next(), parts.next()) else {
                return Err(invalid("invalid cgroup record"));
            };
            let hierarchy = Hierarchy::of(controllers);
            if !hierarchy.cpu && !hierarchy.memory {
                continue;
            }
            for line in mounts.lines() {
                let Some((prefix, suffix)) = line.split_once(" - ") else { continue };
                if !hierarchy.is_mounted(suffix) {
                    continue;
                }
                let mut paths = prefix.split_whitespace().skip(3);
                let (Some(root), Some(mount)) = (paths.next(), paths.next()) else {
                    return Err(invalid("invalid controller mount"));
                };
                let (root, mount) = (unescape(root)?, unescape(mount)?);
                let mount = mount.as_path();
                let Some(relative) = within(Path::new(member), &root, mount)? else { continue };
                let current = mount.join(relative);
                if hierarchy.cpu {
                    self.count(&current)?;
                }
                for dir in current.ancestors().take_while(|dir| dir.starts_with(mount)) {
                    self.limit(&hierarchy, dir)?;
                }
            }
        }
        Ok(())
    }

    fn count(&mut self, dir: &Path) -> Result<()> {
        for line in read(dir, "cpu.stat")?.unwrap_or_default().lines() {
            match line.split_once(' ') {
                Some(("usage_usec", value)) => self.cpu_time_us = Some(number(value)?),
                Some(("throttled_usec", value)) => self.throttled_us = Some(number(value)?),
                Some(("throttled_time", value)) => self.throttled_us = Some(number(value)? / 1000),
                _ => {}
            }
        }
        Ok(())
    }

    fn limit(&mut self, hierarchy: &Hierarchy, dir: &Path) -> Result<()> {
        if hierarchy.unified {
            if let Some(pair) = read(dir, "cpu.max")? {
                let mut parts = pair.split_whitespace();
                let (Some(quota), Some(period), None) = (parts.next(), parts.next(), parts.next()) else {
                    return Err(invalid("invalid CPU quota"));
                };
                self.limit_cpu(quota, period)?;
            }
        } else if hierarchy.cpu
            && let Some(quota) = read(dir, "cpu.cfs_quota_us")?
        {
            self.limit_cpu(&quota, &required(dir, "cpu.cfs_period_us")?)?;
        }
        let (bound, usage) = if hierarchy.unified {
            ("memory.max", "memory.current")
        } else {
            ("memory.limit_in_bytes", "memory.usage_in_bytes")
        };
        if hierarchy.memory
            && let Some(limit) = read(dir, bound)?
            && limit.trim() != "max"
        {
            let free = number(&limit)?.saturating_sub(number(&required(dir, usage)?)?);
            self.budget.ram_bytes = self.budget.ram_bytes.min(free);
        }
        Ok(())
    }

    fn limit_cpu(&mut self, quota: &str, period: &str) -> Result<()> {
        if matches!(quota.trim(), "max" | "-1") {
            return Ok(());
        }
        let limit = number(quota)?.saturating_mul(1000).checked_div(number(period)?);
        let limit = limit.ok_or_else(|| invalid("invalid cgroup CPU period"))?;
        self.budget.cpu_millis = u64::from(self.budget.cpu_millis).min(limit) as u32;
        Ok(())
    }
}

/// Where the group `member` is below a mount of `root`. `None` if the mount shows another part of the tree.
fn within<'a>(member: &'a Path, root: &Path, mount: &Path) -> Result<Option<&'a Path>> {
    let inside = |path: &Path| path.components().all(|part| matches!(part, Component::Normal(_)));
    if let Ok(relative) = member.strip_prefix(root) {
        return if inside(relative) { Ok(Some(relative)) } else { Err(invalid("invalid cgroup path")) };
    }
    // In a namespace of its own, a process sees its group from the root of that namespace, but a mount from
    // before still names the root as the host does. Then the mount itself is the group's tree.
    let relative = member.strip_prefix("/").map_err(|_| invalid("invalid cgroup path"))?;
    if !inside(relative) {
        return Err(invalid("invalid cgroup path"));
    }
    let own = relative.as_os_str().is_empty() || mount.join(relative).join("cgroup.controllers").exists();
    Ok(own.then_some(relative))
}

/// A path of `mountinfo`, which writes blanks and backslashes as three octal digits.
fn unescape(path: &str) -> Result<PathBuf> {
    let (mut bytes, mut rest) = (Vec::with_capacity(path.len()), path.as_bytes());
    while let Some((&byte, tail)) = rest.split_first() {
        rest = tail;
        if byte != b'\\' {
            bytes.push(byte);
            continue;
        }
        let digits = tail.first_chunk::<3>().and_then(|digits| std::str::from_utf8(digits).ok());
        let code = digits.and_then(|digits| u8::from_str_radix(digits, 8).ok());
        bytes.push(code.ok_or_else(|| invalid("invalid escape in a mount path"))?);
        rest = &tail[3..];
    }
    Ok(PathBuf::from(OsString::from_vec(bytes)))
}

/// One line of `/proc/self/cgroup`: the v2 tree, or some v1 controllers.
struct Hierarchy<'a> {
    controllers: &'a str,
    unified: bool,
    cpu: bool,
    memory: bool,
}

impl<'a> Hierarchy<'a> {
    fn of(controllers: &'a str) -> Self {
        let unified = controllers.is_empty();
        let has = |wanted| unified || controllers.split(',').any(|name| name == wanted);
        Self { controllers, unified, cpu: has("cpu"), memory: has("memory") }
    }

    /// Whether the part of a mount record after ` - ` describes this hierarchy.
    fn is_mounted(&self, suffix: &str) -> bool {
        let mut fields = suffix.split_whitespace();
        if fields.next() != Some(if self.unified { "cgroup2" } else { "cgroup" }) {
            return false;
        }
        let options = fields.nth(1).unwrap_or_default();
        self.unified || options.split(',').any(|option| self.controllers.split(',').any(|c| c == option))
    }
}

fn proc_file(path: &str) -> Result<String> {
    fs::read_to_string(path).map_err(|error| runtime(error).context(path))
}

fn field<'a>(text: &'a str, name: &str) -> Result<&'a str> {
    let value = text.lines().find_map(|line| line.strip_prefix(name)).map(str::trim);
    value.ok_or_else(|| invalid(format!("the host does not report {name}")))
}

pub(crate) fn kilobytes(value: &str) -> Result<u64> {
    let value = value.trim().strip_suffix(" kB").ok_or_else(|| invalid("expected a size in kB"))?;
    Ok(number(value)?.saturating_mul(1024))
}

fn number(value: &str) -> Result<u64> {
    value.trim().parse().map_err(runtime)
}

fn read(dir: &Path, file: &str) -> Result<Option<String>> {
    match fs::read_to_string(dir.join(file)) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(runtime(error).context(file)),
    }
}

fn required(dir: &Path, file: &str) -> Result<String> {
    read(dir, file)?.ok_or_else(|| invalid(format!("missing cgroup counter {file}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(cpu_millis: u32) -> HostCapacity {
        let budget = AdmissionBudget { cpu_millis, ram_bytes: 4096, ..AdmissionBudget::default() };
        HostCapacity { budget, ..HostCapacity::default() }
    }

    fn write(root: &Path, files: &[(&str, &str)]) {
        for (path, data) in files {
            let path = root.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, data).unwrap();
        }
    }

    #[test]
    fn nested_v2_limits_apply_together() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write(
            root,
            &[
                ("cpu.max", "6140000 100000"),
                ("memory.max", "100"),
                ("memory.current", "20"),
                ("leaf/cpu.max", "max 100000"),
                ("leaf/memory.max", "95"),
                ("leaf/memory.current", "10"),
                ("leaf/cpu.stat", "usage_usec 78\nthrottled_usec 23\n"),
            ],
        );
        let mount = format!("1 2 0:1 /slice {} rw - cgroup2 cgroup rw", root.display());
        let mut sample = host(128_000);
        sample.constrain(&mount, "0::/slice/leaf").unwrap();
        assert_eq!((sample.cpu_time_us, sample.throttled_us), (Some(78), Some(23)));
        assert_eq!((sample.budget.cpu_millis, sample.budget.ram_bytes), (61_400, 80));

        write(root, &[("leaf/cpu.max", "120000 50000"), ("leaf/memory.current", "111")]);
        sample.constrain(&mount, "0::/slice/leaf").unwrap();
        assert_eq!((sample.budget.cpu_millis, sample.budget.ram_bytes), (2400, 0));

        write(root, &[("leaf/cpu.max", "100 0")]);
        assert!(sample.constrain(&mount, "0::/slice/leaf").is_err());
        assert!(sample.constrain(&mount, "0::/slice/../escape").is_err());
    }

    #[test]
    fn a_namespaced_group_is_limited_too() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("cgroup \\ v2");
        write(&root, &[("cpu.max", "150000\t100000\n"), ("memory.max", "100"), ("memory.current", "20")]);
        let path = root.to_str().unwrap().replace('\\', "\\134").replace(' ', "\\040");
        // The mount names its root as the host sees it, and the process itself from inside.
        for (shown, member) in [("/docker/abc", "0::/"), ("/", "0::/"), ("/docker/a\\040b", "0::/docker/a b")]
        {
            let mut sample = host(4000);
            sample.constrain(&format!("1 2 0:1 {shown} {path} rw - cgroup2 cgroup rw"), member).unwrap();
            assert_eq!((sample.budget.cpu_millis, sample.budget.ram_bytes), (1500, 80), "{shown}");
        }
        let mut sample = host(4000);
        let other = format!("1 2 0:1 /docker/abc {path} rw - cgroup2 cgroup rw");
        sample.constrain(&other, "0::/docker/other").unwrap();
        assert_eq!(sample.budget.cpu_millis, 4000, "a mount of another group says nothing");
        assert!(unescape("a\\04").is_err() && unescape("a\\999").is_err());
    }

    #[test]
    fn v1_controllers_have_their_own_mounts() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            &[
                ("cpu/cpu.cfs_quota_us", "-1"),
                ("cpu/cpu.cfs_period_us", "100000"),
                ("cpu/leaf/cpu.cfs_quota_us", "175000"),
                ("cpu/leaf/cpu.cfs_period_us", "100000"),
                ("ram/memory.limit_in_bytes", "4096"),
                ("ram/memory.usage_in_bytes", "1500"),
                ("ram/leaf/other", ""),
            ],
        );
        let mount = format!(
            "1 2 0:1 / {0}/cpu rw - cgroup cgroup rw,cpu,cpuacct\n2 1 0:3 / {0}/ram rw - cgroup cgroup rw,memory",
            dir.path().display()
        );
        let mut sample = host(3000);
        sample.constrain(&mount, "2:cpu,cpuacct:/leaf\n3:memory:/leaf").unwrap();
        assert_eq!((sample.budget.cpu_millis, sample.budget.ram_bytes), (1750, 2596));
    }
}
