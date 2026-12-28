//! Read initial host and ancestor constraints once when joining.
//! The owner accounts for occupied slots separately.
use std::{fs, path::Path};
use tl_core::{Result, invalid, runtime};
use tl_job::Capacity;
use tl_run::NodeUsage;

pub fn local_capacity(root: &Path) -> Result<Capacity> {
    Ok(sample(root)?.0)
}

pub fn usage(root: &Path, diagnose: bool) -> Result<NodeUsage> {
    use std::{sync::Mutex, time::Instant};
    // An embedded host serves one project. Share the OS sample across
    // watchers, but take fresh atomic transfer counters on every read.
    static LAST: Mutex<Option<(Instant, std::path::PathBuf, NodeUsage)>> = Mutex::new(None);
    let mut last = LAST.lock().map_err(runtime)?;
    let mut value = if let Some((at, path, stats)) = &*last
        && path == root
        && at.elapsed().as_secs() == 0
    {
        stats.clone()
    } else {
        let (_, stats) = sample(root)?;
        *last = Some((Instant::now(), root.into(), stats.clone()));
        stats
    };
    drop(last);
    if diagnose {
        value.build_cache = Some(crate::build::audit()?)
    }
    (value.channel_read_bytes, value.channel_written_bytes) = tl_net::traffic();
    value.input_rows = crate::assigned::activity::fetched()?;
    tl_pack::take_node_traffic(&mut value);
    Ok(value)
}

fn sample(root: &Path) -> Result<(Capacity, NodeUsage)> {
    let disk = rustix::fs::statvfs(root).map_err(runtime)?;
    let memory = fs::read_to_string("/proc/meminfo").map_err(runtime)?;
    let ram = memory
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))
        .and_then(|v| v.trim().strip_suffix(" kB"))
        .ok_or_else(|| invalid("missing available memory"))?;
    // available_parallelism rounds quotas to whole cores. Count the affinity
    // mask first so a fractional ancestor quota survives in the offer.
    let status = fs::read_to_string("/proc/self/status").map_err(runtime)?;
    let mask = status
        .lines()
        .find_map(|l| l.strip_prefix("Cpus_allowed:"))
        .ok_or_else(|| invalid("missing CPU affinity"))?;
    let mut cpus = 0;
    for word in mask.trim().split(',') {
        cpus += u32::from_str_radix(word, 16).map_err(runtime)?.count_ones();
    }
    let mut available = Capacity {
        cpu_millis: cpus * 1000,
        ram_bytes: number(ram)?.saturating_mul(1024),
        disk_bytes: disk.f_bavail.saturating_mul(disk.f_frsize),
        gpu_millis: crate::process::gpu::count() * 1000,
        vram_bytes: crate::process::gpu::vram(),
        processes: 0,
    };
    let mounts = fs::read_to_string("/proc/self/mountinfo").map_err(runtime)?;
    let groups = fs::read_to_string("/proc/self/cgroup").map_err(runtime)?;
    let mut stats = constrain(&mut available, &mounts, &groups)?;
    stats.free_disk_bytes = available.disk_bytes;
    stats.available_ram_bytes = available.ram_bytes;
    let rss = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|v| v.trim().strip_suffix(" kB"))
        .ok_or_else(|| invalid("missing resident memory"))?;
    stats.resident_bytes = number(rss)?.saturating_mul(1024);
    Ok((available, stats))
}

fn number(value: &str) -> Result<u64> {
    value.trim().parse().map_err(runtime)
}

fn read(directory: &Path, file: &str) -> Result<Option<String>> {
    match fs::read_to_string(directory.join(file)) {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(runtime(e)),
    }
}

fn cpu(cap: &mut Capacity, quota: &str, period: &str) -> Result<()> {
    if matches!(quota.trim(), "max" | "-1") {
        return Ok(());
    }
    let limit = number(quota)?
        .saturating_mul(1000)
        .checked_div(number(period)?)
        .ok_or_else(|| invalid("invalid cgroup CPU period"))?;
    cap.cpu_millis = u64::from(cap.cpu_millis).min(limit) as u32;
    Ok(())
}

fn required(dir: &Path, file: &str) -> Result<String> {
    read(dir, file)?.ok_or_else(|| invalid(format!("missing cgroup counter {file}")))
}

fn constrain(cap: &mut Capacity, mounts: &str, groups: &str) -> Result<NodeUsage> {
    let mut stats = NodeUsage::default();
    for record in groups.lines() {
        let (_, tail) = record.split_once(':').ok_or_else(|| invalid("invalid cgroup record"))?;
        let (hierarchy, member) = tail.split_once(':').ok_or_else(|| invalid("invalid cgroup membership"))?;
        let unified = hierarchy.is_empty();
        let cpu_limit = unified || hierarchy.split(',').any(|name| name == "cpu");
        let memory_limit = unified || hierarchy.split(',').any(|name| name == "memory");
        if !cpu_limit && !memory_limit {
            continue;
        }
        for line in mounts.lines() {
            let Some((prefix, suffix)) = line.split_once(" - ") else { continue };
            let mut fields = suffix.split_whitespace();
            if fields.next() != Some(if unified { "cgroup2" } else { "cgroup" }) {
                continue;
            }
            let options = fields.nth(1).unwrap_or_default();
            if !unified && !options.split(',').any(|s| hierarchy.split(',').any(|n| n == s)) {
                continue;
            }
            let mut paths = prefix.split_whitespace().skip(3);
            let Some((root, mount)) = paths.next().zip(paths.next()) else {
                return Err(invalid("invalid controller mount"));
            };
            let mount = Path::new(mount);
            let Ok(relative) = Path::new(member).strip_prefix(root) else { continue };
            if relative.components().any(|c| !matches!(c, std::path::Component::Normal(_))) {
                return Err(invalid("invalid cgroup path"));
            }
            let current = mount.join(relative);
            if cpu_limit && let Some(data) = read(&current, "cpu.stat")? {
                for line in data.lines() {
                    match line.split_once(' ') {
                        Some(("usage_usec", value)) => stats.cpu_time_us = Some(number(value)?),
                        Some(("throttled_usec", value)) => stats.throttled_us = Some(number(value)?),
                        Some(("throttled_time", value)) => stats.throttled_us = Some(number(value)? / 1000),
                        _ => (),
                    }
                }
            }
            for dir in current.ancestors().take_while(|d| d.starts_with(mount)) {
                if unified {
                    if let Some(pair) = read(dir, "cpu.max")? {
                        let (quota, period) =
                            pair.trim().split_once(' ').ok_or_else(|| invalid("invalid CPU quota"))?;
                        cpu(cap, quota, period)?;
                    }
                } else if cpu_limit && let Some(quota) = read(dir, "cpu.cfs_quota_us")? {
                    cpu(cap, &quota, &required(dir, "cpu.cfs_period_us")?)?;
                }
                let (bound, usage) = if unified {
                    ("memory.max", "memory.current")
                } else {
                    ("memory.limit_in_bytes", "memory.usage_in_bytes")
                };
                if memory_limit
                    && let Some(limit) = read(dir, bound)?
                    && limit.trim() != "max"
                {
                    let free = number(&limit)?.saturating_sub(number(&required(dir, usage)?)?);
                    cap.ram_bytes = cap.ram_bytes.min(free);
                }
            }
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_quotas_and_exhaustion() -> Result<()> {
        let d = tempfile::tempdir().map_err(runtime)?;
        let root = d.path();
        let write = |path: &str, data: &str| fs::write(root.join(path), data).map_err(runtime);
        fs::create_dir(root.join("leaf")).map_err(runtime)?;
        write("cpu.max", "6140000 100000")?;
        write("leaf/cpu.max", "max 100000")?;
        write("memory.max", "100")?;
        write("memory.current", "20")?;
        write("leaf/memory.max", "95")?;
        write("leaf/memory.current", "10")?;
        let mount = format!("1 2 0:1 /slice {} rw - cgroup2 cgroup rw", root.display());
        let mut cap = Capacity { cpu_millis: 128000, ram_bytes: 4096, disk_bytes: 300, ..Default::default() };
        write("leaf/cpu.stat", "usage_usec 78\nthrottled_usec 23\n")?;
        let stats = constrain(&mut cap, &mount, "0::/slice/leaf")?;
        assert_eq!((stats.cpu_time_us, stats.throttled_us), (Some(78), Some(23)));
        assert_eq!((cap.cpu_millis, cap.ram_bytes), (61400, 80));
        write("leaf/cpu.max", "120000 50000")?;
        write("leaf/memory.current", "111")?;
        constrain(&mut cap, &mount, "0::/slice/leaf")?;
        assert_eq!((cap.cpu_millis, cap.ram_bytes), (2400, 0));
        write("leaf/cpu.max", "100 0")?;
        assert!(constrain(&mut cap, &mount, "0::/slice/leaf").is_err());
        assert!(constrain(&mut cap, &mount, "0::/slice/../escape").is_err());
        Ok(())
    }

    #[test]
    fn separate_v1_controller_mounts() -> Result<()> {
        let d = tempfile::tempdir().map_err(runtime)?;
        let root = d.path();
        for folder in ["cpu", "ram", "cpu/leaf", "ram/leaf"] {
            fs::create_dir(root.join(folder)).map_err(runtime)?;
        }
        let write = |path: &str, data: &str| fs::write(root.join(path), data).map_err(runtime);
        write("cpu/cpu.cfs_quota_us", "-1")?;
        write("cpu/cpu.cfs_period_us", "100000")?;
        write("cpu/leaf/cpu.cfs_quota_us", "175000")?;
        write("cpu/leaf/cpu.cfs_period_us", "100000")?;
        write("ram/memory.limit_in_bytes", "4096")?;
        write("ram/memory.usage_in_bytes", "1500")?;
        let mount = format!(
            "1 2 0:1 / {0}/cpu rw - cgroup cgroup rw,cpu,cpuacct\n2 1 0:3 / {0}/ram rw - cgroup cgroup rw,memory",
            root.display()
        );
        let mut cap = Capacity { cpu_millis: 3000, ram_bytes: 4096, disk_bytes: 300, ..Default::default() };
        constrain(&mut cap, &mount, "2:cpu,cpuacct:/leaf\n3:memory:/leaf")?;
        assert_eq!((cap.cpu_millis, cap.ram_bytes), (1750, 2596));
        Ok(())
    }
}
