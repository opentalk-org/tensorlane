use super::*;

const GB: u64 = 1 << 30;

/// A root holding `proc/self/cgroup` and the given cgroup files under `sys/fs/cgroup`.
fn fake_cgroup(membership: &str, files: &[(&str, &str)]) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    let write = |path: &str, text: &str| {
        let path = root.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write("proc/self/cgroup", membership);
    files.iter().for_each(|(p, text)| write(&format!("sys/fs/cgroup/{p}"), text));
    root
}

#[test]
fn cgroup_limits_v1_v2_and_ancestors() {
    let v2 = fake_cgroup(
        "0::/a/b\n",
        &[
            ("a/cpu.max", "max 100000\n"),
            ("a/b/cpu.max", "6140000 100000\n"),
            ("a/memory.max", "8589934592\n"),
            ("a/b/memory.max", "max\n"),
        ],
    );
    let (l, info) = Limits::read(v2.path(), 128, 64 * GB);
    assert!((l.cpus - 61.4).abs() < 1e-9, "fractional quota: {}", l.cpus);
    assert_eq!(l.memory, 8 * GB, "the tightest ancestor");
    assert!(info.is_some(), "no writable subtree: one INFO line");
    let v1 = fake_cgroup(
        "4:memory:/n\n3:cpu,cpuacct:/n\n",
        &[
            ("cpu,cpuacct/n/cpu.cfs_quota_us", "250000\n"),
            ("cpu,cpuacct/n/cpu.cfs_period_us", "100000\n"),
            ("memory/memory.limit_in_bytes", "9223372036854771712\n"),
            ("memory/n/memory.limit_in_bytes", "3221225472\n"),
        ],
    );
    let (l, _) = Limits::read(v1.path(), 8, 64 * GB);
    assert_eq!((l.cpus, l.memory), (2.5, 3 * GB));
    let none = tempfile::tempdir().unwrap();
    let (l, info) = Limits::read(none.path(), 8, 16 * GB);
    assert_eq!((l.cpus, l.memory), (8.0, 16 * GB), "no cgroup: the host, and the node still starts");
    assert!(info.unwrap().starts_with("INFO"));
}

#[test]
fn profile_sizing_table() {
    let l = |cpus, gpus| Limits { cpus, memory: 64 * GB, gpus, writable: false };
    let s = |p, lim: Limits, left| size(p, &lim, left).unwrap();
    let pm = |x: Sizing| (x.processes, x.memory);
    assert_eq!(pm(s(Profile::Io, l(8.0, 0), 64 * GB)), (16, 2 * GB));
    assert_eq!(s(Profile::Io, l(100.0, 0), 64 * GB).processes, 128, "io: at most 128");
    assert_eq!(pm(s(Profile::Cpu, l(8.0, 0), 64 * GB)), (8, 4 * GB));
    assert_eq!(s(Profile::Cpu, l(8.0, 0), 8 * GB).memory, GB, "implicit workers share what is left");
    assert_eq!(s(Profile::Cpu, l(0.5, 0), 8 * GB).processes, 1);
    assert_eq!(s(Profile::Gpu, l(8.0, 2), 64 * GB).processes, 2, "gpu: one per GPU");
    assert!(size(Profile::Gpu, &l(8.0, 0), 64 * GB).is_err(), "gpu with no GPU");
    let vars = |s: &Sizing| s.env.iter().find(|(k, _)| k == "OMP_NUM_THREADS").unwrap().1.clone();
    assert_eq!(vars(&s(Profile::Cpu, l(8.0, 0), 64 * GB)), "1");
    assert_eq!(vars(&s(Profile::Gpu, l(8.0, 2), 64 * GB)), "4", "threads follow the worker's CPUs");
    assert!("io".parse::<Profile>().unwrap() == Profile::Io && "fast".parse::<Profile>().is_err());
    assert_eq!(default_profile(None, 0).unwrap(), Profile::Cpu);
    assert_eq!(default_profile(None, 1).unwrap(), Profile::Gpu, "auto-expose GPU when present");
    assert_eq!(default_profile(Some("cpu"), 2).unwrap(), Profile::Cpu, "explicit profile wins");
    assert_eq!(rss_cap(16 * GB, 200 << 20), 65, "tiny ETL op scales wide");
    assert_eq!(rss_cap(16 * GB, 6 * GB), 2, "6 GB model on 16 GB node caps at 2");
    assert_eq!(rss_cap(12 * GB, 10 * GB), 1, "10 GB model on 12 GB node stays at 1");
    assert_eq!(rss_cap(0, 6 * GB), usize::MAX);
    assert_eq!(rss_cap(16 * GB, 0), usize::MAX);
}

#[tokio::test]
async fn throttle_at_80_percent() {
    let g = Gate::default();
    let calm = Pressure { rss: 7, budget: 10, disk_used: 1, disk_total: 10, queued: 1, queue_target: 4 };
    for (rss, disk_used, queued) in [(9, 1, 1), (7, 9, 1), (7, 1, 5)] {
        let over = Pressure { rss, disk_used, queued, ..calm };
        g.set(&over);
        assert!(g.why().is_some(), "{over:?} throttles");
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), g.admit()).await.is_err());
    }
    let waiting = tokio::spawn(g.clone().admit_owned());
    g.set(&calm);
    waiting.await.unwrap();
    // The monitor kills a worker over its `memory=`, then the largest while the rest is over budget.
    let (rss, limits) = ([(1, 5), (2, 9), (3, 4)].into(), [(1, 4), (2, 0), (3, 0)].into());
    assert_eq!(victims(&rss, &limits, 10), vec![1, 2]);
    assert_eq!(victims(&rss, &limits, 0), vec![1]);
    // Temp disk counts from the space free at start, not the whole (maybe nearly full) filesystem.
    let (dir, over) = (std::env::temp_dir(), |(u, t)| Pressure { disk_used: u, disk_total: t, ..calm });
    let (start, at) = (Disk::open(&dir).unwrap().reading(), |free| Disk::at(&dir, free).reading());
    assert!(start.1 > 0 && over(start).why().is_none(), "a full disk is not over at start: {start:?}");
    assert!(over(at(start.1 / 4)).why().is_none() && over(at(start.1 * 10)).why().is_some());
}

impl Disk {
    pub(crate) fn at(root: &Path, free: u64) -> Disk {
        Disk { root: root.to_owned(), free }
    }
}

impl Gate {
    pub(crate) fn why(&self) -> Option<String> {
        self.0.borrow().clone()
    }

    async fn admit_owned(self) {
        self.admit().await
    }
}
