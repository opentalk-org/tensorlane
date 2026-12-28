//! Resource reservations. Each worker process reserves the `cpu`, `ram`,
//! `disk`, `gpus` and `vram` tune hints of its operation or actor, by default
//! one CPU, 1 GiB of RAM, 4 GiB of scratch and no GPU. A lease reserves the
//! sum over its processes. Admission checks every resource at once, so a
//! lease never holds one resource while it waits for another.
use super::*;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capacity {
    pub cpu_millis: u32,
    /// GPU share in thousandths of a device.
    pub gpu_millis: u32,
    pub ram_bytes: u64,
    pub disk_bytes: u64,
    /// GPU memory. Admission only: no per-process limit exists.
    pub vram_bytes: u64,
    /// Worker processes that split a lease's reservation equally. Zero
    /// describes node capacity rather than a lease.
    pub processes: u32,
}

impl Capacity {
    // Separate control, SQL, and peer lanes from the compute leases.
    pub const COMPUTE_STREAMS: usize = 8;
    pub const NODE_STREAMS: usize = Self::COMPUTE_STREAMS + 3;
    pub const DEFAULT_RAM: u64 = 1 << 30;
    pub const DEFAULT_DISK: u64 = 4 << 30;
    /// Scratch quantum for node lanes and scratch grants.
    pub const SLOT_BYTES: u64 = 512 << 20;
    /// `share` measures a node's dominant resource in millionths.
    pub const SHARE: u32 = 1_000_000;
    const MAX_PROCESSES: u64 = 64;

    /// One worker process's reservation, from operation or actor hints.
    pub fn per_process(hints: &tl_graph::TuneHints) -> Result<Self> {
        let thousandths = |key: &str, default: f64| -> Result<u32> {
            let value = hints
                .get(key)
                .map_or(Ok(default), |v| v.parse::<f64>())
                .map_err(|_| invalid(format!("invalid tune {key}")))?;
            if !(0.0..=4096.0).contains(&value) {
                return Err(invalid(format!("invalid tune {key}")));
            }
            Ok((value * 1000.0).round() as u32)
        };
        let bytes = |key: &str, default: u64| -> Result<u64> {
            hints
                .get(key)
                .map_or(Ok(default), |v| v.parse().map_err(|_| invalid(format!("invalid tune {key}"))))
        };
        let one = Self {
            cpu_millis: thousandths("cpu", 1.0)?,
            gpu_millis: thousandths("gpus", 0.0)?,
            ram_bytes: bytes("ram", Self::DEFAULT_RAM)?,
            disk_bytes: bytes("disk", Self::DEFAULT_DISK)?,
            vram_bytes: bytes("vram", 0)?,
            processes: 1,
        };
        if one.cpu_millis == 0 || one.ram_bytes == 0 || one.disk_bytes == 0 {
            return Err(invalid("a worker process needs CPU, RAM and scratch"));
        }
        Ok(one)
    }

    /// The reservation of one stage's lease. With a local `node`, replicas
    /// shrink to what fits it at once; hosted placement checks each node.
    pub fn for_stage(op: &OpNode, node: Option<&Capacity>, workers: usize) -> Result<Self> {
        let one = Self::per_process(&op.hints)?;
        let fits = node.map_or(Self::MAX_PROCESSES, |n| one.copies(n));
        if fits == 0 {
            return Err(invalid("worker resource request exceeds node capacity"));
        }
        // Page-parallel SQL on a complete input takes a second CPU share.
        if matches!(op.kind, OpKind::Sql(_)) {
            let wide = workers >= 2
                && node.is_none_or(|n| Self { cpu_millis: 2 * one.cpu_millis, ..one.clone() }.copies(n) > 0);
            return Ok(Self { cpu_millis: one.cpu_millis * (1 + u32::from(wide)), ..one });
        }
        let processes = if op.replicable() {
            op.hints
                .get("replicas")
                .map_or(Ok(1), |v| v.parse::<u64>().map_err(|_| invalid("invalid replica count")))?
        } else {
            1
        };
        let processes = processes.min(Self::MAX_PROCESSES).min(workers as u64).min(fits).max(1) as u32;
        Ok(one.times(processes))
    }

    /// `processes` equal reservations of a one-process `self`.
    pub fn times(&self, processes: u32) -> Self {
        let n = u64::from(processes);
        Self {
            cpu_millis: self.cpu_millis.saturating_mul(processes),
            gpu_millis: self.gpu_millis.saturating_mul(processes),
            ram_bytes: self.ram_bytes.saturating_mul(n),
            disk_bytes: self.disk_bytes.saturating_mul(n),
            vram_bytes: self.vram_bytes.saturating_mul(n),
            processes,
        }
    }

    /// How many copies of `self` fit `node` at once.
    pub fn copies(&self, node: &Capacity) -> u64 {
        [
            (u64::from(self.cpu_millis), u64::from(node.cpu_millis)),
            (u64::from(self.gpu_millis), u64::from(node.gpu_millis)),
            (self.ram_bytes, node.ram_bytes),
            (self.disk_bytes, node.disk_bytes),
            (self.vram_bytes, node.vram_bytes),
        ]
        .into_iter()
        .filter(|(need, _)| *need != 0)
        .map(|(need, total)| total / need)
        .min()
        .unwrap_or(Self::MAX_PROCESSES)
    }

    /// The fraction of `node`'s scarcest resource this reservation takes, in
    /// millionths, or `None` if it can never fit. Shares round down so that
    /// `k` leases that fit the node also fit one budget of `SHARE`; rounding
    /// can admit at most one millionth of the node per lease beyond it.
    pub fn share(&self, node: &Capacity) -> Option<u32> {
        let part = |need: u64, total: u64| match need {
            0 => Some(0),
            _ if need > total => None,
            _ => Some((u128::from(need) * u128::from(Self::SHARE) / u128::from(total)).max(1) as u32),
        };
        [
            part(u64::from(self.cpu_millis), u64::from(node.cpu_millis)),
            part(u64::from(self.gpu_millis), u64::from(node.gpu_millis)),
            part(self.ram_bytes, node.ram_bytes),
            part(self.disk_bytes, node.disk_bytes),
            part(self.vram_bytes, node.vram_bytes),
        ]
        .into_iter()
        .try_fold(1, |max, part| part.map(|p| p.max(max)))
    }

    /// Lanes a hosted node offers: one GiB of RAM per lease after a query
    /// reserve, one CPU for control, and a scratch quantum per lease.
    pub fn compute_slots(&self) -> usize {
        let ram = self.ram_bytes.saturating_sub(512 << 20);
        let slots = (ram >> 30).max(u64::from(ram >= 512 << 20));
        slots
            .min(u64::from(self.cpu_millis / 1000).saturating_sub(1))
            .min(self.disk_bytes >> 29)
            .min(Self::COMPUTE_STREAMS as u64) as usize
    }

    /// Whole CPUs for in-process parallel work such as SQL, at least one.
    pub fn threads(&self) -> usize {
        self.cpu_millis.div_ceil(1000).max(1) as usize
    }

    /// The inventory entry of a live node that offers `self`, its latest
    /// usage sample and lease state, seen by the coordinator at
    /// `last_seen_ms`. A node reports zero VRAM when it has no device or a
    /// device does not report its memory, so zero is listed as unknown.
    pub fn inventory(
        &self,
        usage: tl_run::NodeUsage,
        slots: usize,
        available: usize,
        last_seen_ms: u64,
    ) -> tl_run::NodeCapacity {
        tl_run::NodeCapacity {
            usage,
            cpu_millis: self.cpu_millis,
            ram_bytes: self.ram_bytes,
            disk_bytes: self.disk_bytes,
            gpu_millis: self.gpu_millis,
            gpus: self.gpu_millis / 1000,
            vram_bytes: (self.gpu_millis != 0 && self.vram_bytes != 0).then_some(self.vram_bytes),
            slots,
            available,
            last_seen_ms,
            health: tl_run::NodeHealth::of(slots, available),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hints(pairs: &[(&str, &str)]) -> tl_graph::TuneHints {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn defaults_and_fractional_hints() {
        let one = Capacity::per_process(&hints(&[])).unwrap();
        assert_eq!(
            (one.cpu_millis, one.ram_bytes, one.disk_bytes, one.gpu_millis),
            (1000, 1 << 30, 4 << 30, 0)
        );
        let small =
            Capacity::per_process(&hints(&[("cpu", "0.25"), ("gpus", "0.5"), ("vram", "1024")])).unwrap();
        assert_eq!((small.cpu_millis, small.gpu_millis, small.vram_bytes), (250, 500, 1024));
        for bad in [("cpu", "0"), ("cpu", "-1"), ("ram", "0"), ("ram", "1.5"), ("gpus", "x")] {
            assert!(Capacity::per_process(&hints(&[bad])).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn quarter_cpu_leases_share_one_budget_until_ram_runs_out() {
        let node =
            Capacity { cpu_millis: 4000, ram_bytes: 8 << 30, disk_bytes: 100 << 30, ..Default::default() };
        let quarter = Capacity::per_process(&hints(&[("cpu", "0.25"), ("ram", "268435456")])).unwrap();
        // 16 quarter-CPU leases fit 4 CPUs; their RAM uses half the node.
        assert_eq!(quarter.copies(&node), 16);
        assert_eq!(quarter.share(&node), Some(Capacity::SHARE / 16));
        let default = Capacity::per_process(&hints(&[])).unwrap();
        assert_eq!(default.share(&node), Some(Capacity::SHARE / 4));
        // RAM becomes the scarcest resource for a 4 GiB lease.
        let wide = Capacity { ram_bytes: 4 << 30, ..quarter.clone() };
        assert_eq!(wide.share(&node), Some(Capacity::SHARE / 2));
        assert_eq!(Capacity { gpu_millis: 1, ..quarter }.share(&node), None);
    }

    #[test]
    fn as_many_leases_fit_the_budget_as_fit_the_node() {
        // One CPU of six does not divide a million evenly; six leases fit.
        for cpus in 1..=64 {
            let node = Capacity {
                cpu_millis: cpus * 1000,
                ram_bytes: 1 << 40,
                disk_bytes: 1 << 50,
                ..Default::default()
            };
            let one = Capacity::per_process(&hints(&[])).unwrap();
            let share = one.share(&node).unwrap();
            assert_eq!(Capacity::SHARE / share, cpus, "{cpus} CPUs");
        }
    }

    #[test]
    fn replicas_multiply_per_process_reservations() {
        let one = Capacity::per_process(&hints(&[("cpu", "0.5")])).unwrap();
        let three = one.times(3);
        assert_eq!((three.cpu_millis, three.ram_bytes, three.processes), (1500, 3 << 30, 3));
        assert_eq!(three.threads(), 2);
    }

    #[test]
    fn registered_capacity_lists_in_scheduler_units() {
        use tl_run::NodeHealth;
        // What a node reports when it joins: half a device and its memory.
        let joined = Capacity {
            cpu_millis: 2500,
            gpu_millis: 500,
            ram_bytes: 8 << 30,
            disk_bytes: 64 << 30,
            vram_bytes: 24 << 30,
            processes: 0,
        };
        let usage = tl_run::NodeUsage { available_ram_bytes: 6 << 30, ..Default::default() };
        let node = joined.inventory(usage, 4, 3, 1_766_000_000_123);
        assert_eq!((node.cpu_millis, node.ram_bytes, node.disk_bytes), (2500, 8 << 30, 64 << 30));
        assert_eq!((node.gpu_millis, node.vram_bytes), (500, Some(24 << 30)));
        assert_eq!((node.slots, node.available, node.last_seen_ms), (4, 3, 1_766_000_000_123));
        assert_eq!((node.health, node.usage.available_ram_bytes), (NodeHealth::Ready, 6 << 30));
        let json = serde_json::to_value(&node).unwrap();
        assert_eq!((json["gpu_millis"].as_u64(), json["health"].as_str()), (Some(500), Some("ready")));
        assert_eq!((node.gpus, json["gpus"].as_u64()), (0, Some(0)));
    }

    #[test]
    fn unknown_vram_is_null_never_zero() {
        let cpu =
            Capacity { cpu_millis: 1000, ram_bytes: 1 << 30, disk_bytes: 1 << 30, ..Default::default() };
        // No GPU: zero devices is known, their memory is not.
        let none = cpu.inventory(Default::default(), 1, 1, 1);
        assert_eq!((none.gpu_millis, none.vram_bytes), (0, None));
        // A device that does not report memory makes the node report zero.
        let silent = Capacity { gpu_millis: 2000, ..cpu.clone() }.inventory(Default::default(), 1, 1, 1);
        assert_eq!((silent.gpu_millis, silent.vram_bytes), (2000, None));
        // Without a device there is no GPU memory to list.
        let orphan = Capacity { vram_bytes: 1 << 30, ..cpu }.inventory(Default::default(), 1, 1, 1);
        assert_eq!(orphan.vram_bytes, None);
        let json = serde_json::to_value(&none).unwrap();
        assert!(json["vram_bytes"].is_null(), "{json}");
        let back: tl_run::NodeCapacity = serde_json::from_value(json).unwrap();
        assert_eq!(back.vram_bytes, None);
    }

    #[test]
    fn health_follows_lease_state() {
        use tl_run::NodeHealth::{Busy, Closed, Ready};
        let node =
            Capacity { cpu_millis: 4000, ram_bytes: 8 << 30, disk_bytes: 8 << 30, ..Default::default() };
        let state = |slots, available| node.inventory(Default::default(), slots, available, 7).health;
        // Leases take slots one by one, then return them.
        let taken: Vec<_> = (0..=3).rev().map(|available| state(3, available)).collect();
        assert_eq!(taken, [Ready, Ready, Ready, Busy]);
        assert_eq!(state(3, 1), Ready);
        // `tl node --scale ops=0`, or a node too small for one default lease.
        assert_eq!((state(0, 0), state(0, 2)), (Closed, Closed));
        assert_eq!(serde_json::to_value(Closed).unwrap(), "closed");
        assert_eq!(serde_json::to_value(Busy).unwrap(), "busy");
    }
}
