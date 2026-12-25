//! The admission budget for compute leases. A local node admits a lease by
//! its share of the node's scarcest resource, so fractional reservations
//! run side by side. A hosted coordinator only bounds its compute lanes;
//! each node then admits leases against its own capacity.
use tl_core::{Result, invalid};
use tl_job::Capacity;

/// Leases one run may keep in flight, however small each one is.
const MAX_LEASES: usize = 256;

#[derive(Clone, Default)]
pub(crate) enum Budget {
    #[default]
    Lanes,
    Node(Capacity),
}

impl Budget {
    /// Permits the whole budget holds.
    pub(crate) fn total(&self) -> usize {
        match self {
            Self::Lanes => Capacity::COMPUTE_STREAMS,
            Self::Node(_) => Capacity::SHARE as usize,
        }
    }

    /// Permits one lease holds while it runs.
    pub(crate) fn permits(&self, lease: &Capacity) -> Result<u32> {
        match self {
            Self::Lanes => Ok(lease.processes.max(1)),
            Self::Node(node) => {
                lease.share(node).ok_or_else(|| invalid("worker resource request exceeds node capacity"))
            }
        }
    }

    /// How many leases of `lease` fit at once.
    pub(crate) fn leases(&self, lease: &Capacity) -> Result<usize> {
        Ok((self.total() / self.permits(lease)?.max(1) as usize).min(MAX_LEASES))
    }

    /// The local node a lease must fit, if any.
    pub(crate) fn node(&self) -> Option<&Capacity> {
        match self {
            Self::Lanes => None,
            Self::Node(node) => Some(node),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_admits_more_small_leases_than_cpus() {
        let node =
            Capacity { cpu_millis: 4000, ram_bytes: 16 << 30, disk_bytes: 100 << 30, ..Default::default() };
        let budget = Budget::Node(node);
        let default = Capacity::per_process(&Default::default()).unwrap();
        assert_eq!(budget.leases(&default).unwrap(), 4);
        let quarter = Capacity { cpu_millis: 250, ..default.clone() };
        assert_eq!(budget.leases(&quarter).unwrap(), 16);
        // Sixteen quarter leases exhaust the budget together.
        assert!(16 * budget.permits(&quarter).unwrap() as usize <= budget.total());
        assert!(budget.permits(&Capacity { gpu_millis: 500, ..default.clone() }).is_err());
        assert_eq!(Budget::Lanes.permits(&default.times(3)).unwrap(), 3);
    }
}
