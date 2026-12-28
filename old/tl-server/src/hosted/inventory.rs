//! Joined nodes as resource inspection, run telemetry and the Workbench
//! Fleet page see them. A node leaves this list, like placement, as soon as
//! its heartbeat misses the deadline, it drains or its dispatch lane closes.
use super::Nodes;
use std::{
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};
use tl_core::{Result, invalid, runtime};
use tl_job::Capacity;

/// An accepted heartbeat: the node's offer, its requested slots (`None`
/// drains), its usage sample and the coordinator's clock, in Unix ms, when
/// the beat was accepted.
pub(super) type Beat = (tl_job::Heartbeat, Option<usize>, tl_run::NodeUsage, u64);

/// Parse and bound one heartbeat frame from an authorized node.
pub(super) fn accept(data: &[u8]) -> Result<Beat> {
    let (node, slots, mut usage, rows): (
        tl_job::Heartbeat,
        Option<usize>,
        tl_run::NodeUsage,
        tl_core::Map<tl_run::RunId, u64>,
    ) = serde_json::from_slice(data).map_err(runtime)?;
    usage.input_rows = rows;
    let capacity = &node.free;
    if usage.input_rows.len() > Capacity::COMPUTE_STREAMS
        || usage.input_rows.keys().any(|id| id.len() > 128)
        || usage.build_cache.is_some()
        || capacity.cpu_millis < 1000
        || capacity.ram_bytes < 512 << 20
        || (!node.peer_addr.is_empty() && node.peer_addr.parse::<SocketAddr>().is_err())
        || node.warm_artifacts.len() > 512
        || node.warm_ops.len() > Capacity::COMPUTE_STREAMS
    {
        return Err(invalid("insufficient node resources"));
    }
    let seen = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?;
    Ok((node, slots, usage, seen.as_millis() as u64))
}

impl Nodes {
    pub(super) fn inventory(&self) -> tl_core::Map<String, tl_run::NodeCapacity> {
        let workers = self.0.lock().unwrap();
        let active = workers.iter().filter(|w| !w.query.is_closed());
        active
            .map(|w| {
                // A slot is free while no lease holds its session.
                let slots = w.compute.iter().take(w.slots);
                let available = slots.filter(|slot| slot.try_lock().is_ok_and(|s| s.is_some())).count();
                (w.id.clone(), w.limits.inventory(w.usage.clone(), w.slots, available, w.seen_ms))
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "tests/inventory.rs"]
mod tests;
