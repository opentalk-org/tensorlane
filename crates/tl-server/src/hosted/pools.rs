//! Node names, labels and region select work, but never confer trust.
//! Host restrictions refer to the TCP peer, not the advertised hostname.
use std::net::IpAddr;
use tl_core::{Map, Set};
use tl_job::Heartbeat;

#[derive(Clone, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Pool {
    host: Option<IpAddr>,
    hosts: Set<IpAddr>,
    node: Option<String>,
    nodes: Set<String>,
    labels: Set<String>,
    region: Option<String>,
    cpu: u32,
    gpu: u32,
    ram_bytes: u64,
    disk_bytes: u64,
}

impl Pool {
    fn accepts(&self, ip: IpAddr, node: &Heartbeat) -> bool {
        let cap = &node.free;
        self.host.is_none_or(|v| v == ip)
            && (self.hosts.is_empty() || self.hosts.contains(&ip))
            && self.node.as_ref().is_none_or(|v| v == &node.worker.0)
            && (self.nodes.is_empty() || self.nodes.contains(&node.worker.0))
            && self.labels.is_subset(&node.labels)
            && self.region.as_ref().is_none_or(|v| v == &node.region)
            && cap.cpu_millis / 1000 >= self.cpu
            && cap.gpu_millis / 1000 >= self.gpu
            && cap.ram_bytes >= self.ram_bytes
            && cap.disk_bytes >= self.disk_bytes
    }
}

pub(super) fn select(pools: &Map<String, Pool>, ip: IpAddr, node: &Heartbeat) -> (Map<String, u32>, bool) {
    let mut trusted = ip.is_loopback();
    let mut profiles = Map::new();
    for (name, pool) in pools {
        if pool.accepts(ip, node) {
            profiles.insert(name.clone(), pool.gpu);
            trusted |= pool.hosts.contains(&ip) || pool.host == Some(ip);
        }
    }
    // Labels may supply an implicit profile only on an admitted node and
    // only when no server-defined pool reserves that name. An implicit GPU
    // profile sizes from devices left after the explicit pools' reservations.
    let remaining = (node.free.gpu_millis / 1000).saturating_sub(profiles.values().sum());
    if pools.is_empty() || !profiles.is_empty() {
        profiles.extend(
            node.labels
                .iter()
                .filter(|label| !pools.contains_key(*label) && (label.as_str() != "gpu" || remaining > 0))
                .map(|name| (name.clone(), u32::from(name == "gpu"))),
        );
    }
    (profiles, trusted)
}

#[cfg(test)]
#[path = "tests/pools.rs"]
mod tests;
