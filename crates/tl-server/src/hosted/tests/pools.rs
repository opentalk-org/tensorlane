//! Explicit pools override label hints and reserve their GPUs first.
use super::*;
use tl_job::{Capacity, WorkerId};

fn node(labels: &[&str], gpus: u32) -> Heartbeat {
    Heartbeat {
        worker: WorkerId("gpu-host".into()),
        region: "test".into(),
        labels: labels.iter().map(|l| (*l).to_owned()).collect(),
        abi: String::new(),
        free: Capacity {
            cpu_millis: 4000,
            gpu_millis: gpus * 1000,
            ram_bytes: 8 << 30,
            disk_bytes: 1 << 30,
            ..Default::default()
        },
        warm_ops: Default::default(),
        warm_artifacts: Default::default(),
        peer_addr: String::new(),
        can_build_rust: false,
    }
}

fn pools(spec: serde_json::Value) -> Map<String, Pool> {
    serde_json::from_value(spec).unwrap()
}

#[test]
fn implicit_gpu_profile_uses_only_unreserved_devices() {
    let loopback = IpAddr::from([127, 0, 0, 1]);
    let explicit = pools(serde_json::json!({"train": {"labels": ["a100"], "gpu": 1}}));
    let (one, trusted) = select(&explicit, loopback, &node(&["a100", "gpu", "fast"], 1));
    assert!(trusted);
    assert_eq!(one, Map::from([("train".into(), 1), ("a100".into(), 0), ("fast".into(), 0)]));
    let (two, _) = select(&explicit, loopback, &node(&["a100", "gpu"], 2));
    assert_eq!(two, Map::from([("train".into(), 1), ("a100".into(), 0), ("gpu".into(), 1)]));
    // No explicit pool admits the node, so its labels confer nothing.
    let (none, _) = select(&explicit, loopback, &node(&["gpu"], 4));
    assert!(none.is_empty());
    let (labels, _) = select(&Map::new(), loopback, &node(&["gpu"], 1));
    assert_eq!(labels, Map::from([("gpu".into(), 1)]));
}

#[test]
fn a_pool_name_is_never_an_implicit_label_profile() {
    let remote = IpAddr::from([10, 0, 0, 7]);
    let explicit = pools(serde_json::json!({"gpu": {"labels": ["fast"], "gpu": 2}}));
    let (profiles, trusted) = select(&explicit, remote, &node(&["fast", "gpu"], 2));
    assert!(!trusted);
    assert_eq!(profiles, Map::from([("gpu".into(), 2), ("fast".into(), 0)]));
    let (denied, _) = select(&explicit, remote, &node(&["fast", "gpu"], 1));
    assert!(denied.is_empty());
}
