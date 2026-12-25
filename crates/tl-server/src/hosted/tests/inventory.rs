//! A joined node's heartbeat, as `tl-node` sends it, reaches the inventory
//! in the scheduler's units and stamped with the coordinator's clock.
use super::*;
use tl_job::{Heartbeat, WorkerId};
use tl_run::{NodeHealth, NodeUsage};

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

/// The frame `tl-node` `join::maintain` sends: offer, slots, usage, rows.
fn frame(gpu_millis: u32, vram_bytes: u64, slots: Option<usize>) -> Vec<u8> {
    let node = Heartbeat {
        worker: WorkerId("gpu-host".into()),
        region: "test".into(),
        labels: ["gpu".to_owned()].into(),
        abi: String::new(),
        free: Capacity {
            cpu_millis: 4000,
            gpu_millis,
            ram_bytes: 8 << 30,
            disk_bytes: 16 << 30,
            vram_bytes,
            processes: 0,
        },
        warm_ops: Default::default(),
        warm_artifacts: Default::default(),
        peer_addr: String::new(),
        can_build_rust: false,
    };
    let stats = NodeUsage { available_ram_bytes: 6 << 30, ..Default::default() };
    serde_json::to_vec(&(&node, slots, &stats, &stats.input_rows)).unwrap()
}

#[test]
fn heartbeat_registers_capacity_and_last_seen() {
    let before = now_ms();
    let (node, slots, usage, seen) = accept(&frame(500, 0, Some(3))).unwrap();
    let after = now_ms();
    assert!((before..=after).contains(&seen), "{before} {seen} {after}");
    // Placement keeps the join offer as the node's limits.
    let listed = node.free.inventory(usage, slots.unwrap(), 3, seen);
    assert_eq!((listed.cpu_millis, listed.ram_bytes, listed.disk_bytes), (4000, 8 << 30, 16 << 30));
    // Half a device whose memory the node could not read: unknown, not 0.
    assert_eq!((listed.gpu_millis, listed.gpus, listed.vram_bytes), (500, 0, None));
    assert_eq!((listed.usage.available_ram_bytes, listed.health), (6 << 30, NodeHealth::Ready));
    assert_eq!(listed.last_seen_ms, seen);

    std::thread::sleep(std::time::Duration::from_millis(3));
    let (next, change, usage, later) = accept(&frame(2000, 48 << 30, Some(0))).unwrap();
    assert!(later > seen, "a later heartbeat did not advance last seen");
    let listed = next.free.inventory(usage, change.unwrap(), 0, later);
    assert_eq!((listed.gpu_millis, listed.vram_bytes), (2000, Some(48 << 30)));
    assert_eq!((listed.last_seen_ms, listed.health), (later, NodeHealth::Closed));
}

#[test]
fn rejected_heartbeat_is_never_seen() {
    let mut node: serde_json::Value = serde_json::from_slice(&frame(0, 0, Some(1))).unwrap();
    node[0]["free"]["cpu_millis"] = 500.into();
    assert!(accept(&serde_json::to_vec(&node).unwrap()).is_err());
    assert!(accept(b"not json").is_err());
}
