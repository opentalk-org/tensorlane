//! The embedded pool lists in the scheduler's units, and the coordinator
//! sees it whenever it samples it: there is no heartbeat to wait for.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};
use tl_run::NodeHealth;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

#[tokio::test]
async fn embedded_pool_is_seen_at_each_sample() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let repo_dir = init_repo(directory.path())?;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (objects, _) = Local::open(root.join("objects"), 4, 64 << 20)?;
    let store = Store::create(root.join("catalog"), Provider::Local(objects))?;
    // Half a device whose memory the node could not read.
    let capacity = tl_job::Capacity {
        cpu_millis: 2000,
        gpu_millis: 500,
        ram_bytes: 2 << 30,
        disk_bytes: 8 << 30,
        vram_bytes: 0,
        processes: 0,
    };
    let limits = (capacity, tl_node::usage as _, tl_node::external_version as _);
    let project =
        Project::new(store, repo_dir, root.into())?.with_node(|_| Err(invalid("no runs here")), None, limits);
    let caller = Caller::unlimited("owner", project.store().clone());

    let before = now_ms();
    let first = project.resources(&caller)?;
    let after = now_ms();
    let [(id, node)] = <[_; 1]>::try_from(first.nodes.into_iter().collect::<Vec<_>>()).unwrap();
    assert_eq!(id, format!("local-{}", project.store().0));
    assert!((before..=after).contains(&node.last_seen_ms), "{before} {} {after}", node.last_seen_ms);
    assert_eq!((node.cpu_millis, node.gpu_millis, node.vram_bytes), (2000, 500, None));
    assert_eq!((node.slots, node.available, node.health), (2, 2, NodeHealth::Ready));

    std::thread::sleep(Duration::from_millis(3));
    let second = project.resources(&caller)?;
    let later = &second.nodes[&id];
    assert!(later.last_seen_ms > node.last_seen_ms, "last seen did not advance");
    assert!(later.last_seen_ms <= now_ms());
    Ok(())
}
