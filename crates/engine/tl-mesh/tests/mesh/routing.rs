//! Work that only some peers can run.
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use tl_mesh::{LocalRunOwner, Mesh, OwnerConfig, RunOwner, StageNeeds};
use tl_types::{PeerInfo, RunStatus};
use tokio::sync::Semaphore;

use crate::owner::{owner, record, units, work};
use crate::support::{Cluster, Node, receipt, soon};

const GB: u64 = 1 << 30;

fn with_gpu(vram: u64) -> PeerInfo {
    PeerInfo { gpu_millis: 1000, vram_bytes: Some(vram), ..PeerInfo::default() }
}

fn gpu(vram_bytes: u64) -> StageNeeds {
    StageNeeds { gpu_millis: 1000, vram_bytes, ..StageNeeds::default() }
}

fn names(labels: &[&str]) -> Vec<String> {
    labels.iter().map(ToString::to_string).collect()
}

fn labeled(labels: &[&str]) -> StageNeeds {
    StageNeeds { labels: names(labels), ..StageNeeds::default() }
}

/// Let `node` offer `more` than its processor, until `at` has heard of it.
async fn offer(node: &mut Node, more: PeerInfo, at: &dyn Mesh) {
    let PeerInfo { peer_id, addr, region, cpu_millis, .. } = node.info.clone();
    node.info = PeerInfo { peer_id, addr, region, cpu_millis, ..more };
    node.beat().await;
    let same = |info: &PeerInfo| PeerInfo { heartbeat_ms: 0, incarnation: 0, ..info.clone() } == node.info;
    soon(async {
        while !at.peers().await.unwrap().iter().any(same) {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn started(owner: &LocalRunOwner, stages: &[(&str, StageNeeds)]) {
    drop(owner.start_run(record("run"), Vec::new()).await.unwrap());
    for (stage, needs) in stages {
        owner.declare_needs("run", stage, needs.clone()).unwrap();
    }
}

/// Stage and partition of everything that `node` got, once that is at least `count`.
async fn got(node: &Node, count: usize) -> Vec<(String, u32)> {
    work(node, count).await.into_iter().map(|unit| (unit.stage, unit.partition)).collect()
}

fn of(stage: &str, partitions: impl IntoIterator<Item = u32>) -> Vec<(String, u32)> {
    partitions.into_iter().map(|partition| (stage.to_owned(), partition)).collect()
}

#[tokio::test]
async fn units_go_only_to_peers_that_have_what_they_need() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let (mut small, mut large, mut eu) =
        (cluster.node("small").await, cluster.node("large").await, cluster.node("eu").await);
    let mesh = a.mesh.clone();
    offer(&mut small, with_gpu(8 * GB), &*mesh).await;
    offer(&mut large, with_gpu(24 * GB), &*mesh).await;
    offer(
        &mut eu,
        PeerInfo {
            ram_bytes: 64 * GB,
            free_disk_bytes: GB,
            labels: names(&["eu", "fast"]),
            ..PeerInfo::default()
        },
        &*mesh,
    )
    .await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    let stages = [
        ("vram", gpu(16 * GB)),
        ("labels", labeled(&["fast", "eu"])),
        ("ram", StageNeeds { ram_bytes: 32 * GB, ..StageNeeds::default() }),
        ("disk", StageNeeds { disk_bytes: GB, ..StageNeeds::default() }),
        ("full", StageNeeds { disk_bytes: GB + 1, ..StageNeeds::default() }),
        ("nobody", labeled(&["eu", "gpu"])),
        ("cpu", StageNeeds { cpu_millis: 1001, ..StageNeeds::default() }),
        ("gpus", StageNeeds { gpu_millis: 1001, ..StageNeeds::default() }),
    ];
    started(&owner, &stages).await;
    for (stage, _) in &stages {
        owner.enqueue("run", units("run", stage, 2)).unwrap();
    }
    assert_eq!(got(&large, 2).await.len(), 2);
    assert_eq!(got(&eu, 6).await.len(), 6);
    // Long enough for several rounds.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let sorted = |mut all: Vec<(String, u32)>| {
        all.sort_unstable();
        all
    };
    assert_eq!(sorted(got(&large, 2).await), of("vram", 0..2));
    assert_eq!(sorted(got(&eu, 6).await), [of("disk", 0..2), of("labels", 0..2), of("ram", 0..2)].concat());
    assert!(got(&small, 0).await.is_empty() && got(&a, 0).await.is_empty());
    assert!(owner.declare_needs("run", "vram", StageNeeds::default()).is_err(), "the stage has started");
}

#[tokio::test]
async fn work_that_no_peer_can_run_holds_up_nothing_and_starts_once_one_can() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig { prefetch: 2, ..OwnerConfig::default() });
    started(&owner, &[("train", gpu(GB))]).await;
    owner.enqueue("run", units("run", "train", 20)).unwrap();
    owner.enqueue("run", units("run", "map", 6)).unwrap();
    for done in 0..6 {
        let next = work(&a, done + 1).await.swap_remove(done);
        assert_eq!((next.stage.as_str(), next.partition), ("map", done as u32), "in order");
        owner.on_receipt(receipt(&next, 1)).await.unwrap();
    }
    let mut late = cluster.node("late").await;
    let mesh = a.mesh.clone();
    offer(&mut late, with_gpu(GB), &*mesh).await;
    let first = work(&late, 2).await;
    owner.on_receipt(receipt(&first[0], 1)).await.unwrap();
    let mut all = got(&late, 3).await;
    all.sort_unstable();
    assert_eq!(all, of("train", 0..3), "waiting changed nothing about their order");
}

#[tokio::test]
async fn work_without_a_gpu_goes_to_gpu_peers_last() {
    let cluster = Cluster::new();
    let (mut a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["a", "b"]).await;
    let mesh = a.mesh.clone();
    offer(&mut a, with_gpu(GB), &*mesh).await;
    let owner = owner(&cluster, &a, OwnerConfig { prefetch: 3, ..OwnerConfig::default() });
    started(&owner, &[]).await;
    let mut all = units("run", "map", 5);
    all[4].prefer_peers = vec!["a".into()];
    owner.enqueue("run", all.split_off(4)).unwrap();
    assert_eq!(got(&a, 1).await, of("map", [4]), "a preferred peer comes first");
    owner.enqueue("run", all).unwrap();
    let mut cpu = got(&b, 3).await;
    cpu.sort_unstable();
    assert_eq!(cpu, of("map", 0..3), "the other peer takes all it can, although both have room");
    assert_eq!(got(&a, 2).await, of("map", [4, 3]), "the rest does not wait");
    assert!(got(&b, 4).now_or_never().is_none());
}

#[tokio::test]
async fn a_profile_is_a_wish_and_no_condition() {
    let cluster = Cluster::new();
    let (a, mut fast) = (cluster.node("a").await, cluster.node("fast").await);
    let mesh = a.mesh.clone();
    offer(&mut fast, PeerInfo { labels: names(&["cpu"]), ..PeerInfo::default() }, &*mesh).await;
    let owner = owner(&cluster, &a, OwnerConfig { prefetch: 2, ..OwnerConfig::default() });
    let wish = |profile: &str| StageNeeds { profile: Some(profile.into()), ..StageNeeds::default() };
    started(&owner, &[("map", wish("cpu"))]).await;
    owner.enqueue("run", units("run", "map", 3)).unwrap();
    assert_eq!(got(&fast, 2).await.len(), 2, "the one of this profile takes all it can");
    assert_eq!(got(&a, 1).await.len(), 1, "one without a label does the rest");
}

#[tokio::test]
async fn a_run_gets_no_more_units_at_once_than_its_limit_and_goes_on_when_others_return_theirs() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    started(&owner, &[("train", gpu(GB))]).await;
    let limit = Arc::new(Semaphore::new(1));
    owner.limit_run("run", limit.clone()).unwrap();
    // Somebody else has it.
    let other = limit.clone().try_acquire_owned().unwrap();
    owner.enqueue("run", units("run", "train", 1)).unwrap();
    owner.enqueue("run", units("run", "map", 2)).unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(got(&a, 0).await.is_empty());
    drop(other);
    let first = work(&a, 1).await.remove(0);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(got(&a, 1).await, of("map", [0]));
    owner.on_receipt(receipt(&first, 1)).await.unwrap();
    let second = work(&a, 2).await.remove(1);
    owner.on_receipt(receipt(&second, 1)).await.unwrap();
    // The unit without a peer does not keep it.
    drop(soon(limit.acquire()).await.unwrap());
}

#[tokio::test]
async fn a_new_run_knows_what_changed_while_there_was_none() {
    let cluster = Cluster::new();
    let mut a = cluster.node("a").await;
    let mesh = a.mesh.clone();
    offer(&mut a, with_gpu(GB), &*mesh).await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    started(&owner, &[("train", gpu(GB))]).await;
    owner.enqueue("run", units("run", "train", 1)).unwrap();
    let only = work(&a, 1).await.remove(0);
    owner.on_receipt(receipt(&only, 1)).await.unwrap();
    owner.finish("run", RunStatus::Succeeded, None).await.unwrap();
    // The owner looks at its peers every 100 ms while it has a run.
    tokio::time::sleep(Duration::from_millis(250)).await;
    offer(&mut a, PeerInfo::default(), &*mesh).await;
    started(&owner, &[("train", gpu(GB))]).await;
    owner.enqueue("run", units("run", "train", 1)).unwrap();
    owner.enqueue("run", units("run", "map", 1)).unwrap();
    assert_eq!(got(&a, 2).await[1..], of("map", [0]));
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(got(&a, 2).await.len(), 2, "its GPU is gone");
}
