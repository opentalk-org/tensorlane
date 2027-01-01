//! Peers that leave and come back.
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use tl_mesh::{LocalRunOwner, Mesh, OwnerConfig, OwnerEvent, RunOwner};
use tl_refs::{ObjectRefs, RefKeys};
use tl_types::{PeerInfo, RunRecord, decode_cbor};

use self::watched_refs::WatchedRefs;
use crate::support::{Cluster, Options, now_ms, soon, unit};

#[path = "watched_refs.rs"]
mod watched_refs;

/// How often the ref of `peer` was written.
async fn writes(cluster: &Cluster, peer: &str) -> u64 {
    cluster.refs.get(&RefKeys::peer(peer)).await.unwrap().generation
}

#[tokio::test]
async fn small_changes_reach_connected_peers_without_the_refs() {
    let cluster = Cluster::new();
    let (mut a, b) = (cluster.node("a").await, cluster.node("b").await);
    (a.info.ram_bytes, a.info.free_disk_bytes) = (1 << 30, 1 << 40);
    a.beat().await;
    a.meet(&["b"]).await;
    b.meet(&["a"]).await;
    soon(a.mesh.dispatch("b", unit("run", "map", 0))).await.unwrap();
    let before = writes(&cluster, "a").await;
    for _ in 0..5 {
        a.info.ram_bytes -= 1 << 20;
        a.info.free_disk_bytes += 1 << 30;
        a.beat().await;
        let heard = |info: &PeerInfo| info.peer_id == "a" && info.ram_bytes == a.info.ram_bytes;
        assert!(a.mesh.peers().await.unwrap().iter().any(heard), "its own view");
        soon(async {
            while !b.mesh.peers().await.unwrap().iter().any(heard) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    assert_eq!(writes(&cluster, "a").await, before);
}

#[tokio::test]
async fn the_refs_get_a_changed_peer_at_once() {
    let cluster = Cluster::new();
    let mut a = cluster.node("a").await;
    let changes: [fn(&mut PeerInfo); 7] = [
        |info| info.labels = vec!["gpu".into()],
        |info| info.gpu_millis = 1000,
        |info| info.vram_bytes = Some(1 << 34),
        |info| info.addr = "127.0.0.1:1".into(),
        |info| info.ram_bytes = 1 << 30,
        |info| info.free_disk_bytes = 1 << 40,
        // It drains.
        |info| info.cpu_millis = 0,
    ];
    for (i, change) in changes.into_iter().enumerate() {
        let before = writes(&cluster, "a").await;
        change(&mut a.info);
        a.beat().await;
        a.beat().await;
        assert_eq!(writes(&cluster, "a").await, before + 1, "change {i}");
        let body = cluster.refs.get(&RefKeys::peer("a")).await.unwrap().body.unwrap();
        let PeerInfo { heartbeat_ms, incarnation, .. } = decode_cbor(&body).unwrap();
        let told = PeerInfo { heartbeat_ms, incarnation, ..a.info.clone() };
        assert_eq!(decode_cbor::<PeerInfo>(&body).unwrap(), told, "change {i}");
    }
}

/// A cluster whose next nodes use refs that can be watched.
fn watched() -> (Cluster, Arc<WatchedRefs>) {
    let mut cluster = Cluster::new();
    let refs = WatchedRefs::new(cluster.refs.clone());
    cluster.refs = refs.clone();
    (cluster, refs)
}

#[tokio::test]
async fn heartbeats_of_an_idle_node_ask_the_store_for_nothing() {
    let (cluster, refs) = watched();
    let a = cluster.node_with("a", Options { heartbeat_ms: 1000, ..Options::default() }).await;
    assert_eq!(a.mesh.peers().await.unwrap().len(), 1);
    let before = refs.requests();
    for _ in 0..30 {
        a.beat().await;
        assert_eq!(a.mesh.peers().await.unwrap().len(), 1);
    }
    assert_eq!(refs.requests(), before);
}

#[tokio::test]
async fn a_new_peer_is_known_before_the_next_listing() {
    let cluster = Cluster::new();
    // Listed every ten seconds.
    let options = Options { heartbeat_ms: 1000, ..Options::default() };
    let a = cluster.node_with("a", options.clone()).await;
    assert_eq!(a.mesh.peers().await.unwrap().len(), 1);
    let start = Instant::now();
    let b = cluster.node_with("b", options).await;
    a.sees("b", &b.info.addr).await;
    assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
}

#[tokio::test]
async fn connected_peers_hear_from_a_node_whose_store_stalls() {
    let (mut cluster, refs) = watched();
    let direct = Arc::new(ObjectRefs::new(cluster.objects.clone()));
    let mut a = cluster.node("a").await;
    cluster.refs = direct;
    let b = cluster.node("b").await;
    a.meet(&["b"]).await;
    b.meet(&["a"]).await;
    soon(a.mesh.dispatch("b", unit("run", "map", 0))).await.unwrap();
    refs.stalled.store(true, SeqCst);
    let beat = |cpu_millis| {
        a.info.cpu_millis = cpu_millis;
        let (mesh, info) = (a.mesh.clone(), PeerInfo { heartbeat_ms: now_ms(), ..a.info.clone() });
        tokio::spawn(async move { mesh.heartbeat(&info).await })
    };
    // The second one starts to drain, while the first one still waits for the store.
    let waiting = [500, 0].map(beat);
    soon(async {
        while !b.mesh.peers().await.unwrap().iter().any(|info| info.peer_id == "a" && info.cpu_millis == 0) {
            tokio::task::yield_now().await;
        }
        for _ in 0..3 {
            let start = Instant::now();
            while b.mesh.silent_for("a").unwrap() > start.elapsed() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    })
    .await;
    assert!(waiting.iter().all(|task| !task.is_finished()));

    // It leaves while both still wait. Nothing that they do afterwards brings it back.
    let mesh = a.mesh.clone();
    let leaving = tokio::spawn(async move { mesh.leave().await });
    soon(async {
        // Heartbeats fail as soon as it has left, also while the store stalls.
        while !matches!(
            tokio::time::timeout(Duration::from_millis(50), a.mesh.heartbeat(&a.info)).await,
            Ok(Err(_))
        ) {}
    })
    .await;
    refs.stalled.store(false, SeqCst);
    for task in waiting {
        let _ = soon(task).await.unwrap();
    }
    soon(leaving).await.unwrap().unwrap();
    assert!(cluster.refs.get(&RefKeys::peer("a")).await.unwrap().body.is_none());
}

#[tokio::test]
async fn a_peer_that_withdrew_stays_gone() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    b.meet(&["a"]).await;
    // Connected peers get heartbeats directly.
    soon(b.mesh.dispatch("a", unit("run", "map", 0))).await.unwrap();
    b.beat().await;
    b.mesh.leave().await.unwrap();
    assert!(b.mesh.peers().await.unwrap().iter().all(|peer| peer.peer_id != "b"), "not in its own view");
    soon(async {
        while a.mesh.peers().await.unwrap().len() > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // A heartbeat of a task that did not notice yet.
    assert!(b.mesh.heartbeat(&b.info).await.is_err());
    assert!(cluster.refs.get(&RefKeys::peer("b")).await.unwrap().body.is_none());
}

#[tokio::test]
async fn a_late_withdrawal_spares_the_next_start() {
    let cluster = Cluster::new();
    let old = cluster.node("b").await;
    let new = cluster.node("b").await;
    old.mesh.leave().await.unwrap();
    let body = cluster.refs.get(&RefKeys::peer("b")).await.unwrap().body.expect("the new one is a member");
    let info: PeerInfo = decode_cbor(&body).unwrap();
    assert_eq!(info.addr, new.info.addr);
    assert!(info.incarnation > 0);
}

#[tokio::test]
async fn a_restart_at_the_same_address_loses_its_work() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    let owner = LocalRunOwner::new(a.mesh.clone(), cluster.refs.clone(), OwnerConfig::default()).unwrap();
    let mut work = unit("run", "map", 0);
    work.prefer_peers = vec!["b".into()];
    let record = RunRecord { run_id: "run".into(), owner_peer_id: "a".into(), ..RunRecord::default() };
    let mut events = owner.start_run(record, vec![work]).await.unwrap();
    b.service.until(|service| (service.units.lock().unwrap().len() == 1).then_some(())).await;
    let addr = b.info.addr.clone();
    drop(b);
    let mut again = cluster.node("b").await;
    // As if the same port were free again.
    again.info.addr = addr;
    again.beat().await;
    soon(async {
        while futures_util::StreamExt::next(&mut events).await != Some(OwnerEvent::PeerLost("b".into())) {}
    })
    .await;
}
