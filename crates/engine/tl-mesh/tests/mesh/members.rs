//! Peers that leave and come back.
use tl_mesh::{LocalRunOwner, Mesh, OwnerConfig, OwnerEvent, RunOwner};
use tl_refs::RefKeys;
use tl_types::{PeerInfo, RunRecord, decode_cbor};

use crate::support::{Cluster, soon, unit};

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
