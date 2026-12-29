//! Requests between peers over mutual TLS, on TCP, QUIC and through a relay.
use std::sync::Arc;

use bytes::Bytes;
use tl_core::{Error, raw_hash};
use tl_mesh::{Mesh, PeerListener, Relay, RelayAddr};
use tl_storage::{PeerFetcher, Storage};
use tl_types::Extent;

use crate::support::{Authority, Cluster, Options, loopback, receipt, soon, unit};

#[tokio::test]
async fn peers_exchange_work_over_tcp_and_quic_with_one_handshake() {
    for region in ["eu", "us"] {
        let cluster = Cluster::new();
        let a = cluster.node("a").await;
        let b = cluster.node_with("b", Options { region, ..Options::default() }).await;
        a.meet(&["a", "b"]).await;
        b.meet(&["a", "b"]).await;
        for partition in 0..20 {
            soon(a.mesh.dispatch("b", unit("run", "map", partition))).await.unwrap();
        }
        assert_eq!(a.mesh.handshakes(), 1, "{region}: streams share the connection");
        let units = b.service.units.lock().unwrap().clone();
        assert!(units.len() == 20 && units.iter().all(|(owner, _)| owner == "a"));

        soon(b.mesh.send_receipt("a", receipt(&units[3].1, 10))).await.unwrap();
        assert_eq!(*a.service.receipts.lock().unwrap(), [("b".to_owned(), receipt(&units[3].1, 10))]);
        let error = Error::Runtime("out of memory".into());
        soon(b.mesh.send_failure("a", units[4].1.clone(), error.clone())).await.unwrap();
        assert_eq!(*a.service.failures.lock().unwrap(), [("b".to_owned(), units[4].1.clone(), error)]);
        assert!(soon(a.mesh.cancel_remote(&b.info.addr, "run")).await.unwrap());
        assert_eq!(*b.service.cancelled.lock().unwrap(), ["run"]);
        assert!(b.mesh.silent_for("a").is_some() && b.mesh.silent_for("c").is_none());

        *b.service.refuse.lock().unwrap() = Some(Error::RateLimited(7));
        let refused = soon(a.mesh.dispatch("b", unit("run", "map", 0))).await;
        assert!(matches!(refused, Err(Error::RateLimited(7))), "{refused:?}");
    }
}

#[tokio::test]
async fn strangers_and_impostors_are_refused() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    // Signed by another authority.
    let mut other = Cluster::new();
    (other.refs, other.objects) = (cluster.refs.clone(), cluster.objects.clone());
    let stranger = other.node("stranger").await;
    stranger.meet(&["a"]).await;
    assert!(soon(stranger.mesh.dispatch("a", unit("run", "map", 0))).await.is_err());
    // The address of `c` leads to a member with another name.
    let b = cluster.node("b").await;
    let mut c = cluster.node("c").await;
    c.info.addr = b.info.addr.clone();
    c.beat().await;
    soon(async {
        while a.mesh.peers().await.unwrap().iter().all(|p| p.peer_id != "c" || p.addr != b.info.addr) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(soon(a.mesh.dispatch("c", unit("run", "map", 0))).await.is_err());
    for node in [&a, &b, &c] {
        assert!(node.service.units.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_peer_serves_its_packs_without_the_store() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    let storage = cluster.storage("writer", None);
    let mut pack = storage.pack("main");
    let pack_id = pack.pack_id();
    let chunk = Bytes::from(vec![7; 3 << 20]);
    pack.push(chunk.clone(), raw_hash(&chunk)).unwrap();
    pack.push(Bytes::from_static(b"small"), raw_hash(b"small")).unwrap();
    let extents = pack.finish().await.unwrap().extents;
    assert_eq!(soon(b.mesh.fetch(&extents)).await.unwrap(), [None, None], "nobody announced it");

    a.mesh.advertise_pack(pack_id).await.unwrap();
    soon(async {
        while b.mesh.locate_pack(pack_id).await.unwrap() != ["a"] {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let found = soon(b.mesh.fetch(&extents)).await.unwrap();
    assert_eq!(found, [Some(chunk.clone()), Some(Bytes::from_static(b"small"))]);
    let secret = Extent { key: "refs/control/secrets".into(), ..extents[1].clone() };
    assert_eq!(soon(b.mesh.fetch(&[secret])).await.unwrap(), [None], "only announced packs are served");

    // Storage reads through the mesh.
    let through = cluster.storage("reader", Some(b.mesh.clone() as Arc<dyn PeerFetcher>));
    assert_eq!(soon(through.read(&extents[..1])).await.unwrap(), [chunk]);
}

#[tokio::test]
async fn a_relay_connects_peers_that_cannot_reach_each_other() {
    let cluster = Cluster::new();
    let listener = PeerListener::bind(loopback()).await.unwrap();
    let relay = RelayAddr { peer_id: "relay".into(), addr: listener.local_addr().to_string() };
    let running = Relay::start(listener, cluster.authority.identity("relay")).unwrap();
    let options = Options { relay: Some(relay), ..Options::default() };
    let a = cluster.node_with("a", options.clone()).await;
    let b = cluster.node_with("b", Options { hidden: true, ..options.clone() }).await;
    let c = cluster.node_with("c", Options { hidden: true, ..options }).await;
    for node in [&a, &b, &c] {
        node.meet(&["a", "b", "c"]).await;
    }
    // Peers register at the relay in the background.
    soon(async {
        while a.mesh.dispatch("b", unit("run", "map", 0)).await.is_err() {
            tokio::task::yield_now().await;
        }
        while b.mesh.dispatch("c", unit("run", "map", 1)).await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(b.service.units.lock().unwrap()[0].0, "a");
    assert_eq!(c.service.units.lock().unwrap()[0].0, "b");
    soon(b.mesh.send_receipt("a", receipt(&unit("run", "map", 0), 1))).await.unwrap();
    // Both share the address of the relay, so both hear about it.
    assert!(soon(a.mesh.cancel_remote(&b.info.addr, "run")).await.unwrap());
    assert_eq!(
        (b.service.cancelled.lock().unwrap().len(), c.service.cancelled.lock().unwrap().len()),
        (1, 1)
    );
    drop(running);
}

#[tokio::test]
async fn an_unreachable_address_falls_back_to_the_relay() {
    let cluster = Cluster::new();
    let listener = PeerListener::bind(loopback()).await.unwrap();
    let relay = RelayAddr { peer_id: "relay".into(), addr: listener.local_addr().to_string() };
    let _running = Relay::start(listener, cluster.authority.identity("relay")).unwrap();
    let options = Options { relay: Some(relay), ..Options::default() };
    let a = cluster.node_with("a", options.clone()).await;
    let mut b = cluster.node_with("b", options).await;
    // Nothing listens there.
    b.info.addr = {
        let unused = PeerListener::bind(loopback()).await.unwrap();
        unused.local_addr().to_string()
    };
    b.beat().await;
    soon(async {
        while a.mesh.peers().await.unwrap().iter().all(|peer| peer.addr != b.info.addr) {
            tokio::task::yield_now().await;
        }
        while a.mesh.dispatch("b", unit("run", "map", 0)).await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(b.service.units.lock().unwrap()[0].0, "a");
}

#[tokio::test]
async fn a_restarted_peer_is_reached_again() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let b = cluster.node("b").await;
    a.meet(&["b"]).await;
    soon(a.mesh.dispatch("b", unit("run", "map", 0))).await.unwrap();
    drop(b);
    let b = cluster.node("b").await;
    soon(async {
        while a.mesh.dispatch("b", unit("run", "map", 1)).await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(b.service.units.lock().unwrap().len(), 1);
    assert_eq!(a.mesh.handshakes(), 2);
}

#[test]
fn certificates_are_for_one_peer() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let listener = PeerListener::bind(loopback()).await.unwrap();
        let mut identity = Authority::new().identity("a");
        identity.key = Authority::new().identity("a").key;
        assert!(Relay::start(listener, identity).is_err(), "the key belongs to another certificate");
    });
}
