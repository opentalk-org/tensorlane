//! Membership without a network.
use std::sync::atomic::Ordering::SeqCst;

use self::watched_refs::WatchedRefs;
use super::*;

#[path = "../../tests/mesh/watched_refs.rs"]
mod watched_refs;

fn peers(ids: impl IntoIterator<Item = usize>) -> Vec<PeerInfo> {
    ids.into_iter().map(|i| PeerInfo { peer_id: format!("peer-{i}"), ..PeerInfo::default() }).collect()
}

#[test]
fn branches_have_one_home_and_only_move_when_it_leaves() {
    let home = |peers: Vec<PeerInfo>, branch: &str| rendezvous(peers, branch).unwrap().peer_id;
    let mut loads = HashMap::<_, u32>::new();
    for i in 0..1_000 {
        let branch = format!("exp/{i}");
        let owner = home(peers(0..8), &branch);
        assert_eq!(owner, home(peers((0..8).rev()), &branch), "listing order does not matter");
        let without_3 = home(peers((0..8).filter(|&i| i != 3)), &branch);
        assert!(owner == "peer-3" || owner == without_3);
        *loads.entry(owner).or_default() += 1;
    }
    assert!(loads.len() == 8 && loads.values().all(|&load| load > 80), "{loads:?}");
    assert_eq!(rendezvous(Vec::new(), "main"), None);
}

fn store() -> (tempfile::TempDir, Arc<dyn Refs>) {
    use tl_objects::{LocalObjects, LocalObjectsConfig};
    let dir = tempfile::tempdir().unwrap();
    let config = LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
    let refs = tl_refs::ObjectRefs::new(Arc::new(LocalObjects::open(config).unwrap()));
    (dir, Arc::new(refs))
}

#[test]
fn free_space_has_to_move_by_a_quarter() {
    let info = |ram_bytes, free_disk_bytes| PeerInfo { ram_bytes, free_disk_bytes, ..Default::default() };
    let old = info(1000, 1000);
    for same in [info(1000, 1000), info(751, 1249), info(1249, 751)] {
        assert!(!differs(&old, &same), "{same:?}");
    }
    for other in [info(750, 1000), info(1250, 1000), info(1000, 750), info(1000, 1250), info(0, 1000)] {
        assert!(differs(&old, &other), "{other:?}");
    }
    assert!(!differs(&info(0, 0), &info(0, 0)) && differs(&info(0, 0), &info(1, 0)));
}

#[tokio::test]
async fn the_refs_hear_from_an_unchanged_peer_once_per_interval() {
    let (_dir, refs) = store();
    for (stale_ms, interval_ms) in [(30_000, 10_000), (600_000, 10_000), (300, 100)] {
        let members = Members::new(refs.clone(), Duration::ZERO, stale_ms);
        assert_eq!(members.ref_interval, Duration::from_millis(interval_ms));
    }
    let members = Members::new(refs.clone(), Duration::from_secs(3600), 30_000);
    let start = now_ms();
    let beat = async |later| {
        let info = PeerInfo { peer_id: "a".into(), heartbeat_ms: start + later, ..PeerInfo::default() };
        members.announce_if_due(info).await.unwrap();
        let own = members.get("a").await.unwrap().heartbeat_ms;
        assert_eq!(own, start + later, "its own view is always fresh");
        let body = refs.get(&RefKeys::peer("a")).await.unwrap().body.unwrap();
        decode_cbor::<PeerInfo>(&body).unwrap().heartbeat_ms - start
    };
    tokio::time::pause();
    assert_eq!(beat(0).await, 0);
    tokio::time::advance(Duration::from_millis(9_000)).await;
    assert_eq!(beat(9_000).await, 0);
    tokio::time::advance(Duration::from_millis(1_000)).await;
    assert_eq!(beat(10_000).await, 10_000);
    tokio::time::advance(Duration::from_millis(1_000)).await;
    assert_eq!(beat(11_000).await, 10_000, "the interval starts again");
}

#[tokio::test]
async fn only_the_refs_add_members() {
    let (_dir, refs) = store();
    // The refs are read every time.
    let members = || Members::new(refs.clone(), Duration::ZERO, 60_000);
    let (own, other) = (members(), members());
    let info = |incarnation, later| PeerInfo {
        peer_id: "a".into(),
        heartbeat_ms: now_ms() + later,
        incarnation,
        ..PeerInfo::default()
    };
    let seen = async || other.live().await.unwrap().first().map(|info| info.heartbeat_ms);
    let announced = info(1, 0);
    own.announce_if_due(announced.clone()).await.unwrap();
    let (direct, earlier_start) = (info(1, 5000), info(9, 9000));
    other.beat(direct.clone());
    assert_eq!(seen().await, Some(direct.heartbeat_ms), "a newer heartbeat counts");
    other.beat(earlier_start);
    assert_eq!(seen().await, Some(announced.heartbeat_ms), "one of another start does not");
    own.withdraw("a", 2).await.unwrap();
    assert!(seen().await.is_some(), "somebody else's ref");
    own.withdraw("a", 1).await.unwrap();
    other.beat(direct);
    assert_eq!(seen().await, None, "it left, although its heartbeat is fresh");

    // The usual listing is as old as its interval allows, and whoever needs a new peer looks again.
    let slow = Members::new(refs.clone(), Duration::from_secs(3600), 60_000);
    assert!(slow.live().await.unwrap().is_empty());
    members().announce_if_due(announced.clone()).await.unwrap();
    assert!(slow.live().await.unwrap().is_empty());
    assert_eq!((slow.now().await.unwrap().len(), slow.live().await.unwrap().len()), (1, 1));
}

fn at(heartbeat_ms: u64, ram_bytes: u64) -> PeerInfo {
    PeerInfo { peer_id: "a".into(), heartbeat_ms, ram_bytes, ..PeerInfo::default() }
}

#[tokio::test]
async fn an_idle_cluster_rarely_asks_the_store_and_stays_alive() {
    let (_dir, refs) = store();
    let (writer, reader) = (WatchedRefs::new(refs.clone()), WatchedRefs::new(refs));
    let second = Duration::from_secs(1);
    let own = Members::new(writer.clone(), second, 30_000);
    let other = Members::new(reader.clone(), second, 30_000);
    let start = now_ms();
    tokio::time::pause();
    for later in (0..60_000).step_by(1000) {
        own.announce_if_due(at(start + later, 0)).await.unwrap();
        own.live().await.unwrap();
        // The two are not connected.
        let seen = other.live().await.unwrap()[0].heartbeat_ms;
        assert!(start + later - seen <= 20_000, "{} ms old after {later} ms", start + later - seen);
        tokio::time::advance(second).await;
    }
    assert_eq!((writer.requests(), reader.requests()), ((6, 6), (6, 0)));
}

#[tokio::test]
async fn a_failed_announcement_is_repeated_at_once() {
    let (_dir, refs) = store();
    let refs = WatchedRefs::new(refs);
    let members = Members::new(refs.clone(), Duration::from_secs(1), 30_000);
    let start = now_ms();
    assert!(members.announce_if_due(at(start, 1000)).await.unwrap());
    refs.failing.store(true, SeqCst);
    assert!(members.announce_if_due(at(start + 1, 10)).await.is_err());
    refs.failing.store(false, SeqCst);
    // The refs may have either state, so that also going back to the first one needs a write.
    assert!(members.announce_if_due(at(start + 2, 1000)).await.unwrap());
    let body = refs.get(&RefKeys::peer("a")).await.unwrap().body.unwrap();
    assert_eq!(decode_cbor::<PeerInfo>(&body).unwrap(), at(start + 2, 1000));
    assert!(!members.announce_if_due(at(start + 3, 1000)).await.unwrap());
}

#[tokio::test]
async fn heartbeats_that_overtake_each_other_leave_the_newest() {
    let (_dir, refs) = store();
    let members = || Members::new(refs.clone(), Duration::from_secs(1), 30_000);
    let (own, other) = (members(), members());
    let start = now_ms();
    own.announce_if_due(at(start, 1000)).await.unwrap();
    let seen = async || other.live().await.unwrap().remove(0);
    assert_eq!(seen().await, at(start, 1000));
    other.beat(at(start, 900));
    assert_eq!(seen().await, at(start, 900), "news of the same millisecond");
    other.beat(at(start + 5, 800));
    other.beat(at(start + 3, 700));
    assert_eq!(seen().await, at(start + 5, 800));
    other.beat(at(start + 5, 600));
    assert_eq!(seen().await, at(start + 5, 600));
    // The refs do not go back either.
    own.latest(at(start + 9, 0));
    own.announce_if_due(at(start + 7, 1000)).await.unwrap();
    let body = refs.get(&RefKeys::peer("a")).await.unwrap().body.unwrap();
    assert_eq!(decode_cbor::<PeerInfo>(&body).unwrap(), at(start + 9, 0));
}

#[tokio::test]
async fn an_announcement_in_progress_does_not_outlive_a_withdrawal() {
    let (_dir, refs) = store();
    let refs = WatchedRefs::new(refs);
    let members = Members::new(refs.clone(), Duration::from_secs(1), 30_000);
    refs.stalled.store(true, SeqCst);
    let release = async {
        while !members.has_left() {
            tokio::task::yield_now().await;
        }
        refs.stalled.store(false, SeqCst);
    };
    let announce = || members.announce_if_due(at(now_ms(), 0));
    let (first, withdrawn, second, ()) =
        tokio::join!(announce(), members.withdraw("a", 0), announce(), release);
    withdrawn.unwrap();
    assert!(first.is_ok() && second.is_err(), "{first:?} {second:?}");
    assert!(refs.get(&RefKeys::peer("a")).await.unwrap().body.is_none());
    assert!(members.live().await.unwrap().is_empty());
}
