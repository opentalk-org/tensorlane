//! Who may ask for what.
use bytes::Bytes;
use tl_core::raw_hash;
use tl_mesh::{BatchCommitRequest, Mesh};
use tl_refs::RefKeys;
use tl_storage::{PeerFetcher, Storage};
use tl_types::{Commit, Extent, ReadSet, RunRecord, RunStatus, decode_cbor, encode_cbor};

use crate::support::{Cluster, Node, soon};

#[tokio::test]
async fn services_learn_who_asks() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["a", "b"]).await;
    assert!(soon(a.mesh.cancel_remote(&b.info.addr, "run")).await.unwrap());
    assert!(soon(a.mesh.cancel_remote(&a.info.addr, "run")).await.unwrap());
    assert_eq!(*b.service.senders.lock().unwrap(), ["a"]);
    assert_eq!(*a.service.senders.lock().unwrap(), ["a"], "also for its own requests");
    let branch = a.branch_of("b").await;
    let read_set = ReadSet { branch: branch.clone(), ..ReadSet::default() };
    let request = BatchCommitRequest { branch, run_id: "run".into(), commit: Commit::default(), read_set };
    soon(a.mesh.submit_branch_commit(request)).await.unwrap();
    assert_eq!(*b.service.senders.lock().unwrap(), ["a", "a"]);
}

/// A stored extent of one pack under `scope`.
async fn write(cluster: &Cluster, scope: &str) -> (Extent, u128) {
    let storage = cluster.storage("writer", None);
    let mut pack = storage.pack(scope);
    let pack_id = pack.pack_id();
    pack.push(Bytes::from_static(b"data"), raw_hash(b"data")).unwrap();
    (pack.finish().await.unwrap().extents.remove(0), pack_id)
}

#[tokio::test]
async fn a_pack_id_opens_only_its_own_pack() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    let (own, pack_id) = write(&cluster, "team").await;
    a.mesh.advertise_pack_in("team", pack_id).await.unwrap();
    soon(async {
        while b.mesh.locate_pack(pack_id).await.unwrap() != ["a"] {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let name = format!("{pack_id:032x}.pk");
    // Objects that exist and that `a` could read.
    let mut asked = vec![own.clone()];
    for key in [format!("packs/secret/{name}"), format!("packs/refs/heads/{name}")] {
        cluster.objects.put_if_absent(&key, Bytes::from(vec![1; 100])).await.unwrap();
        asked.push(Extent { key, ..own.clone() });
    }
    asked.push(Extent { origin: 7, ..own.clone() });
    let found = soon(b.mesh.fetch(&asked)).await.unwrap();
    assert_eq!(found, [Some(Bytes::from_static(b"data")), None, None, None]);
}

async fn write_run(cluster: &Cluster, run: &str, status: RunStatus) {
    let record = RunRecord { run_id: run.into(), status, ..RunRecord::default() };
    let body = encode_cbor(&record).unwrap().into();
    assert!(cluster.refs.cas(&RefKeys::run(run), None, Some(body)).await.unwrap());
}

async fn is_cancelled(cluster: &Cluster, run: &str) -> bool {
    let body = cluster.refs.get(&RefKeys::run(run)).await.unwrap().body.unwrap();
    decode_cbor::<RunRecord>(&body).unwrap().cancel_requested
}

#[tokio::test]
async fn a_cancel_reaches_a_run_that_moved_to_another_owner() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    // `b` answers that it does not have this run any more.
    *b.service.inactive.lock().unwrap() = true;
    let cancel =
        async |node: &Node, run: &str| soon(a.mesh.cancel_remote(&node.info.addr, run)).await.unwrap();
    assert!(!cancel(&b, "unknown").await);
    write_run(&cluster, "moved", RunStatus::Active).await;
    assert!(cancel(&b, "moved").await && is_cancelled(&cluster, "moved").await);
    write_run(&cluster, "ended", RunStatus::Succeeded).await;
    assert!(!cancel(&b, "ended").await && !is_cancelled(&cluster, "ended").await);
}
