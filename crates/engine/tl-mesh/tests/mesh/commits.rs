//! Many writers of one branch.
use std::sync::Arc;

use bytes::Bytes;
use tl_core::{Error, raw_hash};
use tl_mesh::{BatchCommitRequest, BatchCommitResult, Mesh};
use tl_refs::RefKeys;
use tl_types::{Commit, InboxWatermark, ReadSet, decode_cbor, encode_cbor};
use tokio::sync::Semaphore;

use crate::support::{Cluster, Options, soon};

fn request(branch: &str, run: &str) -> BatchCommitRequest {
    let read_set = ReadSet { branch: branch.into(), ..ReadSet::default() };
    BatchCommitRequest { branch: branch.into(), run_id: run.into(), commit: Commit::default(), read_set }
}

#[tokio::test]
async fn all_peers_send_a_branch_to_the_same_batcher() {
    let cluster = Cluster::new();
    let nodes = [cluster.node("a").await, cluster.node("b").await, cluster.node("c").await];
    for node in &nodes {
        node.meet(&["a", "b", "c"]).await;
    }
    let home = nodes[0].mesh.peer_for_branch("main").await.unwrap().unwrap().peer_id;
    for node in &nodes {
        assert_eq!(node.mesh.peer_for_branch("main").await.unwrap().unwrap().peer_id, home);
        let run = node.mesh.peer_id().to_owned();
        let result = soon(node.mesh.submit_branch_commit(request("main", &run))).await.unwrap();
        assert_eq!(result, BatchCommitResult::Accepted(format!("main:{run}")));
    }
    for node in &nodes {
        let expected = if node.info.peer_id == home { 3 } else { 0 };
        assert_eq!(node.service.batches.lock().unwrap().len(), expected);
    }
}

#[tokio::test]
async fn commits_that_arrive_during_a_publication_share_the_next_one() {
    let cluster = Cluster::new();
    let a = Arc::new(cluster.node("a").await);
    let gate = Arc::new(Semaphore::new(0));
    *a.service.gate.lock().unwrap() = Some(gate.clone());
    let submit = |branch: &'static str, run: String| {
        let a = a.clone();
        tokio::spawn(async move { a.mesh.submit_branch_commit(request(branch, &run)).await.unwrap() })
    };
    let first = submit("main", "first".into());
    a.service.until(|service| (service.batches.lock().unwrap().len() == 1).then_some(())).await;
    let rest: Vec<_> = (0..10).map(|i| submit("main", format!("{i}"))).collect();
    // Another branch does not wait for this one.
    let other = submit("exp", "other".into());
    a.service.until(|service| (service.batches.lock().unwrap().len() == 2).then_some(())).await;
    gate.add_permits(3);
    soon(async {
        first.await.unwrap();
        other.await.unwrap();
        for (i, result) in rest.into_iter().enumerate() {
            assert_eq!(result.await.unwrap(), BatchCommitResult::Accepted(format!("main:{i}")));
        }
    })
    .await;
    assert_eq!(a.service.batches.lock().unwrap().iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 10]);
}

#[tokio::test]
async fn an_unreachable_batcher_leaves_the_commit_in_the_inbox() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let gone = cluster.node_with("b", Options::default()).await;
    a.meet(&["a", "b"]).await;
    // A branch that belongs to the peer that is about to vanish without a word.
    let branch = a.branch_of("b").await;
    drop(gone);
    let mut keys = Vec::new();
    for run in ["one", "two"] {
        let result = soon(a.mesh.submit_branch_commit(request(&branch, run))).await.unwrap();
        let BatchCommitResult::InboxQueued { entry_key, seq } = result else { panic!("{result:?}") };
        assert_eq!(entry_key, tl_refs::RefKeys::inbox_entry(&branch, "a", seq));
        let (entry, _) = cluster.objects.get(&entry_key).await.unwrap().unwrap();
        let contains =
            |entry: &Bytes, text: &str| entry.windows(text.len()).any(|part| part == text.as_bytes());
        assert!(contains(&entry, run) && contains(&entry, &branch));
        keys.push(seq);
    }
    assert!(keys[0] < keys[1]);
    let commits = cluster.objects.list("commits/", None, 10).await.unwrap();
    assert_eq!(commits.len(), 1, "both runs queued the same content");
}

fn queued(result: BatchCommitResult) -> u64 {
    let BatchCommitResult::InboxQueued { seq, .. } = result else { panic!("{result:?}") };
    seq
}

#[tokio::test]
async fn inbox_numbers_grow_even_if_the_clock_was_set_back() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    *a.service.refuse.lock().unwrap() = Some(Error::RateLimited(1));
    let submit =
        async |branch: &str| queued(soon(a.mesh.submit_branch_commit(request(branch, "run"))).await.unwrap());
    let now = submit("other").await;
    // An earlier start of `a` ran while the clock was ahead. Peer `a-1` is somebody else.
    let ahead = now + 1_000_000_000;
    for (peer, seq) in [("a", ahead), ("a", 9), ("a-1", ahead * 2)] {
        let key = RefKeys::inbox_entry("listed", peer, seq);
        cluster.objects.put_if_absent(&key, Bytes::from_static(b"entry")).await.unwrap();
    }
    assert_eq!(submit("listed").await, ahead + 1);
    assert_eq!(submit("listed").await, ahead + 2);

    // Its entries were folded and collected. Only the head remembers them.
    let mark = |peer: &str, seq| InboxWatermark { peer_id: peer.into(), seq, accepted_runs: Vec::new() };
    let marks = vec![mark("a-1", ahead * 3), mark("a", ahead + 50)];
    let data = encode_cbor(&Commit { inbox_watermarks: marks, ..Commit::default() }).unwrap();
    let id: String = raw_hash(&data).iter().map(|byte| format!("{byte:02x}")).collect();
    cluster.objects.put_if_absent(&format!("commits/{id}.cbor"), data.into()).await.unwrap();
    let head = [("head", Some(id.as_str()))].into_iter().collect::<std::collections::BTreeMap<_, _>>();
    let head = encode_cbor(&head).unwrap().into();
    assert!(cluster.refs.cas(&RefKeys::head("folded"), None, Some(head)).await.unwrap());
    assert_eq!(submit("folded").await, ahead + 51);
    assert!(submit("other").await < ahead, "branches are numbered on their own");
}

#[tokio::test]
async fn a_batcher_that_cannot_publish_now_leaves_the_commit_in_the_inbox() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node_with("b", Options::default()).await);
    a.meet(&["a", "b"]).await;
    let branches = [a.branch_of("a").await, a.branch_of("b").await];
    for node in [&a, &b] {
        *node.service.refuse.lock().unwrap() = Some(Error::RateLimited(1));
    }
    for branch in &branches {
        queued(soon(a.mesh.submit_branch_commit(request(branch, "busy"))).await.unwrap());
    }
    // An answer about the commit itself is final.
    *b.service.refuse.lock().unwrap() = Some(Error::Runtime("bad commit".into()));
    let refused = soon(a.mesh.submit_branch_commit(request(&branches[1], "bad"))).await;
    assert!(refused.unwrap_err().to_string().contains("bad commit"));
    // `b` listens, but does not serve yet.
    drop(b);
    let _starting = cluster.idle_node("b").await;
    let branch = &branches[1];
    queued(soon(a.mesh.submit_branch_commit(request(branch, "starting"))).await.unwrap());
    // A peer that leaves queues its own commits as well.
    a.mesh.leave().await.unwrap();
    queued(soon(a.mesh.submit_branch_commit(request(&branches[0], "leaving"))).await.unwrap());
    let entries = cluster.objects.list("inbox/", None, 10).await.unwrap();
    let mut runs = Vec::new();
    for entry in entries {
        let (data, _) = cluster.objects.get(&entry.key).await.unwrap().unwrap();
        runs.push(decode_cbor::<tl_types::InboxEntry>(&data).unwrap().run_id);
    }
    runs.sort_unstable();
    assert_eq!(runs, ["busy", "busy", "leaving", "starting"]);
}
