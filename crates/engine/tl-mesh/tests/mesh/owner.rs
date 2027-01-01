//! Runs whose owner hands out work to real peers.
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tl_core::Error;
use tl_mesh::{LocalRunOwner, Mesh, OwnerConfig, OwnerEvent, OwnerEventStream, RunOwner};
use tl_refs::RefKeys;
use tl_types::{AutoDropRecord, Extent, FailedRunRecord, ParentOffset, RunRecord, RunStatus, WorkUnit};

use crate::support::{Cluster, Node, Options, persist, receipt, soon, unit};

pub fn owner(cluster: &Cluster, node: &Node, config: OwnerConfig) -> LocalRunOwner {
    LocalRunOwner::new(node.mesh.clone(), cluster.refs.clone(), config).unwrap()
}

pub fn record(run: &str) -> RunRecord {
    let (run_id, branch, owner_peer_id) = (run.into(), "main".into(), "a".into());
    RunRecord { run_id, branch, owner_peer_id, run_epoch: 1, ..RunRecord::default() }
}

pub fn units(run: &str, stage: &str, count: u32) -> Vec<WorkUnit> {
    (0..count).map(|partition| unit(run, stage, partition)).collect()
}

async fn until(events: &mut OwnerEventStream, wanted: impl Fn(&OwnerEvent) -> bool) -> OwnerEvent {
    soon(async {
        loop {
            let event = events.next().await.expect("the stream ended");
            if wanted(&event) {
                return event;
            }
        }
    })
    .await
}

/// Units that reached `node`, once there are at least `count`.
pub async fn work(node: &Node, count: usize) -> Vec<WorkUnit> {
    let taken = |service: &crate::support::Service| {
        let units = service.units.lock().unwrap();
        (units.len() >= count).then(|| units.iter().map(|(_, unit)| unit.clone()).collect())
    };
    node.service.until(taken).await
}

#[tokio::test]
async fn work_spreads_over_the_peers_and_follows_its_input() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["a", "b"]).await;
    b.mesh.advertise_pack(0xab).await.unwrap();
    soon(async {
        while a.mesh.locate_pack(0xab).await.unwrap() != ["b"] {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let owner = owner(&cluster, &a, OwnerConfig { prefetch: 2, ..OwnerConfig::default() });
    let mut all = units("run", "map", 6);
    let key = format!("packs/main/{:032x}.pk", 0xab);
    all[0].inputs = vec![Extent { origin: 0, key, offset: 0, len: 10, hash: Default::default() }];
    all[1].prefer_peers = vec!["b".into()];
    let mut events = soon(owner.start_run(record("run"), all)).await.unwrap();
    let (first, second) = (work(&a, 2).await, work(&b, 2).await);
    assert_eq!((first.len(), second.len()), (2, 2), "no peer gets more than it may prefetch");
    let mut local: Vec<_> = second.iter().map(|unit| unit.partition).collect();
    local.sort_unstable();
    assert_eq!(local, [0, 1]);

    for unit in first.iter().chain(&second) {
        owner.on_receipt(receipt(unit, 5)).await.unwrap();
    }
    until(&mut events, |e| *e == OwnerEvent::Progress { completed_rows: 20, failed_rows: 0 }).await;
    let rest = soon(async {
        loop {
            let taken = [&a, &b].map(|node| node.service.units.lock().unwrap()[2..].to_vec()).concat();
            if taken.len() == 2 {
                return taken;
            }
            tokio::task::yield_now().await;
        }
    });
    for (_, unit) in rest.await {
        owner.on_receipt(receipt(&unit, 5)).await.unwrap();
    }
    let sealed = owner.fold_receipts("run", "map").await.unwrap();
    assert!(sealed.len() == 1 && sealed[0].is_complete());
    assert_eq!((sealed[0].scopes, sealed[0].ports[0].rows), (6, 30));
    owner.finish("run", RunStatus::Succeeded, Some("commit".into())).await.unwrap();
    let finished = until(&mut events, |e| matches!(e, OwnerEvent::Finished { .. })).await;
    assert_eq!(
        finished,
        OwnerEvent::Finished { commit: Some("commit".into()), status: RunStatus::Succeeded }
    );
    assert!(soon(events.next()).await.is_none());
    assert!(owner.fold_receipts("run", "map").await.is_err());
}

#[tokio::test]
async fn work_of_a_vanished_peer_runs_again_and_counts_once() {
    let cluster = Cluster::new();
    let options = Options { stale_ms: 400, ..Options::default() };
    let a = cluster.node_with("a", options.clone()).await;
    let b = cluster.node_with("b", options).await;
    a.meet(&["a", "b"]).await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    let mut only = unit("run", "map", 0);
    only.prefer_peers = vec!["b".into()];
    let mut events = owner.start_run(record("run"), vec![only]).await.unwrap();
    let first = work(&b, 1).await.remove(0);
    // `b` stops without a word, while `a` stays alive.
    drop(b);
    let beating = tokio::spawn(async move {
        loop {
            a.beat().await;
            if let Some(unit) = a.service.units.lock().unwrap().first() {
                return unit.1.clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    until(&mut events, |e| *e == OwnerEvent::PeerLost("b".into())).await;
    let second = soon(beating).await.unwrap();
    assert_eq!((first.attempt, second.attempt, second.partition), (0, 1, 0));

    for unit in [&second, &second, &first] {
        owner.on_receipt(receipt(unit, 5)).await.unwrap();
    }
    assert_eq!(owner.accepted_receipts("run", "map").unwrap(), [receipt(&second, 5)]);
    let sealed = owner.fold_receipts("run", "map").await.unwrap();
    assert!(sealed[0].is_complete() && sealed[0].ports[0].rows == 5);
}

#[tokio::test]
async fn a_late_result_makes_its_replacement_unnecessary() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig { prefetch: 1, ..OwnerConfig::default() });
    let _events = owner.start_run(record("run"), units("run", "map", 2)).await.unwrap();
    let first = work(&a, 1).await.remove(0);
    // Until `a` sends another heartbeat it gets nothing, so the new attempt stays in the queue.
    let again = owner.on_peer_lost("a").await.unwrap();
    assert_eq!(again, [WorkUnit { attempt: 1, ..first.clone() }]);
    assert!(owner.on_peer_lost("a").await.unwrap().is_empty());
    owner.on_receipt(receipt(&first, 5)).await.unwrap();
    a.beat().await;
    assert_eq!(work(&a, 2).await[1].partition, 1, "partition 0 is done");
}

#[tokio::test]
async fn failed_parents_stay_incomplete_until_a_retry() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    let mut events = owner.start_run(record("run"), units("run", "split", 2)).await.unwrap();
    work(&a, 2).await;
    let parent =
        |parent_row, child_len, completed| ParentOffset { parent_row, child_start: 0, child_len, completed };
    let mut second = receipt(&unit("run", "split", 1), 4);
    second.parent_offsets = vec![parent(2, 4, true)];
    owner.on_receipt(second).await.unwrap();
    let mut first = receipt(&unit("run", "split", 0), 3);
    first.parent_offsets = vec![parent(0, 3, true), parent(1, 0, false)];
    owner.on_receipt(first).await.unwrap();
    until(&mut events, |e| *e == OwnerEvent::Progress { completed_rows: 7, failed_rows: 1 }).await;
    let partial = owner.fold_receipts("run", "split").await.unwrap();
    assert!(!partial[0].is_complete());
    assert_eq!((partial[0].scopes, partial[0].completed), (3, 2));

    let mut retry = WorkUnit { attempt: 1, ..unit("run", "split", 0) };
    retry.selected_parents = Some(vec![1]);
    owner.enqueue("run", vec![retry.clone()]).unwrap();
    assert_eq!(work(&a, 3).await[2], retry);
    let mut done = receipt(&retry, 2);
    done.parent_offsets = vec![parent(1, 2, true)];
    owner.on_receipt(done).await.unwrap();
    until(&mut events, |e| *e == OwnerEvent::Progress { completed_rows: 9, failed_rows: 0 }).await;
    let sealed = owner.fold_receipts("run", "split").await.unwrap();
    assert!(sealed[0].is_complete());
    let starts: Vec<_> =
        sealed[0].parent_offsets.iter().map(|p| (p.parent_row, p.child_start, p.child_len)).collect();
    assert_eq!(starts, [(0, 0, 3), (1, 3, 2), (2, 5, 4)]);
}

#[tokio::test]
async fn a_stall_is_reported_once_until_something_happens() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let stall_timeout = Duration::from_millis(150);
    let owner = owner(&cluster, &a, OwnerConfig { stall_timeout, ..OwnerConfig::default() });
    let mut events = owner.start_run(record("run"), units("run", "map", 2)).await.unwrap();
    let work = work(&a, 2).await;
    let stalled = |e: &OwnerEvent| matches!(e, OwnerEvent::StallDetected { idle_ms } if *idle_ms >= 150);
    until(&mut events, stalled).await;
    assert!(tokio::time::timeout(2 * stall_timeout, events.next()).await.is_err(), "reported twice");
    owner.on_receipt(receipt(&work[0], 1)).await.unwrap();
    until(&mut events, stalled).await;
    owner.on_receipt(receipt(&work[1], 1)).await.unwrap();
    until(&mut events, |e| *e == OwnerEvent::Progress { completed_rows: 2, failed_rows: 0 }).await;
    assert!(tokio::time::timeout(2 * stall_timeout, events.next()).await.is_err(), "nothing to wait for");
}

#[tokio::test]
async fn cancel_reaches_the_workers_and_salvage_ends_the_run() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["a", "b"]).await;
    let owner = owner(&cluster, &a, OwnerConfig { prefetch: 1, ..OwnerConfig::default() });
    let mut events = owner.start_run(record("run"), units("run", "map", 10)).await.unwrap();
    owner.checkpoint_run(&record("run")).await.unwrap();
    assert!(cluster.refs.get(&RefKeys::run("run")).await.unwrap().body.is_some());
    assert!(owner.checkpoint_age("run").unwrap().is_some());
    let done = work(&a, 1).await.remove(0);
    work(&b, 1).await;
    let started = std::time::Instant::now();
    assert!(soon(owner.cancel("run")).await.unwrap());
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(!owner.cancel("run").await.unwrap(), "already cancelled");
    for node in [&a, &b] {
        // Repeated if the first request overtook a unit.
        let cancelled = node.service.cancelled.lock().unwrap();
        assert!(!cancelled.is_empty() && cancelled.iter().all(|run| run == "run"));
    }
    until(&mut events, |e| *e == OwnerEvent::Cancelled).await;
    // What finished just before is still worth keeping.
    owner.on_receipt(receipt(&done, 5)).await.unwrap();
    assert_eq!(owner.accepted_receipts("run", "map").unwrap().len(), 1);
    assert!(owner.enqueue("run", units("run", "map", 1)).is_err());

    let failed = FailedRunRecord {
        run_id: "run".into(),
        branch: "main".into(),
        partial_commit: "partial".into(),
        auto_drops: Vec::new(),
        failed_nodes: Vec::new(),
        failed_parents: Default::default(),
        failed_ms: 1,
    };
    owner.salvage_failed(&failed).await.unwrap();
    until(&mut events, |e| matches!(e, OwnerEvent::Finished { status: RunStatus::Cancelled, .. })).await;
    assert!(cluster.refs.get(&RefKeys::failed("run")).await.unwrap().body.is_some());
    assert!(cluster.refs.get(&RefKeys::run("run")).await.unwrap().body.is_none());
    owner.salvage_failed(&failed).await.unwrap();
}

#[tokio::test]
async fn a_salvaged_run_is_not_revived_by_its_old_owner() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    let mut events = owner.start_run(record("run"), units("run", "map", 1)).await.unwrap();
    owner.checkpoint_run(&record("run")).await.unwrap();
    let key = RefKeys::run("run");
    let state = cluster.refs.get(&key).await.unwrap();
    assert!(cluster.refs.cas(&key, state.token.as_ref(), None).await.unwrap());
    let drop = AutoDropRecord {
        node: Default::default(),
        port: "value".into(),
        op_hash: String::new(),
        reason: "cheap".into(),
        estimated_bytes: 1,
    };
    let changed = RunRecord { auto_drops: vec![drop], ..record("run") };
    assert!(owner.checkpoint_run(&changed).await.is_err());
    until(&mut events, |e| matches!(e, OwnerEvent::Finished { status: RunStatus::Failed, commit: None }))
        .await;
    assert!(cluster.refs.get(&key).await.unwrap().body.is_none());
}

#[tokio::test]
async fn a_unit_that_always_fails_stops_its_run() {
    let cluster = Cluster::new();
    let a = Arc::new(cluster.node("a").await);
    *a.service.refuse.lock().unwrap() = Some(Error::Runtime("out of disk".into()));
    let owner = owner(&cluster, &a, OwnerConfig { max_attempts: 3, ..OwnerConfig::default() });
    let mut events = owner.start_run(record("run"), units("run", "map", 1)).await.unwrap();
    let beating = tokio::spawn({
        let a = a.clone();
        async move {
            loop {
                a.beat().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });
    until(&mut events, |e| matches!(e, OwnerEvent::Finished { status: RunStatus::Failed, commit: None }))
        .await;
    beating.abort();
    let error = owner.last_error("run").unwrap().unwrap().to_string();
    assert!(error.contains("failed 3 times") && error.contains("out of disk"), "{error}");
}

#[tokio::test]
async fn a_failed_unit_is_tried_again_until_its_attempts_are_used_up() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig { max_attempts: 2, ..OwnerConfig::default() });
    let mut events = owner.start_run(record("run"), units("run", "map", 1)).await.unwrap();
    let error = || Error::Runtime("the disk is full".into());
    let first = work(&a, 1).await.remove(0);
    owner.unit_failed("b", first.clone(), error()).await.unwrap();
    assert_eq!(owner.last_error("run").unwrap(), None, "another peer has this unit");
    owner.unit_failed("a", first.clone(), error()).await.unwrap();
    let second = work(&a, 2).await.remove(1);
    assert_eq!(second, WorkUnit { attempt: 1, ..first.clone() });
    owner.unit_failed("a", first, error()).await.unwrap();
    owner.unit_failed("a", second, error()).await.unwrap();
    until(&mut events, |e| matches!(e, OwnerEvent::Finished { status: RunStatus::Failed, commit: None }))
        .await;
    assert!(owner.last_error("run").unwrap().unwrap().to_string().contains("the disk is full"));
}

#[tokio::test]
async fn temporary_outputs_need_no_store() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let owner = owner(&cluster, &a, OwnerConfig::default());
    let temporary = WorkUnit { persist: persist("Ephemeral"), ..unit("run", "temp", 0) };
    let _events = owner.start_run(record("run"), vec![temporary, unit("run", "stored", 0)]).await.unwrap();
    for unit in work(&a, 2).await {
        let mut streamed = receipt(&unit, 1);
        streamed.durable = false;
        owner.on_receipt(streamed).await.unwrap();
    }
    assert!(owner.fold_receipts("run", "temp").await.unwrap()[0].is_complete());
    assert!(!owner.fold_receipts("run", "stored").await.unwrap()[0].is_complete());
}
