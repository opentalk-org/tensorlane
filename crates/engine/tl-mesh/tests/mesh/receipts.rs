//! Receipts that are partial, late, repeated or not wanted at all.
use futures_util::StreamExt;
use tl_core::Error;
use tl_mesh::{LocalRunOwner, OwnerConfig, OwnerEvent, OwnerEventStream, RunOwner};
use tl_types::{PackReceipt, ParentOffset, PortOutput, RunRecord, WorkUnit};

use crate::support::{Cluster, Node, receipt, soon, unit};

struct Fixture {
    node: Node,
    owner: LocalRunOwner,
    events: OwnerEventStream,
    _cluster: Cluster,
}

impl Fixture {
    async fn new(config: OwnerConfig) -> Self {
        let cluster = Cluster::new();
        let node = cluster.node("a").await;
        let owner = LocalRunOwner::new(node.mesh.clone(), cluster.refs.clone(), config).unwrap();
        let record = RunRecord { run_id: "run".into(), owner_peer_id: "a".into(), ..RunRecord::default() };
        let events = owner.start_run(record, Vec::new()).await.unwrap();
        Self { node, owner, events, _cluster: cluster }
    }

    /// Hand out `unit`, and wait until its worker has it.
    async fn run(&self, unit: WorkUnit) {
        self.owner.enqueue("run", vec![unit.clone()]).unwrap();
        let has = |service: &crate::support::Service| {
            service.units.lock().unwrap().iter().any(|(_, taken)| *taken == unit).then_some(())
        };
        self.node.service.until(has).await;
    }

    /// The progress after the next accepted receipt.
    async fn progress(&mut self) -> (u64, u64) {
        soon(async {
            loop {
                if let Some(OwnerEvent::Progress { completed_rows, failed_rows }) = self.events.next().await {
                    return (completed_rows, failed_rows);
                }
            }
        })
        .await
    }
}

fn attempt(partition: u32, attempt: u32, parents: &[u64]) -> WorkUnit {
    let selected_parents = (!parents.is_empty()).then(|| parents.to_vec());
    WorkUnit { attempt, selected_parents, ..unit("run", "split", partition) }
}

fn parents(unit: &WorkUnit, parents: &[(u64, u64, bool)]) -> PackReceipt {
    let offset = |&(parent_row, child_len, completed)| ParentOffset {
        parent_row,
        child_start: 0,
        child_len,
        completed,
    };
    let rows = parents.iter().map(|parent| parent.1).sum();
    PackReceipt { parent_offsets: parents.iter().map(offset).collect(), ..receipt(unit, rows) }
}

#[tokio::test]
async fn only_the_worker_of_an_attempt_reports_it() {
    let fixture = Fixture::new(OwnerConfig::default()).await;
    let first = attempt(0, 0, &[]);
    assert!(fixture.owner.on_receipt(receipt(&first, 1)).await.is_err(), "no such stage");
    fixture.run(first.clone()).await;
    assert!(fixture.owner.on_receipt(receipt(&attempt(1, 0, &[]), 1)).await.is_err(), "no such unit");
    assert!(fixture.owner.on_receipt(receipt(&attempt(0, 1, &[]), 1)).await.is_err(), "no such attempt");
    let stolen = fixture.owner.accept_receipt("b", receipt(&first, 1));
    assert!(matches!(stolen, Err(Error::PermissionDenied(_))), "{stolen:?}");
    assert!(fixture.owner.accepted_receipts("run", "split").unwrap().is_empty());
    fixture.owner.accept_receipt("a", receipt(&first, 1)).unwrap();
    assert_eq!(fixture.owner.accepted_receipts("run", "split").unwrap().len(), 1);
}

#[tokio::test]
async fn parents_count_once_and_attempts_complete_each_other() {
    let mut fixture = Fixture::new(OwnerConfig { prefetch: 2, ..OwnerConfig::default() }).await;
    let (first, second) = (attempt(0, 0, &[]), attempt(0, 1, &[1, 2]));
    fixture.run(first.clone()).await;
    let report = parents(&first, &[(0, 3, true), (1, 4, true), (2, 0, false)]);
    fixture.owner.on_receipt(report).await.unwrap();
    assert_eq!(fixture.progress().await, (7, 1));
    fixture.run(second.clone()).await;
    // Two more attempts of the same parents: one is running, one waits for room.
    fixture.run(attempt(1, 0, &[])).await;
    fixture.owner.enqueue("run", vec![attempt(0, 2, &[2])]).unwrap();
    // Parent 1 finished before. The two attempts are complete together, though neither is alone.
    fixture.owner.on_receipt(parents(&second, &[(1, 4, true), (2, 5, true)])).await.unwrap();
    assert_eq!(fixture.progress().await, (12, 0));
    let sealed = fixture.owner.fold_receipts("run", "split").await.unwrap();
    assert_eq!((sealed[0].scopes, sealed[0].completed), (4, 3), "only partition 1 is missing");
    // The queued attempt is gone, so the next unit is a new one.
    fixture.owner.on_receipt(receipt(&attempt(1, 0, &[]), 1)).await.unwrap();
    fixture.run(attempt(2, 0, &[])).await;
    let units = fixture.node.service.units.lock().unwrap();
    assert!(units.iter().all(|(_, unit)| unit.attempt < 2), "{units:?}");
}

#[tokio::test]
async fn an_incomplete_result_is_replaced_and_not_added() {
    let mut fixture = Fixture::new(OwnerConfig::default()).await;
    let (first, second) = (attempt(0, 0, &[]), attempt(0, 1, &[]));
    fixture.run(first.clone()).await;
    fixture.owner.on_receipt(PackReceipt { durable: false, ..receipt(&first, 10) }).await.unwrap();
    assert_eq!(fixture.progress().await, (0, 10), "it is not in the store");
    fixture.run(second.clone()).await;
    fixture.owner.on_receipt(receipt(&second, 10)).await.unwrap();
    assert_eq!(fixture.progress().await, (10, 0));
    assert_eq!(fixture.owner.accepted_receipts("run", "split").unwrap(), [receipt(&second, 10)]);
}

#[tokio::test]
async fn ports_are_declared_and_not_guessed() {
    let fixture = Fixture::new(OwnerConfig::default()).await;
    fixture.owner.declare_ports("run", "split", &["left".into(), "right".into()]).unwrap();
    let units = [attempt(0, 0, &[]), attempt(1, 0, &[])];
    for unit in &units {
        fixture.run(unit.clone()).await;
    }
    assert!(fixture.owner.declare_ports("run", "split", &["left".into()]).is_err(), "it has started");
    let routed = |unit: &WorkUnit, routes: &[(&str, u64)]| PackReceipt {
        union_routes: routes
            .iter()
            .map(|&(port, rows)| (port.to_owned(), PortOutput { rows, ..PortOutput::default() }))
            .collect(),
        ..receipt(unit, 3)
    };
    assert!(fixture.owner.on_receipt(routed(&units[0], &[("up", 3)])).await.is_err(), "unknown port");
    // Both forget the same port.
    for unit in &units {
        fixture.owner.on_receipt(routed(unit, &[("left", 3)])).await.unwrap();
    }
    let sealed = fixture.owner.fold_receipts("run", "split").await.unwrap();
    assert_eq!((sealed[0].scopes, sealed[0].completed), (2, 0));
    let again = attempt(0, 1, &[]);
    fixture.run(again.clone()).await;
    fixture.owner.on_receipt(routed(&again, &[("left", 3), ("right", 0)])).await.unwrap();
    assert_eq!(fixture.owner.fold_receipts("run", "split").await.unwrap()[0].completed, 1);
}

#[tokio::test]
async fn a_unit_that_keeps_failing_is_found_behind_others() {
    let config = OwnerConfig { prefetch: 1, max_attempts: 2, ..OwnerConfig::default() };
    let mut fixture = Fixture::new(config).await;
    fixture.run(attempt(0, 0, &[])).await;
    fixture.owner.enqueue("run", (1..4).map(|partition| attempt(partition, 0, &[])).collect()).unwrap();
    // The first loss makes attempt 1. Then the peer refuses a unit, which goes to the front of the queue as
    // its first attempt.
    assert_eq!(fixture.owner.on_peer_lost("a").await.unwrap()[0].attempt, 1);
    fixture.node.beat().await;
    fixture.node.service.until(|service| (service.units.lock().unwrap().len() == 2).then_some(())).await;
    assert_eq!(fixture.owner.on_peer_lost("a").await.unwrap()[0].attempt, 2);
    let failed = soon(async {
        loop {
            if let Some(OwnerEvent::Finished { status, .. }) = fixture.events.next().await {
                return status;
            }
        }
    });
    assert_eq!(failed.await, tl_types::RunStatus::Failed);
}

#[tokio::test]
async fn a_run_holds_a_bounded_number_of_units() {
    let fixture = Fixture::new(OwnerConfig { max_units: 3, ..OwnerConfig::default() }).await;
    let units = |stage: &str, count| (0..count).map(|partition| unit("run", stage, partition)).collect();
    fixture.owner.enqueue("run", units("map", 2)).unwrap();
    let full = fixture.owner.enqueue("run", units("sort", 2));
    assert!(matches!(full, Err(Error::RateLimited(_))), "{full:?}");
    let has_two =
        |service: &crate::support::Service| (service.units.lock().unwrap().len() == 2).then_some(());
    fixture.node.service.until(has_two).await;
    for partition in 0..2 {
        fixture.owner.on_receipt(receipt(&unit("run", "map", partition), 1)).await.unwrap();
    }
    fixture.owner.seal_stage("run", "map").unwrap();
    fixture.owner.enqueue("run", units("sort", 2)).unwrap();
    // A repeated receipt of the sealed stage is no error of its worker.
    fixture.owner.on_receipt(receipt(&unit("run", "map", 0), 1)).await.unwrap();
    assert!(fixture.owner.enqueue("run", units("map", 1)).is_err());
}
