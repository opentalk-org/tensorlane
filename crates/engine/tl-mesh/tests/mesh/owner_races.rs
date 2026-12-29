//! Writers of a run's refs that get in each other's way.
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Error, Result};
use tl_mesh::{LocalRunOwner, OwnerConfig, RunOwner};
use tl_refs::{RefKeys, RefListEntry, RefState, Refs};
use tl_types::{AutoDropRecord, CasToken, FailedRunRecord, RunRecord, decode_cbor, encode_cbor};
use tokio::sync::{Notify, Semaphore};

use crate::support::{Cluster, soon};

/// The refs of the cluster, with a say in when a write happens.
struct Slow {
    refs: Arc<dyn Refs>,
    /// Writes to `refs/runs/*` that arrived, and permits for them. `None` lets all pass.
    gate: Option<Semaphore>,
    arrived: Notify,
    /// Written to the run's ref right after the next write to `refs/failed/*`.
    successor: Mutex<Option<RunRecord>>,
}

impl Slow {
    fn new(cluster: &Cluster, gate: Option<Semaphore>, successor: Option<RunRecord>) -> Arc<Self> {
        let (refs, arrived, successor) = (cluster.refs.clone(), Notify::new(), Mutex::new(successor));
        Arc::new(Self { refs, gate, arrived, successor })
    }
}

#[async_trait]
impl Refs for Slow {
    async fn get(&self, key: &str) -> Result<RefState> {
        self.refs.get(key).await
    }

    async fn swap(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
    ) -> Result<Option<CasToken>> {
        if let Some(gate) = self.gate.as_ref().filter(|_| key.starts_with("refs/runs/")) {
            self.arrived.notify_one();
            gate.acquire().await.unwrap().forget();
        }
        let done = self.refs.swap(key, expected, value).await?;
        let successor = self.successor.lock().unwrap().take_if(|_| key.starts_with("refs/failed/"));
        if let Some(record) = successor {
            write(&*self.refs, &record).await;
        }
        Ok(done)
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.refs.list(prefix, after, limit).await
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        self.refs.batch_get(keys).await
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        self.refs.batch_put(entries).await
    }
}

async fn write(refs: &dyn Refs, record: &RunRecord) {
    let key = RefKeys::run(&record.run_id);
    let state = refs.get(&key).await.unwrap();
    let body = encode_cbor(record).unwrap().into();
    assert!(refs.cas(&key, state.token.as_ref(), Some(body)).await.unwrap());
}

async fn stored(cluster: &Cluster) -> Option<RunRecord> {
    let body = cluster.refs.get(&RefKeys::run("run")).await.unwrap().body?;
    Some(decode_cbor(&body).unwrap())
}

fn record(owner: &str, run_epoch: u64, heartbeat_ms: u64) -> RunRecord {
    let (run_id, owner_peer_id) = ("run".into(), owner.into());
    RunRecord { run_id, owner_peer_id, run_epoch, heartbeat_ms, ..RunRecord::default() }
}

fn dropped(reason: &str) -> AutoDropRecord {
    AutoDropRecord {
        node: Default::default(),
        port: "value".into(),
        op_hash: String::new(),
        reason: reason.into(),
        estimated_bytes: 1,
    }
}

fn failed() -> FailedRunRecord {
    FailedRunRecord {
        run_id: "run".into(),
        branch: "main".into(),
        partial_commit: "partial".into(),
        auto_drops: Vec::new(),
        failed_nodes: Vec::new(),
        failed_parents: Default::default(),
        failed_ms: 1,
    }
}

async fn salvaged(cluster: &Cluster) -> Option<FailedRunRecord> {
    let body = cluster.refs.get(&RefKeys::failed("run")).await.unwrap().body?;
    Some(decode_cbor(&body).unwrap())
}

#[tokio::test]
async fn drops_are_durable_whatever_else_writes_the_run() {
    let cluster = Cluster::new();
    let node = cluster.node("a").await;
    let refs = Slow::new(&cluster, Some(Semaphore::new(0)), None);
    let owner =
        Arc::new(LocalRunOwner::new(node.mesh.clone(), refs.clone(), OwnerConfig::default()).unwrap());
    let _events = owner.start_run(record("a", 1, 0), Vec::new()).await.unwrap();
    let checkpoint = |auto_drops: Vec<AutoDropRecord>| {
        let owner = owner.clone();
        tokio::spawn(
            async move { owner.checkpoint_run(&RunRecord { auto_drops, ..record("a", 1, 0) }).await },
        )
    };
    // A write without drops is on its way when two drops follow, each from its own caller.
    let first = checkpoint(Vec::new());
    soon(refs.arrived.notified()).await;
    let (one, two) = (checkpoint(vec![dropped("one")]), checkpoint(vec![dropped("two")]));
    tokio::task::yield_now().await;
    assert!(!one.is_finished() && !two.is_finished(), "nothing is durable yet");
    refs.gate.as_ref().unwrap().add_permits(100);
    for write in [first, one, two] {
        soon(write).await.unwrap().unwrap();
    }
    let reasons = |record: RunRecord| {
        let mut reasons: Vec<_> = record.auto_drops.into_iter().map(|drop| drop.reason).collect();
        reasons.sort_unstable();
        reasons
    };
    assert_eq!(reasons(stored(&cluster).await.unwrap()), ["one", "two"]);
    // A record that forgot them changes nothing, even when it is written.
    soon(checkpoint(vec![dropped("three")])).await.unwrap().unwrap();
    assert_eq!(reasons(stored(&cluster).await.unwrap()), ["one", "three", "two"]);
}

#[tokio::test]
async fn a_successor_keeps_its_run_during_a_salvage() {
    let cluster = Cluster::new();
    let node = cluster.node("a").await;
    let now = u64::MAX / 2;
    // `b` was silent since 1970. While `a` salvages its run, `c` takes over.
    write(&*cluster.refs, &record("b", 1, 0)).await;
    let refs = Slow::new(&cluster, None, Some(record("c", 2, now)));
    let owner = LocalRunOwner::new(node.mesh.clone(), refs, OwnerConfig::default()).unwrap();
    let taken = soon(owner.salvage_failed(&failed())).await;
    assert!(matches!(taken, Err(Error::PermissionDenied(_))), "{taken:?}");
    assert_eq!(stored(&cluster).await, Some(record("c", 2, now)));
    assert_eq!(salvaged(&cluster).await, None, "a live run did not fail");
    // The next try sees at once that `c` is alive.
    assert!(soon(owner.salvage_failed(&failed())).await.is_err());
    assert_eq!(salvaged(&cluster).await, None);
}

#[tokio::test]
async fn an_owner_that_was_replaced_salvages_nothing() {
    let cluster = Cluster::new();
    let node = cluster.node("a").await;
    let owner = LocalRunOwner::new(node.mesh.clone(), cluster.refs.clone(), OwnerConfig::default()).unwrap();
    let _events = owner.start_run(record("a", 1, 0), Vec::new()).await.unwrap();
    owner.checkpoint_run(&record("a", 1, 0)).await.unwrap();
    write(&*cluster.refs, &record("c", 2, 5)).await;
    assert!(matches!(soon(owner.salvage_failed(&failed())).await, Err(Error::PermissionDenied(_))));
    assert_eq!(stored(&cluster).await, Some(record("c", 2, 5)));
    assert_eq!(salvaged(&cluster).await, None);
}

#[tokio::test]
async fn an_abandoned_run_is_salvaged_once() {
    let cluster = Cluster::new();
    let node = cluster.node("a").await;
    let owner = LocalRunOwner::new(node.mesh.clone(), cluster.refs.clone(), OwnerConfig::default()).unwrap();
    let nothing = soon(owner.salvage_failed(&failed())).await;
    assert!(matches!(nothing, Err(Error::NotFound(_))), "it may have succeeded: {nothing:?}");
    let left = RunRecord { auto_drops: vec![dropped("gone")], ..record("b", 1, 0) };
    write(&*cluster.refs, &left).await;
    for _ in 0..2 {
        soon(owner.salvage_failed(&failed())).await.unwrap();
    }
    assert_eq!(stored(&cluster).await, None);
    assert_eq!(salvaged(&cluster).await.unwrap().auto_drops, [dropped("gone")]);
}
