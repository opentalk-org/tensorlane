//! Workers on a real mesh over loopback: shuffled stages, and owners that vanish.
mod support;

use std::collections::BTreeSet;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use support::{
    Numbers, Stages, Stuck, Sum, by_row, compute, config, soon, table, target, unit, until, value, work,
};
use tl_core::{Error, Result};
use tl_graph::{ComputeShape, PersistMode, Runtime};
use tl_mesh::{
    BatchCommitRequest, BatchCommitResult, Credit, Mesh, MeshConfig, Overflow, PeerIdentity, PeerListener,
    PeerMesh, PeerMeshConfig, PeerService, ShuffleSpec,
};
use tl_refs::ObjectRefs;
use tl_types::{PackReceipt, PeerId, PeerInfo, WorkKind, WorkUnit};
use tl_worker::{
    FusedStage, HostCapacity, InputSource, InputTable, LocalWorker, Operator, ShuffleOutput, StageSpec,
    Worker, WorkerConfig,
};

/// Accepts units without running them: the tests call the workers themselves.
struct Idle;

#[async_trait]
impl PeerService for Idle {
    async fn dispatch(&self, _: &str, _: WorkUnit) -> Result<()> {
        Ok(())
    }
    async fn receipt(&self, _: &str, _: PackReceipt) -> Result<()> {
        Err(Error::Call("unexpected".into()))
    }
    async fn unit_failed(&self, _: &str, _: WorkUnit, _: Error) -> Result<()> {
        Err(Error::Call("unexpected".into()))
    }
    async fn cancel(&self, _: &str, _: &str) -> Result<bool> {
        Err(Error::Call("unexpected".into()))
    }
    async fn publish(&self, _: &str, _: Vec<(PeerId, BatchCommitRequest)>) -> Vec<Result<BatchCommitResult>> {
        vec![Err(Error::Call("unexpected".into()))]
    }
}

struct Authority(Issuer<'static, KeyPair>, Vec<u8>);

impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap().der().to_vec();
        Self(Issuer::new(params, key), certificate)
    }

    fn identity(&self, peer: &str) -> PeerIdentity {
        let key = KeyPair::generate().unwrap();
        let certificate = CertificateParams::new(vec![peer.to_owned()]).unwrap().signed_by(&key, &self.0);
        PeerIdentity {
            peer_id: peer.into(),
            cluster_ca: self.1.clone(),
            certificates: vec![certificate.unwrap().der().to_vec()],
            key: key.serialize_der(),
        }
    }
}

/// The heartbeat that a worker sends, with what this host has.
fn now(info: &PeerInfo) -> PeerInfo {
    HostCapacity::sample(&std::env::temp_dir(), Default::default()).unwrap().advertise(info.clone())
}

async fn node(authority: &Authority, store: &support::store::Store, peer: &str) -> (Arc<PeerMesh>, PeerInfo) {
    let listener = PeerListener::bind((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
    let addr = listener.local_addr().to_string();
    let credit = Credit { frames: 64, bytes: 8 << 20 };
    let mesh = MeshConfig {
        peer_id: peer.into(),
        region: "eu".into(),
        heartbeat_interval_ms: 20,
        stale_owner_ms: 60_000,
    };
    let config = PeerMeshConfig {
        mesh,
        identity: authority.identity(peer),
        relay: None,
        connections_per_peer: 1,
        window: credit,
        spool_ram: credit,
        spool_overflow: Overflow::Local { dir: store.dir.path().join("scratch"), max_bytes: 1 << 30 },
    };
    let refs = Arc::new(ObjectRefs::new(store.objects.clone()));
    let mesh = Arc::new(PeerMesh::start(config, listener, refs, store.objects.clone()).unwrap());
    mesh.serve(Arc::new(Idle), Arc::new(store.storage.clone()));
    let (peer_id, region) = (peer.into(), "eu".into());
    let info = PeerInfo { peer_id, addr, region, cpu_millis: 1000, ..Default::default() };
    mesh.heartbeat(&now(&info)).await.unwrap();
    (mesh, info)
}

/// Wait until `mesh` lists `peer`, which it looks up from time to time.
async fn meet(mesh: &PeerMesh, peer: &str) {
    let listed = async {
        while !mesh.peers().await.unwrap().iter().any(|info| info.peer_id == peer) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    soon(listed).await;
}

const PARTITIONS: u32 = 4;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_peers_shuffle_and_each_consumer_gets_whole_keys() {
    let (store, authority) = (support::store::store(), Authority::new());
    let root = support::write(&store, 0..4000).await;
    let stages = Arc::new(Stages::default());
    stages.add("sum", || {
        let op = compute("sum", "small", ComputeShape::Reduce, Runtime::Rust);
        let work = work(&op, WorkKind::Bucketed, 0);
        let mut spec = StageSpec::new(Arc::new(op), tl_types::StageWork { volume: live(), ..work }, "main");
        let source = InputSource::Shuffle { stage: "small-stage".into() };
        spec.inputs.insert(target("small"), InputTable::new(value(), source));
        spec.operator = Some(Operator::Local(Arc::new(Sum)));
        spec
    });
    let mut workers = Vec::new();
    for (index, peer) in ["a", "b"].into_iter().enumerate() {
        let (mesh, _) = node(&authority, &store, peer).await;
        let spec =
            ShuffleSpec { partitions: PARTITIONS, consumers: 1, producers: vec!["a".into(), "b".into()] };
        mesh.declare_shuffle("run", "small-stage", spec).unwrap();
        // Each peer produces one half.
        let (root, start) = (root.clone(), 2000 * index as u64);
        let own = Arc::new(Stages::default());
        own.add("small", move || {
            let mut spec = by_row(compute("small", "numbers", ComputeShape::Map1To1, Runtime::Rust), 2000);
            spec.inputs.insert(target("numbers"), table(&root, start..start + 2000));
            spec.operator = Numbers::new(|x| Ok(vec![x % 10])).operator();
            spec.shuffle = Some(ShuffleOutput { partitions: PARTITIONS, keys: vec![0] });
            spec
        });
        let resolver = Arc::new(Both(own, stages.clone()));
        let config = WorkerConfig { peer_id: peer.into(), ..config() };
        let scratch = store.dir.path().join("scratch");
        let worker = LocalWorker::new(config, store.tables.clone(), resolver, scratch).unwrap();
        workers.push((Arc::new(worker.with_mesh(mesh.clone()).unwrap()), mesh));
    }
    meet(&workers[0].1, "b").await;
    meet(&workers[1].1, "a").await;
    // Consumers start first, as in a pipeline.
    let consumers: Vec<_> = (0..PARTITIONS)
        .map(|partition| {
            let worker = workers[partition as usize % 2].0.clone();
            let mut unit = unit("run", "sum", PersistMode::Stored);
            unit.partition = partition;
            tokio::spawn(async move { worker.execute_unit(unit).await })
        })
        .collect();
    for (worker, _) in &workers {
        let receipt = soon(worker.execute_unit(unit("run", "small", PersistMode::Ephemeral))).await.unwrap();
        assert_eq!((receipt.rows, receipt.durable), (2000, false));
    }
    let outputs = [(String::new(), value())].into();
    let mut sums = Vec::new();
    for consumer in consumers {
        let receipt = soon(consumer).await.unwrap().unwrap();
        let ports = tl_worker::read_receipt(&store.storage, &receipt, &outputs).await.unwrap();
        sums.extend(support::values(&ports[""]));
    }
    // 400 rows for each digit, and all rows of a digit in one partition.
    assert_eq!(sums.iter().sum::<i64>(), 400 * 45);
    assert!(sums.iter().all(|sum| sum % 400 == 0), "{sums:?}");
}

fn live() -> tl_types::WorkVolume {
    tl_types::WorkVolume::Dynamic { blocked_by: vec![support::node("small")] }
}

/// The stages of one peer, then those of all.
struct Both(Arc<Stages>, Arc<Stages>);

#[async_trait]
impl tl_worker::StageResolver for Both {
    async fn resolve(&self, unit: &WorkUnit) -> Result<StageSpec> {
        match self.0.resolve(unit).await {
            Ok(spec) => Ok(spec),
            Err(_) => self.1.resolve(unit).await,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_owner_stops_its_run_without_a_call() {
    let (store, authority) = (support::store::store(), Authority::new());
    let root = support::write(&store, 0..4).await;
    let (owner, info) = node(&authority, &store, "owner").await;
    let (mesh, _) = node(&authority, &store, "local").await;
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let stages = Arc::new(Stages::default());
    stages.add("stuck", move || {
        let mut spec = by_row(compute("stuck", "numbers", ComputeShape::Map1To1, Runtime::Rust), 4);
        spec.inputs.insert(target("numbers"), table(&root, 0..4));
        spec.operator = Some(Operator::Local(Arc::new(Stuck(started.clone()))));
        spec
    });
    let config = WorkerConfig { owner_heartbeat_timeout_ms: 1000, ..config() };
    let scratch = store.dir.path().join("scratch");
    let worker = LocalWorker::new(config, store.tables.clone(), stages, scratch).unwrap();
    let worker = Arc::new(worker.with_mesh(mesh.clone()).unwrap());
    // The unit connects the two, and heartbeats follow that connection.
    let stuck = unit("run", "stuck", PersistMode::Ephemeral);
    meet(&owner, "local").await;
    soon(owner.dispatch("local", stuck.clone())).await.unwrap();
    let beats = tokio::spawn(async move {
        loop {
            owner.heartbeat(&now(&info)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    until("a heartbeat", || mesh.silent_for("owner").is_some()).await;
    worker.own_run("run", "owner".into());
    let running = tokio::spawn({
        let worker = worker.clone();
        async move { worker.execute_unit(stuck).await }
    });
    soon(starts.recv()).await.unwrap();
    // The unit outlives the limit as long as the owner sends heartbeats.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!running.is_finished());
    // Dropping the mesh of the owner ends its connections and its heartbeats.
    beats.abort();
    let error = soon(running).await.unwrap().unwrap_err();
    assert!(error.to_string().contains("lost its owner"), "{error}");
    until("the release", || worker.metrics().active_units == 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_with_other_batches_replaces_the_failed_attempt() {
    let (store, authority) = (support::store::store(), Authority::new());
    let root = support::write(&store, 0..4000).await;
    let (mesh, _) = node(&authority, &store, "local").await;
    let spec = ShuffleSpec { partitions: PARTITIONS, consumers: 1, producers: vec!["local".into()] };
    mesh.declare_shuffle("run", "small-stage", spec).unwrap();
    let stages = Arc::new(Stages::default());
    let breaks = Arc::new(AtomicBool::new(true));
    for (name, source) in [("same", "numbers"), ("small", "same"), ("all", "small")] {
        let (root, breaks) = (root.clone(), breaks.clone());
        stages.add(name, move || {
            let mut spec = by_row(compute(name, source, ComputeShape::Map1To1, Runtime::Rust), 4000);
            let shuffled = InputTable::new(value(), InputSource::Shuffle { stage: "small-stage".into() });
            match name {
                "same" => drop(spec.inputs.insert(target("numbers"), table(&root, 0..4000))),
                "small" => spec.shuffle = Some(ShuffleOutput { partitions: PARTITIONS, keys: vec![0] }),
                _ => {
                    spec.inputs.insert(target("small"), shuffled);
                    spec.work.work = WorkKind::Dynamic;
                    spec.work.volume = live();
                }
            }
            let breaks = breaks.load(Ordering::SeqCst) && name == "small";
            let step =
                move |x| if breaks && x == 3000 { Err(Error::Call("halfway".into())) } else { Ok(vec![x]) };
            spec.operator = Numbers::new(step).operator();
            spec
        });
    }
    let scratch = store.dir.path().join("scratch");
    // Room for all consumers and the chain at once: they wait for each other.
    let budget = tl_worker::AdmissionBudget { cpu_millis: 8000, ..support::budget() };
    let config = WorkerConfig { budget, ..config() };
    let worker = LocalWorker::new(config, store.tables.clone(), stages, scratch).unwrap();
    let worker = Arc::new(worker.with_mesh(mesh.clone()).unwrap());
    // Consumers that already have a part of the first attempt fail with it, and their retry gets the second.
    let consumers: Vec<_> = (0..PARTITIONS)
        .map(|partition| {
            let (worker, mut unit) = (worker.clone(), unit("run", "all", PersistMode::Stored));
            unit.partition = partition;
            tokio::spawn(async move {
                loop {
                    match worker.execute_unit(unit.clone()).await {
                        Ok(receipt) => break receipt,
                        Err(_) => unit.attempt += 1,
                    }
                }
            })
        })
        .collect();
    let produce = |attempt, rows| {
        let mut stages = ["same", "small"].map(|name| unit("run", name, PersistMode::Ephemeral));
        stages.iter_mut().for_each(|unit| unit.attempt = attempt);
        let fused = FusedStage { stages: stages.into(), micro_batch_rows: rows, micro_batch_bytes: 1 << 20 };
        soon(worker.execute_fused(fused))
    };
    assert_eq!(produce(1, 100).await.unwrap_err(), Error::Call("halfway".into()));
    breaks.store(false, Ordering::SeqCst);
    assert_eq!(produce(2, 333).await.unwrap()[1].rows, 4000);
    let outputs = [(String::new(), value())].into();
    let mut rows = Vec::new();
    for consumer in consumers {
        let receipt = soon(consumer).await.unwrap();
        let ports = tl_worker::read_receipt(&store.storage, &receipt, &outputs).await.unwrap();
        let part = support::values(&ports[""]);
        assert!(part.is_sorted(), "a partition keeps the order of its producer");
        rows.extend(part);
    }
    rows.sort_unstable();
    assert_eq!(rows, (0..4000).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_pack_of_a_unit_is_advertised() {
    let (store, authority) = (support::store::store(), Authority::new());
    let root = support::write(&store, 0..160).await;
    let (mesh, _) = node(&authority, &store, "local").await;
    let stages = Arc::new(Stages::default());
    stages.add("large", move || {
        let mut spec = by_row(compute("large", "numbers", ComputeShape::Expand1ToN, Runtime::Rust), 160);
        spec.inputs.insert(target("numbers"), table(&root, 0..160));
        // Numbers without a pattern, so that nothing makes them smaller than a pack of 64 MiB.
        let mixed = |x: i64| x.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64).rotate_left(29);
        let step = move |x| Ok((0..65_536).map(|i| mixed(mixed(x * 65_536 + i) ^ i)).collect());
        spec.operator = Numbers::new(step).operator();
        spec
    });
    let scratch = store.dir.path().join("scratch");
    let worker = LocalWorker::new(config(), store.tables.clone(), stages, scratch).unwrap();
    let worker = worker.with_mesh(mesh.clone()).unwrap();
    let receipt = soon(worker.execute_unit(unit("run", "large", PersistMode::Stored))).await.unwrap();
    let packs: BTreeSet<_> = receipt.extents.iter().map(|extent| extent.key.clone()).collect();
    assert!(packs.len() > 1, "{packs:?}");
    for key in packs {
        let id = key.rsplit('/').next().and_then(|name| name.strip_suffix(".pk")).unwrap();
        let id = u128::from_str_radix(id, 16).unwrap();
        assert_eq!(mesh.locate_pack(id).await.unwrap(), ["local"], "{key}");
    }
}

#[tokio::test]
async fn a_shuffle_without_partitions_is_refused() {
    let fixture = support::fixture(config());
    let root = support::write(&fixture.store, 0..4).await;
    fixture.stages.add("none", move || {
        let mut spec = by_row(compute("none", "numbers", ComputeShape::Map1To1, Runtime::Rust), 4);
        spec.inputs.insert(target("numbers"), table(&root, 0..4));
        spec.operator = Numbers::new(|x| Ok(vec![x])).operator();
        spec.shuffle = Some(ShuffleOutput { partitions: 0, keys: vec![0] });
        spec
    });
    let error = soon(fixture.worker.execute_unit(unit("run", "none", PersistMode::Ephemeral))).await;
    assert!(error.unwrap_err().to_string().contains("at least one partition"));
}
