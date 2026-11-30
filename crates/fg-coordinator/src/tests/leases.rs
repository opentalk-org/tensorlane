use super::*;
use crate::{Config, Coordinator};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_link::{Carrier, Faults, pair};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::ids::{JobId, Key};
use fg_model::record::JobState;
use fg_model::rpc::{Reply, Rpc, Submit};
use fg_model::wire::{Ended, Outcome};
use std::time::Duration;

/// A coordinator over a temp store with table `t(x)` of two rows.
pub(crate) async fn coordinator() -> (Coordinator, fg_testkit::TempStore) {
    let s = fg_testkit::TempStore::default();
    let store = fg_store::objstore::Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog =
        fg_store::catalog::Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let ms = Duration::from_millis;
    let config = Config { commit_interval: ms(50), window: 1 << 20, beat: ms(200), lease_ttl: ms(600) };
    let c = Coordinator::open(store, catalog, config).await.unwrap();
    let (id, x): (ArrayRef, ArrayRef) =
        (Arc::new(StringArray::from(vec!["a", "b"])), Arc::new(Int64Array::from(vec![1, 2])));
    let rows = RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
    c.control(Rpc::Define { table: "t".into() }, vec![rows]).await.unwrap();
    (c, s)
}

/// A node on a fresh in-memory link; returns its end of the link.
pub(crate) async fn node(c: &Coordinator) -> Link {
    let (a, b) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let c = c.clone();
    tokio::spawn(async move { c.serve_node(a).await });
    b
}

pub(crate) async fn run(c: &Coordinator) -> JobId {
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", Key([7; 16]), "python", "m:f"), &["x"]);
    let submit = Submit { ir: g.encode(), ..Submit::default() };
    let Reply::Job(job) = c.control(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().reply else {
        panic!()
    };
    job
}

pub(crate) async fn lease(node: &Link) -> (Stream, Lease) {
    let stream = node.accept().await.unwrap();
    let Ok(Some(Msg::Lease(lease))) = stream.recv().await else { panic!("a lease") };
    assert_eq!(stream.name(), format!("lease/{}", lease.generation.0));
    (stream, *lease)
}

#[tokio::test]
async fn lease_generation_rules() {
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    // No node yet: the lease waits, then goes to the first node that joins.
    let first = node(&c).await;
    let (stream, l1) = lease(&first).await;
    assert!(
        l1.heads.iter().any(|h| h.0 == "t")
            && l1.state.id_runs.len() == 1
            && l1.blocks.end == l1.blocks.start + 1
    );
    // The node is lost before it ends: its gen is fenced and relet under a new gen elsewhere.
    drop((stream, first));
    let second = node(&c).await;
    let (stream, l2) = lease(&second).await;
    assert!(l2.generation > l1.generation && l2.ids.start >= l1.ids.end && l2.work == l1.work);
    let ended = Ended { generation: l2.generation, last: vec![], outcome: Outcome::Done };
    stream.send(Msg::Ended(ended)).await.unwrap();
    let state = tokio::time::timeout(Duration::from_secs(10), c.wait(job)).await.unwrap().unwrap();
    assert_eq!(state, JobState::Succeeded);
}

#[test]
fn placement_fits() {
    let w = |cpu: f64, gpu: f64, memory: &str, hosts: &[&str]| {
        let json = serde_json::json!({"name": "w", "ops": [], "env": null, "cpu": cpu, "gpu": gpu,
            "memory": memory, "count": 1, "hosts": hosts});
        serde_json::from_value::<WorkerDef>(json).unwrap()
    };
    let offer = |memory: u64, labels: Vec<String>, version: &str| Offer {
        cpu: 8.0,
        gpu: 2.0,
        memory,
        labels,
        version: version.into(),
    };
    let node = offer(16_000_000_000, vec!["gpu-a1".into()], VERSION);
    fg_testkit::cases!(for (want, fit) in {
        "cpu over" => (w(9.0, 0.0, "", &[]), false),
        "gpu fits" => (w(1.0, 2.0, "8GB", &[]), true),
        "memory over" => (w(1.0, 0.0, "17GB", &[]), false),
        "host pattern" => (w(1.0, 0.0, "1GiB", &["gpu-*"]), true),
        "other host" => (w(1.0, 0.0, "", &["cpu-*"]), false),
    } {
        assert_eq!(fits(&node, &[want], VERSION), fit);
    });
    assert!(!fits(&offer(1 << 40, vec![], "0.0.1"), &[], VERSION), "another version gets nothing");
    // 1.8 GPUs per lease on 2 GPUs: one lease fits a node, so two nodes place two and queue one.
    let gpu = [w(1.0, 1.8, "", &[])];
    let mut offers = vec![(node.clone(), 0), (node.clone(), 0)];
    for _ in 0..2 {
        let i = place(&offers, &gpu, VERSION).unwrap();
        (offers[i].0.gpu, offers[i].1) = (offers[i].0.gpu - 1.8, offers[i].1 + 1);
    }
    assert_eq!(place(&offers, &gpu, VERSION), None);
}
