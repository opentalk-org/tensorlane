use super::*;
use crate::leases::{VERSION, tests::*};
use crate::placement::{Offer, Procs, place_all};
use fg_logic::ir::{OpSpec, Param};
use fg_model::{ids::Key, wire::Msg};

#[test]
fn count_n_grants_all_slots_or_none() {
    let w = |count: u32, gpu: f64| {
        let json = serde_json::json!({"name": "w", "ops": [{"op": "src", "graph": null}], "env": null,
            "cpu": 1.0, "gpu": gpu, "memory": "", "count": count, "hosts": []});
        serde_json::from_value::<WorkerDef>(json).unwrap()
    };
    let stream = Param::Stream { table: "t".into(), column: None, fields: vec![] };
    let (op, params) = (OpSpec::new("src", Key([3; 16]), "python", "m:src"), [("s".to_owned(), stream)]);
    let (constants, over, id_field) = (Key::default(), None, "k".to_owned());
    let rows = |by: Option<&str>| {
        let (op, params, id_field, by) =
            (op.clone(), params.clone().into(), id_field.clone(), by.map(Into::into));
        Node::Rows { op, params, constants, over: over.clone(), id_field, by }
    };
    let (mut g, names) = (GraphSpec::default(), [Name::Rows("u".into())]);
    for (by, n) in [(None, 3), (Some("k"), 1)] {
        g.nodes.insert(names[0].clone(), rows(by));
        assert_eq!(size(&g, &names, &[w(3, 0.0)]), n, "K14: the worker's count, unless by= buckets");
    }
    // Three ranks of one GPU each on two one-GPU nodes: nothing starts.
    let one = Offer { cpu: 8.0, gpu: 1.0, memory: u64::MAX, labels: vec![], version: VERSION.into() };
    let (offers, gpu) = ([(one.clone(), 0), (one, 0)], [w(3, 1.0)]);
    assert_eq!(place_all(&offers, &[(&gpu[..], Procs::One); 3], VERSION), None);
    assert_eq!(place_all(&offers, &[(&gpu[..], Procs::One); 2], VERSION).map(|p| p.len()), Some(2));
    assert_eq!(place_all(&offers, &[(&gpu[..], Procs::Count)], VERSION), None, "a rows group's one lease");
}

#[tokio::test]
async fn a_rows_group_lease_keeps_a_block_per_rank() {
    let (c, _store) = coordinator().await;
    run(&c).await;
    let mut lease = c.0.fleet.lock().unwrap().waiting.pop_front().unwrap().remove(0);
    lease.blocks = 0..3;
    c.0.regen(&mut lease).await.unwrap();
    let before = lease.blocks.clone();
    c.0.regen(&mut lease).await.unwrap();
    assert_eq!((world(&lease), lease.blocks.start >= before.end), (3, true), "a relet takes 3 fresh blocks");
}

#[tokio::test]
async fn count_member_fences_its_group() {
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    let first = c.0.fleet.lock().unwrap().waiting.pop_front().unwrap().remove(0);
    let ids = c.0.intake.lock().unwrap().grant(first.generation).unwrap().clone();
    let ranks = c.0.ranks(first, ids, 2).await.unwrap();
    assert!(ranks[0].0.blocks != ranks[1].0.blocks && ranks[1].0.region.rank == Some((1, 2)));
    for (l, ids) in &ranks[1..] {
        c.0.intake.lock().unwrap().lease(l.generation, job, ids.clone());
    }
    let leases: Vec<Lease> = ranks.into_iter().map(|r| r.0).collect();
    let n = node(&c).await;
    c.0.grant_group(leases.clone()).await;
    let ((a, _), (b, _)) = (lease(&n).await, lease(&n).await);
    c.0.fence(leases[0].generation, crate::fence::Why::Lost).await;
    for s in [a, b] {
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), s.recv()).await;
        assert!(matches!(got, Ok(Ok(Some(Msg::Fence(f)))) if f.frontier.is_some()), "both ranks");
    }
    let (r0, r1) = (lease(&n).await.1, lease(&n).await.1);
    assert_eq!((r0.region.rank, r1.region.rank), (Some((0, 2)), Some((1, 2))), "relet together");
}

#[tokio::test]
async fn a_rank_that_fails_restarts_its_group_up_to_the_ops_retries() {
    use fg_model::wire::{Ended, ErrorKind, Failure, Outcome};
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    let first = c.0.fleet.lock().unwrap().waiting.pop_front().unwrap().remove(0);
    let ids = c.0.intake.lock().unwrap().grant(first.generation).unwrap().clone();
    let ranks = c.0.ranks(first, ids, 2).await.unwrap();
    for (l, ids) in &ranks[1..] {
        c.0.intake.lock().unwrap().lease(l.generation, job, ids.clone());
    }
    let n = node(&c).await;
    c.0.grant_group(ranks.into_iter().map(|r| r.0).collect()).await;
    let (mut a, mut b) = (lease(&n).await, lease(&n).await);
    let failed = |g| {
        let outcome = Outcome::Failed(Failure { kind: ErrorKind::Transient, message: "rank died".into() });
        Msg::Ended(Ended { generation: g, last: vec![], outcome })
    };
    for attempt in 1..3 {
        b.0.send(failed(b.1.generation)).await.unwrap();
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), a.0.recv()).await;
        assert!(matches!(got, Ok(Ok(Some(Msg::Fence(_))))), "attempt {attempt}: rank 0 is fenced too");
        (a, b) = (lease(&n).await, lease(&n).await);
        assert_eq!((a.1.region.rank, b.1.region.rank), (Some((0, 2)), Some((1, 2))), "relet together");
        assert_ne!(a.1.region.peers, vec![String::new(); 2]);
    }
    b.0.send(failed(b.1.generation)).await.unwrap();
    let (state, why) = c.0.status(job, crate::control::Wait::End).await.unwrap();
    assert!(state == fg_model::record::JobState::Failed && why.unwrap().contains("rank died"), "3 attempts");
}

#[tokio::test]
async fn steals_spread_to_a_joining_node_and_empty_a_removed_one() {
    let frags = |f: &[u64]| Some(f.iter().map(|i| fg_model::ids::FileId(*i)).collect::<Vec<_>>());
    let (c, _store) = coordinator().await;
    run(&c).await;
    let mut first = c.0.fleet.lock().unwrap().waiting.pop_front().unwrap();
    first[0].region.fragments = frags(&[1, 2, 3, 4]);
    let a = node(&c).await;
    let _a = hello(&a, "a", true).await;
    c.0.grant_group(first).await;
    let (sa, la) = lease(&a).await;
    let b = node(&c).await;
    let _b = hello(&b, "b", true).await;
    // An idle node joins: it takes half of the lease by steal, which is not a fence.
    let give = async |take: Vec<u64>| {
        let Ok(Some(Msg::Steal(st))) = sa.recv().await else { panic!("a steal") };
        assert_eq!(st.take.fragments, frags(&take));
        let stolen = fg_model::wire::Stolen { generation: la.generation, gave: st.take, read_to: vec![] };
        sa.send(Msg::Stolen(stolen)).await.unwrap();
        let (_s, l) = lease(&b).await;
        assert!(l.generation > la.generation && l.region.fragments == frags(&take) && l.work == la.work);
    };
    give(vec![3, 4]).await;
    // `cluster rm a`: no new leases go to it, and what it holds is stolen whole.
    c.control(fg_model::rpc::Rpc::ClusterRm { node: "a".into() }, vec![]).await.unwrap();
    give(vec![1, 2]).await;
}

#[test]
fn rank_peers_are_host_port_by_rank_on_ports_free_here() {
    let rank = |g: u64, r: u32| {
        let mut l = Lease::new(JobId(1), GenId(g), TableId(1), fg_model::wire::Work::Graph(vec![]), 0..1);
        l.region.rank = Some((r, 2));
        l
    };
    let addrs = || ["10.0.0.2:7701".to_string(), "unix:/tmp/n0/data.sock".into()].into_iter();
    let got = peers(&[rank(9, 1), rank(5, 0)], addrs(), (3, |_| true));
    let (a, b) = (got[0].rsplit_once(':').unwrap(), got[1].rsplit_once(':').unwrap());
    assert_eq!((a.0, b.0), ("127.0.0.1", "10.0.0.2"), "by rank: rank 0 is on the unix node");
    let port: u16 = a.1.parse().unwrap();
    assert_eq!((port, b.1.parse::<u16>().unwrap()), (20_000 + 3 * 64, port + 1), "block 3 of 64 ports");
    let busy = |p: u16| p != port; // another group on this machine holds rank 0's port
    let again = peers(&[rank(9, 1), rank(5, 0)], addrs(), (3, busy));
    assert_eq!(again[0], format!("127.0.0.1:{}", port + 64), "a block with a local port in use is skipped");
    let single = Lease::new(JobId(1), GenId(1), TableId(1), fg_model::wire::Work::Graph(vec![]), 0..1);
    assert!(peers(&[single], addrs(), (0, |_| true)).is_empty());
}

/// `fg worker scale` reaches every node running the worker; `fg cluster rm` drains the node it
/// names, which then gets no new lease (its leases are stolen: the test above).
#[tokio::test]
async fn scale_and_drain() {
    let (c, _store) = coordinator().await;
    let (a, b) = (node(&c).await, node(&c).await);
    let (ca, cb) = (hello(&a, "a", false).await, hello(&b, "b", false).await);
    let w = fg_model::lease::WorkerState {
        name: "w".into(),
        process: 1,
        alive: true,
        status: "idle".into(),
        ops: vec![],
    };
    for s in [&ca, &cb] {
        let beat = fg_model::lease::Beat { workers: vec![w.clone()], ..Default::default() };
        s.send(Msg::Beat(beat)).await.unwrap();
    }
    let listed =
        async || c.0.fleet.lock().unwrap().nodes.values().filter(|n| !n.workers.is_empty()).count() == 2;
    fg_testkit::eventually(std::time::Duration::from_secs(5), listed).await;
    let ask = async |rpc: fg_model::rpc::Rpc| c.control(rpc, vec![]).await.map(|a| a.reply);
    ask(fg_model::rpc::Rpc::WorkerScale { name: "w".into(), count: 3 }).await.unwrap();
    for s in [&ca, &cb] {
        let Ok(Some(Msg::Scale(scale))) = s.recv().await else { panic!("a scale") };
        assert_eq!((scale.worker.as_str(), scale.count), ("w", 3), "each node keeps 3 of w");
    }
    assert!(
        ask(fg_model::rpc::Rpc::WorkerScale { name: "nope".into(), count: 1 }).await.is_err(),
        "no node runs nope"
    );
    ask(fg_model::rpc::Rpc::ClusterRm { node: "a".into() }).await.unwrap();
    let Ok(Some(Msg::Drain(drain))) = ca.recv().await else { panic!("a drain") };
    assert_eq!(drain.node, "a");
    run(&c).await;
    let (_s, l) = lease(&b).await;
    assert!(l.generation.0 > 0, "the new lease goes to b");
    let none = tokio::time::timeout(std::time::Duration::from_millis(300), a.accept()).await;
    assert!(none.is_err(), "a removed node gets no new lease");
}

/// A worker `w` of `count` processes of `cpu` each.
fn def(cpu: f64, count: u32) -> WorkerDef {
    let json = serde_json::json!({"name": "w", "ops": [{"op": "f", "graph": null}], "env": null,
        "cpu": cpu, "gpu": 0.0, "memory": "", "count": count, "hosts": []});
    serde_json::from_value(json).unwrap()
}

#[tokio::test]
async fn a_count_no_one_node_holds_is_split_over_the_nodes_and_every_part_is_placed() {
    let (c, _store) = coordinator().await;
    run(&c).await;
    let mut first = c.0.fleet.lock().unwrap().waiting.pop_front().unwrap();
    first[0].region.fragments = Some((1..=4).map(fg_model::ids::FileId).collect());
    first[0].env.workers = vec![def(1.0, 12)]; // 12 cpus over two nodes of 8
    let (a, b) = (node(&c).await, node(&c).await);
    let _beats = (hello(&a, "a", true).await, hello(&b, "b", true).await);
    c.0.grant_group(first).await;
    let (la, lb) = (lease(&a).await.1, lease(&b).await.1);
    let mut got: Vec<_> = [la, lb].into_iter().flat_map(|l| l.region.fragments.unwrap()).collect();
    got.sort();
    assert_eq!(got, (1..=4).map(fg_model::ids::FileId).collect::<Vec<_>>(), "no fragment is dropped");
    assert!(c.0.fleet.lock().unwrap().waiting.is_empty());
}

#[tokio::test]
async fn a_lease_waiting_on_a_full_node_runs_when_the_other_lease_ends() {
    use fg_model::wire::{Ended, Outcome};
    let (c, _store) = coordinator().await;
    run(&c).await;
    c.0.claims.lock().unwrap().clear(); // as if the jobs computed different cells: neither waits
    run(&c).await;
    let take = || {
        let mut leases = c.0.fleet.lock().unwrap().waiting.pop_front().unwrap();
        leases[0].env.workers = vec![def(8.0, 1)]; // the whole node
        leases
    };
    let (first, second) = (take(), take());
    let n = node(&c).await;
    let _beats = hello(&n, "a", true).await;
    c.0.grant_group(first).await;
    let (s, l) = lease(&n).await;
    c.0.grant_group(second).await;
    assert_eq!(c.0.fleet.lock().unwrap().waiting.len(), 1, "the node is full");
    s.send(Msg::Ended(Ended { generation: l.generation, last: vec![], outcome: Outcome::Done }))
        .await
        .unwrap();
    let next = tokio::time::timeout(std::time::Duration::from_secs(5), lease(&n)).await;
    assert!(
        next.is_ok_and(|(_, m)| m.generation != l.generation),
        "the waiting lease runs once the first ends"
    );
}
