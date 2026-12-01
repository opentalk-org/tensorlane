use super::*;
use crate::preflight::fits;
use crate::{Config, Coordinator};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_link::{Carrier, Faults, pair};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::fleet::Op;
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
    c.control(Rpc::Define { table: "t".into(), options: Default::default() }, vec![rows]).await.unwrap();
    (c, s)
}

/// A node on a fresh in-memory link; returns its end of the link.
pub(crate) async fn node(c: &Coordinator) -> Link {
    let (a, b) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let c = c.clone();
    tokio::spawn(async move { c.serve_node(a).await });
    b
}

/// The Hello of node `name` on host `h`, data address `name:1`.
fn hello_of(name: &str) -> Hello {
    Hello {
        node: name.into(),
        host: "h".into(),
        version: VERSION.into(),
        labels: vec![],
        cpu: 8.0,
        gpu: 0.0,
        memory: 1 << 34,
        budget: 1 << 34,
        data: format!("{name}:1"),
        runtime: String::new(),
    }
}

/// Says Hello as `name` (data address `name:1`), then beats every 100 ms when `beat`.
pub(crate) async fn hello(node: &Link, name: &str, beat: bool) -> Arc<Stream> {
    let hello = hello_of(name);
    let s = Arc::new(node.open("node").await.unwrap());
    s.send(Msg::Hello(hello)).await.unwrap();
    assert!(matches!(s.recv().await, Ok(Some(Msg::Welcome(_)))));
    let beats = s.clone();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tokio::spawn(async move {
        while beat && beats.send(Msg::Beat(Default::default())).await.is_ok() {
            tick.tick().await;
        }
    });
    s
}

/// A bundle's bytes and its BLAKE3-256 hash (64 hex).
pub(crate) const BUNDLE: &[u8] = b"a bundle";
pub(crate) fn bundle() -> String {
    fg_store::blobs::hash(BUNDLE)
}

/// The request rows of `run(..., blobs=)`: `hash`, `bytes`.
pub(crate) fn blob_rows(data: &[u8]) -> RecordBatch {
    let hash: ArrayRef = Arc::new(StringArray::from(vec![fg_store::blobs::hash(data)]));
    let bytes: ArrayRef = Arc::new(arrow_array::LargeBinaryArray::from(vec![data]));
    RecordBatch::try_from_iter([("hash", hash), ("bytes", bytes)]).unwrap()
}

pub(crate) async fn run(c: &Coordinator) -> JobId {
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", Key([7; 16]), "python", "m:f"), &["x"]);
    let bundle = Some(bundle());
    let op = r#"{"op_key": "07070707070707070707070707070707", "name": "f", "code_hash": "c0de", "doc": "F.",
        "packages": null, "reaches": "[\"m.f=1\"]", "init": null, "args": null, "defined_in_job": null, "defined": 0}"#;
    let ops = vec![serde_json::from_str(op).unwrap()];
    let meta = fg_model::rpc::JobMeta { git_commit: Some("abc".into()), bundle, ops, ..Default::default() };
    let options = fg_model::rpc::RunOptions { name: Some("nightly".into()), ..Default::default() };
    let submit = Submit { ir: g.encode(), meta, options, ..Submit::default() };
    let Reply::Job(job) = c.control(Rpc::Run(Box::new(submit)), vec![blob_rows(BUNDLE)]).await.unwrap().reply
    else {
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
    let ops = c.0.catalog.rows::<Op>(Default::default()).await.unwrap();
    let named: Vec<_> = ops.iter().map(|o| (o.name.as_str(), o.defined_in_job, o.doc.as_deref())).collect();
    assert_eq!(named, [("f", Some(job), Some("F."))], "submit records the job's ops (fg.ops)");
    let recipes = c.0.catalog.rows::<fg_model::record::Recipe>(Default::default()).await.unwrap();
    assert_eq!(
        recipes.iter().map(|r| r.job).collect::<Vec<_>>(),
        [Some(job)],
        "and the job that defined each recipe"
    );
    // No node yet: the lease waits, then goes to the first node that joins.
    let first = node(&c).await;
    let (stream, l1) = lease(&first).await;
    assert!(
        l1.heads.iter().any(|h| h.0 == "t")
            && l1.state.id_runs.len() == 1
            && l1.blocks.end == l1.blocks.start + 1
    );
    // The bundle sent with the run is where the lease says, so the node reads it in one GET.
    let at = fg_model::formats::blob_span(&l1.env.bundle_at.expect("bundle_at"));
    let read = fg_store::blobs::read(&c.0.store, at, 0..at.len).await.unwrap();
    assert_eq!(&read[..], BUNDLE);
    let mut g = GraphSpec::default();
    g.column("t", "z", &OpSpec::new("g", Key([8; 16]), "python", "m:g"), &["x"]);
    let meta =
        fg_model::rpc::JobMeta { bundle: Some(fg_store::blobs::hash(b"unsent")), ..Default::default() };
    let unsent = Submit { ir: g.encode(), meta, ..Submit::default() };
    let why = c.control(Rpc::Run(Box::new(unsent)), vec![]).await.unwrap_err().to_string();
    assert!(why.contains("was not sent with the run"), "{why}");
    let progress = c.control(Rpc::Progress { job }, vec![]).await.unwrap().rows;
    assert_eq!(progress[0].num_rows(), 1, "one progress row per op of a running job");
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
    let offer =
        |memory, labels, version: &str| Offer { cpu: 8.0, gpu: 2.0, memory, labels, version: version.into() };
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
    // `hosts=` patterns match a node's id and host as well as its labels.
    let h =
        Hello { node: "node-b".into(), host: "box-1".into(), labels: vec!["gpu-a1".into()], ..hello_of("x") };
    let named = offer(1 << 40, names(&h), VERSION);
    for (hosts, fit) in [("node-b", true), ("box-*", true), ("gpu-a1", true), ("node-a", false)] {
        assert_eq!(fits(&named, &[w(1.0, 0.0, "", &[hosts])], VERSION), fit, "{hosts}");
    }
    // A hand-started worker's node (`fg worker start hand`) takes only leases that use `hand`.
    let hand = offer(1 << 40, vec!["worker:hand".into()], VERSION);
    let named = |name: &str| WorkerDef { name: name.into(), ..w(1.0, 0.0, "", &[]) };
    assert!(fits(&hand, &[named("hand")], VERSION) && !fits(&hand, &[named("w")], VERSION));
    assert!(!fits(&hand, &[], VERSION), "nor leases on default workers");
    // 1.8 GPUs per lease on 2 GPUs: one lease fits a node, so two nodes place two and queue one.
    let gpu = [w(1.0, 1.8, "", &[])];
    let mut offers = vec![(node.clone(), 0), (node.clone(), 0)];
    for _ in 0..2 {
        let i = place(&offers, &gpu, VERSION).unwrap();
        (offers[i].0.gpu, offers[i].1) = (offers[i].0.gpu - 1.8, offers[i].1 + 1);
    }
    assert_eq!(place(&offers, &gpu, VERSION), None);
}

#[tokio::test]
async fn followers_reach_every_writer() {
    let (c, _store) = coordinator().await;
    let l = |g: u64, table: u64, reads: Option<u64>| {
        let mut l = Lease::new(JobId(1), GenId(g), TableId(table), fg_model::wire::Work::Graph(vec![]), 0..0);
        let input = |t| fg_model::wire::LiveInput { table: TableId(t), ordered: true, producers: vec![] };
        l.inputs = reads.map(input).into_iter().collect();
        vec![l]
    };
    let n = node(&c).await;
    c.0.grant_group(l(100, 5, None)).await;
    let (writer, _) = lease(&n).await;
    c.0.grant_group(l(101, 6, Some(5))).await;
    let (reader, r) = lease(&n).await;
    assert_eq!(r.inputs[0].producers.iter().map(|p| p.0).collect::<Vec<_>>(), [GenId(100)], "its writers");
    let Ok(Some(Msg::Followers(f))) = writer.recv().await else { panic!("followers") };
    assert_eq!((f.table, f.followers[0].generation), (TableId(5), GenId(101)));
    c.0.grant_group(l(102, 5, None)).await;
    assert_eq!(lease(&n).await.1.followers[0].generation, GenId(101), "a later writer's lease has them");
    let push = tokio::time::timeout(std::time::Duration::from_secs(5), reader.recv()).await;
    let Ok(Ok(Some(Msg::Push(p)))) = push else { panic!("a later writer is announced: {push:?}") };
    assert_eq!((p.table, p.writer), (TableId(5), GenId(102)), "its followers wait for it");
    c.0.release(GenId(102)).await;
    let end = tokio::time::timeout(std::time::Duration::from_secs(5), reader.recv()).await;
    let Ok(Ok(Some(Msg::Ended(e)))) = end else { panic!("the writer's end: {end:?}") };
    assert_eq!(e.generation, GenId(102), "a released writer ends at its followers' edges");
    c.0.release(GenId(101)).await;
    let Ok(Some(Msg::Followers(f))) = writer.recv().await else { panic!("followers") };
    assert!(f.followers.is_empty(), "a released follower is gone");
}

#[tokio::test]
async fn every_table_a_lease_writes_reaches_its_followers() {
    use fg_logic::ir::{LeaseIr, Name};
    let (c, _store) = coordinator().await;
    let n = node(&c).await;
    let reader = |g: u64| {
        let mut l = Lease::new(JobId(1), GenId(g), TableId(9), fg_model::wire::Work::Graph(vec![]), 0..0);
        l.inputs = vec![fg_model::wire::LiveInput { table: TableId(7), ordered: true, producers: vec![] }];
        vec![l]
    };
    // A loop component's lease writes `a` (its table, 5) and `b` (7).
    let ir = LeaseIr {
        graph: GraphSpec::default(),
        run: vec![Name::Rows("a".into()), Name::Rows("b".into())],
        read: vec![],
    };
    let mut w = Lease::new(JobId(1), GenId(100), TableId(5), fg_model::wire::Work::Graph(ir.encode()), 0..0);
    w.heads = vec![("a".into(), TableId(5), None), ("b".into(), TableId(7), None)];
    c.0.grant_group(reader(99)).await;
    lease(&n).await;
    c.0.grant_group(vec![w]).await;
    let (writer, _) = lease(&n).await;
    let next = async || tokio::time::timeout(Duration::from_secs(5), writer.recv()).await;
    let Ok(Ok(Some(Msg::Followers(f)))) = next().await else { panic!("the followers of b, after the lease") };
    assert_eq!((f.table, f.followers.iter().map(|f| f.generation).collect()), (TableId(7), vec![GenId(99)]));
    c.0.grant_group(reader(101)).await;
    lease(&n).await;
    let Ok(Ok(Some(Msg::Followers(f)))) = next().await else { panic!("a later follower of b") };
    assert_eq!((f.table, f.followers.len()), (TableId(7), 2), "the second table's follower set grew");
    // With no reader yet, the set comes too, empty: the node's push of `b` waits for it.
    let mut w = Lease::new(JobId(1), GenId(102), TableId(5), fg_model::wire::Work::Graph(ir.encode()), 0..0);
    w.heads = vec![("a".into(), TableId(5), None), ("b".into(), TableId(8), None)];
    c.0.grant_group(vec![w]).await;
    let (writer, _) = lease(&n).await;
    let got = tokio::time::timeout(Duration::from_secs(5), writer.recv()).await;
    let Ok(Ok(Some(Msg::Followers(f)))) = got else { panic!("an empty set for b: {got:?}") };
    assert_eq!((f.table, f.followers.len()), (TableId(8), 0));
}

#[tokio::test]
async fn leases_hold_heads_of_every_table_their_ops_read() {
    use fg_logic::ir::{Name, Node, Param, Target};
    let (c, _store) = coordinator().await;
    let mut g = GraphSpec::default();
    // A loop (policy reads samples, samples reads policy) and a stream call over existing `t`.
    for (out, reads, over) in
        [("policy", "samples", None), ("samples", "policy", None), ("o", "t", Some("t"))]
    {
        let op = OpSpec::new(out, Key([out.len() as u8; 16]), "python", "m:f");
        let read = Param::Stream { table: reads.into(), column: None, fields: vec![] };
        let params = std::collections::BTreeMap::from([(reads.into(), read)]);
        let (over, id_field) = (over.map(String::from), String::new());
        let node = Node::Rows { op, params, constants: Key::default(), over, id_field, by: None };
        g.nodes.insert(Name::Rows(out.into()), node);
        g.targets.insert(Target::Table(out.into()));
    }
    let submit = Submit { ir: g.encode(), ..Submit::default() };
    let Reply::Job(job) = c.control(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().reply else {
        panic!()
    };
    let fleet = c.0.fleet.lock().unwrap();
    let leases: Vec<_> = fleet.waiting.iter().flatten().filter(|l| l.job == job).collect();
    assert_eq!(leases.len(), 2, "one lease for the loop component (policy, samples), one for o");
    for l in leases {
        let heads: Vec<&str> = l.heads.iter().map(|h| h.0.as_str()).collect();
        for t in ["policy", "samples", "t"] {
            assert!(heads.contains(&t), "lease of {:?} has no head of {t}: {heads:?}", l.table);
        }
    }
}

#[tokio::test]
async fn a_view_follows_a_table_its_job_writes() {
    let (c, _store) = coordinator().await;
    let mut g = GraphSpec::default();
    g.write("events", "t");
    g.view("joined", "SELECT e._id, e.x FROM events e");
    let submit = Submit { ir: g.encode(), ..Submit::default() };
    let Reply::Job(job) = c.control(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().reply else {
        panic!()
    };
    let events = c.0.catalog.table_id("events").await.unwrap().unwrap();
    let fleet = c.0.fleet.lock().unwrap();
    let view = fleet.waiting.iter().flatten().find(|l| l.job == job && l.table != events).unwrap();
    assert!(view.heads.iter().any(|h| h.0 == "events"), "a head of events");
    assert!(view.inputs.iter().any(|i| i.table == events), "events is live, from its writer");
}

#[tokio::test]
async fn a_follow_run_leases_with_follow_and_limit() {
    let (c, _store) = coordinator().await;
    let mut g = GraphSpec::default();
    g.view("v", "SELECT _id, x * 10 AS y FROM t");
    let options = fg_model::rpc::RunOptions { follow: true, limit: Some(5), ..Default::default() };
    let submit = Submit { ir: g.encode(), options, ..Submit::default() };
    let Reply::Job(job) = c.control(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().reply else {
        panic!()
    };
    let (stream, l) = lease(&node(&c).await).await;
    assert!(l.options.follow && l.options.limit == Some(5), "{:?}", l.options);
    drop((stream, job));
}

/// Runs `sql` on the catalog file of `s` (a second connection, as a fault or a probe).
async fn on_catalog(s: &fg_testkit::TempStore, sql: &str) -> Vec<i64> {
    use sqlx::Connection;
    let url = format!("sqlite:{}", s.dir.path().join("c.sqlite").display());
    let mut db = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned())).fetch_all(&mut db).await.unwrap()
}

/// Makes every write to catalog table `t` fail until its trigger `no_{t}` is dropped.
fn break_sql(t: &str) -> String {
    format!("CREATE TRIGGER no_{t} BEFORE INSERT ON {t} BEGIN SELECT RAISE(ABORT, 'injected'); END")
}

#[tokio::test]
async fn a_failed_write_of_fg_nodes_is_retried_until_it_lands() {
    // R3-4: the fleet marked the node silent; a failed put must not leave `fg.nodes` alive for good.
    let (c, s) = coordinator().await;
    let n = node(&c).await;
    let _a = hello(&n, "a", false).await;
    on_catalog(&s, &break_sql("nodes")).await;
    let silent = async || c.0.fleet.lock().unwrap().nodes.values().any(|n| n.silent);
    fg_testkit::eventually(Duration::from_secs(5), silent).await;
    assert_eq!(on_catalog(&s, "SELECT alive FROM nodes WHERE id = 'a'").await, [1], "the put failed");
    on_catalog(&s, "DROP TRIGGER no_nodes").await;
    let gone = async || on_catalog(&s, "SELECT alive FROM nodes WHERE id = 'a'").await == [0];
    fg_testkit::eventually(Duration::from_secs(5), gone).await;
}

#[tokio::test]
async fn a_failed_write_of_fg_workers_is_retried_on_the_next_beat() {
    // R2-3: the fleet must not count workers as recorded before their rows land.
    let (c, s) = coordinator().await;
    let n = node(&c).await;
    let a = hello(&n, "a", false).await;
    on_catalog(&s, &break_sql("workers")).await;
    let (name, status, ops) = ("io".into(), "idle".into(), vec!["io".into()]); // an op's implicit worker
    let w = fg_model::lease::WorkerState { name, process: 7, alive: true, status, ops };
    let load = fg_model::lease::NodeLoad { cpu: 3.0, ..Default::default() };
    let beat = || Msg::Beat(fg_model::lease::Beat { workers: vec![w.clone()], load, ..Default::default() });
    a.send(beat()).await.unwrap();
    let seen = async || c.0.fleet.lock().unwrap().nodes.values().any(|n| n.load.cpu == 3.0);
    fg_testkit::eventually(Duration::from_secs(5), seen).await;
    on_catalog(&s, "DROP TRIGGER no_workers").await;
    let listed = async || {
        a.send(beat()).await.unwrap();
        on_catalog(&s, "SELECT count(*) FROM workers WHERE process = 7 AND ops = '[\"io\"]'").await == [1]
    };
    fg_testkit::eventually(Duration::from_secs(5), listed).await;
}

#[tokio::test]
async fn a_failed_id_refill_is_asked_again_on_the_next_ack() {
    // lib.rs `refill` swallowed a catalog error as an empty block, after which every block was empty.
    let (c, s) = coordinator().await;
    let rpc = Rpc::Append { table: "t".into() };
    let fg_model::wire::Reply::Write(w) = c.control(rpc, vec![]).await.unwrap().reply else { panic!() };
    on_catalog(&s, &break_sql("counters")).await;
    // File ids come from an in-memory chunk: the catalog is read once it runs out.
    let mut failed = false;
    for _ in 0..crate::blocks::FILES {
        failed = c.0.refill(w.generation).await.is_empty();
        if failed {
            break;
        }
    }
    assert!(failed, "no block while the catalog fails");
    on_catalog(&s, "DROP TRIGGER no_counters").await;
    let ids = c.0.refill(w.generation).await;
    assert!(!ids.is_empty(), "the next ack gets the block it asked for");
}

#[tokio::test]
async fn a_lease_reads_its_table_at_the_version_that_recorded_its_new_recipe() {
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    let t = c.0.catalog.tables().await.unwrap().into_iter().find(|x| x.name == "t").unwrap().id;
    let head = c.0.catalog.head(t).await.unwrap();
    let fleet = c.0.fleet.lock().unwrap();
    let lease = fleet.waiting.iter().flatten().find(|l| l.job == job).expect("a lease");
    let read = lease.heads.iter().find(|h| h.0 == "t").map(|h| h.2);
    assert_eq!(read, Some(head), "the store holds that manifest, so the node opens it with no request");
}
