//! Fencing, relet and steal across two nodes in one process; the test cuts and holds their links.

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::{Fault, Link};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::rpc::Rpc;
use fg_model::{ids::JobId, ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_node::Launcher;
use fg_store::objstore::Store;
use fg_testkit::{TempStore, eventually};
use std::{sync::Arc, time::Duration};

const DEADLINE: Duration = Duration::from_secs(20);

/// Serves `pid` (the worker's process id per row, after a short compute) when re-executed as one.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(stream) = link.accept().await {
        tokio::spawn(async move {
            if let Ok(Some(Msg::Call(call))) = stream.recv().await {
                // A call takes a while, so a lease is still running when a node goes silent.
                tokio::time::sleep(Duration::from_millis(300)).await;
                let pid = std::iter::repeat_n(std::process::id() as i64, call.args.num_rows());
                let y: ArrayRef = Arc::new(Int64Array::from_iter_values(pid));
                stream.send(Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap())).await.unwrap();
                stream.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}

/// Two in-process nodes whose `rust-test` workers re-execute `test`, fenced after 3 s of silence:
/// long enough that only the test's partitions fence, not beats lost on a loaded machine.
async fn open(test: &str) -> (TempStore, Embed) {
    open_with(test, Some(Duration::from_secs(3))).await
}

async fn open_with(test: &str, lease_ttl: Option<Duration>) -> (TempStore, Embed) {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat);
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), test.into(), "--nocapture".into()];
    config.launchers = vec![Launcher { lang: "rust-test".into(), argv }];
    (config.commit_interval, config.nodes) = (Duration::from_millis(50), 2);
    config.lease_ttl = lease_ttl.unwrap_or(config.lease_ttl);
    (s, Embed::open(config).await.unwrap())
}

fn rows(from: i64, n: i64) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values((from..from + n).map(|i| format!("r{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(from..from + n));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}

/// `t` with one fragment per batch of `n` rows.
async fn table(p: &Embed, fragments: i64, n: i64) {
    p.define("t", rows(0, n)).await.unwrap();
    for f in 1..fragments {
        p.rpc(
            Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows(f * n, n)],
        )
        .await
        .unwrap();
    }
}

fn pid_graph() -> GraphSpec {
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("pid", Key([9; 16]), "rust-test", "pid"), &["x"]);
    g
}

/// The values of the first column of `q`, a text column.
async fn texts(p: &Embed, q: &str) -> Vec<String> {
    let batches = p.sql(q).await.unwrap();
    let text = |b: &RecordBatch| -> Vec<String> {
        b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").to_owned()).collect()
    };
    batches.iter().flat_map(text).collect()
}

/// The node (0 or 1) holding a lease, from `fg.nodes.leases`.
async fn holder(p: &Embed, job: &JobId) -> usize {
    let mut found = vec![];
    eventually(DEADLINE, async || {
        found = leases(p, job).await;
        !found.is_empty()
    })
    .await;
    assert_eq!(found.len(), 1, "one per-row lease over one fragment: {found:?}");
    found[0].0
}

/// `t.y = pid(x)`, and the view `u` reading `t.y`: a stage on a lease of its own that merges
/// its input live in `_pos` order.
fn copy_graph() -> GraphSpec {
    let mut g = pid_graph();
    g.view("u", "SELECT _id, y FROM t");
    g
}

/// `t` as `table` makes it, with `y` computed over its first fragment first, so `y` has a type
/// when `u` is planned; the other fragments come after.
async fn typed_table(p: &Embed, fragments: i64, n: i64) {
    table(p, 1, n).await;
    let job = p.run(&pid_graph()).await.unwrap();
    let state = p.wait(&job).await.unwrap();
    assert_eq!(state, JobState::Succeeded, "{:?}", texts(p, "SELECT message FROM fg.errors").await);
    for f in 1..fragments {
        p.rpc(
            Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows(f * n, n)],
        )
        .await
        .unwrap();
    }
}

/// Each live lease of `job` as (node, generation, holds a fragment range: a producer), from
/// `fg.nodes`; system jobs (`fg.calls` records) hold leases of their own.
async fn leases(p: &Embed, job: &JobId) -> Vec<(usize, String, bool)> {
    let q = format!(
        "SELECT id || ' ' || CAST(l['generation'] AS VARCHAR) || ' ' || CAST(array_length(l['sets']) > 0 \
         AS VARCHAR) FROM (SELECT id, unnest(leases) AS l FROM fg.nodes) WHERE l['job'] = '{job}'"
    );
    let row = |r: String| {
        let [node, generation, fragments] = r.split(' ').collect::<Vec<_>>()[..] else { panic!("{r}") };
        (node.strip_prefix("embed-").unwrap().parse().unwrap(), generation.into(), fragments == "true")
    };
    texts(p, &q).await.into_iter().map(row).collect()
}

/// The node holding the first lease that `producer` says is the one wanted.
async fn holder_of(p: &Embed, job: &JobId, producer: bool) -> (usize, String) {
    let mut found = None;
    eventually(DEADLINE, async || {
        found = leases(p, job).await.into_iter().find(|l| l.2 == producer).map(|l| (l.0, l.1));
        found.is_some()
    })
    .await;
    found.unwrap()
}

/// Cuts `node` off: no beats, no fence and no part reaches or leaves it until `heal`.
fn partition(p: &Embed, node: usize) {
    for stream in ["node", "lease/", "publish/"] {
        p.faults(node).inject(stream, Fault::Hold);
    }
}

/// `u`'s ids in `_pos` order are `r0..r{n}`, each once, and every `y` is filled.
async fn copied_in_order(p: &Embed, n: i64) {
    let ids = texts(p, "SELECT _id FROM u ORDER BY _pos").await;
    assert_eq!(ids, (0..n).map(|i| format!("r{i}")).collect::<Vec<_>>(), "every row once, in order");
    let ys = texts(p, "SELECT CAST(y AS VARCHAR) FROM u").await;
    assert!(ys.iter().all(|y| y != "-"), "{ys:?}");
}

#[tokio::test]
async fn readdressable_consumer_is_not_fenced_and_skips_read_positions() {
    let (_s, p) = open("readdressable_consumer_is_not_fenced_and_skips_read_positions").await;
    typed_table(&p, 2, 20).await;
    let mut g = copy_graph();
    g.column("u", "z", &OpSpec::new("pid_of_y", Key([8; 16]), "rust-test", "pid"), &["y"]);
    let job = p.run(&g).await.unwrap();
    let (producer, _) = holder_of(&p, &job, true).await;
    let (consumer, generation) = holder_of(&p, &job, false).await;
    assert_ne!(producer, consumer, "the producer and its consumer run on different nodes");
    partition(&p, producer); // a per-row producer is lost; its cell runs are re-addressable
    let state = tokio::time::timeout(DEADLINE, p.wait(&job)).await.expect("the relet finishes");
    assert_eq!(state.unwrap(), JobState::Succeeded);
    let left = leases(&p, &job).await;
    assert!(left.iter().all(|l| l.2 || l.1 == generation), "the consumer kept its generation: {left:?}");
    copied_in_order(&p, 40).await;
    let zs = texts(&p, "SELECT CAST(z AS VARCHAR) FROM u").await;
    assert!(zs.len() == 40 && zs.iter().all(|z| z != "-"), "the relet filled its address deps: {zs:?}");
}

#[tokio::test]
async fn relet_feed_redelivers_uncommitted_rows() {
    let (_s, p) = open("relet_feed_redelivers_uncommitted_rows").await;
    typed_table(&p, 2, 20).await;
    for n in 0..2 {
        p.faults(n).inject("publish/", Fault::Hold); // nothing commits: every row read is uncommitted
    }
    let job = p.run(&copy_graph()).await.unwrap();
    let (consumer, _) = holder_of(&p, &job, false).await;
    eventually(DEADLINE, async || p.faults(consumer).held("publish/") > 0).await; // it has read rows
    partition(&p, consumer);
    p.faults(1 - consumer).clear("publish/");
    // The new holder reads committed rows, follows notices past the old high-water, and gets the rest.
    let state = tokio::time::timeout(DEADLINE, p.wait(&job)).await.expect("the relet reader finishes");
    assert_eq!(state.unwrap(), JobState::Succeeded);
    copied_in_order(&p, 40).await;
}

#[tokio::test]
async fn relet_waits_until_the_fenced_gen_has_no_pending_parts() {
    let (s, p) = open("relet_waits_until_the_fenced_gen_has_no_pending_parts").await;
    table(&p, 1, 20).await;
    // A round's commit (`_commits/`) stays in flight; the node's cell runs and fragments go through,
    // else its parts never reach a round and a relet is due once any round ends.
    s.faults.inject(fg_testkit::Op::Put, "_commits/", fg_testkit::Action::Block);
    let job = p.run(&copy_graph()).await.unwrap();
    let (zombie, generation) = holder_of(&p, &job, false).await;
    eventually(DEADLINE, async || s.faults.blocked() > 0).await;
    for stream in ["node", "lease/"] {
        p.faults(zombie).inject(stream, Fault::Hold);
    }
    let alive = "SELECT CAST(count(*) AS VARCHAR) FROM fg.nodes WHERE alive";
    eventually(DEADLINE, async || texts(&p, alive).await == ["1"]).await; // the gen is fenced
    let all = leases(&p, &job).await;
    assert!(
        all.iter().filter(|l| !l.2).all(|l| l.1 == generation),
        "no relet while the fenced gen's round can still close: {all:?}"
    );
    s.faults.clear("_commits/");
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
    let ys = texts(&p, "SELECT CAST(y AS VARCHAR) FROM u ORDER BY _pos").await;
    assert!(ys.len() == 20 && ys.iter().all(|y| y != "-"), "every row once: {ys:?}");
}

#[tokio::test]
async fn cross_node_live_edge_merges_in_pos_order() {
    let (_s, p) = open("cross_node_live_edge_merges_in_pos_order").await;
    typed_table(&p, 4, 25).await;
    // The steal spreads t's fragments over both nodes; u's writer merges their rows by `_pos`, and
    // a node with nothing left to send says only how far it got (`Advanced`).
    let job = p.run(&copy_graph()).await.unwrap();
    let state = p.wait(&job).await.unwrap();
    assert_eq!(state, JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
    copied_in_order(&p, 100).await;
    let pids = texts(&p, "SELECT DISTINCT CAST(y AS VARCHAR) FROM u").await;
    assert!(pids.len() >= 2, "both nodes produced rows of u: {pids:?}");
}

#[tokio::test]
async fn partitioned_zombie_cannot_feed_consumers() {
    let (_s, p) = open("partitioned_zombie_cannot_feed_consumers").await;
    table(&p, 1, 20).await;
    for n in 0..2 {
        p.faults(n).inject("publish/", Fault::Hold);
    }
    let job = p.run(&pid_graph()).await.unwrap();
    let zombie = holder(&p, &job).await;
    // The holder is partitioned: no beats, no fence reaches it, and its parts stay in its outbox.
    partition(&p, zombie);
    p.faults(1 - zombie).clear("publish/");
    // The lease TTL passes; the gen is fenced lost and relet to the other node, which commits it all.
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
    let q = "SELECT CAST(y AS VARCHAR) FROM t ORDER BY _pos";
    let before = texts(&p, q).await;
    assert!(before.iter().all(|y| y != "-") && before.len() == 20, "{before:?}");
    let versions = "SELECT CAST(count(*) AS VARCHAR) FROM fg.versions WHERE table_name = 't'";
    let committed = texts(&p, versions).await;
    // The partition heals: the zombie's held parts arrive on a fenced gen and are refused.
    for stream in ["node", "lease/", "publish/"] {
        p.faults(zombie).clear(stream);
    }
    eventually(DEADLINE, async || p.faults(zombie).held("") == 0).await;
    let alive = "SELECT CAST(count(*) AS VARCHAR) FROM fg.nodes WHERE alive";
    eventually(DEADLINE, async || texts(&p, alive).await == ["2"]).await; // the zombie beats again and rejoins
    assert_eq!(texts(&p, q).await, before, "no zombie row reaches the table");
    assert_eq!(texts(&p, versions).await, committed, "no zombie part commits");
}

#[tokio::test]
async fn steal_is_not_a_fence() {
    let (_s, p) = open("steal_is_not_a_fence").await;
    table(&p, 4, 25).await;
    // A node with free workers asks the holder for half its fragments; both commit, nothing is fenced.
    let job = p.run(&pid_graph()).await.unwrap();
    let state = p.wait(&job).await.unwrap();
    assert_eq!(state, JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
    let ys = texts(&p, "SELECT CAST(y AS VARCHAR) FROM t ORDER BY _pos").await;
    assert!(ys.len() == 100 && ys.iter().all(|y| y != "-"), "every row once: {ys:?}");
    let pids: std::collections::BTreeSet<&String> = ys.iter().collect();
    assert!(pids.len() >= 2, "both nodes computed: {pids:?}");
    let errors = texts(&p, "SELECT CAST(count(*) AS VARCHAR) FROM fg.errors").await;
    assert_eq!(errors, ["0"]);
}

#[tokio::test]
async fn a_relet_made_while_every_node_is_silent_runs_once_a_node_beats_again() {
    let (_s, p) = open("a_relet_made_while_every_node_is_silent_runs_once_a_node_beats_again").await;
    table(&p, 1, 20).await;
    let job = p.run(&pid_graph()).await.unwrap();
    holder(&p, &job).await;
    // Both nodes miss the lease TTL (a loaded machine): the gen is fenced lost and its relet finds no node.
    (0..2).for_each(|n| partition(&p, n));
    let alive = "SELECT CAST(count(*) AS VARCHAR) FROM fg.nodes WHERE alive";
    eventually(DEADLINE, async || texts(&p, alive).await == ["0"]).await;
    eventually(DEADLINE, async || leases(&p, &job).await.is_empty()).await; // the old gen is released, its relet unplaced
    for n in 0..2 {
        ["node", "lease/", "publish/"].into_iter().for_each(|s| p.faults(n).clear(s));
    }
    let state =
        tokio::time::timeout(DEADLINE, p.wait(&job)).await.expect("the relet runs once the nodes beat");
    assert_eq!(state.unwrap(), JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
    let ys = texts(&p, "SELECT CAST(y AS VARCHAR) FROM t ORDER BY _pos").await;
    assert!(ys.len() == 20 && ys.iter().all(|y| y != "-"), "every row once: {ys:?}");
}

#[tokio::test]
async fn an_embedded_node_silent_for_a_second_keeps_its_lease_by_default() {
    let (_s, p) = open_with("an_embedded_node_silent_for_a_second_keeps_its_lease_by_default", None).await;
    table(&p, 1, 20).await;
    (0..2).for_each(|n| p.faults(n).inject("publish/", Fault::Hold)); // the gen stays open meanwhile
    let job = p.run(&pid_graph()).await.unwrap();
    let (n, generation) = holder_of(&p, &job, true).await;
    // A loaded machine stalls its beats for over a second; under the default TTL the node is not lost.
    p.faults(n).inject("node", Fault::Hold);
    let since = std::time::Instant::now();
    eventually(DEADLINE, async || {
        p.faults(n).held("node") > 0 && since.elapsed() > Duration::from_millis(1200)
    })
    .await;
    let alive = "SELECT CAST(count(*) AS VARCHAR) FROM fg.nodes WHERE alive";
    assert_eq!(texts(&p, alive).await, ["2"], "an embedded node is never partitioned from its coordinator");
    assert!(leases(&p, &job).await.iter().any(|l| l.1 == generation), "its gen is not fenced");
    (0..2).for_each(|m| ["node", "publish/"].into_iter().for_each(|s| p.faults(m).clear(s)));
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
}

#[tokio::test]
async fn a_reader_that_starts_after_its_writer_ended_reads_its_rows() {
    // A whole-test deadline: a lost row, or a reader that never learns its writer ended, fails it.
    let run = async {
        let (_s, p) = open("a_reader_that_starts_after_its_writer_ended_reads_its_rows").await;
        typed_table(&p, 2, 20).await;
        for n in 0..2 {
            p.faults(n).inject("lease/", Fault::Hold);
        }
        let job = p.run(&copy_graph()).await.unwrap();
        let ((reader, rgen), (_, wgen)) = (holder_of(&p, &job, false).await, holder_of(&p, &job, true).await);
        // Only the reader's lease stays held: its writer runs, pushes to nobody and ends first.
        p.faults(reader).inject(&format!("lease/{rgen}"), Fault::Hold);
        (0..2).for_each(|n| p.faults(n).clear("lease/"));
        eventually(DEADLINE, async || leases(&p, &job).await.iter().all(|l| l.1 != wgen)).await;
        p.faults(reader).clear(&format!("lease/{rgen}"));
        let state =
            tokio::time::timeout(DEADLINE, p.wait(&job)).await.expect("the late reader finishes").unwrap();
        assert_eq!(state, JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
        copied_in_order(&p, 40).await;
    };
    tokio::time::timeout(3 * DEADLINE, run).await.expect("the late reader finishes");
}
