//! System ops (MVP 5): compaction leased through the normal engine and round, and the GC sweep's
//! memory. A table of many small fragments is worth compacting; the coordinator leases that on its
//! own, so each test waits for the compaction's version.

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::rpc::{Rpc, TableOptions};
use fg_model::{ids::Key, ids::TableId, record::File, record::JobState, wire::Mark, wire::Msg};
use fg_node::Launcher;
use fg_store::{catalog::Catalog, objstore::Store};
use fg_testkit::{Action, Op, TempStore, eventually};
use std::{path::PathBuf, sync::Arc, time::Duration};

const DEADLINE: Duration = Duration::from_secs(30);
/// Fragments a compaction waits for (`fg_coordinator` `system::AT`).
const AT: i64 = 8;

/// Serves `double` (`2x`); with a `gate=<path>` argument, each call first waits for that file.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let gate = std::env::args().find_map(|a| a.strip_prefix("gate=").map(PathBuf::from));
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(stream) = link.accept().await {
        let gate = gate.clone();
        tokio::spawn(async move {
            if let Ok(Some(Msg::Call(call))) = stream.recv().await {
                while gate.as_ref().is_some_and(|g| !g.exists()) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let x = call.args.column(0).as_primitive::<arrow_array::types::Int64Type>();
                let y: ArrayRef = Arc::new(Int64Array::from_iter(x.iter().map(|v| v.map(|v| 2 * v))));
                stream.send(Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap())).await.unwrap();
                stream.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}

struct Env {
    s: TempStore,
    p: Embed,
    /// A second connection to the catalog, to read its `files` rows.
    cat: Catalog,
    gate: PathBuf,
}

/// One in-process node whose `rust-test` workers re-execute `test`.
async fn open(test: &str) -> Env {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let path = s.dir.path().join("catalog.sqlite");
    let cat = Catalog::open(path.to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat);
    let (exe, gate) = (std::env::current_exe().unwrap().display().to_string(), s.dir.path().join("gate"));
    let argv =
        vec![exe, "--exact".into(), test.into(), "--nocapture".into(), format!("gate={}", gate.display())];
    config.launchers = vec![Launcher { lang: "rust-test".into(), argv }];
    config.commit_interval = Duration::from_millis(50);
    let p = Embed::open(config).await.unwrap();
    let cat = Catalog::open(path.to_str().unwrap()).await.unwrap();
    Env { s, p, cat, gate }
}

fn rows(from: i64, n: i64) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values((from..from + n).map(|i| format!("r{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(from..from + n));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}

/// Table `name` (`index=` on `x`) of `fragments` fragments of 4 rows, from row `from`.
async fn table(e: &Env, name: &str, from: i64, fragments: i64) {
    let options = TableOptions { index: vec!["x".into()], ..Default::default() };
    let define = Rpc::Define { table: name.into(), options };
    e.p.rpc(define, vec![rows(from, 4)]).await.unwrap();
    for f in 1..fragments {
        e.p.rpc(Rpc::Append { table: name.into() }, vec![rows(from + 4 * f, 4)]).await.unwrap();
    }
}

fn double(table: &str) -> GraphSpec {
    let mut g = GraphSpec::default();
    g.column(table, "y", &OpSpec::new("double", Key([5; 16]), "rust-test", "double"), &["x"]);
    g
}

async fn texts(p: &Embed, q: &str) -> Vec<String> {
    let text = |b: &RecordBatch| -> Vec<String> {
        b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").to_owned()).collect()
    };
    p.sql(q).await.unwrap().iter().flat_map(text).collect()
}

async fn count(p: &Embed, from: &str) -> i64 {
    texts(p, &format!("SELECT CAST(count(*) AS VARCHAR) FROM {from}")).await[0].parse().unwrap()
}

/// Every file of `t` (live and retired) at its head.
async fn files(e: &Env, t: TableId) -> Vec<File> {
    let head = e.cat.head(t).await.unwrap().unwrap();
    let live = e.cat.files(t, head).await.unwrap();
    let retired = e.cat.versions(t).await.unwrap();
    let mut all = live;
    for v in retired.iter().map(|v| v.version) {
        all.extend(e.cat.files(t, v).await.unwrap().into_iter().filter(|f| f.retired.is_some()));
    }
    all.sort_by_key(|f| f.id);
    all.dedup_by_key(|f| f.id);
    all
}

/// The last version of `t` that merges fragments (retires two or more): a compaction, not an
/// `index=` rewrite of one. 0 when none has.
async fn merges(e: &Env, t: TableId) -> u64 {
    let mut merged = std::collections::BTreeMap::<i64, usize>::new();
    for f in files(e, t).await.into_iter().filter(|f| f.id == f.fragment) {
        f.retired.into_iter().for_each(|v| *merged.entry(v).or_default() += 1);
    }
    merged.into_iter().filter(|(_, n)| *n >= 2).map(|(v, _)| v as u64).max().unwrap_or(0)
}

/// Waits for a version of `table` that merges fragments; returns its number.
async fn compacted(e: &Env, table: &str) -> u64 {
    let t = e.cat.table_id(table).await.unwrap().unwrap();
    let mut at = 0;
    eventually(DEADLINE, async || {
        at = merges(e, t).await;
        at > 0
    })
    .await;
    at
}

#[tokio::test]
async fn compaction_swaps_files_and_remaps_entries_in_one_txn() {
    let e = open("compaction_swaps_files_and_remaps_entries_in_one_txn").await;
    std::fs::write(&e.gate, "").unwrap(); // no call waits here
    table(&e, "t", 0, 12).await;
    let job = e.p.run(&double("t")).await.unwrap();
    assert_eq!(e.p.wait(&job).await.unwrap(), JobState::Succeeded);
    let before = texts(&e.p, "SELECT concat(_id, ':', CAST(y AS VARCHAR)) FROM t ORDER BY _pos").await;
    let v = compacted(&e, "t").await;
    let t = e.cat.table_id("t").await.unwrap().unwrap();
    let all = files(&e, t).await;
    // The compaction's version: the files it replaced retire there, in the same step it writes.
    let retired: Vec<&File> = all.iter().filter(|f| f.retired == Some(v as i64)).collect();
    let written: Vec<&File> = all.iter().filter(|f| f.retired.is_none()).collect();
    let new: Vec<&&File> = written.iter().filter(|f| f.version == v && f.id == f.fragment).collect();
    let old = retired.iter().filter(|f| f.id == f.fragment).count();
    assert!(!new.is_empty() && new.len() < old, "fewer, larger fragments written at {v}: {all:?}");
    let live = |id| written.iter().any(|f| f.id == id);
    for f in &all {
        eprintln!(
            "PROBE f{} frag={} col={:?} v={} retired={:?}",
            f.id.0, f.fragment.0, f.column_name, f.version, f.retired
        );
    }
    assert!(written.iter().all(|f| live(f.fragment)), "no live cell run names a retired fragment");
    let after = texts(&e.p, "SELECT concat(_id, ':', CAST(y AS VARCHAR)) FROM t ORDER BY _pos").await;
    assert_eq!(after, before, "order and values survive");
    // Cache entries remap: a rerun hits every cell through the new files and reads nothing.
    let rerun = e.p.run(&double("t")).await.unwrap();
    assert_eq!(e.p.wait(&rerun).await.unwrap(), JobState::Succeeded);
    let read = format!(
        "SELECT CAST(\"read\" AS VARCHAR) FROM fg.edges WHERE job = '{}' AND op IS NOT NULL",
        rerun.0
    );
    assert!(texts(&e.p, &read).await.iter().all(|r| r == "0"), "the rerun reads nothing");
    // `_id` entries remap: appending a known id replaces its row instead of adding one.
    e.p.rpc(Rpc::Append { table: "t".into() }, vec![rows(5, 1)]).await.unwrap();
    assert_eq!(count(&e.p, "t").await, 48, "r5 is found through the new files");
    // `index=` entries remap: a lookup reads index pages, not all rows.
    assert_eq!(texts(&e.p, "SELECT _id FROM t WHERE x = 7").await, ["r7"]);
    let plan = format!("{:?}", e.p.sql("EXPLAIN ANALYZE SELECT _id FROM t WHERE x = 7").await.unwrap());
    assert!(!plan.contains("output_rows=48"), "{plan}");
}

#[tokio::test]
async fn compaction_never_touches_a_fragment_under_an_open_lease() {
    let e = open("compaction_never_touches_a_fragment_under_an_open_lease").await;
    table(&e, "t", 0, 2).await;
    let job = e.p.run(&double("t")).await.unwrap(); // its lease writes cells on fragments 1 and 2
    let t = e.cat.table_id("t").await.unwrap().unwrap();
    let leased: Vec<_> =
        files(&e, t).await.iter().filter(|f| f.column_name.is_none()).map(|f| f.id).collect();
    for f in 0..10 {
        e.p.rpc(Rpc::Append { table: "t".into() }, vec![rows(100 + 4 * f, 4)]).await.unwrap();
    }
    let v = compacted(&e, "t").await;
    let retired: Vec<_> = files(&e, t).await.into_iter().filter(|f| f.retired == Some(v as i64)).collect();
    assert!(!retired.is_empty() && retired.iter().all(|f| !leased.contains(&f.fragment)), "{retired:?}");
    std::fs::write(&e.gate, "").unwrap();
    assert_eq!(e.p.wait(&job).await.unwrap(), JobState::Succeeded, "the open lease commits its cells");
    // A void of a row in a fragment compaction skipped still lands.
    e.p.rpc(Rpc::Delete { table: "t".into(), ids: vec!["r1".into()] }, vec![]).await.unwrap();
    assert_eq!(count(&e.p, "t WHERE _id = 'r1'").await, 0);
    if count(&e.p, "t WHERE y IS NOT NULL").await != 7 {
        for v in e.cat.versions(t).await.unwrap() {
            eprintln!("PROBE5 v{} kind={:?} job={:?} rows={}", v.version, v.kind, v.job, v.rows);
        }
        for f in files(&e, t).await {
            eprintln!(
                "PROBE5 f{} frag={} col={:?} v={} retired={:?}",
                f.id.0, f.fragment.0, f.column_name, f.version, f.retired
            );
        }
    }
    assert_eq!(count(&e.p, "t WHERE y IS NOT NULL").await, 7, "the lease's cells on fragments 1 and 2");
}

#[tokio::test]
async fn system_ops_do_not_delay_user_leases() {
    let e = open("system_ops_do_not_delay_user_leases").await;
    std::fs::write(&e.gate, "").unwrap(); // no call waits here
    table(&e, "u", 1000, 1).await;
    table(&e, "t", 0, AT - 1).await;
    // The append brings t a system op (its fragment lacks index runs), and reads t to do so (an
    // append upserts); then t's writes stall, so that op, or one ahead of it, stays in flight.
    let t = e.cat.table_id("t").await.unwrap().unwrap();
    let data = format!("tables/{}/data", t.0);
    let append = e.p.rpc(Rpc::Append { table: "t".into() }, vec![rows(4 * AT, 4)]);
    tokio::time::timeout(DEADLINE, append).await.expect("an append never waits on a system op").unwrap();
    e.s.faults.inject(Op::Put, &data, Action::Block);
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while e.s.faults.blocked() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if e.s.faults.blocked() == 0 {
        let jobs = e.p.sql("SELECT id, name, status FROM fg.jobs").await.unwrap();
        for b in &jobs {
            eprintln!("PROBE jobs {:?}", b.columns());
        }
        for f in files(&e, t).await {
            eprintln!(
                "PROBE3 f{} frag={} col={:?} v={} retired={:?}",
                f.id.0, f.fragment.0, f.column_name, f.version, f.retired
            );
        }
        panic!("no system op of t stalled");
    }
    // A user job on `u` runs to the end meanwhile: the system lease holds no user slot.
    let job = e.p.run(&double("u")).await.unwrap();
    let done = tokio::time::timeout(DEADLINE, e.p.wait(&job)).await;
    assert_eq!(done.expect("a stalled system op delays no user lease").unwrap(), JobState::Succeeded);
    assert!(e.s.faults.blocked() > 0, "t's system op was stalled the whole time");
    e.s.faults.clear(&data);
    let running = "fg.jobs WHERE name = 'compact t' AND status = 'running'";
    eventually(DEADLINE, async || count(&e.p, running).await == 0).await; // the stalled op lands
}
