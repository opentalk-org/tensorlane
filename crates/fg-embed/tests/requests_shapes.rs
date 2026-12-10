//! Store requests, catalog transactions and Link messages of the shape rows of docs/requests.md
//! (`run.fanin`, `sql.index`, `expand.*`, `resume.*`), each from its section's fixture, with the ops
//! served by this binary as a `rust-test` worker. Each row is exactly its target.

use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::{Link, Stream};
use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
use fg_model::ids::Key;
use fg_model::rpc::{Rpc, TableOptions};
use fg_model::wire::{Call, Checkpoint, Input, Mark, Msg, Pass, Return, Yield};
use fg_store::objstore::Store;
use fg_testkit::{Counts, TempStore, transactions};
use std::{collections::BTreeMap, sync::Arc};

fn ints(name: &str, v: impl IntoIterator<Item = i64>) -> (String, ArrayRef) {
    (name.into(), Arc::new(Int64Array::from_iter_values(v)))
}
/// `children` yields 10 children per parent row; `fanin` reads streams `a` then `b` and yields
/// their row count; `resume` reads `xs`, yields `y = x` per row and checkpoints every 10 rows.
async fn serve(s: Stream, call: Box<Call>) {
    let send = async |m: Msg| drop(s.send(m).await);
    if call.entry == "children" {
        let xs = call.args.column_by_name("x").unwrap().as_primitive::<Int64Type>().values().to_vec();
        for (row, x) in xs.into_iter().enumerate() {
            let body = RecordBatch::try_from_iter([ints("c", (0..10).map(|i| 10 * x + i))]).unwrap();
            send(Msg::Yield(Yield { row: row as u32, read: vec![], body })).await;
        }
    } else {
        let resume = call.args.column_by_name("__fg_resume").map(|c| c.as_binary::<i64>().value(0).to_vec());
        let mut n = resume.map_or(0, |b| i64::from_le_bytes(b[..8].try_into().unwrap()));
        let params: &[&str] = if call.entry == "fanin" { &["a", "b"] } else { &["xs"] };
        let mut read = vec![0u64; params.len()];
        for (i, param) in params.iter().enumerate() {
            send(Msg::Pass(Pass { param: param.to_string() })).await;
            while let Ok(Some(Msg::Input(Input { end, body, .. }))) = s.recv().await {
                for x in body
                    .column_by_name("x")
                    .map(|c| c.as_primitive::<Int64Type>().values().to_vec())
                    .unwrap_or_default()
                {
                    (n, read[i]) = (n + 1, read[i] + 1);
                    if call.entry == "resume" {
                        let body = RecordBatch::try_from_iter([ints("y", [x])]).unwrap();
                        send(Msg::Yield(Yield { row: 0, read: read.clone(), body })).await;
                        if n % 10 == 0 {
                            let state: ArrayRef =
                                Arc::new(LargeBinaryArray::from_vec(vec![&n.to_le_bytes()[..]]));
                            let body = RecordBatch::try_from_iter([("state", state)]).unwrap();
                            send(Msg::Checkpoint(Checkpoint { row: 0, read: read.clone(), body })).await;
                        }
                    }
                }
                if end {
                    read[i] += 1; // the end it saw counts as one more read
                    break;
                }
            }
        }
        if call.entry == "fanin" {
            let body = RecordBatch::try_from_iter([ints("n", [n])]).unwrap();
            send(Msg::Yield(Yield { row: 0, read: read.clone(), body })).await;
        }
        send(Msg::Return(Return {
            row: 0,
            read,
            body: RecordBatch::try_from_iter([ints("value", [n])]).unwrap(),
        }))
        .await;
    }
    send(Msg::Mark(Mark::End)).await;
}
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            if let Ok(Some(Msg::Call(call))) = s.recv().await {
                serve(s, call).await;
            }
        });
    }
    std::process::exit(0);
}
/// Rows `ids` with `_id` `k<i>` and `x = i`.
fn rows(ids: std::ops::Range<i64>) -> Vec<RecordBatch> {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids.clone().map(|i| format!("k{i}"))));
    vec![RecordBatch::try_from_iter([("_id".to_string(), id), ints("x", ids)]).unwrap()]
}
/// Row `k55` with a new `x`.
fn edited() -> Vec<RecordBatch> {
    let id: ArrayRef = Arc::new(StringArray::from(vec!["k55"]));
    vec![RecordBatch::try_from_iter([("_id".to_string(), id), ints("x", [-55])]).unwrap()]
}
/// `o = entry(...)`: over the rows of `t` (`children`), or over whole tables (`fanin`, `resume`).
fn graph(entry: &str) -> GraphSpec {
    let mut g = GraphSpec::default();
    let op = OpSpec::new(entry, Key([entry.len() as u8; 16]), "rust-test", entry);
    let stream = |t: &str| Param::Stream { table: t.into(), column: None, fields: vec![] };
    let (params, over) = match entry {
        "children" => (
            BTreeMap::from([("x".into(), Param::Column { column: "x".into(), fields: vec![] })]),
            Some("t".into()),
        ),
        "fanin" => (BTreeMap::from([("a".into(), stream("a")), ("b".into(), stream("b"))]), None),
        _ => (BTreeMap::from([("xs".into(), stream("t"))]), None),
    };
    let (constants, id_field) = (Key::default(), String::new());
    g.nodes.insert(Name::Rows("o".into()), Node::Rows { op, params, constants, over, id_field, by: None });
    g.targets.insert(Target::Table("o".into()));
    g
}
const ROWS: &str = "run.fanin sql.index expand.cold resume.rerun resume.append resume.edit";

#[tokio::test]
async fn shape_requests_match_requests_md() {
    worker().await;
    let exe = std::env::current_exe().unwrap().display().to_string();
    let quiet = format!("exec {exe} --exact shape_requests_match_requests_md --nocapture >/dev/null 2>&1");
    let mut over = vec![];
    for row in ROWS.split_whitespace() {
        let s = TempStore::default();
        let db = s.dir.path().join("catalog.sqlite");
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let mut config = Config::new(store, Catalog::open(db.to_str().unwrap()).await.unwrap());
        let argv = vec!["/bin/sh".into(), "-c".into(), quiet.clone()];
        config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
        config.commit_interval = std::time::Duration::from_secs(3600);
        let p = Embed::open(config).await.unwrap();
        let rpc = async |r, b| drop(p.rpc(r, b).await.unwrap());
        let define = |table: &str, index: &[&str]| {
            let options =
                TableOptions { index: index.iter().map(|c| c.to_string()).collect(), ..Default::default() };
            Rpc::Append { source_id: table.into(), options, replace: true }
        };
        let run = async |g: &GraphSpec| {
            let state = p.wait(&p.run(g).await.unwrap()).await.unwrap();
            assert_eq!(state, fg_model::record::JobState::Succeeded, "{row}");
        };
        // The fixtures: `a` and `b` (fan-in), `t` indexed by `x`, 10 parents, one resumed stream.
        match row {
            "run.fanin" => {
                (rpc(define("a", &[]), rows(0..100)).await, rpc(define("b", &[]), rows(0..100)).await).0
            }
            "sql.index" => rpc(define("t", &["x"]), rows(0..100)).await,
            "expand.cold" => rpc(define("t", &[]), rows(0..10)).await,
            _ => (rpc(define("t", &[]), rows(0..100)).await, run(&graph("resume")).await).0,
        }
        // The edit before a resumed rerun is counted by its own row (`edit.*`).
        match row {
            "resume.append" => {
                rpc(
                    Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
                    rows(100..110),
                )
                .await
            }
            "resume.edit" => rpc(Rpc::Update { source_id: "t".into(), id: "k55".into() }, edited()).await,
            _ => {}
        }
        let take = |p: &Embed| {
            let m: u64 = ["Lease", "Part", "Ack", "Notice", "Fence"].iter().map(|k| p.links().sent(k)).sum();
            let r = s.faults.take_requests();
            let seen: Vec<String> =
                r.iter().map(|r| format!("{:?} {} {:?}", r.op, r.path, r.range)).collect();
            (Counts { tx: transactions(&db), m: m as u32, ..Counts::of(&r) }, seen)
        };
        let (before, _) = take(&p);
        match row {
            "run.fanin" => run(&graph("fanin")).await,
            "sql.index" => drop(p.sql("SELECT _id FROM t WHERE x = 5").await.unwrap()),
            "expand.cold" => run(&graph("children")).await,
            _ => run(&graph("resume")).await,
        }
        let (got, seen) = take(&p);
        let got = Counts { tx: got.tx - before.tx, m: got.m - before.m, ..got };
        over.extend(got.off(&format!("{row}.local"), &seen));
        let want = match row {
            "resume.append" => [110, 109 * 110 / 2],
            "resume.edit" => [100, 99 * 100 / 2 - 110],
            _ => continue,
        };
        let o =
            p.sql("SELECT CAST(count(*) AS BIGINT) AS n, CAST(sum(y) AS BIGINT) AS s FROM o").await.unwrap();
        let got = ["n", "s"].map(|c| o[0].column_by_name(c).unwrap().as_primitive::<Int64Type>().value(0));
        assert_eq!(got, want, "{row}: the rows of o and their sum");
    }
    assert!(over.is_empty(), "rows off their requests.md target:\n{}", over.join("\n"));
}
