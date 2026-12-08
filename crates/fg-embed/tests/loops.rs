use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
use fg_model::{fleet::LinkRow, ids::Key, record::JobState, record::Query, rpc::Rpc, wire::*};
use fg_store::objstore::Store;
use fg_testkit::TempStore;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
/// `trainer`: policy 0, then a policy and a checkpoint per sample, up to 6; `actor`: a sample per policy.
async fn serve(s: fg_link::Stream, trainer: bool) {
    let batch = |name: &str, a: ArrayRef| RecordBatch::try_from_iter([(name, a)]).unwrap();
    let y = |name: &str, v: i64| {
        Msg::Yield(Yield { row: 0, read: vec![], body: batch(name, Arc::new(Int64Array::from(vec![v]))) })
    };
    let state = |n: i64| Arc::new(LargeBinaryArray::from_vec(vec![&n.to_le_bytes()[..]])) as ArrayRef;
    let ckpt = |n| Msg::Checkpoint(Checkpoint { row: 0, read: vec![], body: batch("state", state(n)) });
    let mut out = if trainer { vec![y("p", 0)] } else { vec![] };
    out.push(Msg::Pass(Pass { param: if trainer { "samples" } else { "policy" }.into() }));
    let (mut n, mut done) = (0, false);
    loop {
        for m in out.drain(..) {
            drop(s.send(m).await);
        }
        let next = if done { None } else { s.recv().await.ok().flatten() };
        let Some(Msg::Input(Input { end, body, .. })) = next else { return };
        for v in body.columns().first().map_or(&[][..], |c| c.as_primitive::<Int64Type>().values()) {
            n += 1;
            out.extend(if trainer { vec![y("p", n), ckpt(n)] } else { vec![y("s", *v)] });
        }
        done = end || (trainer && n >= 6);
        out.extend(done.then_some(Msg::Mark(Mark::End)));
    }
}
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = fg_link::Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            match s.recv().await {
                Ok(Some(Msg::Call(call))) if call.entry == "tens" => {
                    let x = call.args.column(0).as_primitive::<Int64Type>().values().iter().map(|x| 10 * x);
                    let y: ArrayRef = Arc::new(Int64Array::from_iter_values(x));
                    drop(s.send(Msg::Batch(RecordBatch::try_from_iter([("c", y)]).unwrap())).await);
                    drop(s.send(Msg::Mark(Mark::End)).await);
                }
                Ok(Some(Msg::Call(call))) => serve(s, call.entry == "trainer").await,
                _ => {}
            }
        });
    }
    std::process::exit(0);
}
/// Runs the trainer–actor loop; with `view`, the trainer reads a stored view of `samples` by that
/// SQL, closing the loop through SQL by name (only `policy` is a target, as in test_loops.py), and
/// with `column` a stored column `samples.c = 10 s` that the view reads.
async fn run_loop(test: &str, interval: Duration, (view, column): (Option<&str>, bool)) -> Ran {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat.clone());
    let argv = vec![std::env::current_exe().unwrap().display().to_string(), "--exact".into(), test.into()];
    (config.launchers, config.commit_interval) =
        (vec![fg_node::Launcher { lang: "rust-test".into(), argv }], interval);
    let (p, mut g) = (Embed::open(config).await.unwrap(), GraphSpec::default());
    if let Some(sql) = view {
        g.nodes.insert(Name::View("recent".into()), Node::View { sql: sql.into(), params: "null".into() });
    }
    let samples = if view.is_some() { "recent" } else { "samples" };
    for (out, entry, param, reads) in
        [("policy", "trainer", "samples", samples), ("samples", "actor", "policy", "policy")]
    {
        let op = OpSpec::new(entry, Key([entry.len() as u8; 16]), "rust-test", entry);
        let read = Param::Stream { table: reads.into(), column: None, fields: vec![] };
        let (params, constants, id_field) =
            (BTreeMap::from([(param.into(), read)]), Key::default(), String::new());
        let node = Node::Rows { op, params, constants, over: None, id_field, by: None };
        g.nodes.insert(Name::Rows(out.into()), node);
    }
    if column {
        g.column("samples", "c", &OpSpec::new("tens", Key([9; 16]), "rust-test", "tens"), &["s"]);
        g.targets.clear();
    }
    g.targets.insert(Target::Table("policy".into()));
    g.targets.extend(view.is_none().then(|| Target::Table("samples".into())));
    let job = p.run(&g).await.unwrap();
    let state = tokio::time::timeout(Duration::from_secs(20), p.wait(&job)).await.map(Result::unwrap);
    let why = p.rpc(Rpc::Status { job }, vec![]).await;
    assert_eq!(state, Ok(JobState::Succeeded), "the loop ends when the trainer returns: {why:?}");
    (p, cat, job.to_string(), s)
}
type Ran = (Embed, Catalog, String, TempStore);
const MS50: Duration = Duration::from_millis(50);
#[tokio::test]
async fn a_loop_flows_live_before_any_commit_round() {
    run_loop("a_loop_flows_live_before_any_commit_round", Duration::from_secs(3600), (None, false)).await; // ends in 20 s
}
#[tokio::test]
async fn loop_parts_commit_in_one_round_across_tables() {
    let (p, _, job, _s) = run_loop("loop_parts_commit_in_one_round_across_tables", MS50, (None, false)).await;
    let q = format!("SELECT table_name, CAST(committed AS VARCHAR) FROM fg.versions WHERE job = '{job}'");
    let batches = p.sql(&q).await.unwrap();
    let rows: Vec<(&str, &str)> = (batches.iter())
        .flat_map(|b| {
            (0..b.num_rows())
                .map(move |i| (b.column(0).as_string::<i32>(), b.column(1).as_string::<i32>(), i))
        })
        .map(|(t, c, i)| (t.value(i), c.value(i)))
        .collect();
    let both = rows.iter().any(|(t, c)| *t == "policy" && rows.contains(&("samples", c)));
    assert!(both, "mutually dependent parts of the two tables commit in the same round: {rows:?}");
}
#[tokio::test]
async fn arrival_order_link_records_one_range_per_producer() {
    let (_p, cat, _, _s) =
        run_loop("arrival_order_link_records_one_range_per_producer", MS50, (None, false)).await;
    let links: Vec<LinkRow> = cat.rows(Query::default()).await.unwrap();
    assert!(!links.is_empty());
    for l in links {
        let p: Vec<&str> =
            l.reads.split("\"producer\":").skip(1).map(|r| &r[..r.find(',').unwrap()]).collect();
        assert!(p.windows(2).all(|w| w[0] != w[1]), "one (sorted) range per producer: {}", l.reads);
    }
}
#[tokio::test]
async fn a_loop_closed_through_sql_by_name_ends() {
    run_loop("a_loop_closed_through_sql_by_name_ends", MS50, (Some("SELECT s, _id FROM samples"), false))
        .await;
}
#[tokio::test]
async fn a_loop_with_a_column_member_ends() {
    run_loop("a_loop_with_a_column_member_ends", MS50, (None, true)).await; // the trainer reads the Cell's
}
#[tokio::test]
async fn a_loop_with_a_column_and_a_view_member_ends() {
    let sql = Some("SELECT s, _id FROM samples"); // the view reads the table, so its column joins the loop
    run_loop("a_loop_with_a_column_and_a_view_member_ends", MS50, (sql, true)).await;
}
