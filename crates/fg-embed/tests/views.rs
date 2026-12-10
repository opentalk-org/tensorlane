//! Views over columns their own job computes: a view row waits for the cells it reads.

use arrow_array::builder::{ListBuilder, NullBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, StringArray};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_node::Launcher;
use fg_store::objstore::Store;
use fg_testkit::TempStore;
use std::sync::Arc;

/// Serves `inc` (`x + 1` per row, at once) when re-executed as a worker.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(stream) = link.accept().await {
        tokio::spawn(async move {
            if let Ok(Some(Msg::Call(call))) = stream.recv().await {
                let x = call.args.column(0).as_primitive::<Int64Type>();
                let y: ArrayRef = Arc::new(x.iter().map(|x| x.map(|x| x + 1)).collect::<Int64Array>());
                // `late` has no value below 1000: those calls reply untyped (all NULL).
                let late = call.entry == "late" && x.iter().all(|x| x.is_some_and(|x| x < 1000));
                let y = if late { Arc::new(arrow_array::NullArray::new(x.len())) } else { y };
                // `list` gives `[x + 1]` from 1000 on and `[]` below: those calls reply `List(Null)`.
                let y = match (call.entry == "list", x.iter().all(|x| x.is_some_and(|x| x < 1000))) {
                    (true, true) => {
                        let mut empty = ListBuilder::new(NullBuilder::new());
                        x.iter().for_each(|_| empty.append(true));
                        Arc::new(empty.finish())
                    }
                    (true, false) => Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
                        x.iter().map(|x| x.map(|x| if x < 1000 { vec![] } else { vec![Some(x + 1)] })),
                    )),
                    _ => y,
                };
                // `wide` gives ints below 1000 and, in a call that reaches 1000, floats (`x + 0.5` from 1000).
                let y: ArrayRef = match call.entry == "wide" && x.iter().any(|x| x.is_some_and(|x| x >= 1000))
                {
                    true => Arc::new(Float64Array::from_iter(
                        x.iter().map(|x| x.map(|x| if x < 1000 { (x + 1) as f64 } else { x as f64 + 0.5 })),
                    )),
                    false => y,
                };
                stream.send(Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap())).await.unwrap();
                stream.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}

/// One in-process node whose `rust-test` workers re-execute `test`.
async fn open(test: &str) -> (TempStore, Embed) {
    worker().await;
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat = Catalog::open(s.dir.path().join("catalog.sqlite").to_str().unwrap()).await.unwrap();
    let mut config = Config::new(store, cat);
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), test.into(), "--nocapture".into()];
    config.launchers = vec![Launcher { lang: "rust-test".into(), argv }];
    config.commit_interval = std::time::Duration::from_millis(50);
    (s, Embed::open(config).await.unwrap())
}

/// The values of the first column of `q`, a text column; NULL is `-`.
async fn texts(p: &Embed, q: &str) -> Vec<String> {
    let batches = p.sql(q).await.unwrap();
    let col = |b: &RecordBatch| -> Vec<String> {
        b.column(0).as_string::<i32>().iter().map(|v| v.unwrap_or("-").into()).collect()
    };
    batches.iter().flat_map(col).collect()
}

#[tokio::test]
async fn a_view_reads_the_cells_its_job_computes() {
    view_of("a_view_reads_the_cells_its_job_computes", "inc").await;
}

#[tokio::test]
async fn a_view_types_a_column_by_its_first_value() {
    view_of("a_view_types_a_column_by_its_first_value", "late").await;
}

#[tokio::test]
async fn a_view_types_a_list_column_by_its_first_item() {
    view_of("a_view_types_a_list_column_by_its_first_item", "list").await;
}

#[tokio::test]
async fn a_view_widens_a_column_that_later_holds_floats() {
    view_of("a_view_widens_a_column_that_later_holds_floats", "wide").await;
}

/// `o`: a view of a column `op` computes in the same job; below 1000, `late` gives NULL and
/// `list` an empty list.
async fn view_of(test: &str, op: &str) {
    let (_s, p) = open(test).await;
    let n = 2000;
    let rows = |r: std::ops::Range<i64>| {
        let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.clone().map(|i| format!("r{i}"))));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(r));
        RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
    };
    // Two fragments, so the view's first committed batch holds only rows below 1000.
    p.define("t", rows(0..n / 2)).await.unwrap();
    p.rpc(
        fg_model::rpc::Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        vec![rows(n / 2..n)],
    )
    .await
    .unwrap();
    // A fresh column and the view reading it run in one job: the view's committed read has no
    // `o_w` yet, so each row waits for its cell on the live edge.
    let mut g = GraphSpec::default();
    g.column("t", "o_w", &OpSpec::new(op, Key([5; 16]), "rust-test", op), &["x"]);
    g.view("o", "SELECT _id, o_w AS v FROM t");
    let job = p.run(&g).await.unwrap();
    let Ok(state) = tokio::time::timeout(std::time::Duration::from_secs(20), p.wait(&job)).await else {
        let calls = texts(&p, "SELECT CAST(sum(rows_out) AS VARCHAR) FROM fg.calls").await;
        let errors = texts(&p, "SELECT message FROM fg.errors").await;
        panic!("the job runs after 20 s; {calls:?} rows out of calls, errors {errors:?}");
    };
    assert_eq!(state.unwrap(), JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
    let q = match op {
        "wide" => "SELECT CAST(CAST(v * 2 AS BIGINT) AS VARCHAR) FROM o ORDER BY _pos",
        _ => "SELECT CAST(v AS VARCHAR) FROM o ORDER BY _pos",
    };
    let got = texts(&p, q).await;
    let want = (0..n).map(|x| match (op, x < 1000) {
        ("late", true) => "-".into(),
        ("list", true) => "[]".into(),
        ("list", false) => format!("[{}]", x + 1),
        ("wide", true) => (2 * (x + 1)).to_string(),
        ("wide", false) => (2 * x + 1).to_string(),
        _ => (x + 1).to_string(),
    });
    assert_eq!(got, want.collect::<Vec<_>>(), "every row's cell, in order");
}

#[tokio::test]
async fn a_view_reads_the_cell_an_update_recomputes() {
    let (_s, p) = open("a_view_reads_the_cell_an_update_recomputes").await;
    let rows = |r: std::ops::Range<i64>, x: i64| {
        let id: ArrayRef = Arc::new(StringArray::from_iter_values(r.clone().map(|i| format!("r{i}"))));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(r.map(|i| i + x)));
        RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
    };
    p.define("t", rows(0..4, 0)).await.unwrap();
    let mut g = GraphSpec::default();
    g.column("t", "o_w", &OpSpec::new("inc", Key([5; 16]), "rust-test", "inc"), &["x"]);
    g.view("o", "SELECT _id, o_w AS v FROM t");
    for _ in 0..2 {
        let job = p.run(&g).await.unwrap();
        let state = p.wait(&job).await.unwrap();
        assert_eq!(state, JobState::Succeeded, "{:?}", texts(&p, "SELECT message FROM fg.errors").await);
        // r1's x becomes 11: its cell is dropped, and the next run's view waits for the new one.
        p.rpc(fg_model::rpc::Rpc::Update { source_id: "t".into(), id: "r1".into() }, vec![rows(1..2, 10)])
            .await
            .unwrap();
    }
    let got = texts(&p, "SELECT CAST(v AS VARCHAR) FROM o ORDER BY _pos").await;
    assert_eq!(got, ["1", "12", "3", "4"]);
}
