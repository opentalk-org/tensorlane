//! Views over columns their own job computes: a view row waits for the cells it reads.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_node::Launcher;
use fg_store::{catalog::Catalog, objstore::Store};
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
    let (_s, p) = open("a_view_reads_the_cells_its_job_computes").await;
    let n = 2000;
    let id: ArrayRef = Arc::new(StringArray::from_iter_values((0..n).map(|i| format!("r{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
    p.define("t", RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()).await.unwrap();
    // A fresh column and the view reading it run in one job: the view's committed read has no
    // `o_w` yet, so each row waits for its cell on the live edge.
    let mut g = GraphSpec::default();
    g.column("t", "o_w", &OpSpec::new("inc", Key([5; 16]), "rust-test", "inc"), &["x"]);
    g.view("o", "SELECT _id, o_w AS v FROM t");
    let job = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Succeeded);
    let got = texts(&p, "SELECT CAST(v AS VARCHAR) FROM o ORDER BY _pos").await;
    assert_eq!(got, (1..=n).map(|v| v.to_string()).collect::<Vec<_>>(), "every row's cell, in order");
}
