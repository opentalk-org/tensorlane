//! A worker in another language: this test binary, re-executed under the `rust-test` tag.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::{ids::Key, record::JobState, wire::Mark, wire::Msg};
use fg_store::objstore::Store;
use fg_testkit::TempStore;
use std::sync::Arc;
const TEST: &str = "a_non_python_worker_serves_calls";
/// Serves `double`: `2x`, or a `ValueError` for `x = 3`. 1→1 calls are seeded by cell key.
async fn serve(link: fg_link::Link) {
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            // K2: one call per stream, ended by `Mark::End` unless it fails.
            if let Ok(Some(Msg::Call(call))) = s.recv().await {
                assert_eq!((call.op_key, &*call.entry), (Key([7; 16]), "double"));
                assert_eq!(call.seed, fg_logic::keys::seed(&call.call_key));
                let x = call.args.column(0).as_primitive::<Int64Type>().values();
                let y: ArrayRef = Arc::new(Int64Array::from_iter_values(x.iter().map(|x| 2 * x)));
                let reply = match x.contains(&3) {
                    true => Msg::Error {
                        type_name: "ValueError".into(),
                        message: "x is 3".into(),
                        traceback: "at double (foreign_worker.rs)".into(),
                    },
                    false => Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap()),
                };
                let end = matches!(reply, Msg::Batch(_));
                s.send(reply).await.unwrap();
                if end {
                    s.send(Msg::Mark(Mark::End)).await.unwrap();
                }
            }
        });
    }
}
async fn agg(p: &Embed, expr: &str, table: &str) -> String {
    let q = format!("SELECT string_agg({expr}, ' ' ORDER BY _pos) FROM {table}");
    let out = p.sql(&q).await.unwrap();
    out[0].column(0).as_string::<i64>().value(0).to_owned()
}
#[tokio::test]
async fn a_non_python_worker_serves_calls() {
    if let Ok(path) = std::env::var(fg_link::WORKER_ENV) {
        return serve(fg_link::Link::dial(path.as_ref()).await.unwrap()).await;
    }
    let s = TempStore::default();
    let path = s.dir.path().join("catalog.sqlite");
    let catalog = Catalog::open(path.to_str().unwrap()).await.unwrap();
    let mut config = Config::new(Store::new(Arc::new(s.faults), &s.url).unwrap(), catalog);
    let exe = std::env::current_exe().unwrap().display().to_string();
    let (lang, argv) = ("rust-test".into(), vec![exe, "--exact".into(), TEST.into()]);
    config.launchers = vec![fg_node::Launcher { lang, argv }];
    let p = Embed::open(config).await.unwrap();
    let id: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let x: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let rows = RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
    p.define("t", rows).await.unwrap();
    let mut g = GraphSpec::default();
    let op = OpSpec::new("double", Key([7; 16]), "rust-test", "double");
    g.column("t", "y", &op, &["x"]);
    let job = p.run(&g).await.unwrap();
    assert_eq!(p.wait(&job).await.unwrap(), JobState::Partial);
    let y = "concat(_id, '=', coalesce(CAST(y AS VARCHAR), '-'))";
    assert_eq!(agg(&p, y, "t").await, "a=2 b=4 c=-");
    let error = "concat_ws('|', _id, error_type, message, traceback)";
    let want = "c|ValueError|x is 3|at double (foreign_worker.rs)";
    assert_eq!(agg(&p, error, "fg.errors").await, want);
}
