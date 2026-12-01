//! S-cat probe (temporary): the store requests of run.cold, by path.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{BatchSpec, GraphSpec, OpSpec};
use fg_model::{ids::Key, wire::Mark, wire::Msg, wire::Rpc};
use fg_store::{catalog::Catalog, objstore::Store};
use fg_testkit::TempStore;
use std::{sync::Arc, time::Duration};

/// Serves `y = x` and exits, when re-executed as a worker.
async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        tokio::spawn(async move {
            while let Ok(Some(Msg::Call(call))) = s.recv().await {
                let y = RecordBatch::try_from_iter([("y", call.args.column(0).clone())]).unwrap();
                s.send(Msg::Batch(y)).await.unwrap();
                s.send(Msg::Mark(Mark::End)).await.unwrap();
            }
        });
    }
    std::process::exit(0);
}
fn rows(ids: std::ops::Range<i64>) -> Vec<RecordBatch> {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(ids.clone().map(|i| format!("k{i}"))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
    vec![RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()]
}
/// `y = f(x)` on `t` (and `z = g(y)` for a chain), or 3 views of `t`.
fn graph(shape: &str) -> GraphSpec {
    let (mut g, mut f) = (GraphSpec::default(), OpSpec::new("f", Key([1; 16]), "rust-test", "f"));
    f.exec.batch = Some(BatchSpec { max_items: 1, max_cost: None, cost: None, max_wait_ms: 0 });
    match shape {
        "views" => ["v1", "v2", "v3"].iter().for_each(|v| g.view(v, "SELECT _id, x FROM t")),
        _ => g.column("t", "y", &f, &["x"]),
    }
    if shape == "chain" {
        g.column("t", "z", &OpSpec { name: "g".into(), op_key: Key([2; 16]), ..f }, &["y"]);
    }
    g
}

fn transactions(db: &std::path::Path) -> u32 {
    let wal = std::fs::read(db.with_extension("sqlite-wal")).unwrap_or_default();
    let be = |b: &[u8]| u32::from_be_bytes(b.try_into().unwrap());
    let frames = wal.get(32..).unwrap_or_default().chunks_exact(24 + be(&wal[8..12]) as usize);
    frames.take_while(|f| f[8..16] == wal[16..24]).filter(|f| be(&f[4..8]) != 0).count() as u32
}

#[tokio::test]
async fn probe() {
    worker().await;
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![exe, "--exact".into(), "probe".into(), "--nocapture".into()];
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let mut config = Config::new(store, Catalog::open(db.to_str().unwrap()).await.unwrap());
    config.launchers = vec![fg_node::Launcher { lang: "rust-test".into(), argv }];
    config.commit_interval = Duration::from_secs(3600);
    let p = Embed::open(config).await.unwrap();
    p.rpc(Rpc::Define { table: "t".into(), options: Default::default() }, rows(0..100)).await.unwrap();
    s.faults.take_requests();
    let tx = transactions(&db);
    let job = p.run(&graph("y")).await.unwrap();
    eprintln!("PROBE submit tx {}", transactions(&db) - tx);
    p.wait(&job).await.unwrap();
    eprintln!("PROBE cold tx {}", transactions(&db) - tx);
    let names = p.sql("SELECT name FROM fg.tables").await.unwrap();
    eprintln!("PROBE tables {names:?}");
    for r in s.faults.take_requests() {
        eprintln!("PROBE {:?} {}", r.op, r.path);
    }
}
