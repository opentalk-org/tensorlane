//! End-to-end regression tests for unified Value-Edge invariants on the real runtime.
//! Every test here must fail before its fix and pass after.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray, types::Int64Type};
use fg_coordinator::Catalog;
use fg_embed::{Config, Embed};
use fg_link::Link;
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::ids::Key;
use fg_model::rpc::{RunOptions, Submit};
use fg_model::wire::{Mark, Msg, Rpc};
use fg_store::objstore::Store;
use fg_testkit::{TempStore, eventually};
use std::sync::Arc;
use std::time::Duration;

async fn worker() {
    let Ok(path) = std::env::var(fg_link::WORKER_ENV) else { return };
    let counter_file = std::env::var("FG_TEST_CALL_LOG").ok();
    let link = Link::dial(path.as_ref()).await.unwrap();
    while let Some(s) = link.accept().await {
        let cf = counter_file.clone();
        tokio::spawn(async move {
            while let Ok(Some(m)) = s.recv().await {
                if let Msg::Call(call) = m {
                    let xs = call.args.column(0).as_primitive::<Int64Type>();
                    if let Some(ref p) = cf {
                        use std::io::Write;
                        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(p) {
                            let _ = writeln!(f, "{}", xs.len());
                        }
                    }
                    let ys: ArrayRef =
                        Arc::new(Int64Array::from_iter_values(xs.values().iter().map(|v| v * 2)));
                    let out = RecordBatch::try_from_iter([("y", ys)]).unwrap();
                    s.send(Msg::Batch(out)).await.unwrap();
                    s.send(Msg::Mark(Mark::End)).await.unwrap();
                }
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

async fn open_embed(s: &TempStore, db: &std::path::Path, test_name: &str) -> Embed {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let quiet = format!("exec {exe} --exact {test_name} --nocapture >/dev/null 2>&1");
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let mut cfg =
        Config::new(store.clone(), Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap());
    cfg.launchers = vec![fg_node::Launcher {
        lang: "rust-test".into(),
        argv: vec!["/bin/sh".into(), "-c".into(), quiet],
    }];
    cfg.commit_interval = Duration::from_millis(50);
    Embed::open(cfg).await.unwrap()
}

/// Bug #7: `runs` and `tags` must NOT collide between `fg-store/schema.sql` and `fg-model/sqlite.sql`.
#[tokio::test]
async fn sqlite_schema_has_no_runs_or_tags_collision() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("catalog.sqlite");
    let cat = Catalog::open(db.to_str().unwrap()).await.unwrap();

    // 1. Catalog's 7-column `KeyMapRun` / `Run` record must NOT collide with VE `runs` snapshots.
    let run = fg_model::fleet::Run {
        map: "test_map".into(),
        id: fg_model::ids::FileId(1),
        tier: 0,
        keys: 10,
        tail_start: 0,
        tail_end: 64,
        retired: None,
    };
    cat.put(&[run]).await.unwrap();

    // 2. VE `runs` snapshot must also work in the exact same SQLite DB without colliding!
    let store = Store::connect("memory://", &[]).unwrap();
    fg_store::store::record_run_snapshot(&store, cat.ve(), "job-1", "proj", b"{}".to_vec(), true, 1000)
        .await
        .unwrap();
    let snap = cat.ve().run_snapshot("job-1").await.unwrap();
    assert!(snap.is_some(), "VE run snapshot should be readable alongside Catalog Run rows");

    // 3. `tags` must have a consistent column name and round-trip via both Catalog and StoreCatalog.
    cat.set_tag("v1", fg_model::ids::JobId(42)).await.unwrap();
    assert_eq!(cat.ve().tag_job("v1").await.unwrap().as_deref(), Some("job-42"));
}

/// Bug #17: `fg store gc` (`gc_live_global`) must NEVER delete live groups or edges written by `Embed`/`fg-coordinator`.
#[tokio::test]
async fn gc_never_deletes_live_coordinator_edges_or_groups() {
    worker().await;
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let p = open_embed(&s, &db, "gc_never_deletes_live_coordinator_edges_or_groups").await;

    p.rpc(Rpc::Define { table: "t".into(), options: Default::default() }, rows(0..10)).await.unwrap();
    let mut g = GraphSpec::default();
    let f = OpSpec::new("f", Key([7; 16]), "rust-test", "f");
    g.column("t", "y", &f, &["x"]);
    let sub = Submit { ir: g.encode(), options: RunOptions::default(), ..Default::default() };
    p.rpc(Rpc::Run(Box::new(sub)), vec![]).await.unwrap();
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT CAST(count(y) AS BIGINT) FROM t")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(10)
    })
    .await;

    // Now run VE GC with retention = 0ms (aggressive sweep) on the same store & catalog!
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let eng =
        fg_embed::engine::Engine::new(store, Catalog::open(db.to_str().unwrap()).await.unwrap().ve().clone());
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64 + 60_000;
    let _ = eng.gc_live_global(now, 0, None, Default::default(), false).await.unwrap();
    // Run a second pass past tombstone grace so any wrongly tombstoned live files get physically deleted!
    let _ = eng.gc_live_global(now + 60_000, 0, None, Default::default(), false).await.unwrap();

    // Re-open fresh Embed against the same store & catalog (bypassing any in-memory cache) and read `t.y`!
    drop(p);
    let p2 = open_embed(&s, &db, "gc_never_deletes_live_coordinator_edges_or_groups").await;
    let bs = p2.sql("SELECT SUM(y) FROM t").await.expect("live table and edge must survive GC");
    let sum = bs[0].column(0).as_primitive::<Int64Type>().value(0);
    assert_eq!(sum, 90, "expected sum(2*x for x in 0..10) = 90 after GC");
}

/// Bug #12/#15: Snapshot + `_commits/` truncation + failover to a brand-new local catalog path must preserve all committed data.
#[tokio::test]
async fn snapshot_restore_survives_commit_truncation_on_fresh_db() {
    worker().await;
    let s = TempStore::default();
    let db1 = s.dir.path().join("catalog1.sqlite");
    let p = open_embed(&s, &db1, "snapshot_restore_survives_commit_truncation_on_fresh_db").await;

    p.rpc(Rpc::Define { table: "t".into(), options: Default::default() }, rows(0..10)).await.unwrap();
    let mut g = GraphSpec::default();
    let f = OpSpec::new("f", Key([8; 16]), "rust-test", "f");
    g.column("t", "y", &f, &["x"]);
    let sub = Submit { ir: g.encode(), options: RunOptions::default(), ..Default::default() };
    p.rpc(Rpc::Run(Box::new(sub)), vec![]).await.unwrap();
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT CAST(count(y) AS BIGINT) FROM t")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(10)
    })
    .await;

    // Upload SQLite snapshot (which truncates `_commits/` before `last_seq`), then drop coordinator 1.
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cat1 = Catalog::open(db1.to_str().unwrap()).await.unwrap();
    cat1.ve().snapshot_sqlite(&store).await.unwrap();
    drop(cat1);
    drop(p);

    // Failover: open a fresh coordinator with a brand-new local catalog file against the same object store!
    let db2 = s.dir.path().join("catalog2.sqlite");
    let p2 = open_embed(&s, &db2, "snapshot_restore_survives_commit_truncation_on_fresh_db").await;
    let bs = p2
        .sql("SELECT SUM(y) FROM t")
        .await
        .expect("restored coordinator must serve pre-snapshot table & edges");
    let sum = bs[0].column(0).as_primitive::<Int64Type>().value(0);
    assert_eq!(sum, 90, "expected sum(y) = 90 after failover restore + commit truncation");
}

/// Bug #2: `fg-lane::lower` edge_hashes and ephemeral node IDs must NOT depend on `.tlane` variable/table/column names.
#[test]
fn tlane_lower_hashes_are_independent_of_variable_names() {
    let dir = tempfile::tempdir().unwrap();
    let py = dir.path().join("ops.py");
    std::fs::write(&py, "def dbl(x: int) -> int:\n    return x * 2\n").unwrap();

    let f1 = dir.path().join("a.tlane");
    std::fs::write(
        &f1,
        "from python(\"./ops.py\") import dbl\n\
         let docs $= {\n\
             _id: str\n\
             x: int\n\
             tmp = dbl(docs.x)\n\
             y $= dbl(docs.tmp)\n\
         }\n",
    )
    .unwrap();

    let f2 = dir.path().join("b.tlane");
    std::fs::write(
        &f2,
        "from python(\"./ops.py\") import dbl\n\
         let items $= {\n\
             _id: str\n\
             val: int\n\
             scratch = dbl(items.val)\n\
             out $= dbl(items.scratch)\n\
         }\n",
    )
    .unwrap();

    let r1 = fg_lane::load_project(&f1).unwrap();
    let r2 = fg_lane::load_project(&f2).unwrap();
    let c1 = fg_lane::check(&r1, false).unwrap();
    let c2 = fg_lane::check(&r2, false).unwrap();
    let l1 = fg_lane::lower(&r1, &c1);
    let l2 = fg_lane::lower(&r2, &c2);

    let mut h1: Vec<Key> = l1.edge_hashes.values().copied().collect();
    let mut h2: Vec<Key> = l2.edge_hashes.values().copied().collect();
    h1.sort();
    h2.sort();
    assert!(!h1.is_empty(), "expected non-empty edge hashes");
    assert_eq!(h1, h2, "renaming .tlane table/column/ephemeral variables must NOT change edge_hashes");
}

/// Bug #4/#9: Renaming an output column (`y -> z`) or moving to a renamed table/input column (`t2.val -> t2.out`)
/// must hit the Value-Edge cache with ZERO worker recomputation.
#[tokio::test]
async fn renaming_column_or_table_reuses_cache_with_zero_recompute() {
    worker().await;
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let call_log = s.dir.path().join("calls.log");
    let exe = std::env::current_exe().unwrap().display().to_string();
    let quiet = format!(
        "FG_TEST_CALL_LOG={} exec {exe} --exact renaming_column_or_table_reuses_cache_with_zero_recompute --nocapture >/dev/null 2>&1",
        call_log.display()
    );
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let mut cfg =
        Config::new(store.clone(), Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap());
    cfg.launchers = vec![fg_node::Launcher {
        lang: "rust-test".into(),
        argv: vec!["/bin/sh".into(), "-c".into(), quiet],
    }];
    cfg.commit_interval = Duration::from_millis(50);
    let p = Embed::open(cfg).await.unwrap();

    // 1. Compute t.y = f(t.x) on 10 rows -> worker runs once for the 10 rows.
    p.rpc(Rpc::Define { table: "t".into(), options: Default::default() }, rows(0..10)).await.unwrap();
    let f = OpSpec::new("f", Key([9; 16]), "rust-test", "f");
    let mut g1 = GraphSpec::default();
    g1.column("t", "y", &f, &["x"]);
    p.rpc(
        Rpc::Run(Box::new(Submit { ir: g1.encode(), options: RunOptions::default(), ..Default::default() })),
        vec![],
    )
    .await
    .unwrap();
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT CAST(count(y) AS BIGINT) FROM t")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(10)
    })
    .await;
    let calls_after_1: usize = std::fs::read_to_string(&call_log)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.parse::<usize>().ok())
        .sum();
    assert_eq!(calls_after_1, 10, "initial run must compute 10 rows");

    // 2. Rename output column y -> z on t: must compute 0 rows!
    let mut g2 = GraphSpec::default();
    g2.column("t", "z", &f, &["x"]);
    p.rpc(
        Rpc::Run(Box::new(Submit { ir: g2.encode(), options: RunOptions::default(), ..Default::default() })),
        vec![],
    )
    .await
    .unwrap();
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT SUM(z) FROM t")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(90)
    })
    .await;

    // 3. Different table name `t2` AND renamed input column `val` AND renamed output `out`: must compute 0 rows!
    let id: ArrayRef = Arc::new(StringArray::from_iter_values((0..10).map(|i| format!("m{i}"))));
    let val: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
    let b2 = RecordBatch::try_from_iter([("_id", id), ("val", val)]).unwrap();
    p.rpc(Rpc::Define { table: "t2".into(), options: Default::default() }, vec![b2]).await.unwrap();
    let mut g3 = GraphSpec::default();
    g3.column("t2", "out", &f, &["val"]);
    p.rpc(
        Rpc::Run(Box::new(Submit { ir: g3.encode(), options: RunOptions::default(), ..Default::default() })),
        vec![],
    )
    .await
    .unwrap();
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT SUM(out) FROM t2")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(90)
    })
    .await;

    let calls_after_3: usize = std::fs::read_to_string(&call_log)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.parse::<usize>().ok())
        .sum();
    assert_eq!(calls_after_3, 10, "renaming column/table/input must reuse cache with 0 worker calls");
}
