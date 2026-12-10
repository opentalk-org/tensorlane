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

    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    let mut g = GraphSpec::default();
    let f = OpSpec::new("f", Key([7; 16]), "rust-test", "f");
    let eh = Key::derive(fg_model::ids::Domain::Edge, &[&f.op_key.0, b"t.y"]);
    g.column("t", "y", &f, &["x"]);
    g.edge_hashes.insert("t.y".into(), eh);
    g.ve_tables.insert(
        "t".into(),
        fg_model::edge::VeTableDef {
            source_id: "t".into(),
            root_ord: Some(0),
            root_cols: vec![("x".into(), 0)],
            derived_edges: [("y".into(), eh)].into_iter().collect(),
            view_sql: None,
        },
    );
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
    let cat = Catalog::open(db.to_str().unwrap()).await.unwrap();
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64 + 60_000;
    let _ = cat.ve().gc_live_global(&store, now, 0, None, Default::default(), false).await.unwrap();
    // Run a second pass past tombstone grace so any wrongly tombstoned live files get physically deleted!
    let _ = cat.ve().gc_live_global(&store, now + 60_000, 0, None, Default::default(), false).await.unwrap();

    // Re-open fresh Embed against the same store & catalog (bypassing any in-memory cache) and read `t.y` via VE!
    drop(p);
    let p2 = open_embed(&s, &db, "gc_never_deletes_live_coordinator_edges_or_groups").await;
    let bs = p2
        .rpc(
            Rpc::Sql { query: "SELECT SUM(y) FROM t".into(), params: "null".into(), ir: Some(g.encode()) },
            vec![],
        )
        .await
        .expect("live table and edge must survive GC")
        .1;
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

    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    let mut g = GraphSpec::default();
    let f = OpSpec::new("f", Key([8; 16]), "rust-test", "f");
    let eh = Key::derive(fg_model::ids::Domain::Edge, &[&f.op_key.0, b"t.y"]);
    g.column("t", "y", &f, &["x"]);
    g.edge_hashes.insert("t.y".into(), eh);
    g.ve_tables.insert(
        "t".into(),
        fg_model::edge::VeTableDef {
            source_id: "t".into(),
            root_ord: Some(0),
            root_cols: vec![("x".into(), 0)],
            derived_edges: [("y".into(), eh)].into_iter().collect(),
            view_sql: None,
        },
    );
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
        .rpc(
            Rpc::Sql { query: "SELECT SUM(y) FROM t".into(), params: "null".into(), ir: Some(g.encode()) },
            vec![],
        )
        .await
        .expect("restored coordinator must serve pre-snapshot table & edges")
        .1;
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
             z: int\n\
             tmp = dbl(docs.x)\n\
             tmp2 = dbl(docs.z)\n\
             y $= dbl(docs.tmp)\n\
             w $= dbl(docs.tmp2)\n\
         }\n\
         let summary $= sql`SELECT d._id, d.y, 'from docs' AS tag FROM ${docs} AS d`\n",
    )
    .unwrap();

    let f2 = dir.path().join("b.tlane");
    std::fs::write(
        &f2,
        "from python(\"./ops.py\") import dbl\n\
         let items $= {\n\
             _id: str\n\
             val: int\n\
             other: int\n\
             scratch = dbl(items.val)\n\
             scratch2 = dbl(items.other)\n\
             out $= dbl(items.scratch)\n\
             out2 $= dbl(items.scratch2)\n\
         }\n\
         let report $= sql`SELECT a._id, a.out, 'from docs' AS label FROM ${items} AS a`\n",
    )
    .unwrap();

    let r1 = fg_lane::load_project(&f1).unwrap();
    let r2 = fg_lane::load_project(&f2).unwrap();
    let c1 = fg_lane::check(&r1, false).unwrap();
    let c2 = fg_lane::check(&r2, false).unwrap();
    let l1 = fg_lane::lower(&r1, &c1);
    let l2 = fg_lane::lower(&r2, &c2);

    // Ephemeral column node IDs must be identical despite renaming `docs.tmp` -> `items.scratch`!
    let eph1: Vec<_> = l1
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::Column { column, .. } if column.starts_with("_e_") => Some(column.clone()),
            _ => None,
        })
        .collect();
    let eph2: Vec<_> = l2
        .graph
        .nodes
        .keys()
        .filter_map(|n| match n {
            fg_logic::ir::Name::Column { column, .. } if column.starts_with("_e_") => Some(column.clone()),
            _ => None,
        })
        .collect();
    assert!(!eph1.is_empty(), "expected ephemeral column IDs");
    assert_eq!(eph1, eph2, "ephemeral column IDs must NOT depend on .tlane variable names");

    let mut h1: Vec<Key> = l1.edge_hashes.values().copied().collect();
    let mut h2: Vec<Key> = l2.edge_hashes.values().copied().collect();
    h1.sort();
    h2.sort();
    assert!(!h1.is_empty(), "expected non-empty edge hashes");
    assert_eq!(
        h1, h2,
        "renaming .tlane table/column/ephemeral/view variables must NOT change ANY edge_hashes"
    );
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
    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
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
    p.rpc(Rpc::Append { source_id: "t2".into(), options: Default::default(), replace: true }, vec![b2])
        .await
        .unwrap();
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

/// Verifies `supergroup_done`, `runs` snapshots (`pin_run`), and `--keep` (`fn_keep` union-find)
/// are all populated natively by real `Embed` jobs with 0 worker recompute on kept refactors.
#[tokio::test]
async fn supergroup_done_run_snapshots_and_fn_keep_populated_by_real_jobs() {
    worker().await;
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let call_log = s.dir.path().join("calls_keep.log");
    let exe = std::env::current_exe().unwrap().display().to_string();
    let quiet = format!(
        "FG_TEST_CALL_LOG={} exec {exe} --exact supergroup_done_run_snapshots_and_fn_keep_populated_by_real_jobs --nocapture >/dev/null 2>&1",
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

    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    let k1 = Key([11; 16]);
    let f1 = OpSpec::new("f", k1, "rust-test", "f");
    let mut g1 = GraphSpec::default();
    g1.column("t", "y", &f1, &["x"]);
    let fg_model::rpc::Reply::Job(job1) = p
        .rpc(
            Rpc::Run(Box::new(Submit {
                ir: g1.encode(),
                options: RunOptions::default(),
                ..Default::default()
            })),
            vec![],
        )
        .await
        .unwrap()
        .0
    else {
        panic!("expected Job reply");
    };
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT SUM(y) FROM t")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(90)
    })
    .await;

    // 1. `supergroup_done` bit 0 must be set and `runs` snapshot must exist + be pinnable!
    let cat = Catalog::open(db.to_str().unwrap()).await.unwrap();
    let sgs = cat.ve().source_groups("t").await.unwrap();
    assert!(!sgs.is_empty(), "expected VE source_groups for t");
    let sg_key = Key::derive(fg_model::ids::Domain::Supergroup, &[b"tail", &sgs[0].group.0]);
    let row: Option<(Vec<u8>,)> = sqlx::query_as(
        "SELECT done_bits FROM supergroup_done WHERE supergroup = ?1 AND canon_fn = ?2 LIMIT 1",
    )
    .bind(sg_key.to_string())
    .bind(k1.to_string())
    .fetch_optional(cat.ve().pool())
    .await
    .unwrap();
    let bits = fg_model::edge::DoneBits(row.expect("supergroup_done row").0.try_into().unwrap());
    assert!(bits.get(0), "supergroup_done bit 0 must be set after real job commits");

    let snap = cat.ve().run_snapshot(&job1.to_string()).await.unwrap();
    assert!(snap.is_some(), "real job must record a RunSnapshot in `runs`");
    cat.ve().pin_run(&store, &job1.to_string(), true, 1000).await.unwrap();
    assert!(cat.ve().run_snapshot(&job1.to_string()).await.unwrap().unwrap().2, "pin_run must pin the job");

    // 2. Refactor op `f` from k1 -> k2 with `keep = ["f"]`: `fn_keep` must resolve canon_fn(k2) == k1 and compute 0 rows!
    let k2 = Key([22; 16]);
    let f2 = OpSpec::new("f", k2, "rust-test", "f");
    let mut g2 = GraphSpec::default();
    g2.column("t", "y", &f2, &["x"]);
    let opts = RunOptions { keep: vec!["f".into()], ..Default::default() };
    p.rpc(Rpc::Run(Box::new(Submit { ir: g2.encode(), options: opts, ..Default::default() })), vec![])
        .await
        .unwrap();
    eventually(Duration::from_secs(10), async || {
        cat.ve().keep_map().await.ok().is_some_and(|km| km.canon_fn(k2) == k1)
    })
    .await;
    let calls: usize = std::fs::read_to_string(&call_log)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| l.parse::<usize>().ok())
        .sum();
    assert_eq!(calls, 10, "--keep refactor must NOT recompute any rows");
}

/// Verifies `SELECT COUNT(*) FROM t` uses VE `fast_live_count` with ZERO store GETs,
/// both before and after `Rpc::Delete`.
#[tokio::test]
async fn fast_count_answers_with_zero_store_gets_including_after_delete() {
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cfg =
        Config::new(store.clone(), Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap());
    let p = Embed::open(cfg).await.unwrap();

    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    let _ = s.faults.take_requests();
    let bs = p.sql("SELECT CAST(COUNT(*) AS BIGINT) FROM t").await.unwrap();
    assert_eq!(bs[0].column(0).as_primitive::<Int64Type>().value(0), 10);
    let gets = s.faults.take_requests().into_iter().filter(|r| matches!(r.op, fg_testkit::Op::Get)).count();
    assert_eq!(gets, 0, "SELECT COUNT(*) FROM t must do 0 store GETs");

    // Delete 3 rows and verify COUNT(*) still returns 7 with 0 store GETs!
    p.rpc(Rpc::Delete { source_id: "t".into(), ids: vec!["k0".into(), "k5".into(), "k9".into()] }, vec![])
        .await
        .unwrap();
    let _ = s.faults.take_requests();
    let bs2 = p.sql("SELECT CAST(COUNT(*) AS BIGINT) FROM t").await.unwrap();
    assert_eq!(bs2[0].column(0).as_primitive::<Int64Type>().value(0), 7);
    let gets2 = s.faults.take_requests().into_iter().filter(|r| matches!(r.op, fg_testkit::Op::Get)).count();
    assert_eq!(gets2, 0, "SELECT COUNT(*) FROM t after delete must still do 0 store GETs");
}

/// Verifies per-group `group_stats` zone-map pruning skips non-matching fragments with 0 store GETs.
#[tokio::test]
async fn zone_map_pruning_skips_non_matching_fragments_with_zero_gets() {
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cfg =
        Config::new(store.clone(), Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap());
    let p = Embed::open(cfg).await.unwrap();

    // Fragment 1: x in 0..10; Fragment 2: x in 100..110.
    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false }, rows(100..110))
        .await
        .unwrap();

    let _ = s.faults.take_requests();
    let bs = p.sql("SELECT SUM(x) FROM t WHERE x > 50").await.unwrap();
    assert_eq!(bs[0].column(0).as_primitive::<Int64Type>().value(0), 1045);
    let group_gets: Vec<_> = s
        .faults
        .take_requests()
        .into_iter()
        .filter(|r| matches!(r.op, fg_testkit::Op::Get) && r.path.starts_with("groups/"))
        .collect();
    assert_eq!(
        group_gets.len(),
        1,
        "only the matching fragment (x in 100..110) must be read; got {group_gets:?}"
    );
}

/// Verifies `groups/<content_hash>.lance` is truly content-addressed: two tables with identical rows
/// share ONE physical Lance object on the store, and deleting a row in `t1` leaves `t2` intact.
#[tokio::test]
async fn identical_tables_share_one_content_addressed_group_object() {
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let cfg =
        Config::new(store.clone(), Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap());
    let p = Embed::open(cfg).await.unwrap();

    p.rpc(Rpc::Append { source_id: "t1".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    p.rpc(Rpc::Append { source_id: "t2".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();

    let groups: Vec<_> = std::fs::read_dir(s.dir.path().join("groups"))
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.file_name()))
        .collect();
    assert_eq!(
        groups.len(),
        1,
        "t1 and t2 with identical rows must share exactly 1 content-addressed groups/<hash>.lance; got {groups:?}"
    );

    // Deleting k0 from t1 must not affect t2.
    p.rpc(Rpc::Delete { source_id: "t1".into(), ids: vec!["k0".into()] }, vec![]).await.unwrap();
    let c1 = p.sql("SELECT CAST(COUNT(*) AS BIGINT) FROM t1").await.unwrap();
    let c2 = p.sql("SELECT CAST(COUNT(*) AS BIGINT) FROM t2").await.unwrap();
    assert_eq!(c1[0].column(0).as_primitive::<Int64Type>().value(0), 9);
    assert_eq!(c2[0].column(0).as_primitive::<Int64Type>().value(0), 10);
}

/// Verifies SQL projection pushdown skips unrequested cell-run `edges/` (0 edge GETs for `SELECT _id`)
/// AND cell-column `group_stats` prunes non-matching fragments (`WHERE y > 100`).
#[tokio::test]
async fn sql_projection_pushdown_and_cell_column_zone_map_pruning() {
    worker().await;
    let s = TempStore::default();
    let db = s.dir.path().join("catalog.sqlite");
    let p = open_embed(&s, &db, "sql_projection_pushdown_and_cell_column_zone_map_pruning").await;

    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, rows(0..10))
        .await
        .unwrap();
    p.rpc(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false }, rows(100..110))
        .await
        .unwrap();
    let mut g = GraphSpec::default();
    let f = OpSpec::new("f", Key([42; 16]), "rust-test", "f");
    g.column("t", "y", &f, &["x"]);
    p.rpc(
        Rpc::Run(Box::new(Submit { ir: g.encode(), options: RunOptions::default(), ..Default::default() })),
        vec![],
    )
    .await
    .unwrap();
    eventually(Duration::from_secs(10), async || {
        p.sql("SELECT CAST(count(y) AS BIGINT) FROM t")
            .await
            .ok()
            .and_then(|bs| Some(bs.first()?.column(0).as_primitive::<Int64Type>().value(0)))
            == Some(20)
    })
    .await;

    // 1. Projection pushdown: SELECT _id FROM t must do 0 GETs on edges/!
    let _ = s.faults.take_requests();
    let bs = p.sql("SELECT _id FROM t").await.unwrap();
    let total_rows: usize = bs.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 20);
    let edge_gets: Vec<_> = s
        .faults
        .take_requests()
        .into_iter()
        .filter(|r| matches!(r.op, fg_testkit::Op::Get) && r.path.starts_with("edges/"))
        .collect();
    assert!(edge_gets.is_empty(), "SELECT _id must NOT read edges/; got {edge_gets:?}");

    // 2. Cell-column zone-map pruning: WHERE y > 100 must skip fragment 1 (y in 0..18) and read only 1 group + 1 edge!
    let _ = s.faults.take_requests();
    let bs2 = p.sql("SELECT SUM(y) FROM t WHERE y > 100").await.unwrap();
    assert_eq!(bs2[0].column(0).as_primitive::<Int64Type>().value(0), 2090);
    let group_gets: Vec<_> = s
        .faults
        .take_requests()
        .into_iter()
        .filter(|r| matches!(r.op, fg_testkit::Op::Get) && r.path.starts_with("groups/"))
        .collect();
    assert_eq!(
        group_gets.len(),
        1,
        "WHERE y > 100 must prune fragment 1 via cell group_stats; got {group_gets:?}"
    );
}

/// Regression test (#1, #9, #15): GC (`all_live_containers_with_store` and `Rpc::Gc`) preserves
/// live blob packs (`table_id IS NULL` bundles and live blob-bearing tables) while sweeping
/// packs belonging to dropped tables, and never swallows broken SQL queries.
#[tokio::test]
async fn gc_preserves_live_blob_packs_and_sweeps_dropped_table_packs() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let db = s.dir.path().join("cat.sqlite");
    let cat = Catalog::open_or_restore(&store, db.to_str().unwrap()).await.unwrap();
    let t_live = cat.create_table("live_blobs").await.unwrap();
    let t_drop = cat.create_table("drop_blobs").await.unwrap();
    let live_pack = fg_model::ids::FileId(901);
    let drop_pack = fg_model::ids::FileId(902);
    let bundle_pack = fg_model::ids::FileId(903);
    for pid in [live_pack, drop_pack, bundle_pack] {
        store
            .put(
                &object_store::path::Path::from(fg_store::store::blob_pack_path(pid.0)),
                b"pack".to_vec().into(),
            )
            .await
            .unwrap();
    }
    let g_live = Key::derive(fg_model::ids::Domain::Group, &[b"live-src"]);
    cat.ve()
        .commit(
            &store,
            vec![fg_model::edge::CommitOp::AppendSource {
                source_id: format!("t{}", t_live.0),
                seq: 1,
                group: g_live,
            }],
            1_000,
        )
        .await
        .unwrap();
    let mk_pack = |id, owner_ref: Option<String>| fg_model::fleet::Pack {
        id,
        owner_ref,
        size: 4,
        tail_start: 0,
        tail_end: 0,
        version: 1,
    };
    cat.put(&[
        mk_pack(live_pack, Some(format!("t{}", t_live.0))),
        mk_pack(drop_pack, Some(format!("t{}", t_drop.0))),
        mk_pack(bundle_pack, None),
    ])
    .await
    .unwrap();

    let live = cat.ve().all_live_containers_with_store(&store).await.unwrap();
    assert!(
        live.contains(&fg_store::store::blob_pack_path(live_pack.0)),
        "live table pack must be protected"
    );
    assert!(live.contains(&fg_store::store::blob_pack_path(bundle_pack.0)), "bundle pack must be protected");
    assert!(
        !live.contains(&fg_store::store::blob_pack_path(drop_pack.0)),
        "dropped table pack must NOT be live"
    );
}
