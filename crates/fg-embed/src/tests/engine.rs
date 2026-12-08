use crate::engine::Engine;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use fg_lane::tvar::parse_tvar;
use fg_model::edge::{CacheMode, CommitOp, EdgeFailureBitmap, FnIndexMode, GcBudget, IndexValue};
use fg_model::ids::{Domain, Key};
use fg_store::commit::StoreCatalog;
use fg_store::index::{LsmRun, probe_id_lsm, write_lsm_run};
use fg_store::objstore::Store;
use fg_store::store::{encode_batch, read_edge};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

fn make_cases(rows: &[(&str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

fn make_id_cases(rows: &[(&str, &str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

fn double_x(b: &RecordBatch) -> fg_model::Result<RecordBatch> {
    let col = b.schema().index_of("x").unwrap_or(1);
    let xs = b.column(col).as_any().downcast_ref::<Int64Array>().unwrap();
    let ys: Vec<i64> = xs.iter().map(|v| v.unwrap() * 2).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, false)]));
    Ok(RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ys))])?)
}

#[tokio::test]
async fn end_to_end_value_edge_append_upsert_keep_sql_recovery_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store.clone(), cat);

    // 1. Parse .tvar with from_store("cases") vs read-only from_jsonl(...)
    let tvar = parse_tvar("cases = from_store(\"cases\")\nro = from_jsonl(\"./ro.jsonl\")\n", Path::new("."))
        .unwrap();
    let b1 = make_cases(&[("cat", 10), ("dog", 20), ("fox", 30)]);
    assert!(eng.append_from_tvar(&tvar, "ro", &b1, 100).await.is_err());
    assert!(eng.append_from_tvar(&tvar, "derived", &b1, 100).await.is_err());
    let (g1, _) = eng.append_from_tvar(&tvar, "cases", &b1, 100).await.unwrap();

    // 2. Initial 1->1 run computes 3 rows (packed into .epack < 256 KiB); rerun skips in O(1)!
    let fn_v1 = Key::derive(Domain::Op, &[b"double_v1"]);
    let (e1, n1) = eng.run_1to1("cases", fn_v1, 200, double_x).await.unwrap();
    assert_eq!(n1, 3);
    assert!(eng.catalog.all_live_containers().await.unwrap().iter().any(|c| c.ends_with(".epack")));
    let (_, n2) = eng.run_1to1("cases", fn_v1, 250, double_x).await.unwrap();
    assert_eq!(n2, 0);

    // 3. Refactor double_v1 -> double_v2 with --keep: O(1) hit via canon_fn (0 rows computed)!
    let fn_v2 = Key::derive(Domain::Op, &[b"double_v2"]);
    eng.keep_fn(fn_v2, fn_v1, 300).await.unwrap();
    let (e2, n3) = eng.run_1to1("cases", fn_v2, 350, double_x).await.unwrap();
    assert_eq!(e2, e1);
    assert_eq!(n3, 0);

    // 4. Upsert row 2 ("fox" -> "wolf", 99): G1 gets deletion bitmap {2}, G_delta has 1 row!
    let b_delta = make_cases(&[("wolf", 99)]);
    eng.upsert_source("cases", vec![(1, vec![2])], Some(&b_delta), 400).await.unwrap();
    let (e3, n4) = eng.run_1to1("cases", fn_v2, 450, double_x).await.unwrap();
    assert_eq!(e3, e1);
    assert_eq!(n4, 1); // G1 skipped in O(1), ONLY G_delta (1 row) computed!

    // 5. SQL query sees live rows only ("cat":20, "dog":40, "wolf":198 — "fox" hidden!)
    let full_schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
    ]));
    let res = eng
        .query_source_sql(
            "cases",
            "cases",
            full_schema,
            vec!["text".into(), "x".into()],
            BTreeMap::from([("y".into(), e3)]),
            "SELECT text, y FROM cases ORDER BY y",
        )
        .await
        .unwrap();
    let total_rows: usize = res.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 3);
    let ys = res[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ys.value(0), ys.value(1), ys.value(2)), (20, 40, 198));

    // 6. Crash recovery into a brand-new SQLite catalog replays `_commits/`!
    let cat_recovered = StoreCatalog::open_memory().await.unwrap();
    let epoch = cat_recovered.takeover_and_replay(&store, "host-new", 500).await.unwrap();
    assert_eq!(epoch, 1);
    assert_eq!(cat_recovered.source_groups("cases").await.unwrap().len(), 2);

    // 7. 2-phase fenced GC dry-run respects live set
    let g1_path = fg_model::edge::group_path(g1);
    let rep = eng
        .gc(
            &[(g1_path.clone(), 0), ("groups/dead.lance".into(), 0)],
            &BTreeSet::from([g1_path]),
            2000,
            500,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(rep.tombstoned, vec!["groups/dead.lance"]);
}

#[tokio::test]
async fn cross_source_global_dedup_and_size_tiered_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store, cat);

    let tvar = parse_tvar("a = from_store(\"a\")\nb = from_store(\"b\")\n", Path::new(".")).unwrap();
    eng.append_from_tvar(&tvar, "a", &make_cases(&[("cat", 1), ("dog", 2), ("fox", 3)]), 100).await.unwrap();
    eng.append_from_tvar(&tvar, "b", &make_cases(&[("cat", 1), ("dog", 2)]), 110).await.unwrap();

    let upper_fn = Key::derive(Domain::Op, &[b"upper"]);
    let (_, comp_a) =
        eng.run_1to1_global_dedup("a", 0, "up", upper_fn, 120, str::to_uppercase).await.unwrap();
    assert_eq!(comp_a, 3);
    let (edge_b, comp_b) =
        eng.run_1to1_global_dedup("b", 0, "up", upper_fn, 130, str::to_uppercase).await.unwrap();
    assert_eq!(comp_b, 0);

    eng.upsert_source("b", vec![(1, vec![0])], None, 140).await.unwrap();
    let compacted = eng.compact_source("b", &[edge_b], 150).await.unwrap();
    assert_eq!(compacted.len(), 1);

    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("up", DataType::Utf8, false),
    ]));
    let res = eng
        .query_source_sql(
            "b",
            "b",
            schema,
            vec!["text".into()],
            BTreeMap::from([("up".into(), edge_b)]),
            "SELECT text, up FROM b",
        )
        .await
        .unwrap();
    assert_eq!(res[0].num_rows(), 1);
    assert_eq!(res[0].column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "DOG");
}

#[tokio::test]
async fn python_op_end_to_end_and_code_change_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let py_file = dir.path().join("ops.py");
    std::fs::write(&py_file, "def shout(s: str) -> str:\n    return s.upper()\n").unwrap();

    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store, cat);

    let tvar = parse_tvar("cases = from_store(\"cases\")\n", dir.path()).unwrap();
    eng.append_from_tvar(&tvar, "cases", &make_cases(&[("cat", 1), ("dog", 2)]), 100).await.unwrap();

    let (e1, n1) = eng.run_1to1_python("cases", &py_file, "shout", 0, "loud", 200).await.unwrap();
    assert_eq!(n1, 2);
    let (_, n2) = eng.run_1to1_python("cases", &py_file, "shout", 0, "loud", 250).await.unwrap();
    assert_eq!(n2, 0);

    std::fs::write(&py_file, "def shout(s: str) -> str:\n    return s.upper() + '!'\n").unwrap();
    let (e2, n3) = eng.run_1to1_python("cases", &py_file, "shout", 0, "loud", 300).await.unwrap();
    assert_ne!(e1, e2);
    assert_eq!(n3, 2);

    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("loud", DataType::Utf8, false),
    ]));
    let res = eng
        .query_source_sql(
            "cases",
            "cases",
            schema,
            vec!["text".into()],
            BTreeMap::from([("loud".into(), e2)]),
            "SELECT loud FROM cases ORDER BY loud",
        )
        .await
        .unwrap();
    let loud = res[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!((loud.value(0), loud.value(1)), ("CAT!", "DOG!"));
}

#[tokio::test]
async fn hysteresis_latch_value_index_fallback_and_id_lsm_upsert_delete() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store, cat);

    let tvar = parse_tvar("a = from_store(\"a\")\nb = from_store(\"b\")\n", Path::new(".")).unwrap();
    let slow_fn = Key::derive(Domain::Op, &[b"slow_op"]);

    // 1. Auto-index hysteresis requires 2 consecutive steady-state batches to latch ValueIndexed
    let (m1, s1) = eng.update_fn_index_mode(slow_fn, 1_000, 100, None, 10).await.unwrap();
    assert_eq!((m1, s1), (FnIndexMode::GroupOnly, 1));
    assert_eq!(eng.catalog.fn_index_mode(slow_fn).await.unwrap(), None);
    let (m2, s2) = eng.update_fn_index_mode(slow_fn, 1_000, 100, None, 20).await.unwrap();
    assert_eq!((m2, s2), (FnIndexMode::ValueIndexed, 0));
    assert_eq!(eng.catalog.fn_index_mode(slow_fn).await.unwrap(), Some(FnIndexMode::ValueIndexed));

    // Explicit CacheMode::Group / CacheMode::Value overrides flip immediately
    let ov_fn = Key::derive(Domain::Op, &[b"ov_op"]);
    let (mv, sv) = eng.update_fn_index_mode(ov_fn, 1, 1, Some(CacheMode::Value), 22).await.unwrap();
    assert_eq!((mv, sv), (FnIndexMode::ValueIndexed, 0));
    let (mg, sg) = eng.update_fn_index_mode(ov_fn, 99_999, 100, Some(CacheMode::Group), 24).await.unwrap();
    assert_eq!((mg, sg), (FnIndexMode::GroupOnly, 0));

    // 2. Run on `a` populates EdgeRef LSM; run on `b` (misses done_bits) reuses hits via resolve_edge_ref!
    eng.append_from_tvar(&tvar, "a", &make_cases(&[("cat", 10), ("dog", 20)]), 30).await.unwrap();
    let (_, n_a) = eng.run_1to1("a", slow_fn, 40, double_x).await.unwrap();
    assert_eq!(n_a, 2);

    eng.append_from_tvar(&tvar, "b", &make_cases(&[("cat", 10), ("owl", 30)]), 50).await.unwrap();
    let (e_b, n_b) = eng.run_1to1("b", slow_fn, 60, double_x).await.unwrap();
    assert_eq!(n_b, 1); // "cat" hit via probe_lsm_batch + resolve_edge_ref; only "owl" computed!

    let sc = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("y", DataType::Int64, false),
    ]));
    let out = eng
        .query_source_sql(
            "b",
            "b",
            sc,
            vec!["text".into()],
            BTreeMap::from([("y".into(), e_b)]),
            "SELECT text, y FROM b ORDER BY y",
        )
        .await
        .unwrap();
    let ys = out[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ys.value(0), ys.value(1)), (20, 60));

    // 3. _id LSM write on append + auto-delete on upsert_source + delete_source by _id
    let tvar_id = parse_tvar("items = from_store(\"items\")\n", Path::new(".")).unwrap();
    eng.append_from_tvar(&tvar_id, "items", &make_id_cases(&[("id1", "cat", 1), ("id2", "dog", 2)]), 70)
        .await
        .unwrap();
    let hits =
        probe_id_lsm(&eng.store, &eng.catalog, "items", &BTreeMap::new(), &["id1", "id2"]).await.unwrap();
    assert_eq!(hits.get("id1"), Some(&(1, 0)));
    assert_eq!(hits.get("id2"), Some(&(1, 1)));

    // Upsert id2 without explicit deletion offsets -> _id LSM finds (1, 1) automatically!
    eng.upsert_source("items", vec![], Some(&make_id_cases(&[("id2", "wolf", 20)])), 80).await.unwrap();
    let del_count = eng.delete_source("items", &["id1"], 90).await.unwrap();
    assert_eq!(del_count, 1);

    let id_sc = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]));
    let res = eng
        .query_source_sql(
            "items",
            "items",
            id_sc,
            vec!["_id".into(), "text".into(), "x".into()],
            BTreeMap::new(),
            "SELECT _id, text, x FROM items",
        )
        .await
        .unwrap();
    assert_eq!(res[0].num_rows(), 1);
    assert_eq!(res[0].column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "wolf");
}

#[tokio::test]
async fn compute_shapes_1ton_nto1_ntom_by_and_partial_failure_folding() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store, cat);

    let tvar = parse_tvar("docs = from_store(\"docs\")\n", Path::new(".")).unwrap();
    eng.append_from_tvar(&tvar, "docs", &make_cases(&[("a", 10), ("b", 20)]), 10).await.unwrap();
    // Mark parent row 0 deleted before 1->N expansion -> child deletions propagate via ChildEndOffsets!
    eng.upsert_source("docs", vec![(1, vec![0])], None, 15).await.unwrap();

    // 1. 1->N
    let split_fn = Key::derive(Domain::Op, &[b"split"]);
    let (_, n_children, offs) = eng
        .run_1ton("docs", "chunks", split_fn, 20, |b| {
            let mut vals = Vec::new();
            let mut counts = Vec::new();
            let xs = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..xs.len() {
                vals.push(xs.value(i));
                vals.push(xs.value(i) + 1);
                counts.push(2u32);
            }
            let sc = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
            Ok((RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vals))])?, counts))
        })
        .await
        .unwrap();
    assert_eq!(n_children, 4);
    assert_eq!(offs[&1].total_children(), 4);
    let chunk_groups = eng.catalog.source_groups("chunks").await.unwrap();
    assert_eq!(chunk_groups[0].del_bitmap.count(), 2); // children [0, 1] of deleted parent 0 masked!

    // 2. N->1 reduction with chain-of-links checkpointing
    let tvar_num = parse_tvar("nums = from_store(\"nums\")\n", Path::new(".")).unwrap();
    eng.append_from_tvar(&tvar_num, "nums", &make_cases(&[("k1", 5), ("k2", 15)]), 30).await.unwrap();
    let sum_fn = Key::derive(Domain::Op, &[b"sum_all"]);
    let reduce = |prev: Option<&RecordBatch>, batch: &RecordBatch| {
        let base = prev.map_or(0i64, |p| p.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0));
        let xs = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let sum: i64 = base + xs.iter().map(|v| v.unwrap()).sum::<i64>();
        let sc = Arc::new(Schema::new(vec![Field::new("total", DataType::Int64, false)]));
        Ok(RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![sum]))])?)
    };
    let (_, st1, comp1) = eng.run_nto1("nums", sum_fn, 40, reduce).await.unwrap();
    assert_eq!(comp1, 1);
    assert_eq!(st1.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 20);
    // Append second group -> resumes from group 1 checkpoint (computes only 1 group!)
    eng.append_from_tvar(&tvar_num, "nums", &make_cases(&[("k1", 30)]), 50).await.unwrap();
    let (_, st2, comp2) = eng.run_nto1("nums", sum_fn, 60, reduce).await.unwrap();
    assert_eq!(comp2, 1);
    assert_eq!(st2.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 50);

    // 3. N->M partitioned by `text`
    let by_fn = Key::derive(Domain::Op, &[b"by_key"]);
    let xform = |_k: &str, b: &RecordBatch| {
        let xs = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let sum: i64 = xs.iter().map(|v| v.unwrap()).sum();
        let sc = Arc::new(Schema::new(vec![Field::new("s", DataType::Int64, false)]));
        Ok(RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![sum]))])?)
    };
    let (_, out1, p1) = eng.run_ntom_by("nums", "text", by_fn, 70, xform).await.unwrap();
    assert_eq!(p1, 2); // k1 and k2
    assert_eq!(out1["k1"].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 35);
    // Append only to k2 -> k1 hits cache, only k2 recomputes!
    eng.append_from_tvar(&tvar_num, "nums", &make_cases(&[("k2", 10)]), 80).await.unwrap();
    let (_, out2, p2) = eng.run_ntom_by("nums", "text", by_fn, 90, xform).await.unwrap();
    assert_eq!(p2, 1);
    assert_eq!(out2["k2"].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 25);

    // 4. EdgeFailureBitmap 8-run partial-failure folding before setting done_bits[i] = 1
    let flaky_fn = Key::derive(Domain::Op, &[b"flaky"]);
    for attempt in 1..=8 {
        let r = eng
            .run_1to1_partial("nums", flaky_fn, 100 + attempt, |b| {
                let mut bm = EdgeFailureBitmap::new(b.num_rows());
                bm.set_failed(0);
                Ok((double_x(b)?, bm))
            })
            .await
            .unwrap();
        assert!(r.failed_rows > 0);
        assert_eq!(r.folded, attempt == 8);
    }
    // 9th run succeeds with 0 failures -> sets done_bits[i] = 1; 10th run skips in O(1)!
    let ok_res = eng
        .run_1to1_partial("nums", flaky_fn, 200, |b| Ok((double_x(b)?, EdgeFailureBitmap::new(b.num_rows()))))
        .await
        .unwrap();
    assert_eq!(ok_res.failed_rows, 0);
    let skip_res = eng
        .run_1to1_partial("nums", flaky_fn, 210, |b| Ok((double_x(b)?, EdgeFailureBitmap::new(b.num_rows()))))
        .await
        .unwrap();
    assert_eq!(skip_res.computed_rows, 0);
}

#[tokio::test]
async fn gc_live_global_pin_run_and_query_sql_at_version() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store, cat);

    let tvar = parse_tvar("cases = from_store(\"cases\")\n", Path::new(".")).unwrap();
    eng.append_from_tvar(&tvar, "cases", &make_cases(&[("cat", 10), ("dog", 20)]), 100).await.unwrap();
    let fn_v1 = Key::derive(Domain::Op, &[b"dbl_ver"]);
    let (e1, _) = eng.run_1to1("cases", fn_v1, 110, double_x).await.unwrap();

    // Record & pin run-1 snapshot before mutating `cases`
    eng.snapshot_run(
        "run-1",
        "demo",
        "cases",
        "cases",
        &["text".into(), "x".into()],
        &BTreeMap::from([("y".into(), e1)]),
        false,
        120,
    )
    .await
    .unwrap();
    eng.pin_run("run-1", true, 125).await.unwrap();
    assert!(eng.catalog.run_snapshot("run-1").await.unwrap().unwrap().2);

    // Mutate `cases` by appending a new group
    eng.append_from_tvar(&tvar, "cases", &make_cases(&[("fox", 30)]), 130).await.unwrap();
    eng.run_1to1("cases", fn_v1, 140, double_x).await.unwrap();

    // Historical query FOR VERSION AS OF 'run-1' sees only the original 2 rows!
    let hist = eng.query_sql_at_version("run-1", "SELECT text, y FROM cases ORDER BY y").await.unwrap();
    assert_eq!(hist.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let ys = hist[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ys.value(0), ys.value(1)), (20, 40));

    // Plant an unreferenced dead group file and run gc_live_global (dry-run then Phase 1a + 1b)
    let dead = dir.path().join("groups/dead_orphan.lance");
    std::fs::write(&dead, b"dead").unwrap();
    let far_future = i64::MAX / 4;
    let dry = eng.gc_live_global(far_future, 0, None, GcBudget::default(), true).await.unwrap();
    assert!(dry.tombstoned.contains(&"groups/dead_orphan.lance".to_owned()));
    assert!(dead.exists());

    // Phase 1a tombstones dead file; Phase 1b deletes it once leases finish
    let p1 =
        eng.gc_live_global(far_future, 0, Some(far_future - 1), GcBudget::default(), false).await.unwrap();
    assert!(p1.tombstoned.contains(&"groups/dead_orphan.lance".to_owned()));
    let p2 = eng.gc_live_global(far_future + 10, 0, None, GcBudget::default(), false).await.unwrap();
    assert!(p2.deleted.contains(&"groups/dead_orphan.lance".to_owned()));
    assert!(!dead.exists());
}

#[tokio::test]
async fn audit_fixes_epack_restart_fences_inline_pin_project_offsets_partial_fold_stats_and_lsm() {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file://{}", dir.path().display());
    let eng = Engine::open(&uri).await.unwrap();
    let tvar = parse_tvar("t = from_store(\"t\")\nu = from_store(\"u\")\n", Path::new(".")).unwrap();
    let (g1, _) =
        eng.append_from_tvar(&tvar, "t", &make_cases(&[("cat", 10), ("dog", 20)]), 10).await.unwrap();

    // 1. Multi-column base stats cover ALL columns ("text" AND "x"), not just col 0
    let bindings =
        eng.build_group_bindings("t", &["text".into(), "x".into()], &BTreeMap::new()).await.unwrap();
    assert_eq!(bindings[0].stats["text"].min_str.as_deref(), Some("cat"));
    assert_eq!(bindings[0].stats["x"].min_i64, Some(10));
    assert_eq!(bindings[0].stats["x"].max_i64, Some(20));

    // 2. .epack pointers survive restart via StoreCatalog::supergroup_epacks
    let fn1 = Key::derive(Domain::Op, &[b"epack_fn"]);
    let (e1, _) = eng.run_1to1("t", fn1, 20, double_x).await.unwrap();
    let eng_restarted = Engine::new(eng.store.clone(), eng.catalog.clone());
    assert!(eng_restarted.c.epacks.lock().unwrap().is_empty());
    let sc = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("y", DataType::Int64, false),
    ]));
    let rows = eng_restarted
        .query_source_sql(
            "t",
            "t",
            sc,
            vec!["text".into()],
            BTreeMap::from([("y".into(), e1)]),
            "SELECT y FROM t ORDER BY y",
        )
        .await
        .unwrap();
    let ys = rows[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ys.value(0), ys.value(1)), (20, 40));

    // 3. pin_run preserves project even on a fresh Engine with empty in-memory projects map
    eng.snapshot_run(
        "r-proj",
        "myproj",
        "t",
        "t",
        &["text".into()],
        &BTreeMap::from([("y".into(), e1)]),
        false,
        30,
    )
    .await
    .unwrap();
    eng_restarted.pin_run("r-proj", true, 35).await.unwrap();
    assert_eq!(eng_restarted.lookup_run_project("r-proj").await, "myproj");

    // 4. ChildEndOffsets persisted to disk in run_1ton & read by propagate_1ton_deletes(..., None, ...)
    let split_fn = Key::derive(Domain::Op, &[b"split_disk"]);
    let (e_1ton, _, _) = eng
        .run_1ton("t", "t_out", split_fn, 40, |b| {
            let xs = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            let vals: Vec<i64> = xs.iter().flat_map(|v| [v.unwrap(), v.unwrap() + 1]).collect();
            let sc = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
            Ok((RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vals))])?, vec![2; xs.len()]))
        })
        .await
        .unwrap();
    let del_children = eng.propagate_1ton_deletes(e_1ton, g1, None, &[0]).await.unwrap();
    assert_eq!(del_children, vec![0, 1]);

    // 5. Partial-failure retry merges prior succeeded rows instead of discarding them
    let pf_fn = Key::derive(Domain::Op, &[b"pf_merge"]);
    let make_y = |ys: &[i64]| {
        let sc = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, false)]));
        RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(ys.to_vec()))]).unwrap()
    };
    let r1 = eng
        .run_1to1_partial("t", pf_fn, 50, |_| {
            let mut bm = EdgeFailureBitmap::new(2);
            bm.set_failed(0); // row 0 fails, row 1 succeeds with 200
            Ok((make_y(&[-1, 200]), bm))
        })
        .await
        .unwrap();
    assert_eq!(r1.failed_rows, 1);
    let r2 = eng
        .run_1to1_partial("t", pf_fn, 55, |_| {
            let mut bm = EdgeFailureBitmap::new(2);
            bm.set_failed(1); // row 0 now succeeds with 100; row 1 was already succeeded in r1!
            Ok((make_y(&[100, -999]), bm))
        })
        .await
        .unwrap();
    assert_eq!(r2.failed_rows, 0);
    let merged = read_edge(&eng.store, r2.edge, g1).await.unwrap();
    let my = merged[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((my.value(0), my.value(1)), (100, 200));

    // 6. Inline IndexValue hit in Engine::probe + RootFence caching + compact_lsm
    let inl_fn = Key::derive(Domain::Op, &[b"inline_probe"]);
    eng.update_fn_index_mode(inl_fn, 1, 1, Some(CacheMode::Value), 60).await.unwrap();
    let cat_key = Key::derive(Domain::Cell, &[b"cat"]);
    let cat_val = encode_batch(&make_y(&[777])).unwrap();
    let run_ref = format!("index/{inl_fn}/l0_seed_60.lsm");
    let run = LsmRun::build(0, vec![(cat_key, IndexValue::Inline(cat_val))]);
    write_lsm_run(&eng.store, &run_ref, &run).await.unwrap();
    eng.commit_ops(vec![CommitOp::RegisterKeyMapRun { map_id: inl_fn.to_string(), level: 0, run_ref }], 61)
        .await
        .unwrap();
    eng.append_from_tvar(&tvar, "u", &make_cases(&[("cat", 10), ("owl", 30)]), 62).await.unwrap();
    let (e_inl, comp_u) = eng.run_1to1("u", inl_fn, 63, double_x).await.unwrap();
    assert_eq!(comp_u, 1); // "cat" hit via IndexValue::Inline (0-GET), only "owl" computed!
    assert!(!eng.c.fences.lock().unwrap().is_empty());
    let u_grp = eng.catalog.source_groups("u").await.unwrap()[0].group;
    let u_edge = read_edge(&eng.store, e_inl, u_grp).await.unwrap();
    let uy = u_edge[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((uy.value(0), uy.value(1)), (777, 60));

    // 7. Engine::compact_lsm compacts runs and caches returned RootFences
    let l1_fences =
        eng.compact_lsm(&inl_fn.to_string(), 1, 1024, 70, |_, _, _| Some(b"ok".to_vec())).await.unwrap();
    assert!(!l1_fences.is_empty());
    assert!(eng.c.fences.lock().unwrap().contains_key(&l1_fences[0].run_ref));
}

#[tokio::test]
async fn live_run_ve_snapshot_pin_and_version_as_of() {
    let dir = tempfile::tempdir().unwrap();
    let store_uri = dir.path().join("store").display().to_string();
    let tlane = dir.path().join("pipe.tlane");
    std::fs::write(
        &tlane,
        "let items $= [{ id: \"1\", x: 10 }, { id: \"2\", x: 3 }]\n\
         let filtered $= sql`SELECT _id, id, x FROM ${items} WHERE x > 5`\n",
    )
    .unwrap();
    let lane = dir.path().join("pipe.trun");
    std::fs::write(
        &lane,
        format!("import ./pipe.tlane\nproject(\"demo\", store = \"{store_uri}\")\nrun main(filtered)\n"),
    )
    .unwrap();

    let embed = crate::Embed::open(crate::Config::at(&store_uri).await.unwrap()).await.unwrap();
    let opts = crate::lane::LaneRunOpts { project: Some("demo".into()), ..Default::default() };
    let job = crate::lane::run_file(&embed, &lane, opts).await.unwrap();
    let st = embed.wait(&job).await.unwrap();
    if st != fg_model::record::JobState::Succeeded {
        let j = crate::lane::batches_to_json(&embed.sql("SELECT * FROM fg.jobs").await.unwrap()).unwrap();
        let e = crate::lane::batches_to_json(&embed.sql("SELECT * FROM fg.errors").await.unwrap()).unwrap();
        panic!("job failed ({st:?}): jobs={j:?} errors={e:?}");
    }

    let run_id = job.to_string();
    let ve = Engine::open(&store_uri).await.unwrap();
    ve.pin_run(&run_id, true, 1000).await.unwrap();
    assert!(ve.catalog.run_snapshot(&run_id).await.unwrap().unwrap().2);
    let rows = ve.query_sql_at_version(&run_id, "SELECT id, x FROM items ORDER BY x").await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let xs = rows[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((xs.value(0), xs.value(1)), (3, 10));

    let (_, lowered) = crate::lane::lower_file_with_project(&lane, false, &[], Some("demo")).unwrap();
    crate::lane::snapshot_live_run(&embed, dir.path(), &lowered, job).await;
    let ve2 = Engine::open(&store_uri).await.unwrap();
    let filt = ve2.query_sql_at_version(&run_id, "SELECT id, x FROM filtered").await.unwrap();
    assert_eq!(filt.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(filt[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);
    ve2.pin_run(&run_id, false, 1010).await.unwrap();
    assert!(!ve2.catalog.run_snapshot(&run_id).await.unwrap().unwrap().2);
}

fn extract_fglm_tail(raw: &[u8]) -> &[u8] {
    let start = raw.windows(4).position(|w| w == b"FGLM").expect("missing FGLM tail start");
    let end = raw.windows(4).rposition(|w| w == b"FGLM").expect("missing FGLM tail end") + 4;
    &raw[start..end]
}

#[tokio::test]
async fn embedded_lance_tails_and_heavy_blob_tiers() {
    use fg_model::edge::{
        BLOB_INLINE_MAX, BLOB_PACK_MAX, BlobDesc, blob_standalone_path, edge_path, group_path,
    };
    use fg_store::index::{decode_id_loc, decode_lsm_run, id_key};
    use fg_store::store::{StoredBlob, blob_pack_path};

    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();
    let eng = Engine::new(store, cat);

    // 1. Embedded _id tail inside groups/<hash>.lance (1 PUT)
    let tvar = parse_tvar("items = from_store(\"items\")\n", Path::new(".")).unwrap();
    let batch = make_id_cases(&[("id-a", "cat", 10), ("id-b", "dog", 20)]);
    let (g, _) = eng.append_from_tvar(&tvar, "items", &batch, 10).await.unwrap();
    let raw_g = std::fs::read(dir.path().join(group_path(g))).unwrap();
    assert!(raw_g.ends_with(b"LANC"));
    let g_run = decode_lsm_run(extract_fglm_tail(&raw_g)).unwrap();
    assert_eq!(decode_id_loc(g_run.lookup(id_key("id-a")).unwrap()).unwrap(), (1, 0));
    assert_eq!(decode_id_loc(g_run.lookup(id_key("id-b")).unwrap()).unwrap(), (1, 1));

    // 2. Embedded sorted (in_hash -> row_idx) tail inside edges/<edge>/<group>.lance (1 PUT)
    let fn_val = Key::derive(Domain::Op, &[b"tail_val_indexed"]);
    eng.update_fn_index_mode(fn_val, 1, 1, Some(CacheMode::Value), 20).await.unwrap();
    let (edge, computed) = eng.run_1to1("items", fn_val, 30, double_x).await.unwrap();
    assert_eq!(computed, 2);
    let ep = edge_path(edge, g);
    let raw_e = std::fs::read(dir.path().join(&ep)).unwrap();
    assert!(raw_e.ends_with(b"LANC"));
    let e_run = decode_lsm_run(extract_fglm_tail(&raw_e)).unwrap();
    assert_eq!(e_run.entries.len(), 2);
    let k0 = crate::engine::row_input_key(&batch, 0).unwrap();
    let k1 = crate::engine::row_input_key(&batch, 1).unwrap();
    assert_eq!(e_run.lookup(k0), Some(&IndexValue::EdgeRef { edge_file: ep.clone(), row: 0, count: 1 }));
    assert_eq!(e_run.lookup(k1), Some(&IndexValue::EdgeRef { edge_file: ep, row: 1, count: 1 }));

    // 3. BlobPackWriter + 32B BlobDesc across inline (<=64 KiB), packed (64 KiB..=4 MiB), standalone (>4 MiB)
    let small = vec![0x11u8; 1024];
    let medium = vec![0x22u8; BLOB_INLINE_MAX + 512];
    let large = vec![0x33u8; BLOB_PACK_MAX + 16];
    let stored = eng.store_heavy_blobs(&[&small, &medium, &large]).await.unwrap();
    assert_eq!(stored.len(), 3);

    match &stored[0] {
        StoredBlob::Inline(b) => assert_eq!(b.as_ref(), small.as_slice()),
        other => panic!("expected Inline, got {other:?}"),
    }
    let StoredBlob::External(d_med) = stored[1] else { panic!("expected packed External") };
    assert!(!d_med.is_standalone());
    assert_eq!(BlobDesc::from_bytes(&d_med.to_bytes()).unwrap(), d_med);
    assert!(dir.path().join(blob_pack_path(d_med.hint_pack_id)).exists());
    assert_eq!(eng.read_heavy_blob(&d_med).await.unwrap(), medium);

    let StoredBlob::External(d_big) = stored[2] else { panic!("expected standalone External") };
    assert!(d_big.is_standalone());
    assert_eq!(BlobDesc::from_bytes(&d_big.to_bytes()).unwrap(), d_big);
    assert!(dir.path().join(blob_standalone_path(d_big.blob_hash)).exists());
    assert_eq!(eng.read_heavy_blob(&d_big).await.unwrap(), large);
}
