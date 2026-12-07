use crate::ve_engine::VeEngine;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use fg_lane::tvar::parse_tvar;
use fg_model::ids::{Domain, Key};
use fg_store::objstore::Store;
use fg_store::ve_commit::VeCatalog;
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

fn double_x(b: &RecordBatch) -> fg_model::Result<RecordBatch> {
    let xs = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let ys: Vec<i64> = xs.iter().map(|v| v.unwrap() * 2).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("y", DataType::Int64, false)]));
    Ok(RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ys))])?)
}

#[tokio::test]
async fn end_to_end_value_edge_append_upsert_keep_sql_recovery_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();
    let eng = VeEngine::new(store.clone(), cat);

    // 1. Parse .tvar with from_store("cases") vs read-only from_jsonl(...)
    let tvar = parse_tvar("cases = from_store(\"cases\")\nro = from_jsonl(\"./ro.jsonl\")\n", Path::new("."))
        .unwrap();
    let b1 = make_cases(&[("cat", 10), ("dog", 20), ("fox", 30)]);
    assert!(eng.append_from_tvar(&tvar, "ro", &b1, 100).await.is_err());
    assert!(eng.append_from_tvar(&tvar, "derived", &b1, 100).await.is_err());
    let (g1, _) = eng.append_from_tvar(&tvar, "cases", &b1, 100).await.unwrap();

    // 2. Initial 1->1 run computes 3 rows; rerun skips in O(1) (0 rows computed)!
    let fn_v1 = Key::derive(Domain::Op, &[b"double_v1"]);
    let (e1, n1) = eng.run_1to1("cases", fn_v1, 200, double_x).await.unwrap();
    assert_eq!(n1, 3);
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
    let cat_recovered = VeCatalog::open_memory().await.unwrap();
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
    let cat = VeCatalog::open_memory().await.unwrap();
    let eng = VeEngine::new(store, cat);

    let tvar = parse_tvar("a = from_store(\"a\")\nb = from_store(\"b\")\n", Path::new(".")).unwrap();
    eng.append_from_tvar(&tvar, "a", &make_cases(&[("cat", 1), ("dog", 2), ("fox", 3)]), 100).await.unwrap();
    eng.append_from_tvar(&tvar, "b", &make_cases(&[("cat", 1), ("dog", 2)]), 110).await.unwrap();

    let upper_fn = Key::derive(Domain::Op, &[b"upper"]);
    let (_, comp_a) =
        eng.run_1to1_global_dedup("a", 0, "up", upper_fn, 120, str::to_uppercase).await.unwrap();
    assert_eq!(comp_a, 3);
    // Independent source `b` has ["cat", "dog"] -> 0 rows computed via global index!
    let (edge_b, comp_b) =
        eng.run_1to1_global_dedup("b", 0, "up", upper_fn, 130, str::to_uppercase).await.unwrap();
    assert_eq!(comp_b, 0);

    // Delete 1 of 2 rows in `b` (50% > 10% threshold) -> Phase 2 compaction folds `b` + `edge_b`!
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
    let up = res[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(up.value(0), "DOG");
}

#[tokio::test]
async fn python_op_end_to_end_and_code_change_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let py_file = dir.path().join("ops.py");
    std::fs::write(&py_file, "def shout(s: str) -> str:\n    return s.upper()\n").unwrap();

    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();
    let eng = VeEngine::new(store, cat);

    let tvar = parse_tvar("cases = from_store(\"cases\")\n", dir.path()).unwrap();
    eng.append_from_tvar(&tvar, "cases", &make_cases(&[("cat", 1), ("dog", 2)]), 100).await.unwrap();

    // Run 1: executes real python3 op -> 2 rows computed
    let (e1, n1) = eng.run_1to1_python("cases", &py_file, "shout", 0, "loud", 200).await.unwrap();
    assert_eq!(n1, 2);
    // Run 2: same python code -> O(1) supergroup_done skip (0 rows computed!)
    let (_, n2) = eng.run_1to1_python("cases", &py_file, "shout", 0, "loud", 250).await.unwrap();
    assert_eq!(n2, 0);

    // Edit python code -> fn_hash changes -> recomputes with new edge hash!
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
