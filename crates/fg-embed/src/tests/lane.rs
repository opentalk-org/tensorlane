use super::*;
use arrow_array::RecordBatch;

#[test]
fn split_target_spec_splits_file_and_target() {
    assert_eq!(split_target_spec("a/b.lane"), (PathBuf::from("a/b.lane"), None));
    assert_eq!(split_target_spec("a/b.lane::chunks"), (PathBuf::from("a/b.lane"), Some("chunks".into())));
    assert_eq!(
        split_target_spec("a/b.lane::chunks.emb"),
        (PathBuf::from("a/b.lane"), Some("chunks.emb".into()))
    );
    assert_eq!(split_target_spec("a/b.lane::"), (PathBuf::from("a/b.lane::"), None));
}

#[test]
fn check_file_and_check_str_on_real_lane_file() {
    let dir = tempfile::tempdir().unwrap();
    let py = dir.path().join("ops.py");
    std::fs::write(&py, "def double(x: int) -> int:\n    return x * 2\n\ndef untyped(x):\n    return x\n")
        .unwrap();
    let lane = dir.path().join("pipe.lane");
    let src = r#"
project("demo")
from python("./ops.py") import double, untyped

let items $= {
  from [10, 20]
  y $= double(items.value)
  z $= untyped(items.value)
}
"#;
    std::fs::write(&lane, src).unwrap();

    let report = check_file(&lane, false).unwrap();
    assert!(report.ops.contains_key("double"));
    assert!(report.ops.contains_key("untyped"));
    assert!(report.tables.contains_key("items"));

    let strict_err = check_file(&lane, true).unwrap_err().to_string();
    assert!(strict_err.contains("strict mode"), "expected strict mode error, got: {strict_err}");

    let str_report = check_str(src, dir.path(), false).unwrap();
    assert_eq!(str_report.ops.len(), 2);
}

#[test]
fn json_to_batch_handles_object_array_ndjson_and_primitives() {
    let b1 = json_to_batch(r#"{"_id": "a", "x": 1}"#).unwrap();
    assert_eq!(b1.num_rows(), 1);
    let b2 = json_to_batch(r#"[{"_id": "a", "x": 1}, {"_id": "b", "x": 2}]"#).unwrap();
    assert_eq!(b2.num_rows(), 2);
    let b3 = json_to_batch("{\"_id\":\"a\",\"x\":1}\n{\"_id\":\"b\",\"x\":2}\n").unwrap();
    assert_eq!(b3.num_rows(), 2);

    let prim = json_values_to_batch(&[json!("https://a"), json!("https://b")]).unwrap();
    assert_eq!(prim.num_rows(), 2);
    let rows = batches_to_json(&[prim]).unwrap();
    assert_eq!(rows[0]["value"], "https://a");
    assert_eq!(rows[1]["value"], "https://b");

    assert!(json_to_batch("   ").is_err());
}

#[tokio::test]
async fn plan_file_reports_new_nodes_against_empty_store() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    let py = dir.path().join("ops.py");
    std::fs::write(&py, "def score(x: int) -> int:\n    return x + 1\n").unwrap();
    let lane = dir.path().join("pipe.lane");
    std::fs::write(
        &lane,
        r#"
project("demo")
from python("./ops.py") import score

let items $= {
  from [1, 2]
  s $= score(items.value)
}
"#,
    )
    .unwrap();

    let embed = Embed::open(Config::at(&store_dir.display().to_string()).await.unwrap()).await.unwrap();
    let plan = plan_file(&embed, &lane, None).await.unwrap();
    assert_eq!(plan.cached, 0);
    assert_eq!(plan.stale, 0);
    assert_eq!(plan.new_nodes, 1);
    assert_eq!(plan.entries.len(), 1);
    assert_eq!(plan.entries[0].node, "items.s");
    assert_eq!(plan.entries[0].op_name.as_deref(), Some("score"));
    assert_eq!(plan.entries[0].status, PlanStatus::New);
}

#[tokio::test]
async fn trace_row_returns_row_provenance_errors_and_logs() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    let embed = Embed::open(Config::at(&store_dir.display().to_string()).await.unwrap()).await.unwrap();

    let batch: RecordBatch =
        json_to_batch(r#"[{"_id": "r1", "val": 42}, {"_id": "r2", "val": 99}]"#).unwrap();
    embed.define("items", batch).await.unwrap();

    let trace = trace_row(&embed, "items", "r1").await.unwrap();
    assert_eq!(trace["table"], "items");
    assert_eq!(trace["id"], "r1");
    assert_eq!(trace["row"]["_id"], "r1");
    assert!(trace["row"].get("_pos").is_some());
    assert!(trace["errors"].is_array());
    assert!(trace["logs"].is_array());
}

#[tokio::test]
async fn load_tvar_and_seed_tables_inline_jsonl_parquet() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");

    let jsonl_path = dir.path().join("docs.jsonl");
    std::fs::write(&jsonl_path, "{\"id\":\"d1\",\"text\":\"hello\"}\n\n{\"id\":\"d2\",\"text\":\"world\"}\n")
        .unwrap();

    let pq_path = dir.path().join("items.parquet");
    let pq_batch = json_to_batch(r#"[{"id":"p1","score":10},{"id":"p2","score":20}]"#).unwrap();
    {
        let file = std::fs::File::create(&pq_path).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, pq_batch.schema(), None).unwrap();
        writer.write(&pq_batch).unwrap();
        writer.close().unwrap();
    }

    let tvar1 = dir.path().join("base.tvar");
    let tvar2 = dir.path().join("override.tvar");
    std::fs::write(
        &tvar1,
        "docs = from_jsonl(\"./docs.jsonl\")\nitems = from_parquet(\"./items.parquet\")\ninline_t = [{ id = \"i1\", v = 1 }]\n",
    )
    .unwrap();
    std::fs::write(&tvar2, "inline_t = [{ id = \"i1\", v = 2 }, { id = \"i2\", v = 3 }]\n").unwrap();

    let merged = load_tvar_files(&[tvar1, tvar2]).unwrap();
    assert!(matches!(merged.tables.get("docs"), Some(TableSeed::Jsonl(_))));
    assert!(matches!(merged.tables.get("items"), Some(TableSeed::Parquet(_))));
    assert_eq!(load_seed_batches(&merged.tables["docs"]).unwrap()[0].num_rows(), 2);
    assert_eq!(load_seed_batches(&merged.tables["items"]).unwrap()[0].num_rows(), 2);
    assert_eq!(load_seed_batches(&merged.tables["inline_t"]).unwrap()[0].num_rows(), 2);

    let embed = Embed::open(Config::at(&store_dir.display().to_string()).await.unwrap()).await.unwrap();
    let lowered = Lowered { seeds: merged.tables, ..Default::default() };

    // Seeding twice must be idempotent (replace semantics).
    crate::lane_seed::seed_tables(&embed, &lowered, &[]).await.unwrap();
    crate::lane_seed::seed_tables(&embed, &lowered, &[]).await.unwrap();

    let docs = batches_to_json(&embed.sql("SELECT id, text FROM docs ORDER BY id").await.unwrap()).unwrap();
    assert_eq!(docs.len(), 2);
    assert_eq!(docs[0]["text"], "hello");
    assert_eq!(docs[1]["text"], "world");

    let items =
        batches_to_json(&embed.sql("SELECT id, score FROM items ORDER BY id").await.unwrap()).unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[1]["score"], 20);

    let inline =
        batches_to_json(&embed.sql("SELECT id, v FROM inline_t ORDER BY id").await.unwrap()).unwrap();
    assert_eq!(inline.len(), 2);
    assert_eq!(inline[0]["v"], 2);
}

#[tokio::test]
async fn status_and_explain_detect_sql_view_edit_and_root_table_append() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    let store_uri = store_dir.display().to_string();
    let lane = dir.path().join("pipe.tlane");
    let lane_v1 = r#"
let items $= [{ id: "1", x: 10 }, { id: "2", x: 3 }]
let filtered $= sql`SELECT _id, id, x FROM ${items} WHERE x > 5`
"#;
    std::fs::write(&lane, lane_v1).unwrap();

    let embed = Embed::open(Config::at(&store_uri).await.unwrap()).await.unwrap();
    let job = run_file(&embed, &lane, LaneRunOpts::default()).await.unwrap();
    assert_eq!(embed.wait(&job).await.unwrap(), fg_model::record::JobState::Succeeded);

    // 1. Freshly run: both items and filtered are InSync with non-empty build_key.
    let rep1 = crate::lane_status::status_file_with_vars(&embed, &lane, &[], &store_uri, "demo")
        .await
        .unwrap();
    assert!(rep1.stale.is_empty(), "expected no stale tables after run: {:?}", rep1.stale);
    let f1 = rep1.in_sync.iter().find(|e| e.name == "filtered").expect("filtered in sync");
    let bk1 = f1.build_key.clone().expect("build_key present");
    assert_eq!(bk1.len(), 32);

    // 2. Edit SQL view WHERE clause -> filtered flips to Stale with "SQL view definition changed".
    let lane_v2 = lane_v1.replace("WHERE x > 5", "WHERE x > 8");
    std::fs::write(&lane, &lane_v2).unwrap();
    let rep_sql = crate::lane_status::status_file_with_vars(&embed, &lane, &[], &store_uri, "demo")
        .await
        .unwrap();
    assert_eq!(rep_sql.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["filtered"]);
    let exp_sql =
        crate::lane_status::explain_file_with_vars(&embed, &lane, "filtered", &[], &store_uri, "demo")
            .await
            .unwrap();
    assert_eq!(exp_sql.bucket, fg_lane::DriftBucket::Stale);
    assert!(
        exp_sql.root_causes.iter().any(|c| c.reason.contains("SQL view definition changed")),
        "{:?}",
        exp_sql.root_causes
    );
    assert_ne!(exp_sql.build_key.as_deref(), Some(bk1.as_str()));

    // 3. Revert SQL edit, append a row to root table `items` (v1 -> v2) -> filtered flips to Stale.
    std::fs::write(&lane, lane_v1).unwrap();
    let extra = json_to_batch(r#"[{"id": "3", "x": 42}]"#).unwrap();
    embed.rpc(Rpc::Append { table: "items".into() }, vec![extra]).await.unwrap();

    let rep_root = crate::lane_status::status_file_with_vars(&embed, &lane, &[], &store_uri, "demo")
        .await
        .unwrap();
    assert_eq!(rep_root.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["filtered"]);
    let exp_root =
        crate::lane_status::explain_file_with_vars(&embed, &lane, "filtered", &[], &store_uri, "demo")
            .await
            .unwrap();
    assert_eq!(exp_root.bucket, fg_lane::DriftBucket::Stale);
    assert!(
        exp_root.root_causes.iter().any(|c| c.reason == "root table 'items' changed (v1 -> v2)"),
        "{:?}",
        exp_root.root_causes
    );
    assert_ne!(exp_root.build_key.as_deref(), Some(bk1.as_str()));
}
