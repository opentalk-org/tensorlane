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
