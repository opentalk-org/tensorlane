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
    assert_eq!(plan.entries[0].node, "demo.pipe.items.s");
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
    crate::lane_seed::seed_tables(&embed, &lowered, &[], &Default::default()).await.unwrap();
    crate::lane_seed::seed_tables(&embed, &lowered, &[], &Default::default()).await.unwrap();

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
    let opts = LaneRunOpts { project: Some("demo".into()), ..Default::default() };
    let job = run_file(&embed, &lane, opts).await.unwrap();
    assert_eq!(embed.wait(&job).await.unwrap(), fg_model::record::JobState::Succeeded);

    // 1. Freshly run: both items and filtered are InSync with non-empty build_key.
    let rep1 =
        crate::lane_status::status_file_with_vars(&embed, &lane, &[], &store_uri, "demo").await.unwrap();
    assert!(rep1.stale.is_empty(), "expected no stale tables after run: {:?}", rep1.stale);
    let f1 = rep1.in_sync.iter().find(|e| e.name == "demo.pipe.filtered").expect("filtered in sync");
    let bk1 = f1.build_key.clone().expect("build_key present");
    assert_eq!(bk1.len(), 32);

    // 2. Edit SQL view WHERE clause -> filtered flips to Stale with "SQL view definition changed".
    let lane_v2 = lane_v1.replace("WHERE x > 5", "WHERE x > 8");
    std::fs::write(&lane, &lane_v2).unwrap();
    let rep_sql =
        crate::lane_status::status_file_with_vars(&embed, &lane, &[], &store_uri, "demo").await.unwrap();
    assert_eq!(rep_sql.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["demo.pipe.filtered"]);
    let exp_sql =
        crate::lane_status::explain_file_with_vars(&embed, &lane, "filtered", &[], &store_uri, "demo")
            .await
            .unwrap();
    assert_eq!(exp_sql.bucket, fg_lane::DriftBucket::Stale);
    assert!(
        exp_sql
            .root_causes
            .iter()
            .any(|c| c.reason.contains("SQL view definition changed") || c.reason == "stalerecipe"),
        "{:?}",
        exp_sql.root_causes
    );
    assert_ne!(exp_sql.build_key.as_deref(), Some(bk1.as_str()));

    // 3. Revert SQL edit, append a row to root table `demo.pipe.items` (v1 -> v2) -> filtered flips to Stale.
    std::fs::write(&lane, lane_v1).unwrap();
    let extra = json_to_batch(r#"[{"id": "3", "x": 42}]"#).unwrap();
    embed.rpc(Rpc::Append { table: "demo.pipe.items".into() }, vec![extra]).await.unwrap();

    let rep_root =
        crate::lane_status::status_file_with_vars(&embed, &lane, &[], &store_uri, "demo").await.unwrap();
    assert_eq!(
        rep_root.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
        vec!["demo.pipe.filtered"]
    );
    let exp_root =
        crate::lane_status::explain_file_with_vars(&embed, &lane, "filtered", &[], &store_uri, "demo")
            .await
            .unwrap();
    assert_eq!(exp_root.bucket, fg_lane::DriftBucket::Stale);
    assert!(
        exp_root.root_causes.iter().any(|c| c.reason == "root table 'demo.pipe.items' changed (v1 -> v2)"),
        "{:?}",
        exp_root.root_causes
    );
    assert_ne!(exp_root.build_key.as_deref(), Some(bk1.as_str()));
}

#[tokio::test]
async fn global_naming_isolates_projects_guards_overwrites_and_supports_unquoted_sql_and_mv() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    let store_uri = store_dir.display().to_string();
    let py = dir.path().join("ops.py");
    std::fs::write(&py, "def double(x: int) -> int:\n    return x * 2\n").unwrap();

    let lane = dir.path().join("hf.tlane");
    let lane_src = r#"
from python("./ops.py") import double

let items $= [{ id: "1", x: 10 }, { id: "2", x: 20 }]
let doubled $= {
  from items
  y $= double(doubled.x)
}
let high $= sql`SELECT rec._id, rec.x FROM ${items} rec WHERE rec.x > 15`
"#;
    std::fs::write(&lane, lane_src).unwrap();

    let embed = Embed::open(Config::at(&store_uri).await.unwrap()).await.unwrap();

    // Guard #2: two projects sharing one store get isolated <project>.<namespace>.<table> tables.
    let job_a = run_file(&embed, &lane, LaneRunOpts { project: Some("proj_a".into()), ..Default::default() })
        .await
        .unwrap();
    let state_a = embed.wait(&job_a).await.unwrap();
    if state_a != fg_model::record::JobState::Succeeded {
        let ferr =
            batches_to_json(&embed.sql("SELECT op, error_type, message FROM fg.errors").await.unwrap())
                .unwrap();
        let logs = batches_to_json(&embed.sql("SELECT op, line FROM fg.logs").await.unwrap()).unwrap();
        panic!("job_a failed ({state_a:?}): errors={ferr:?} logs={logs:?}");
    }

    let job_b = run_file(&embed, &lane, LaneRunOpts { project: Some("proj_b".into()), ..Default::default() })
        .await
        .unwrap();
    let state_b = embed.wait(&job_b).await.unwrap();
    if state_b != fg_model::record::JobState::Succeeded {
        let j = batches_to_json(&embed.sql("SELECT * FROM fg.jobs").await.unwrap()).unwrap();
        let e = batches_to_json(&embed.sql("SELECT * FROM fg.errors").await.unwrap()).unwrap();
        panic!("job_b failed ({state_b:?}): jobs={j:?} errors={e:?}");
    }

    // Unquoted 3-part SQL AND quoted SQL both resolve cleanly!
    let rows_unquoted =
        batches_to_json(&embed.sql("SELECT id, y FROM proj_a.hf.doubled ORDER BY id").await.unwrap())
            .unwrap();
    assert_eq!(rows_unquoted.len(), 2);
    assert_eq!(rows_unquoted[0]["y"], 20);
    assert_eq!(rows_unquoted[1]["y"], 40);

    let view_unquoted =
        batches_to_json(&embed.sql("SELECT _id, x FROM proj_a.hf.high ORDER BY _id").await.unwrap()).unwrap();
    assert_eq!(view_unquoted.len(), 1);
    assert_eq!(view_unquoted[0]["x"], 20);

    let rows_b =
        batches_to_json(&embed.sql("SELECT id, y FROM \"proj_b.hf.doubled\" ORDER BY id").await.unwrap())
            .unwrap();
    assert_eq!(rows_b.len(), 2);

    // Instant metadata-only rename (`fg mv` / `Rpc::Rename`) moves table with 0 copies.
    embed
        .rpc(Rpc::Rename { old: "proj_b.hf.doubled".into(), new: "proj_b.hf.doubled_v2".into() }, vec![])
        .await
        .unwrap();
    let moved =
        batches_to_json(&embed.sql("SELECT id, y FROM proj_b.hf.doubled_v2 ORDER BY id").await.unwrap())
            .unwrap();
    assert_eq!(moved.len(), 2);

    // Guard #3: incompatible overwrite (root table where store has a view) is refused loudly!
    let conflict = dir.path().join("conflict.tlane");
    std::fs::write(&conflict, "namespace hf\nlet high $= [{ id: \"1\", y: 99 }]\n").unwrap();
    let err =
        run_file(&embed, &conflict, LaneRunOpts { project: Some("proj_a".into()), ..Default::default() })
            .await
            .unwrap_err();
    assert!(
        err.to_string().contains("refusing to overwrite 'proj_a.hf.high'"),
        "expected Guard #3 error, got: {err}"
    );
}

#[tokio::test]
async fn inline_literal_auto_diffs_add_remove_change_and_noop() {
    let dir = tempfile::tempdir().unwrap();
    let store_uri = dir.path().join("store").display().to_string();
    let py = dir.path().join("ops.py");
    std::fs::write(
        &py,
        r#"
from collections.abc import Iterator
from dataclasses import dataclass

@dataclass
class Img:
    img: str
    tag: str

def download_images(q: str) -> Iterator[Img]:
    yield Img(img=f"{q}_1", tag=q)
    yield Img(img=f"{q}_2", tag=q)

def resize(img: str) -> str:
    return f"small_{img}"
"#,
    )
    .unwrap();

    let lane = dir.path().join("pipe.tlane");
    let write_lane = |items_lit: &str| {
        std::fs::write(
            &lane,
            format!(
                r#"
namespace img
from python("./ops.py") import (download_images, resize)

type Img {{ img: str, tag: str }}
let queries $= {{
  from {items_lit}
}}
let images $= {{
  from[key = none] download_images(queries.value)
  resized $= resize(images.img)
}}
"#
            ),
        )
        .unwrap();
    };

    let embed = Embed::open(Config::at(&store_uri).await.unwrap()).await.unwrap();
    let run_once = || {
        run_file(
            &embed,
            &lane,
            LaneRunOpts { project: Some("demo".into()), target: Some("images".into()), ..Default::default() },
        )
    };

    // 1. Initial ["dog", "cat"] -> 4 images (2 dog, 2 cat)
    write_lane(r#"["dog", "cat"]"#);
    let j1 = run_once().await.unwrap();
    assert_eq!(embed.wait(&j1).await.unwrap(), fg_model::record::JobState::Succeeded);
    let mut imgs: Vec<String> =
        batches_to_json(&embed.sql("SELECT resized FROM demo.img.images").await.unwrap())
            .unwrap()
            .into_iter()
            .map(|r| r["resized"].as_str().unwrap().to_string())
            .collect();
    imgs.sort();
    assert_eq!(imgs, vec!["small_cat_1", "small_cat_2", "small_dog_1", "small_dog_2"]);

    // 2. Unchanged rerun -> 0 new versions on demo.img.queries and 0 Python calls
    let v_before = batches_to_json(
        &embed
            .sql("SELECT count(*) AS n FROM fg.versions WHERE table_name = 'demo.img.queries'")
            .await
            .unwrap(),
    )
    .unwrap()[0]["n"]
        .as_i64()
        .unwrap();
    let j_noop = run_once().await.unwrap();
    assert_eq!(embed.wait(&j_noop).await.unwrap(), fg_model::record::JobState::Succeeded);
    let v_after = batches_to_json(
        &embed
            .sql("SELECT count(*) AS n FROM fg.versions WHERE table_name = 'demo.img.queries'")
            .await
            .unwrap(),
    )
    .unwrap()[0]["n"]
        .as_i64()
        .unwrap();
    assert_eq!(v_before, v_after, "unchanged inline literal must not write a new version");

    // 3. Add "bird" at the START -> ONLY "bird" runs (1 download_images call, 2 resize calls)
    write_lane(r#"["bird", "dog", "cat"]"#);
    let j2 = run_once().await.unwrap();
    let st2 = embed.wait(&j2).await.unwrap();
    let err2 = embed.rpc(fg_model::rpc::Rpc::Status { job: j2 }, vec![]).await.unwrap().0;
    assert_eq!(st2, fg_model::record::JobState::Succeeded, "{err2:?}");
    let calls2 = batches_to_json(
        &embed
            .sql(&format!(
                "SELECT op, sum(rows_in) AS r FROM fg.calls WHERE job = '{j2}' AND status <> 'cached' GROUP BY op"
            ))
            .await
            .unwrap(),
    )
    .unwrap();
    let dl_rows: i64 =
        calls2.iter().find(|r| r["op"] == "download_images").map(|r| r["r"].as_i64().unwrap()).unwrap_or(0);
    let rs_rows: i64 =
        calls2.iter().find(|r| r["op"] == "resize").map(|r| r["r"].as_i64().unwrap()).unwrap_or(0);
    assert_eq!(dl_rows, 1, "only 'bird' should run download_images, got {calls2:?}");
    assert_eq!(rs_rows, 2, "only 2 'bird' images should run resize, got {calls2:?}");

    // 4. Remove "cat" -> 0 Python calls, cat rows retracted
    write_lane(r#"["bird", "dog"]"#);
    let j3 = run_once().await.unwrap();
    assert_eq!(embed.wait(&j3).await.unwrap(), fg_model::record::JobState::Succeeded);
    let calls3 = batches_to_json(
        &embed
            .sql(&format!(
                "SELECT op, sum(rows_in) AS r FROM fg.calls WHERE job = '{j3}' AND status <> 'cached' GROUP BY op"
            ))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(calls3.is_empty(), "removing 'cat' must do 0 Python calls, got {calls3:?}");
    let mut imgs3: Vec<String> =
        batches_to_json(&embed.sql("SELECT resized FROM demo.img.images").await.unwrap())
            .unwrap()
            .into_iter()
            .map(|r| r["resized"].as_str().unwrap().to_string())
            .collect();
    imgs3.sort();
    assert_eq!(imgs3, vec!["small_bird_1", "small_bird_2", "small_dog_1", "small_dog_2"]);

    // 5. Change "bird" -> "fox" -> ONLY "fox" runs (1 download, 2 resize), "bird" retracted, "dog" untouched
    write_lane(r#"["fox", "dog"]"#);
    let j4 = run_once().await.unwrap();
    assert_eq!(embed.wait(&j4).await.unwrap(), fg_model::record::JobState::Succeeded);
    let calls4 = batches_to_json(
        &embed
            .sql(&format!(
                "SELECT op, sum(rows_in) AS r FROM fg.calls WHERE job = '{j4}' AND status <> 'cached' GROUP BY op"
            ))
            .await
            .unwrap(),
    )
    .unwrap();
    let dl4: i64 =
        calls4.iter().find(|r| r["op"] == "download_images").map(|r| r["r"].as_i64().unwrap()).unwrap_or(0);
    assert_eq!(dl4, 1, "only 'fox' should run download_images, got {calls4:?}");
    let mut imgs4: Vec<String> =
        batches_to_json(&embed.sql("SELECT resized FROM demo.img.images").await.unwrap())
            .unwrap()
            .into_iter()
            .map(|r| r["resized"].as_str().unwrap().to_string())
            .collect();
    imgs4.sort();
    assert_eq!(imgs4, vec!["small_dog_1", "small_dog_2", "small_fox_1", "small_fox_2"]);
}

#[tokio::test]
async fn tvar_inline_seed_auto_diffs_add_remove_update_and_noop() {
    let dir = tempfile::tempdir().unwrap();
    let store_uri = dir.path().join("store").display().to_string();
    let lane = dir.path().join("pipe.tlane");
    let tvar = dir.path().join("dev.tvar");
    std::fs::write(
        &lane,
        r#"
namespace tv
let docs $= {
  id: str
  text: str
}
"#,
    )
    .unwrap();

    let embed = Embed::open(Config::at(&store_uri).await.unwrap()).await.unwrap();
    let run_with_tvar = || {
        run_file(
            &embed,
            &lane,
            LaneRunOpts { project: Some("demo".into()), var_files: vec![tvar.clone()], ..Default::default() },
        )
    };

    // 1. Seed 2 rows via .tvar inline table
    std::fs::write(
        &tvar,
        "docs = [\n  { id: \"a\", text: \"hello\" },\n  { id: \"b\", text: \"world\" },\n]\n",
    )
    .unwrap();
    let j1 = run_with_tvar().await.unwrap();
    assert_eq!(embed.wait(&j1).await.unwrap(), fg_model::record::JobState::Succeeded);

    // 2. Unchanged .tvar -> no new version
    let v1 = batches_to_json(
        &embed.sql("SELECT count(*) AS n FROM fg.versions WHERE table_name = 'demo.tv.docs'").await.unwrap(),
    )
    .unwrap()[0]["n"]
        .as_i64()
        .unwrap();
    let j_noop = run_with_tvar().await.unwrap();
    assert_eq!(embed.wait(&j_noop).await.unwrap(), fg_model::record::JobState::Succeeded);
    let v2 = batches_to_json(
        &embed.sql("SELECT count(*) AS n FROM fg.versions WHERE table_name = 'demo.tv.docs'").await.unwrap(),
    )
    .unwrap()[0]["n"]
        .as_i64()
        .unwrap();
    assert_eq!(v1, v2, "unchanged .tvar inline seed must not write a new version");

    // 3. Add "c", update "a", remove "b"
    std::fs::write(
        &tvar,
        "docs = [\n  { id: \"c\", text: \"new\" },\n  { id: \"a\", text: \"updated\" },\n]\n",
    )
    .unwrap();
    let j2 = run_with_tvar().await.unwrap();
    let st2 = embed.wait(&j2).await.unwrap();
    let err2 = embed.rpc(fg_model::rpc::Rpc::Status { job: j2 }, vec![]).await.unwrap().0;
    assert_eq!(st2, fg_model::record::JobState::Succeeded, "{err2:?}");
    let rows =
        batches_to_json(&embed.sql("SELECT id, text FROM demo.tv.docs ORDER BY id").await.unwrap()).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], "a");
    assert_eq!(rows[0]["text"], "updated");
    assert_eq!(rows[1]["id"], "c");
    assert_eq!(rows[1]["text"], "new");
}

#[tokio::test]
async fn external_parquet_zero_copy_streams_diffs_and_guards_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    let store_uri = store_dir.display().to_string();
    let shards_dir = dir.path().join("shards");
    std::fs::create_dir_all(&shards_dir).unwrap();

    let write_pq = |name: &str, json_rows: &str| {
        let batch = json_to_batch(json_rows).unwrap();
        let f = std::fs::File::create(shards_dir.join(name)).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    };
    write_pq("shard_1.parquet", r#"[{"id":"a","x":10},{"id":"b","x":20}]"#);

    let py = dir.path().join("ops.py");
    std::fs::write(&py, "def double(x: int) -> int:\n    return x * 2\n").unwrap();
    let lane = dir.path().join("pq.tlane");
    std::fs::write(
        &lane,
        r#"
namespace pq
from python("./ops.py") import double

let docs $= {
  id: str
  x: int
  y $= double(docs.x)
}
"#,
    )
    .unwrap();
    let tvar = dir.path().join("dev.tvar");
    std::fs::write(&tvar, "docs = from_parquet(\"./shards/*.parquet\")\n").unwrap();

    let embed = Embed::open(Config::at(&store_uri).await.unwrap()).await.unwrap();
    let run_pq = || {
        run_file(
            &embed,
            &lane,
            LaneRunOpts { project: Some("demo".into()), var_files: vec![tvar.clone()], ..Default::default() },
        )
    };

    // 1. First run: streams from shard_1.parquet with 0 f*.lance files copied into store!
    let j1 = run_pq().await.unwrap();
    let st1 = embed.wait(&j1).await.unwrap();
    if st1 != fg_model::record::JobState::Succeeded {
        let e = batches_to_json(&embed.sql("SELECT * FROM fg.errors").await.unwrap()).unwrap();
        let l = batches_to_json(&embed.sql("SELECT * FROM fg.logs").await.unwrap()).unwrap();
        panic!("j1 failed ({st1:?}): errors={e:?} logs={l:?}");
    }
    let rows1 =
        batches_to_json(&embed.sql("SELECT id, x, y FROM demo.pq.docs ORDER BY id").await.unwrap()).unwrap();
    assert_eq!(rows1.len(), 2);
    assert_eq!(rows1[0]["y"], 20);
    assert_eq!(rows1[1]["y"], 40);

    // Verify ZERO root f*.lance files were copied into demo.pq.docs's own table directory!
    let mut lance_frags = 0usize;
    for ent in walkdir_files(&store_dir.join("tables/1")) {
        let name = ent.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if name.starts_with('f') && name.ends_with(".lance") {
            lance_frags += 1;
        }
    }
    assert_eq!(lance_frags, 0, "external Parquet must NOT copy f*.lance fragments into demo.pq.docs");

    // 2. Unchanged rerun -> 0 new versions on demo.pq.docs
    let v1 = batches_to_json(
        &embed.sql("SELECT count(*) AS n FROM fg.versions WHERE table_name = 'demo.pq.docs'").await.unwrap(),
    )
    .unwrap()[0]["n"]
        .as_i64()
        .unwrap();
    let j_noop = run_pq().await.unwrap();
    assert_eq!(embed.wait(&j_noop).await.unwrap(), fg_model::record::JobState::Succeeded);
    let v2 = batches_to_json(
        &embed.sql("SELECT count(*) AS n FROM fg.versions WHERE table_name = 'demo.pq.docs'").await.unwrap(),
    )
    .unwrap()[0]["n"]
        .as_i64()
        .unwrap();
    let vers = batches_to_json(
        &embed.sql("SELECT version, kind, job, rows FROM fg.versions WHERE table_name = 'demo.pq.docs' ORDER BY version").await.unwrap(),
    ).unwrap();
    assert_eq!(v1, v2, "unchanged external Parquet glob must not bump version: {vers:?}");

    // 3. Add shard_2.parquet -> ONLY shard_2 runs double (1 new row), shard_1 = 0 work!
    write_pq("shard_2.parquet", r#"[{"id":"c","x":30}]"#);
    let j2 = run_pq().await.unwrap();
    let st2 = embed.wait(&j2).await.unwrap();
    let err2 = embed.rpc(fg_model::rpc::Rpc::Status { job: j2 }, vec![]).await.unwrap().0;
    assert_eq!(st2, fg_model::record::JobState::Succeeded, "{err2:?}");
    let calls2 = batches_to_json(
        &embed
            .sql(&format!("SELECT sum(rows_in) AS r FROM fg.calls WHERE job = '{j2}' AND status <> 'cached'"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(calls2[0]["r"].as_i64(), Some(1), "only shard_2 (1 row) should compute, got {calls2:?}");
    let rows2 =
        batches_to_json(&embed.sql("SELECT id, y FROM demo.pq.docs ORDER BY id").await.unwrap()).unwrap();
    assert_eq!(rows2.len(), 3);
    assert_eq!(rows2[2]["y"], 60);

    // 4. Read-only guard: Rpc::Append on external Parquet table fails loudly!
    let extra = json_to_batch(r#"[{"id":"d","x":40}]"#).unwrap();
    let err = embed.rpc(Rpc::Append { table: "demo.pq.docs".into() }, vec![extra]).await.unwrap_err();
    assert!(
        err.to_string().contains("external Parquet table (read-only)"),
        "expected read-only guard error, got: {err}"
    );
}

fn walkdir_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for ent in rd.flatten() {
            let p = ent.path();
            if p.is_dir() {
                out.extend(walkdir_files(&p));
            } else {
                out.push(p);
            }
        }
    }
    out
}

#[test]
fn bundle_local_py_files_collects_sorted_and_skips_remote() {
    let dir = tempfile::tempdir().unwrap();
    let helpers_src = b"def scale(x: int) -> int:\n    return x * 2\n";
    let ops_src = b"from helpers import scale\n\ndef double(x: int) -> int:\n    return scale(x)\n";
    let extra_src = b"def bump(x: int) -> int:\n    return x + 1\n";

    std::fs::create_dir_all(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("helpers.py"), helpers_src).unwrap();
    std::fs::write(dir.path().join("ops.py"), ops_src).unwrap();
    std::fs::write(dir.path().join("sub/extra.py"), extra_src).unwrap();

    let lane = dir.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import double
from python("./sub/extra.py") import bump

let items $= {
  from [1, 2]
  y $= double(items.value)
  z $= bump(items.y)
}
"#,
    )
    .unwrap();

    let mut report = check_file(&lane, false).unwrap();
    let mut remote_gh = report.ops["double"].clone();
    remote_gh.local_name = "remote_gh".into();
    remote_gh.source = "github:org/repo@main/mod.py".into();
    report.ops.insert("remote_gh".into(), remote_gh);
    let mut remote_git = report.ops["double"].clone();
    remote_git.local_name = "remote_git".into();
    remote_git.source = "git:https://example.com/repo.git".into();
    report.ops.insert("remote_git".into(), remote_git);

    let bundled1 = bundle_local_py_files(dir.path(), &report).unwrap();
    let bundled2 = bundle_local_py_files(dir.path(), &report).unwrap();
    assert_eq!(bundled1, bundled2);
    let paths: Vec<&str> = bundled1.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(paths, vec!["helpers.py", "ops.py", "sub/extra.py"]);
    assert_eq!(bundled1[0].1, helpers_src);
    assert_eq!(bundled1[1].1, ops_src);
    assert_eq!(bundled1[2].1, extra_src);

    let (h1, b1) = build_py_bundle_batch(dir.path(), &report).unwrap().unwrap();
    let (h2, _) = build_py_bundle_batch(dir.path(), &report).unwrap().unwrap();
    assert_eq!(h1, h2, "bundle hash must be deterministic");
    assert_eq!(h1.len(), 64);
    assert!(b1.schema().metadata().contains_key(fg_model::rpc::BLOBS));
    let raw = b1.column_by_name("bytes").unwrap().as_binary::<i64>().value(0);
    assert_eq!(fg_store::store::blob_hash(raw), h1);
    let tar = zstd::bulk::decompress(raw, 1 << 20).unwrap();
    assert!(tar.windows(5).any(|w| w == b"ustar"), "bundle must be a ustar tar");
    assert!(tar.windows(b"helpers.py".len()).any(|w| w == b"helpers.py"));
    assert!(tar.windows(b"sub/extra.py".len()).any(|w| w == b"sub/extra.py"));
}

#[tokio::test]
async fn run_lowered_rejects_fallback_stores_and_persists_reaches_and_remote_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let store_uri = dir.path().join("store").display().to_string();
    std::fs::write(
        dir.path().join("ops.py"),
        "def scale(x: int) -> int:\n    return x * 2\n\ndef double(x: int) -> int:\n    return scale(x)\n",
    )
    .unwrap();
    let lane = dir.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        r#"
from python("./ops.py") import double

let items $= {
  from [1, 2]
  y $= double(items.value)
}
"#,
    )
    .unwrap();

    let (report, mut lowered) = lower_file(&lane, false).unwrap();
    let embed = Embed::open(Config::at(&store_uri).await.unwrap()).await.unwrap();

    // 1. Non-empty fallback_stores must return an explicit error instead of silently ignoring.
    lowered.fallback_stores.push("s3://prod-backup@v1".into());
    let err = run_lowered(&embed, Some(&report), &lowered, &LaneRunOpts::default()).await.unwrap_err();
    assert!(
        err.to_string().contains("fallback store runtime reads are not yet supported"),
        "unexpected error: {err}"
    );
    lowered.fallback_stores.clear();

    // 2. Local run persists op.reached JSON into fg.ops.reaches.
    let job = run_file(&embed, &lane, LaneRunOpts::default()).await.unwrap();
    assert_eq!(embed.wait(&job).await.unwrap(), fg_model::record::JobState::Succeeded);
    let ops = batches_to_json(&embed.sql("SELECT name, reaches FROM fg.ops").await.unwrap()).unwrap();
    let double_row =
        ops.iter().find(|r| r["name"] == "double").unwrap_or_else(|| panic!("no double in {ops:?}"));
    let reaches = double_row["reaches"].to_string();
    assert!(reaches.contains("scale"), "fg.ops.reaches must persist reached symbols, got {reaches}");

    // 3. Remote client (catalog == None) attaches meta.bundle + blob batch to Rpc::Run.
    let (client_link, server_link) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let remote = Client::new(client_link);
    assert!(remote.is_remote());
    let server = tokio::spawn(async move {
        let mut got_bundle = None;
        let mut got_blob_batch = false;
        while let Some(s) = server_link.accept().await {
            let Some(fg_model::wire::Msg::Rpc(rpc)) = s.recv().await.unwrap() else { continue };
            match rpc {
                Rpc::Run(sub) => {
                    got_bundle = sub.meta.bundle.clone();
                    while let Ok(Some(m)) = s.recv().await {
                        if let fg_model::wire::Msg::Batch(b) = m
                            && b.schema().metadata().contains_key(fg_model::rpc::BLOBS)
                        {
                            got_blob_batch = true;
                        }
                    }
                    s.send(fg_model::wire::Msg::Reply(Reply::Job(JobId(42)))).await.unwrap();
                    s.send(fg_model::wire::Msg::Mark(fg_model::wire::Mark::End)).await.unwrap();
                    break;
                }
                _ => {
                    while let Ok(Some(_)) = s.recv().await {}
                    s.send(fg_model::wire::Msg::Reply(Reply::Done)).await.unwrap();
                    s.send(fg_model::wire::Msg::Mark(fg_model::wire::Mark::End)).await.unwrap();
                }
            }
        }
        (got_bundle, got_blob_batch)
    });
    let rjob = run_file(&remote, &lane, LaneRunOpts::default()).await.unwrap();
    assert_eq!(rjob, JobId(42));
    let (bundle_hash, saw_blob) = server.await.unwrap();
    assert_eq!(
        bundle_hash.as_deref().map(str::len),
        Some(64),
        "remote Rpc::Run must carry 64-hex meta.bundle"
    );
    assert!(saw_blob, "remote Rpc::Run must attach the bundle blob batch");
}

#[tokio::test]
async fn prunes_unreachable_imported_tables_and_ops() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    // Library repo defines `used_op`, `unused_op` (with an unresolvable PEP 723 dep!), and `unused_tbl`.
    std::fs::write(root.join("used_op.py"), "def double(x: int) -> int:\n    return x * 2\n").unwrap();
    std::fs::write(
        root.join("unused_op.py"),
        "# /// script\n# dependencies = [\"definitely-nonexistent-pkg-fg-test==99.99.99\"]\n# ///\n\
         def broken(x: int) -> int:\n    return x\n",
    )
    .unwrap();
    std::fs::write(
        root.join("lib.tlane"),
        "from python(\"./used_op.py\") import double\n\
         from python(\"./unused_op.py\") import broken\n\
         let unused_root $= [ { _id = \"u1\", x = 1 } ]\n\
         let unused_tbl $= {\n\
           from unused_root\n\
           y $= broken(unused_tbl.x)\n\
         }\n",
    )
    .unwrap();
    std::fs::write(
        root.join("app.tlane"),
        "import ./lib.tlane\n\
         let my_in $= [ { _id = \"a\", x = 21 } ]\n\
         let my_out $= {\n\
           from my_in\n\
           y $= double(my_out.x)\n\
         }\n",
    )
    .unwrap();
    std::fs::write(
        root.join("app.trun"),
        "import ./app.tlane\n\
         project(\"prune_demo\", store = \"./store\")\n\
         run only_mine(my_out)\n",
    )
    .unwrap();

    let store_dir = root.join("store");
    let embed =
        crate::Embed::open(crate::Config::at(&store_dir.display().to_string()).await.unwrap()).await.unwrap();
    embed
        .rpc(
            fg_model::rpc::Rpc::Open {
                project: "prune_demo".into(),
                store: Some(store_dir.display().to_string()),
            },
            vec![],
        )
        .await
        .unwrap();

    // Running `only_mine` MUST succeed without resolving `unused_op`'s broken PEP 723 dep
    // and MUST NOT create `unused_root` or `unused_tbl` in the catalog.
    let job = run_file(
        &embed,
        &root.join("app.trun"),
        LaneRunOpts { target: Some("only_mine".into()), ..Default::default() },
    )
    .await
    .unwrap();
    assert_eq!(embed.wait(&job).await.unwrap(), fg_model::record::JobState::Succeeded);

    let tables_json = query_json_or_empty(&embed, "SELECT name FROM fg.tables").await.unwrap();
    let names: Vec<String> =
        tables_json.iter().filter_map(|v| v.get("name").and_then(|s| s.as_str()).map(String::from)).collect();
    assert!(!names.iter().any(|n| n.contains("unused_tbl")), "unused_tbl must not be created: {names:?}");
    assert!(!names.iter().any(|n| n.contains("unused_root")), "unused_root must not be created: {names:?}");
    assert!(names.iter().any(|n| n.contains("my_out")), "my_out must exist: {names:?}");
}
