use crate::status::{
    DriftBucket, StoreTableInfo, build_explain_report, build_status_report, classify_store_kind,
};
use crate::{check, lower, parse, plan_diff, resolve_file};
use fg_model::ids::{Domain, Key};
use std::fs;
use std::path::PathBuf;

fn temp_project(py_src: &str, lane_src: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("ops.py"), py_src).unwrap();
    let lane_path = dir.path().join("pipe.tlane");
    fs::write(&lane_path, lane_src).unwrap();
    (dir, lane_path)
}

#[test]
fn store_kind_classification() {
    assert_eq!(classify_store_kind("/tmp/my_store"), "LOCAL");
    assert_eq!(classify_store_kind("file:///var/fg"), "LOCAL");
    assert_eq!(classify_store_kind("s3://bucket/prefix"), "S3");
    assert_eq!(classify_store_kind("r2://bucket/prefix"), "R2");
    assert_eq!(classify_store_kind("https://abc.r2.cloudflarestorage.com/b"), "R2");
    assert_eq!(classify_store_kind("https://fg.example.com/store"), "REMOTE");
}

#[test]
fn status_report_classifies_in_sync_stale_not_run_and_orphan() {
    let py = r#"
def op_a(x: str) -> str:
    return x.upper()

def op_b(y: str) -> int:
    return len(y)

def op_c(z: int) -> float:
    return float(z)
"#;
    let lane = r#"
from python("./ops.py") import (op_a, op_b, op_c)

let raw $= [
  { id: "1", text: "hello" },
]

let stage1 $= {
  from raw
  a $= op_a(stage1.text)
}

let stage2 $= {
  from stage1
  b $= op_b(stage2.a)
}

let stage3 $= {
  from stage2
  c $= op_c(stage3.b)
}
"#;
    let (_dir, lane_path) = temp_project(py, lane);
    let resolved = crate::load_project(&lane_path).unwrap();
    let chk = check(&resolved, false).unwrap();
    let lowered = lower(&resolved, &chk);

    // Extract current op keys from lowered graph so op_a is stale, op_b is cached, op_c is new.
    let mut op_keys = std::collections::HashMap::new();
    for node in lowered.graph.nodes.values() {
        if let fg_logic::ir::Node::Column { op, .. } = node {
            op_keys.insert(op.name.clone(), op.op_key);
        }
    }
    let old_key = Key::derive(Domain::Op, &[b"old_op_a_v0"]);
    let stored_ops = vec![
        ("op_a".into(), old_key),
        ("op_b".into(), op_keys["op_b"]),
    ];
    let stored_recipes = vec![
        ("raw".into(), String::new(), Key::default()),
        ("stage1".into(), String::new(), Key::default()),
        ("stage1".into(), "a".into(), old_key),
        ("stage2".into(), String::new(), Key::default()),
        ("stage2".into(), "b".into(), op_keys["op_b"]),
    ];
    let plan = plan_diff(&lowered, None, &stored_ops, &stored_recipes);

    let store_tables = vec![
        StoreTableInfo { name: "raw".into(), kind: "table".into(), rows: Some(1), bytes: Some(64), job: Some("j-1".into()) },
        StoreTableInfo { name: "stage1".into(), kind: "table".into(), rows: Some(1), bytes: Some(128), job: Some("j-1".into()) },
        StoreTableInfo { name: "stage2".into(), kind: "table".into(), rows: Some(1), bytes: Some(256), job: Some("j-1".into()) },
        StoreTableInfo { name: "legacy_orphan".into(), kind: "table".into(), rows: Some(42), bytes: Some(4096), job: Some("j-0".into()) },
        StoreTableInfo { name: "_deadbeef1234".into(), kind: "view".into(), rows: None, bytes: None, job: None },
        StoreTableInfo { name: "fg.tables".into(), kind: "system".into(), rows: None, bytes: None, job: None },
    ];

    let rep = build_status_report(&resolved, &lowered, &plan, &store_tables, "pipe.tlane", "/tmp/s", "demo");
    assert_eq!(rep.store_kind, "LOCAL");
    assert_eq!(rep.in_sync.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["raw"]);
    assert_eq!(rep.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["stage1", "stage2"]);
    assert_eq!(rep.not_run.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["stage3"]);
    assert_eq!(rep.orphans.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["legacy_orphan"]);

    // Source file and line should be populated for declared tables.
    let s1 = rep.stale.iter().find(|e| e.name == "stage1").unwrap();
    assert!(s1.source_file.as_deref().unwrap().ends_with("pipe.tlane"));
    assert!(s1.line.is_some());
    assert!(s1.reason.as_deref().unwrap().contains("op_a"));

    // Explain on downstream stage2 must point directly to root cause stage1.a (op_a), NOT stage2.b!
    let exp = build_explain_report(&resolved, &lowered, &plan, &store_tables, "stage2", "/tmp/s", "demo");
    assert_eq!(exp.bucket, DriftBucket::Stale);
    assert_eq!(exp.root_causes.len(), 1, "{:?}", exp.root_causes);
    assert_eq!(exp.root_causes[0].node, "stage1.a");
    assert_eq!(exp.root_causes[0].op_name.as_deref(), Some("op_a"));
    assert_eq!(exp.root_causes[0].status, "stale_op");
    assert!(exp.cached_upstream >= 1, "stage1 writer is cached: {exp:?}");
    assert!(exp.total_upstream >= 2, "{exp:?}");

    // Explain on a specific column target stage2.b also points to stage1.a!
    let exp_col = build_explain_report(&resolved, &lowered, &plan, &store_tables, "stage2.b", "/tmp/s", "demo");
    assert_eq!(exp_col.bucket, DriftBucket::Stale);
    assert_eq!(exp_col.root_causes.len(), 1);
    assert_eq!(exp_col.root_causes[0].node, "stage1.a");
    assert!(exp_col.line.is_some());
}

#[test]
fn explain_in_memory_resolved_handles_in_sync_target() {
    let file = parse("let items $= [{ id: \"1\", x: 1 }]\nlet v $= sql`SELECT * FROM ${items}`").unwrap();
    let resolved = resolve_file(file).unwrap();
    let chk = check(&resolved, false).unwrap();
    let lowered = lower(&resolved, &chk);
    let stored_recipes = vec![
        ("items".into(), String::new(), Key::default()),
        ("v".into(), String::new(), Key::default()),
    ];
    let plan = plan_diff(&lowered, None, &[], &stored_recipes);
    let store_tables = vec![
        StoreTableInfo { name: "items".into(), kind: "table".into(), rows: Some(1), bytes: Some(10), job: Some("j-1".into()) },
        StoreTableInfo { name: "v".into(), kind: "view".into(), rows: None, bytes: None, job: Some("j-1".into()) },
    ];
    let exp = build_explain_report(&resolved, &lowered, &plan, &store_tables, "v", "s3://b/p", "proj");
    assert_eq!(exp.bucket, DriftBucket::InSync);
    assert!(exp.root_causes.is_empty());
}
