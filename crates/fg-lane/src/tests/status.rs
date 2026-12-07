use crate::status::{
    DriftBucket, StoreTableInfo, build_explain_report, build_status_report, classify_store_kind, sql_view_key,
};
use crate::{check, lower, parse, plan_diff, resolve_file};
use fg_model::ids::{Domain, Key};
use std::collections::BTreeMap;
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
    let p = |t: &str| format!("pipe.pipe.{t}");
    let stored_recipes = vec![
        (p("raw"), String::new(), Key::default()),
        (p("stage1"), String::new(), Key::default()),
        (p("stage1"), "a".into(), old_key),
        (p("stage2"), String::new(), Key::default()),
        (p("stage2"), "b".into(), op_keys["op_b"]),
    ];
    let plan = plan_diff(&lowered, None, &stored_ops, &stored_recipes);

    let store_tables = vec![
        StoreTableInfo { name: p("raw"), kind: "table".into(), rows: Some(1), bytes: Some(64), job: Some("j-1".into()), ..Default::default() },
        StoreTableInfo { name: p("stage1"), kind: "table".into(), rows: Some(1), bytes: Some(128), job: Some("j-1".into()), ..Default::default() },
        StoreTableInfo { name: p("stage2"), kind: "table".into(), rows: Some(1), bytes: Some(256), job: Some("j-1".into()), ..Default::default() },
        StoreTableInfo { name: "legacy_orphan".into(), kind: "table".into(), rows: Some(42), bytes: Some(4096), job: Some("j-0".into()), ..Default::default() },
        StoreTableInfo { name: "_deadbeef1234".into(), kind: "view".into(), rows: None, bytes: None, job: None, ..Default::default() },
        StoreTableInfo { name: "fg.tables".into(), kind: "system".into(), rows: None, bytes: None, job: None, ..Default::default() },
    ];

    let rep = build_status_report(&resolved, &lowered, &plan, &store_tables, "pipe.tlane", "/tmp/s", "demo");
    assert_eq!(rep.store_kind, "LOCAL");
    assert_eq!(rep.in_sync.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec![p("raw")]);
    assert_eq!(rep.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec![p("stage1"), p("stage2")]);
    assert_eq!(rep.not_run.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec![p("stage3")]);
    assert_eq!(rep.orphans.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["legacy_orphan"]);

    // Source file and line should be populated for declared tables.
    let s1 = rep.stale.iter().find(|e| e.name == p("stage1")).unwrap();
    assert!(s1.source_file.as_deref().unwrap().ends_with("pipe.tlane"));
    assert!(s1.line.is_some());
    assert!(s1.reason.as_deref().unwrap().contains("op_a"));

    // Explain on downstream stage2 must point directly to root cause stage1.a (op_a), NOT stage2.b!
    let exp = build_explain_report(&resolved, &lowered, &plan, &store_tables, &p("stage2"), "/tmp/s", "demo");
    assert_eq!(exp.bucket, DriftBucket::Stale);
    assert_eq!(exp.root_causes.len(), 1, "{:?}", exp.root_causes);
    assert_eq!(exp.root_causes[0].node, format!("{}.a", p("stage1")));
    assert_eq!(exp.root_causes[0].op_name.as_deref(), Some("op_a"));
    assert_eq!(exp.root_causes[0].status, "stale_op");
    assert!(exp.cached_upstream >= 1, "stage1 writer is cached: {exp:?}");
    assert!(exp.total_upstream >= 2, "{exp:?}");

    // Explain on a specific column target stage2.b also points to stage1.a!
    let exp_col = build_explain_report(&resolved, &lowered, &plan, &store_tables, &format!("{}.b", p("stage2")), "/tmp/s", "demo");
    assert_eq!(exp_col.bucket, DriftBucket::Stale);
    assert_eq!(exp_col.root_causes.len(), 1);
    assert_eq!(exp_col.root_causes[0].node, format!("{}.a", p("stage1")));
    assert!(exp_col.line.is_some());
}

#[test]
fn explain_in_memory_resolved_handles_in_sync_target() {
    let file = parse("let items $= [{ id: \"1\", x: 1 }]\nlet v $= sql`SELECT * FROM ${items}`").unwrap();
    let resolved = resolve_file(file).unwrap();
    let chk = check(&resolved, false).unwrap();
    let lowered = lower(&resolved, &chk);
    let stored_recipes = vec![
        ("main.main.items".into(), String::new(), Key::default()),
        ("main.main.v".into(), String::new(), Key::default()),
    ];
    let plan = plan_diff(&lowered, None, &[], &stored_recipes);
    let store_tables = vec![
        StoreTableInfo { name: "main.main.items".into(), kind: "table".into(), rows: Some(1), bytes: Some(10), job: Some("j-1".into()), ..Default::default() },
        StoreTableInfo { name: "main.main.v".into(), kind: "view".into(), rows: None, bytes: None, job: Some("j-1".into()), ..Default::default() },
    ];
    let exp = build_explain_report(&resolved, &lowered, &plan, &store_tables, "main.main.v", "s3://b/p", "proj");
    assert_eq!(exp.bucket, DriftBucket::InSync);
    assert!(exp.root_causes.is_empty());
    assert!(exp.build_key.as_deref().is_some_and(|k| k.len() == 32));
}

#[test]
fn sql_view_where_edit_marks_view_and_downstream_stale() {
    let py = "def score(x: int) -> int:\n    return x * 2\n";
    let lane_v1 = r#"
from python("./ops.py") import score
let items $= [{ id: "1", x: 10 }]
let filtered $= sql`SELECT * FROM ${items} WHERE x > 5`
let scored $= {
  from filtered
  s $= score(scored.x)
}
"#;
    let lane_v2 = lane_v1.replace("WHERE x > 5", "WHERE x > 20");
    let (_d1, p1) = temp_project(py, lane_v1);
    let r1 = crate::load_project(&p1).unwrap();
    let l1 = lower(&r1, &check(&r1, false).unwrap());

    let p = |t: &str| format!("pipe.pipe.{t}");
    let mut score_key = Key::default();
    let mut view_v1_key = Key::default();
    for (name, node) in &l1.graph.nodes {
        match (name, node) {
            (_, fg_logic::ir::Node::Column { op, .. }) if op.name == "score" => score_key = op.op_key,
            (fg_logic::ir::Name::View(v), fg_logic::ir::Node::View { sql, params }) if v == &p("filtered") => {
                view_v1_key = sql_view_key(sql, params);
            }
            _ => {}
        }
    }
    let stored_ops = vec![("score".into(), score_key)];
    let stored_recipes = vec![
        (p("items"), String::new(), Key::default()),
        (p("filtered"), String::new(), view_v1_key),
        (p("scored"), String::new(), Key::default()),
        (p("scored"), "s".into(), score_key),
    ];
    let store_tables = vec![
        StoreTableInfo { name: p("items"), kind: "editable".into(), rows: Some(1), version: Some(1), ..Default::default() },
        StoreTableInfo { name: p("filtered"), kind: "view".into(), rows: Some(1), job: Some("job-1".into()), version: Some(1), ..Default::default() },
        StoreTableInfo { name: p("scored"), kind: "op".into(), rows: Some(1), job: Some("job-1".into()), version: Some(1), ..Default::default() },
    ];

    // Before edit: everything is in sync.
    let plan1 = plan_diff(&l1, None, &stored_ops, &stored_recipes);
    let rep1 = build_status_report(&r1, &l1, &plan1, &store_tables, "pipe.tlane", "/tmp/s", "demo");
    assert!(rep1.stale.is_empty(), "expected all in sync before SQL edit: {:?}", rep1.stale);

    // After editing WHERE clause: filtered and downstream scored both flip to Stale.
    let (_d2, p2) = temp_project(py, &lane_v2);
    let r2 = crate::load_project(&p2).unwrap();
    let l2 = lower(&r2, &check(&r2, false).unwrap());
    let plan2 = plan_diff(&l2, None, &stored_ops, &stored_recipes);
    let rep2 = build_status_report(&r2, &l2, &plan2, &store_tables, "pipe.tlane", "/tmp/s", "demo");
    let stale_names: Vec<_> = rep2.stale.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(stale_names, vec![p("filtered"), p("scored")]);
    let f_entry = rep2.stale.iter().find(|e| e.name == p("filtered")).unwrap();
    assert!(
        f_entry.reason.as_deref().unwrap_or("").contains("SQL view definition changed"),
        "unexpected reason: {:?}",
        f_entry.reason
    );

    let exp = build_explain_report(&r2, &l2, &plan2, &store_tables, &p("scored"), "/tmp/s", "demo");
    assert_eq!(exp.bucket, DriftBucket::Stale);
    assert_eq!(exp.root_causes.len(), 1, "{:?}", exp.root_causes);
    assert_eq!(exp.root_causes[0].node, p("filtered"));
    assert!(exp.root_causes[0].reason.contains("SQL view definition changed"));
}

#[test]
fn root_table_version_advance_marks_downstream_stale_with_root_cause() {
    let py = "def op_a(x: str) -> str:\n    return x.upper()\n";
    let lane = r#"
from python("./ops.py") import op_a
let seed_queries $= [{ id: "1", q: "a" }]
let stage1 $= {
  from seed_queries
  a $= op_a(stage1.q)
}
let stage2 $= sql`SELECT * FROM ${stage1}`
"#;
    let (_dir, path) = temp_project(py, lane);
    let resolved = crate::load_project(&path).unwrap();
    let lowered = lower(&resolved, &check(&resolved, false).unwrap());
    let op_a_key = lowered
        .graph
        .nodes
        .values()
        .find_map(|n| match n {
            fg_logic::ir::Node::Column { op, .. } if op.name == "op_a" => Some(op.op_key),
            _ => None,
        })
        .unwrap();
    let p = |t: &str| format!("pipe.pipe.{t}");
    let view_key = lowered
        .graph
        .nodes
        .iter()
        .find_map(|(k, n)| match (k, n) {
            (fg_logic::ir::Name::View(v), fg_logic::ir::Node::View { sql, params }) if v == &p("stage2") => {
                Some(sql_view_key(sql, params))
            }
            _ => None,
        })
        .unwrap();
    let stored_ops = vec![("op_a".into(), op_a_key)];
    let stored_recipes = vec![
        (p("seed_queries"), String::new(), Key::default()),
        (p("stage1"), String::new(), Key::default()),
        (p("stage1"), "a".into(), op_a_key),
        (p("stage2"), String::new(), view_key),
    ];
    let plan = plan_diff(&lowered, None, &stored_ops, &stored_recipes);
    let job_inputs = BTreeMap::from([(p("seed_queries"), 1u64)]);

    // At seed_queries v1: everything is InSync.
    let store_v1 = vec![
        StoreTableInfo { name: p("seed_queries"), kind: "editable".into(), rows: Some(3), version: Some(1), ..Default::default() },
        StoreTableInfo { name: p("stage1"), kind: "op".into(), rows: Some(3), job: Some("job-1".into()), version: Some(1), input_versions: job_inputs.clone(), ..Default::default() },
        StoreTableInfo { name: p("stage2"), kind: "view".into(), rows: Some(3), job: Some("job-1".into()), version: Some(1), input_versions: job_inputs.clone(), ..Default::default() },
    ];
    let rep1 = build_status_report(&resolved, &lowered, &plan, &store_v1, "pipe.tlane", "/tmp/s", "demo");
    assert!(rep1.stale.is_empty(), "expected all in sync at v1: {:?}", rep1.stale);

    // Advance seed_queries to v2 (rows 3 -> 5): stage1 and stage2 flip to Stale, seed_queries stays InSync.
    let mut store_v2 = store_v1.clone();
    store_v2[0].version = Some(2);
    store_v2[0].rows = Some(5);
    let rep2 = build_status_report(&resolved, &lowered, &plan, &store_v2, "pipe.tlane", "/tmp/s", "demo");
    assert_eq!(rep2.in_sync.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec![p("seed_queries")]);
    assert_eq!(rep2.stale.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec![p("stage1"), p("stage2")]);

    let exp = build_explain_report(&resolved, &lowered, &plan, &store_v2, &p("stage2"), "/tmp/s", "demo");
    assert_eq!(exp.bucket, DriftBucket::Stale);
    assert_eq!(exp.root_causes.len(), 1, "{:?}", exp.root_causes);
    assert_eq!(exp.root_causes[0].node, p("seed_queries"));
    assert_eq!(exp.root_causes[0].reason, format!("root table '{}' changed (v1 -> v2)", p("seed_queries")));
}

#[test]
fn top_down_build_key_is_deterministic_and_sensitive_to_root_op_and_sql() {
    let py1 = "def op_a(x: str) -> str:\n    return x.upper()\n";
    let py2 = "def op_a(x: str) -> str:\n    return x.lower()\n";
    let lane1 = r#"
from python("./ops.py") import op_a
let raw $= [{ id: "1", q: "a" }]
let v $= sql`SELECT * FROM ${raw} WHERE q != ''`
let out $= {
  from v
  a $= op_a(out.q)
}
"#;
    let lane_sql = lane1.replace("WHERE q != ''", "WHERE q = 'a'");

    let eval_keys = |py: &str, lane: &str, root_ver: u64| {
        let (_dir, path) = temp_project(py, lane);
        let r = crate::load_project(&path).unwrap();
        let l = lower(&r, &check(&r, false).unwrap());
        let plan = plan_diff(&l, None, &[], &[]);
        let p = |t: &str| format!("pipe.pipe.{t}");
        let st = vec![
            StoreTableInfo { name: p("raw"), kind: "editable".into(), rows: Some(root_ver as i64), version: Some(root_ver), ..Default::default() },
            StoreTableInfo { name: p("v"), kind: "view".into(), version: Some(1), ..Default::default() },
            StoreTableInfo { name: p("out"), kind: "op".into(), version: Some(1), ..Default::default() },
        ];
        let rep = build_status_report(&r, &l, &plan, &st, "pipe.tlane", "/tmp/s", "demo");
        let all: BTreeMap<String, String> = rep
            .in_sync
            .into_iter()
            .chain(rep.stale)
            .chain(rep.not_run)
            .filter_map(|e| e.build_key.map(|k| (e.name, k)))
            .collect();
        let exp = build_explain_report(&r, &l, &plan, &st, &p("out"), "/tmp/s", "demo");
        assert_eq!(exp.build_key.as_deref(), all.get(&p("out")).map(String::as_str));
        all
    };

    let (raw, v, out) = ("pipe.pipe.raw", "pipe.pipe.v", "pipe.pipe.out");
    let base_a = eval_keys(py1, lane1, 1);
    let base_b = eval_keys(py1, lane1, 1);
    assert_eq!(base_a, base_b, "build_key must be deterministic");
    assert_eq!(base_a[out].len(), 32);

    // Root version change cascades to raw, v, and out.
    let root_changed = eval_keys(py1, lane1, 2);
    assert_ne!(base_a[raw], root_changed[raw]);
    assert_ne!(base_a[v], root_changed[v]);
    assert_ne!(base_a[out], root_changed[out]);

    // SQL view change keeps raw unchanged, changes v and out.
    let sql_changed = eval_keys(py1, &lane_sql, 1);
    assert_eq!(base_a[raw], sql_changed[raw]);
    assert_ne!(base_a[v], sql_changed[v]);
    assert_ne!(base_a[out], sql_changed[out]);

    // Op change keeps raw and v unchanged, changes out.
    let op_changed = eval_keys(py2, lane1, 1);
    assert_eq!(base_a[raw], op_changed[raw]);
    assert_eq!(base_a[v], op_changed[v]);
    assert_ne!(base_a[out], op_changed[out]);
}

#[test]
fn explain_includes_reached_symbols_on_stale_op() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("helpers.py"), "def clean(s: str) -> str:\n    return s.strip()\n").unwrap();
    std::fs::write(
        dir.path().join("ops.py"),
        "from helpers import clean\ndef op_a(x: str) -> str:\n    return clean(x)\n",
    )
    .unwrap();
    let lane = dir.path().join("pipe.tlane");
    std::fs::write(
        &lane,
        "from python(\"./ops.py\") import op_a\nlet raw $= { id: str, q: str }\nlet out $= {\n  from raw\n  a $= op_a(out.q)\n}\n",
    )
    .unwrap();
    let resolved = crate::load_project(&lane).unwrap();
    let report = check(&resolved, true).unwrap();
    assert!(report.ops["op_a"].reached.iter().any(|r| r.contains("helpers.py:clean")), "{:?}", report.ops["op_a"].reached);
    let lowered = lower(&resolved, &report);
    let old_key = Key::derive(fg_model::ids::Domain::Op, &[b"old"]);
    let p = "pipe.pipe.out".to_string();
    let stored_ops = vec![("op_a".into(), old_key)];
    let stored_recipes = vec![
        (p.clone(), String::new(), Key::default()),
        (p.clone(), "a".into(), old_key),
    ];
    let plan = plan_diff(&lowered, None, &stored_ops, &stored_recipes);
    let store_tables = vec![StoreTableInfo { name: p.clone(), kind: "op".into(), rows: Some(1), ..Default::default() }];
    let exp = build_explain_report(&resolved, &lowered, &plan, &store_tables, &p, "/tmp/s", "demo");
    assert_eq!(exp.bucket, DriftBucket::Stale);
    assert!(
        exp.root_causes.iter().any(|c| c.reason.contains("reached:") && c.reason.contains("helpers.py:clean")),
        "expected reached details in explain reason, got {:?}",
        exp.root_causes
    );
}
