use crate::plan::{PlanEntry, PlanReport, PlanStatus};
use crate::status::{DriftBucket, StoreTableInfo, build_explain_report, build_status_report};
use crate::{check, load_project, lower};
use fg_model::ids::{Domain, Key};

fn make_project(src: &str) -> (tempfile::TempDir, crate::resolve::Resolved, crate::plan::Lowered) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ops.py"), "def f(x: str) -> str:\n    return x\n").unwrap();
    let lane = dir.path().join("pipe.tlane");
    std::fs::write(&lane, src).unwrap();
    let resolved = load_project(&lane).unwrap();
    let report = check(&resolved, false).unwrap();
    let lowered = lower(&resolved, &report);
    (dir, resolved, lowered)
}

fn store_info(name: &str, rows: i64) -> StoreTableInfo {
    StoreTableInfo {
        name: name.into(),
        rows: Some(rows),
        version: Some(1),
        bytes: Some(rows * 16),
        job: None,
        kind: "table".into(),
        input_versions: Default::default(),
    }
}

#[test]
fn value_edge_status_classifies_in_sync_stale_not_run_and_orphan() {
    let (_d, resolved, lowered) = make_project(
        "from python(\"./ops.py\") import f\nlet raw $= { id: str, out $= f(raw.id) }\nlet extra $= { id: str }\n",
    );
    let raw_name = lowered.table_names["raw"].clone();
    let extra_name = lowered.table_names["extra"].clone();
    let store_tables = vec![store_info(&raw_name, 10), store_info("pipe.pipe.orphan", 3)];
    let k = Key::derive(Domain::Op, &[b"f"]);
    let plan = PlanReport {
        entries: vec![PlanEntry {
            node: raw_name.clone(),
            op_name: Some("f".into()),
            op_key: Some(k),
            recipe_key: Some(k),
            edge_hash: None,
            status: PlanStatus::Cached,
        }],
        cached: 1,
        stale: 0,
        new_nodes: 0,
    };
    let rep =
        build_status_report(&resolved, &lowered, &plan, &store_tables, "pipe.tlane", "file:///tmp", "pipe");
    assert_eq!(rep.in_sync.iter().map(|n| n.name.as_str()).collect::<Vec<_>>(), vec![raw_name.as_str()]);
    assert_eq!(rep.not_run.iter().map(|n| n.name.as_str()).collect::<Vec<_>>(), vec![extra_name.as_str()]);
    assert_eq!(rep.orphans.len(), 1);
    assert_eq!(rep.orphans[0].name, "pipe.pipe.orphan");

    let stale_plan = PlanReport {
        entries: vec![PlanEntry {
            node: raw_name.clone(),
            op_name: Some("f".into()),
            op_key: Some(k),
            recipe_key: Some(k),
            edge_hash: None,
            status: PlanStatus::StaleOp,
        }],
        cached: 0,
        stale: 1,
        new_nodes: 0,
    };
    let ex =
        build_explain_report(&resolved, &lowered, &stale_plan, &store_tables, "raw", "file:///tmp", "pipe");
    assert_eq!(ex.bucket, DriftBucket::Stale);
    assert_eq!(ex.root_causes.len(), 1);
    assert_eq!(ex.root_causes[0].node, raw_name);
}
