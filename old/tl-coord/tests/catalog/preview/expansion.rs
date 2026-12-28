//! History mode: the graph of a published commit keeps the fn expansion
//! chain of a node that the commit's KEEP map rekeys to its archived identity.
use super::*;
use serde_json::{Value, json};
use tl_api::{EditorRequest, Revision};
use tl_store::{CommitManifest, Publication};

// `result` and `rows` match `publish_result`. Line 4 is the body statement
// and line 7 the call site.
const STAGED: &str = r#"
from "ops.py" import identity
external rows: { value: str, label: str }
fn stage(t) {
  let out = identity(t.value)
  return out
}
let result = stage(rows)
"#;

fn compile(repo: &GitRepository) -> Result<tl_graph::Compilation> {
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&repo.working_tree(&Map::new())?)?;
    tl_plan::restore_versions(compiled, &Map::new())
}

#[tokio::test]
async fn a_kept_commit_keeps_the_expansion_of_its_rekeyed_nodes() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    crate::write_source(&dir, "flow.tlane", STAGED);
    let leaf = dir.join("ops.py");
    fs::write(&leaf, "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let original = compile(&repo)?;
    let kept = original.names.tables["flow.tlane:result"].row.node.clone();

    // Edit the op inside the fn and publish that revision under KEEP, like a
    // refreshed slice of an edited operation.
    fs::write(&leaf, "def identity(x: str) -> str:\n    return x.upper()\n").unwrap();
    let source = repo.working_tree(&Map::new())?;
    let message = "kept edit".into();
    let git = repo.capture(&source, Capture { run: "kept".into(), message, deps_overridden: false })?;
    let edited = compile(&repo)?;
    assert_ne!(edited.names.tables["flow.tlane:result"].row.node, kept, "the edit changes the lineage");
    let who = Caller::unlimited("owner", store.store().clone());
    let targets = ["flow.tlane:result".into()];
    let unkept = PlanRequest::bind(original.clone(), &targets, "main".into(), None, None)?;
    let base = store.base(&who, "main", None, None, &unkept.base_nodes()?).await?;
    let keep = Some("KEEP flow.tlane:result");
    let request =
        PlanRequest::bind(edited, &targets, "main".into(), keep, Some((&original, &base.snapshot())))?;
    let plan = prepare(&store, &request).await?;
    assert!(plan.stages.is_empty() && !plan.keep_map.is_empty());
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: plan.resolved.nodes,
        targets: plan.targets,
        keep_map: plan.keep_map,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));

    let commit = store.head("main")?.expected.unwrap();
    let project = Project::new(store.clone(), dir.clone(), storage.path().to_path_buf())?;
    let params =
        json!({"textDocument":{"uri":"file:///workspace/flow.tlane"},"position":{"line":0,"character":0}});
    let graph = EditorRequest {
        path: "flow.tlane".into(),
        method: "tensorlane/graph".into(),
        params: serde_json::from_value(params).unwrap(),
    };
    let answers = project.editor(&who, "main".into(), Revision::Commit(commit), vec![graph]).await?;
    let nodes = answers[0]["result"]["nodes"].as_array().unwrap_or_else(|| panic!("{answers:?}"));
    let node = nodes.iter().find(|n| n["name"] == "identity").unwrap();
    assert_eq!(node["id"], json!(kept), "History shows the archived identity");
    let frame = &node["expansion"][0];
    assert_eq!(frame["function"], "stage", "{node}");
    let line = |location: &Value| location["range"]["start"]["line"].clone();
    assert_eq!((line(&frame["call"]), line(&frame["body"])), (json!(7), json!(4)));
    Ok(())
}
