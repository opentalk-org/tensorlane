//! Workbench Plan mode: what `tl plan` would do for the checkout, and editor
//! requests over exactly the source that plan froze.
use super::*;
use serde_json::{Value, json};
use tl_api::{EditorRequest, Revision};

fn result_node(answer: &Value) -> &Value {
    // One plan per .tlane file that defines tables, in path order.
    let plans = answer["plans"].as_array().unwrap();
    let files: Vec<_> = plans.iter().map(|p| p["file"].as_str().unwrap()).collect();
    assert_eq!(files, ["flow.tlane", "pipeline.tlane"]);
    let nodes = plans[0]["summary"]["nodes"].as_array().unwrap_or_else(|| panic!("plan failed: {answer}"));
    nodes.iter().find(|n| n["name"] == "flow.tlane:result").unwrap()
}

#[tokio::test]
async fn plan_mode_previews_the_checkout_and_reads_the_same_frozen_source() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    crate::write_source(&dir, "flow.tlane", FLOW);
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    // Declares no table: nothing to plan, and not a planning error.
    crate::write_source(&dir, "notes.tlane", "// Shared notes; no tables yet.\n");
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let project = Project::new(store.clone(), dir.clone(), storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());

    let clean = json!(project.plan_files(&caller, "main".into(), None).await?);
    assert_eq!(clean["hosted"], false);
    assert_eq!(result_node(&clean)["state"], "Cached", "{clean}");
    // The plan carries the fingerprint it was frozen at; polling sees it until an edit.
    let polled = json!(project.plan_fingerprint(&caller, "main".into()).await?);
    assert_eq!(polled["fixed"], false, "{polled}");
    assert!(clean["fingerprint"].is_string(), "{clean}");
    assert_eq!(polled["fingerprint"], clean["fingerprint"]);

    let edited = "def identity(x: str) -> str:\n    return x + '!'\n";
    fs::write(dir.join("ops.py"), edited).unwrap();
    let moved = json!(project.plan_fingerprint(&caller, "main".into()).await?);
    assert_ne!(moved["fingerprint"], clean["fingerprint"], "an edit on disk is a change signal");
    let changed = json!(project.plan_files(&caller, "main".into(), None).await?);
    let node = result_node(&changed);
    assert_eq!(node["state"], "Stale", "{changed}");
    assert_eq!(node["reasons"], json!(["OpCodeChanged"]));
    assert_ne!(changed["source"], clean["source"], "an edit freezes a new tree");

    // Editor requests read the frozen tree, not later checkout writes.
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x * 2\n").unwrap();
    let proposed: Revision = serde_json::from_value(changed["source"].clone()).unwrap();
    let request = EditorRequest {
        path: String::new(),
        method: "tensorlane/source".into(),
        params: serde_json::from_value(json!({"path":"ops.py"})).unwrap(),
    };
    let answers = project.editor(&caller, "main".into(), proposed, vec![request]).await?;
    assert_eq!(answers[0]["result"], edited, "{answers:?}");

    // A broken edit moves the signal. A file that does not parse fails the
    // whole project compilation, so the plan fails with the compiler's
    // located message; the Workbench keeps the last good plan beside it.
    let before = json!(project.plan_fingerprint(&caller, "main".into()).await?);
    fs::write(dir.join("flow.tlane"), "table result = (\n").unwrap();
    assert_ne!(
        json!(project.plan_fingerprint(&caller, "main".into()).await?)["fingerprint"],
        before["fingerprint"]
    );
    let error = project.plan_files(&caller, "main".into(), None).await.unwrap_err().to_string();
    assert!(error.starts_with("flow.tlane: 1:1:"), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_hosted_owner_reports_a_fixed_plan_source() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let init = std::process::Command::new("git")
        .args(["init", "--bare", "-q", "-b", "main"])
        .current_dir(root.path())
        .status();
    assert!(init.is_ok_and(|s| s.success()), "git init --bare");
    let project = Project::new(store.clone(), root.path().to_path_buf(), storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let answer = json!(project.plan_fingerprint(&caller, "main".into()).await?);
    assert_eq!(answer, json!({"fixed":true,"fingerprint":null,"head":null,"local":null}));
    // The signal is an authorized read like the plan itself.
    let stranger = Caller::unlimited(String::new(), store.store().clone());
    assert!(project.plan_fingerprint(&stranger, "main".into()).await.is_err());
    Ok(())
}
