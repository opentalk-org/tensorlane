//! Collected data is a state, not an error: after an intermediate is
//! evicted, reads say so and the state has the collection's note, the final
//! result still serves, the commit stays browsable, a plan recomputes exactly
//! the evicted stage, and running it restores the identical table.
use super::{
    fixture::{Fixture, at},
    *,
};

const FLOW: &str = "let values = [1, 2, 3]\n\
    let doubled = sql`SELECT value * 2 AS n FROM ${values}`\n\
    let total = sql`SELECT sum(n) AS s FROM ${doubled}`\n";
const DOUBLED: &str = "flow.tlane:doubled";

#[test]
fn evicted_intermediates_read_as_evicted_and_rebuild_identically() -> Result<()> {
    on_worker_stack(scenario())
}

async fn scenario() -> Result<()> {
    let project = Fixture::new(FLOW)?;
    let commit = project.run(&[], "run").await?;
    let read = |table: &'static str, commit: String| {
        let statement = format!("SELECT * FROM \"{table}\"");
        let project = &project;
        async move { project.read(statement, Some(at(&commit, Some(0)))).await }
    };
    // The bytes of the current version, while it is stored.
    let bytes_of = |answer: &Value| -> Option<u64> {
        let table = answer["tables"].as_array()?.iter().find(|t| t["name"] == DOUBLED)?;
        (table["evicted"] == false).then(|| table["bytes"].as_u64()).flatten()
    };
    let before = read(DOUBLED, commit.clone()).await?;
    assert_eq!(before["rows"].as_array().map(Vec::len), Some(3), "{before}");
    let node = before["snapshot"]["tables"][DOUBLED]["producer"].as_str().unwrap().to_owned();
    let stored = bytes_of(&project.usage().await?).expect("doubled is accounted");

    // The preview of the drop is what the collection then does.
    let preview = project.drop(DOUBLED, true, None).await?;
    assert_eq!(preview["dry_run"], true);
    assert_eq!(preview["protected"], false, "{preview}");
    let stamp = preview["stamp"].clone();
    let done = project.drop(DOUBLED, false, stamp.as_u64()).await?;
    for field in ["target", "protected", "reclaimable_bytes", "expired_failures"] {
        assert_eq!(done[field], preview[field], "{field}: {preview} then {done}");
    }
    let deleted = done["deleted_bytes"].as_u64().unwrap();
    let previewed =
        preview["retired_bytes"].as_u64().unwrap() + preview["reclaimable_bytes"].as_u64().unwrap();
    assert_eq!(deleted, previewed, "{preview} then {done}");

    // The commit names the evicted output with the collection's note.
    let state = project.owner.evicted(&project.caller, commit.clone()).await?;
    let evicted = state["evicted"].as_array().expect("evicted list");
    assert_eq!(evicted.len(), 1, "{state}");
    assert_eq!(evicted[0]["node"], node.as_str());
    let note = &evicted[0]["note"];
    assert_eq!((note["reason"].as_str(), note["target"].as_str()), (Some("drop"), Some(DOUBLED)), "{note}");
    let log = project.usage().await?;
    assert_eq!(note["gc_run"], log["collections"][0]["id"], "{log}");
    assert_eq!(bytes_of(&log), None, "{log}");

    // Reading it answers "evicted", typed; the final result still serves.
    let gone = read(DOUBLED, commit.clone()).await.unwrap_err();
    let tl_core::Error::VersionGone(gone) = gone else { panic!("{gone}") };
    assert!(gone.contains("evicted by GC"), "{gone}");
    let total = read("flow.tlane:total", commit.clone()).await?;
    assert_eq!(total["rows"][0]["s"], 12, "{total}");
    // The commit stays browsable: its history entry and its code.
    let history = json!(project.owner.log(&project.caller, "main".into(), None, 16)?.page()?);
    assert_eq!(history[0]["commit"], commit.as_str());
    let source = json!({"path": "", "method": "tensorlane/source", "params": {"path": "flow.tlane"}});
    let source = vec![serde_json::from_value(source).map_err(runtime)?];
    let at = tl_api::Revision::Commit(commit.clone());
    let code = json!(project.owner.editor(&project.caller, "main".into(), at, source).await?);
    assert_eq!(code[0]["result"], FLOW, "{code}");

    // A plan of the file reuses the final result and leaves the evicted
    // intermediate unread (storage.md: an evicted intermediate under a valid
    // final result is not recomputed); planning the intermediate itself
    // recomputes exactly that stage, because it was evicted.
    let plan = json!(project.owner.plan_files(&project.caller, "main".into(), None).await?);
    let nodes = plan["plans"][0]["summary"]["nodes"].as_array().cloned().unwrap_or_default();
    assert!(nodes.iter().all(|n| n["state"] == "Cached"), "{plan}");
    let rebuild = json!(project.owner.plan(&project.caller, project.plan(&["doubled"])?).await?);
    let planned: Vec<_> =
        rebuild["nodes"].as_array().unwrap().iter().filter(|n| n["state"] != "Cached").collect();
    assert_eq!(planned.len(), 1, "{rebuild}");
    assert_eq!(planned[0]["name"], DOUBLED);
    assert!(planned[0]["reasons"].to_string().contains("Evicted"), "{rebuild}");

    // Running it restores the identical table and clears the evicted state.
    let rebuilt = project.run(&["doubled"], "run").await?;
    let after = project.owner.evicted(&project.caller, rebuilt.clone()).await?;
    assert_eq!(after["evicted"], json!([]), "{after}");
    // The same computation reinstated the old commit's output and its note.
    let old = project.owner.evicted(&project.caller, commit.clone()).await?;
    assert_eq!(old["evicted"], json!([]), "{old}");
    let again = read(DOUBLED, rebuilt).await?;
    assert_eq!(again["rows"], before["rows"]);
    assert_eq!(bytes_of(&project.usage().await?), Some(stored));
    Ok(())
}
