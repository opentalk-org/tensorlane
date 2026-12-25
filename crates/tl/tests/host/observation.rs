//! Exercise durable observation through the installed command parser and
//! a fresh client connection for each request.
use super::*;

#[tokio::test]
async fn reconnect_by_id_survives_new_admissions_and_owner_loss() -> Result<()> {
    let mut host = starter();
    assert!(reject(host.cli().arg("status")).contains("no run"));
    host.connect().await?;
    let queued = preview(host.cli().args(["run", TABLE, "--detach", "-m", "from source"]));
    assert_eq!(queued["status"], "queued");
    let id = queued["run_id"].as_str().unwrap();
    let done = preview(host.cli().args(["wait", id, "--timeout", "20s"]));
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["run_message"], "from source");
    assert_eq!(done["git_sha"], queued["git_sha"]);
    assert_eq!(done["leases"], 1);
    assert_eq!(done["completed_rows"], 3);
    assert_eq!(done["timed_out"], false);
    assert_eq!(done, preview(host.cli().args(["status", "-w"])));
    assert_eq!(done, preview(host.cli().args(["wait", id, "--timeout", "0ms"])));
    assert_eq!(preview(host.cli().args(["cancel", id])), json!({"cancelled":false}));

    let cached = preview(host.cli().args(["run", TABLE]));
    assert_eq!(cached["leases"], 0);
    for field in ["git_sha", "run_id", "commit"] {
        assert_ne!(cached[field], done[field]);
    }
    let other = preview(host.cli().args(["run", TABLE, "--branch", "trial"]));
    assert_eq!(other["branch"], "trial");
    host.signal("-KILL");
    host.connect().await?;
    assert_eq!(preview(host.cli().args(["status", id])), done);
    assert_eq!(preview(host.cli().arg("wait")), cached);
    assert_eq!(preview(host.cli().args(["status", "--branch", "trial"])), other);
    let history = preview(host.cli().arg("log"));
    assert_eq!(history.as_array().unwrap().len(), 2);
    assert_eq!(history[0]["commit"], cached["commit"]);
    assert_eq!(history[0]["parent"], done["commit"]);
    assert_eq!(history[1]["run_message"], "from source");
    assert_eq!(history[1]["git_sha"], done["git_sha"]);
    assert_eq!(history[1]["run_id"], done["run_id"]);
    assert_eq!(preview(host.cli().args(["log", "-n", "1"])), json!([history[0]]));
    assert_eq!(preview(host.cli().args(["log", "-n", "0"])), json!([]));
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn each_page_follows_the_original_chain() -> Result<()> {
    let mut host = starter();
    let original = preview(host.cli().args(["run", TABLE]));
    let session = host.connect().await?;
    let mut commits = vec![original["commit"].clone()];
    for _ in 0..17 {
        commits.push(preview(host.cli().args(["run", TABLE]))["commit"].clone());
    }
    let mut actual = Vec::new();
    session
        .log("main".into(), 19, |entry| {
            if actual.is_empty() {
                preview(host.cli().args(["run", TABLE]));
            }
            actual.push(json!(entry.commit));
            Ok(())
        })
        .await?;
    commits.reverse();
    assert_eq!(actual, commits);
    assert_eq!(preview(host.cli().arg("log")).as_array().unwrap().len(), 19);
    let read = |commit| {
        let session = &session;
        async move {
            let mut page = Vec::new();
            session
                .log_from("main".into(), Some(commit), 2, |entry| {
                    page.push(json!(entry.commit));
                    Ok(())
                })
                .await?;
            Ok::<_, tl_core::Error>(page)
        }
    };
    assert_eq!(read(commits[15].as_str().unwrap().into()).await?, commits[15..17]);
    assert_eq!(read(commits[17].as_str().unwrap().into()).await?, commits[17..]);
    assert!(read("main".into()).await.is_err());
    assert!(read("0".repeat(64)).await.is_err());
    host.terminate().await;
    Ok(())
}
