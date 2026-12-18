use super::*;

#[tokio::test]
async fn reset_and_delete_change_only_data_refs_and_invalidate_old_previews() -> Result<()> {
    let mut host = starter();
    assert_eq!(preview(host.cli().arg("branch")), json!([]));
    host.connect().await?;
    let run = |branch: &str| preview(host.cli().args(["run", TABLE, "--branch", branch]));
    let main = run("main");
    let start = preview(host.cli().args(["run", TABLE, "--from", "main", "--branch", "dev"]));
    let dev = ["--branch", "dev"];
    let earlier = plan(&host, &[TABLE, "--branch", "dev"]);
    fs::write(host.project.path().join(FILE), "let samples = [42]\n").unwrap();
    let tip = run("dev");
    run("sibling");
    let git_before = git(&host, &["for-each-ref"]);
    let branches = preview(host.cli().arg("branch"));
    assert_eq!(branches.as_array().unwrap().len(), 3);
    assert_eq!(branches[0]["name"], "dev");
    assert_eq!(branches[0]["commit"], tip["commit"]);
    assert_eq!(branches[1]["name"], "main");
    assert_eq!(branches[1]["commit"], main["commit"]);
    assert!(branches[1]["updated_at"].as_u64().unwrap() > 0);
    for dest in ["sibling", "dev", tip["commit"].as_str().unwrap()] {
        assert!(reject(host.cli().args(dev).args(["reset", dest])).contains("earlier ancestor"));
    }
    let old = start["commit"].as_str().unwrap();
    assert_eq!(preview(host.cli().args(dev).args(["reset", old])), json!({"branch":"dev","commit":old}));
    assert!(
        reject(host.cli().args(dev).args(["run", TABLE, "--plan", earlier["plan_hash"].as_str().unwrap()]))
            .to_lowercase()
            .contains("stale")
    );
    assert_eq!(preview(host.cli().args(dev).args(["reset", "main"]))["commit"], main["commit"]);
    assert_eq!(
        preview(
            host.cli().args(dev).args(["sql", "SELECT value FROM \"pipeline.tlane:samples\" ORDER BY _pos"])
        ),
        json!([{"value":1},{"value":2},{"value":3}])
    );
    assert_eq!(preview(host.cli().args(["branch", "-d", "dev"])), json!({"branch":"dev","commit":null}));
    assert!(reject(host.cli().args(["branch", "-d", "dev"])).contains("does not exist"));
    host.signal("-KILL");
    host.connect().await?;
    assert_eq!(preview(host.cli().arg("branch")), json!([branches[1], branches[2]]));
    assert_eq!(git_before, git(&host, &["for-each-ref"]));
    assert_eq!(fs::read_to_string(host.project.path().join(FILE)).unwrap(), "let samples = [42]\n");
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn branch_mutations_do_not_trust_project_protection_overrides() -> Result<()> {
    let mut host = starter();
    fs::write(host.project.path().join("tl.toml"), "[project]\nrequire_clean_git_refs=[]\n").unwrap();
    host.connect().await?;
    for name in ["main", "v1", "v/test"] {
        let run = || preview(host.cli().args(["run", TABLE, "--branch", name]));
        let first = run();
        let tip = run();
        assert!(reject(host.cli().args(["branch", "-d", name])).contains("protected"));
        assert!(
            reject(host.cli().args(["reset", first["commit"].as_str().unwrap(), "--branch", name]))
                .contains("protected")
        );
        assert_eq!(plan(&host, &[TABLE, "--branch", name])["destination"], tip["commit"]);
    }
    host.terminate().await;
    Ok(())
}
