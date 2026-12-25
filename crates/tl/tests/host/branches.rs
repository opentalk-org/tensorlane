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

#[tokio::test]
async fn diff_uses_two_saved_revisions_across_owner_restart() -> Result<()> {
    let mut host = starter();
    host.connect().await?;
    let first = preview(host.cli().args(["run", TABLE]));
    fs::write(host.project.path().join(FILE), "let samples = [42]\n").unwrap();
    preview(host.cli().args(["run", TABLE, "--branch", "experiment"]));
    host.signal("-KILL");
    fs::write(host.project.path().join(FILE), "invalid uncommitted source").unwrap();
    host.connect().await?;
    let diff = |range: &str| preview(host.cli().args(["diff", range]));
    assert_eq!(diff("main..main"), json!([]));
    let changes = diff("main..experiment");
    assert_eq!(changes, diff(&format!("{}..experiment", first["commit"].as_str().unwrap())));
    let changes = changes.as_array().unwrap();
    assert!(changes.iter().any(|change| change["Source"] == "+let samples = [42]\n"));
    assert!(changes.iter().any(|change| change["Operation"]["after"].is_string()));
    assert!(changes.iter().any(|change| change["Output"]["block"] == 0));
    assert!(changes.iter().any(|change| change["Metrics"]["rows"][0] == 3));
    let query = r#"SELECT a.value AS old_value,b.value AS new_value
        FROM "main"."pipeline.tlane:samples" a FULL JOIN "experiment"."pipeline.tlane:samples" b
        ON a._pos=b._pos WHERE a.value IS DISTINCT FROM b.value
        ORDER BY coalesce(a._pos,b._pos)"#;
    let rows = preview(host.cli().args(["sql", query]));
    assert_eq!(rows.as_array().unwrap().len(), 3);
    assert_eq!(rows[0], json!({"old_value":1,"new_value":42}));
    assert_eq!(rows[2]["old_value"], 3);
    assert!(rows[2]["new_value"].is_null());
    assert!(!reject(host.cli().args(["diff", "main..unknown"])).is_empty());
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn pins_resolve_archived_paths_and_remove_only_unique_matches() -> Result<()> {
    let mut host = starter();
    host.connect().await?;
    let old = preview(host.cli().args(["run", TABLE]));
    let commit = old["commit"].as_str().unwrap();
    let column = format!("{TABLE}.value");
    for action in [vec!["pin"], vec!["pin", "rm"]] {
        assert!(
            reject(host.cli().args(["--store", "local"]).args(action).arg(format!("host:project:{column}")))
                .contains("matching alias:project")
        );
    }
    let protected = preview(host.cli().args(["pin", &column]));
    assert_eq!(protected[0]["Pin"]["kind"], "column");
    let pins = preview(host.cli().args([
        "sql",
        "SELECT p.kind FROM pins p JOIN nodes n ON p.lineage_hash=n.id AND p.snapshot_hash=n.snapshot_hash",
    ]));
    assert_eq!(pins, json!([{"kind":"column"}]));
    assert!(protected[0]["Pin"]["canonical_path"].as_str().unwrap().ends_with(&format!(":{column}")));
    assert_eq!(protected[0]["Pin"]["column"], 0);
    assert_eq!(protected[0]["Pin"]["port"], "");
    let id = protected[0]["Pin"]["id"].as_str().unwrap();
    assert_eq!(protected[0]["Pin"]["commit"], commit);
    fs::write(host.project.path().join(FILE), "let renamed = [42]\n").unwrap();
    preview(host.cli().args(["run", "pipeline.tlane:renamed"]));
    assert!(reject(host.cli().args(["pin", TABLE])).contains("unknown pin table"));
    let other = preview(host.cli().args(["pin", &column, "--ref", commit]));
    let entire = preview(host.cli().args(["pin", commit]));
    assert_eq!(entire[0]["Pin"]["kind"], "commit");
    assert!(reject(host.cli().args(["pin", "rm", &column])).contains("one matching"));
    host.signal("-KILL");
    host.connect().await?;
    assert_eq!(preview(host.cli().args(["pin", "ls"])).as_array().unwrap().len(), 3);
    assert_eq!(preview(host.cli().args(["pin", "rm", id])), protected);
    assert_eq!(preview(host.cli().args(["pin", "rm", &column])), other);
    assert_eq!(preview(host.cli().args(["pin", "rm", commit])), entire);
    assert_eq!(preview(host.cli().args(["pin", "ls"])), json!([]));
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn manual_gc_protects_pins_and_other_heads_before_withdrawal() -> Result<()> {
    let mut host = starter();
    fs::write(
        host.project.path().join(FILE),
        "let values=[1,2,3]\nlet samples=sql`SELECT value+1 AS n FROM ${values}`\nlet held=sql`SELECT value+10 AS n,value+20 AS other FROM ${values}`\n",
    )
    .unwrap();
    host.connect().await?;
    let run = preview(host.cli().args(["run", FILE]));
    let held = "pipeline.tlane:held";
    assert!(reject(host.cli().args(["gc", "--drop", "pipeline.tlane:held.n"])).contains("separately stored"));
    preview(host.cli().args(["pin", held]));
    assert!(reject(host.cli().args(["gc", "--drop", "pipeline.tlane:values"])).contains("editable"));
    let cached = plan(&host, &[TABLE]);
    let pin = preview(host.cli().args(["pin", TABLE]));
    let apply = ["gc", "--drop", TABLE];
    assert_eq!(preview(host.cli().args(apply))[0]["Collection"]["protected"], true);
    preview(host.cli().args(["pin", "rm", pin[0]["Pin"]["id"].as_str().unwrap()]));
    preview(host.cli().args(["run", TABLE, "--from", "main", "--branch", "dev"]));
    assert_eq!(preview(host.cli().args(apply))[0]["Collection"]["protected"], true);
    preview(host.cli().args(["branch", "-d", "dev"]));
    let dry = preview(host.cli().args(apply).arg("--dry-run"));
    let field = preview(host.cli().args(["gc", "--dry-run", "--drop", "pipeline.tlane:samples.n"]));
    assert_eq!(field[0]["Collection"]["reclaimable_bytes"], dry[0]["Collection"]["reclaimable_bytes"]);
    assert_eq!(dry[0]["Collection"]["dry_run"], true);
    assert_eq!(dry[0]["Collection"]["protected"], false);
    assert_eq!(plan(&host, &[TABLE])["plan_hash"], cached["plan_hash"]);
    let applied = preview(host.cli().args(apply));
    assert_eq!(applied[0]["Collection"]["protected"], false);
    let bytes = dry[0]["Collection"]["reclaimable_bytes"].as_u64().unwrap();
    assert!(bytes > 0);
    assert_eq!(applied[0]["Collection"]["deleted_bytes"], bytes);
    assert_eq!(preview(host.cli().arg("gc"))[0]["Collection"]["deleted_bytes"], 0);
    assert_eq!(preview(host.cli().arg("log"))[0]["commit"], run["commit"]);
    host.signal("-KILL");
    host.connect().await?;
    let rows = preview(host.cli().args(["sql", r#"SELECT n FROM "pipeline.tlane:held" ORDER BY n"#]));
    assert_eq!(rows, json!([{"n":11},{"n":12},{"n":13}]));
    assert_eq!(preview(host.cli().args(["gc", "--drop", held]))[0]["Collection"]["protected"], true);
    let fresh = preview(host.cli().args(["run", TABLE]));
    assert_eq!(fresh["leases"], 1);
    assert_eq!(preview(host.cli().args(["run", TABLE]))["leases"], 0);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn collection_policy_is_owner_scoped_and_excludes_live_heads() -> Result<()> {
    let mut host = starter();
    fs::write(
        host.project.path().join(FILE),
        "let values=[1,2,3]\nlet samples=sql`SELECT value+1 AS n FROM ${values}`\n",
    )
    .unwrap();
    host.connect().await?;
    let read = || preview(host.cli().args(["gc", "--config", "get"]))[0]["Policy"].clone();
    assert_eq!(read()["mode"], "manual");
    let set = ["gc", "--config", "set"];
    for invalid in [
        r#"{"mode":"manual","foo":1}"#,
        r#"{"mode":"ttl","ttl":-1}"#,
        r#"{"mode":"budget","max_storage":2,"min_break_even":0}"#,
    ] {
        assert!(!reject(host.cli().args(set).arg(invalid)).is_empty());
    }
    let body = r#"{"mode":"ttl","ttl":0,"orphan_grace_s":7200}"#;
    let saved = preview(host.cli().args(set).arg(body))[0]["Policy"].clone();
    assert_eq!(saved["ttl"], 0);
    assert_eq!(saved["orphan_grace_s"], 7200);
    preview(host.cli().args(["run", TABLE, "--branch", "dev"]));
    assert_eq!(preview(host.cli().args(["gc", "--dry-run"])).as_array().unwrap().len(), 1);
    preview(host.cli().args(["branch", "-d", "dev"]));
    host.signal("-KILL");
    host.connect().await?;
    assert_eq!(preview(host.cli().args(["gc", "--config", "get"]))[0]["Policy"], saved);
    let expired = preview(host.cli().arg("gc"));
    assert_eq!(expired[0]["Candidate"]["selected"], false);
    assert_eq!(expired[0]["Candidate"]["reason"], "history or grace period");
    assert_eq!(expired[1]["Collection"]["deleted_bytes"], 0);
    host.terminate().await;
    Ok(())
}

const ADD: &str = "def add(a:int,b:int)->int:\n    return a+b\n";

#[tokio::test]
async fn composite_projection_drops_every_exposed_output_or_none() -> Result<()> {
    let mut host = starter();
    let root = host.project.path().to_owned();
    fs::write(root.join("ops.py"), ADD).unwrap();
    fs::write(
        root.join(FILE),
        "from \"ops.py\" import add\nlet values=[1,2,3]\nlet samples=sql`SELECT value+1 AS n FROM ${values}`\nlet both=samples extend { m=add(samples.n,samples.n) }\n",
    )
    .unwrap();
    // Python leaves need the same lock and codegen step as the SDK harness.
    output(host.cli().args(["check", "--update-lock", "--codegen"]));
    host.connect().await?;
    let both = "pipeline.tlane:both";
    preview(host.cli().args(["run", FILE]));
    let pin = preview(host.cli().args(["pin", TABLE]));
    let apply = ["gc", "--drop", both];
    // One pinned part keeps the whole projection, including the other output.
    let held = preview(host.cli().args(apply));
    assert_eq!(held[0]["Collection"]["protected"], true);
    assert_eq!(held[0]["Collection"]["reclaimable_bytes"], 0);
    preview(host.cli().args(["pin", "rm", pin[0]["Pin"]["id"].as_str().unwrap()]));
    let dry = preview(host.cli().args(apply).arg("--dry-run"));
    assert_eq!(dry[0]["Collection"]["protected"], false);
    let single = preview(host.cli().args(["gc", "--dry-run", "--drop", TABLE]));
    let bytes = dry[0]["Collection"]["reclaimable_bytes"].as_u64().unwrap();
    assert!(bytes > single[0]["Collection"]["reclaimable_bytes"].as_u64().unwrap());
    let applied = preview(host.cli().args(apply));
    assert_eq!(applied[0]["Collection"]["deleted_bytes"], bytes);
    host.signal("-KILL");
    host.connect().await?;
    let fresh = preview(host.cli().args(["run", both]));
    assert!(fresh["leases"].as_u64().unwrap() >= 2);
    let rows = preview(host.cli().args(["sql", r#"SELECT n, m FROM "pipeline.tlane:both" ORDER BY n"#]));
    assert_eq!(rows, json!([{"n":2,"m":4},{"n":3,"m":6},{"n":4,"m":8}]));
    assert_eq!(preview(host.cli().args(["run", both]))["leases"], 0);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn priced_modes_report_cost_evidence_and_failure_expiry_keeps_the_grace_floor() -> Result<()> {
    let mut host = starter();
    let root = host.project.path().to_owned();
    fs::write(root.join("ops.py"), ADD).unwrap();
    fs::write(
        root.join(FILE),
        "from \"ops.py\" import add\nlet values=[1,2,3]\nlet samples=add(values.value,values.value)\n",
    )
    .unwrap();
    output(host.cli().args(["check", "--update-lock", "--codegen"]));
    host.connect().await?;
    preview(host.cli().args(["run", TABLE, "--branch", "dev"]));
    preview(host.cli().args(["branch", "-d", "dev"]));
    let pricing = r#""gc_pricing":{"storage_usd_per_gb_day":1,"worker_usd_per_s":1}"#;
    for mode in [
        r#""mode":"break_even","min_break_even":1000"#,
        r#""mode":"budget","max_storage":0,"min_break_even":0"#,
    ] {
        let body = format!("{{{mode},{pricing},\"keep_failed\":0}}");
        preview(host.cli().args(["gc", "--config", "set", &body]));
        let changes = preview(host.cli().args(["gc", "--dry-run"]));
        let changes = changes.as_array().unwrap();
        let candidate = &changes[0]["Candidate"];
        assert!(candidate["bytes"].as_u64().unwrap() > 0, "{mode}");
        assert!(candidate["break_even_days"].as_f64().unwrap() > 0., "{mode}");
        assert!(candidate["rebuild_usd"].as_f64().is_some(), "{mode}");
        // Grace precedes price and budget rules, even for an empty budget.
        assert_eq!(candidate["selected"], false);
        assert_eq!(candidate["reason"], "history or grace period");
        let summary = &changes.last().unwrap()["Collection"];
        assert_eq!(summary["reclaimable_bytes"], 0);
        assert_eq!(summary["expired_failures"], 0);
    }
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn fast_forward_moves_a_head_to_a_descendant_and_gc_follows_it() -> Result<()> {
    let mut host = starter();
    let pipeline = |values: &str| {
        format!("let values={values}\nlet samples=sql`SELECT value+1 AS n FROM ${{values}}`\n")
    };
    fs::write(host.project.path().join(FILE), pipeline("[1,2,3]")).unwrap();
    host.connect().await?;
    let main = preview(host.cli().args(["run", FILE]))["commit"].as_str().unwrap().to_owned();
    // An uncommitted edit: the dev commit has a dirty Git provenance.
    fs::write(host.project.path().join(FILE), pipeline("[5,6,7]")).unwrap();
    let dev = preview(host.cli().args(["run", FILE, "--from", "main", "--branch", "dev"]));
    let dev = dev["commit"].as_str().unwrap().to_owned();
    let forward = |name: &str, to: &str| {
        let mut cli = host.cli();
        cli.args(["branch", name, "--fast-forward", to]);
        cli
    };
    let backwards = reject(&mut forward("dev", &main));
    assert!(backwards.contains(&format!("dev head {dev} is not an ancestor of {main}")), "{backwards}");
    // A store-protected destination takes only a clean Git revision.
    preview(host.cli().args(["gc", "--config", "set", r#"{"mode":"manual","protect_branches":["main"]}"#]));
    assert!(reject(&mut forward("main", "dev")).contains("clean Git"));
    preview(host.cli().args(["gc", "--config", "set", r#"{"mode":"manual"}"#]));
    let drop = ["gc", "--dry-run", "--drop", TABLE, "--branch", "dev"];
    assert_eq!(preview(host.cli().args(drop))[0]["Collection"]["protected"], false);
    let moved = json!({"branch":"main","commit":dev});
    assert_eq!(preview(&mut forward("main", "dev")), moved);
    // The moved head is a GC root for dev's outputs, and repeating is a no-op.
    assert_eq!(preview(host.cli().args(drop))[0]["Collection"]["protected"], true);
    assert_eq!(preview(&mut forward("main", &dev)), moved);
    preview(host.cli().args(["branch", "-d", "dev"]));
    host.signal("-KILL");
    host.connect().await?;
    assert_eq!(preview(host.cli().arg("log"))[0]["commit"], dev.as_str());
    let rows = preview(host.cli().args(["sql", r#"SELECT n FROM "pipeline.tlane:samples" ORDER BY n"#]));
    assert_eq!(rows, json!([{"n":6},{"n":7},{"n":8}]));
    assert_eq!(preview(host.cli().args(["run", TABLE]))["leases"], 0);
    host.terminate().await;
    Ok(())
}
