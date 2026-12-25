//! Workbench Changes: a commit's changes are `tl diff parent..commit`; the
//! checkout (Local changes) compares through the same operation.
use super::plan::fixture;
use super::*;

const FIRST: &str = "let first = [1, 2, 3]\nlet second = [4, 5, 6]\n";
const SECOND: &str = "let first = [1, 2, 3]\nlet second = [4, 5, 7, 8]\nlet third = [9]\n";
const HELPER: &str = "def scale(x):\n    return x * 2\n";

/// `from` and `to` as the shared `Changes` operation spells them.
async fn changes(f: &plan::Fixture, mut body: Value) -> Result<Value> {
    body["branch"] = json!("main");
    f.owner.changes(&f.caller, serde_json::from_value(body).map_err(runtime)?).await
}

/// `tl diff a..b`: its source patch and the operations it reports.
async fn tl_diff(f: &plan::Fixture, a: &str, b: &str) -> Result<(String, Vec<String>)> {
    let request = tl_api::Maintenance::Diff { range: format!("{a}..{b}") };
    let mut rx = f.owner.maintenance(&f.caller, request).await?;
    let (mut patch, mut operations) = (String::new(), Vec::new());
    while let Some(change) = rx.recv().await.transpose()? {
        match change {
            tl_api::Change::Source(line) => patch.push_str(&line),
            tl_api::Change::Operation { lineage, .. } => operations.push(lineage),
            _ => {}
        }
    }
    Ok((patch, operations))
}

fn write(f: &plan::Fixture, path: &str, text: &str) {
    let path = f.checkout.join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

#[test]
fn a_commits_changes_are_tl_diff_of_its_parent() -> Result<()> {
    on_worker_stack(async {
        let f = fixture()?;
        write(&f, "flow.tlane", FIRST);
        write(&f, "README.md", "not a source\n");
        let parent = f.run("first").await?;
        write(&f, "flow.tlane", SECOND);
        write(&f, "ops/helper.py", HELPER);
        write(&f, "README.md", "still not a source\n");
        let commit = f.run("second").await?;

        let answer = changes(&f, json!({"from":{"Commit":parent},"to":{"Commit":commit}})).await?;
        let (patch, operations) = tl_diff(&f, &parent, &commit).await?;
        let files = answer["files"].as_array().unwrap();
        let paths: Vec<&str> = files.iter().map(|f| f["path"].as_str().unwrap()).collect();
        // Every changed file is listed, README included; Git's order.
        assert_eq!(paths, ["README.md", "flow.tlane", "ops/helper.py"], "{answer}");
        assert_eq!(files[1]["status"], "M");
        assert_eq!(files[2]["status"], "A");
        assert_eq!(answer["truncated"], false);

        // Every file's hunks, in list order, are the body of the `tl diff` patch,
        // and its counts are that patch's added and removed lines.
        let body = |text: &str| -> Vec<String> {
            text.lines()
                .filter(|l| {
                    l.starts_with([' ', '+', '-', '\\']) && !l.starts_with("+++ ") && !l.starts_with("--- ")
                })
                .map(String::from)
                .collect()
        };
        // The `tl diff` patch covers the sources and manifests; README is listed only here.
        let mut lines = Vec::new();
        for file in files.iter().filter(|f| f["path"] != "README.md") {
            let page = changes(
                &f,
                json!({"from":{"Commit":parent},"to":{"Commit":commit},
            "file":{"path":file["path"]}}),
            )
            .await?;
            assert!(page["next"].is_null(), "{page}");
            let own: Vec<String> = page["hunks"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|h| h["lines"].as_array().unwrap().iter().map(|l| l.as_str().unwrap().to_owned()))
                .collect();
            let count = |sign: char| own.iter().filter(|l| l.starts_with(sign)).count();
            assert_eq!(file["added"], count('+'), "{file}");
            assert_eq!(file["removed"], count('-'), "{file}");
            lines.extend(own);
        }
        assert_eq!(lines, body(&patch));

        // Both texts come with the first page; an added file has no old text.
        let page = changes(
            &f,
            json!({"from":{"Commit":parent},"to":{"Commit":commit},
        "file":{"path":"ops/helper.py"}}),
        )
        .await?;
        assert!(page["before"].is_null());
        assert_eq!(page["after"]["text"], HELPER);

        // The data section lists exactly the operations `tl diff` reports.
        let mut listed: Vec<String> = answer["data"]["operations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["node"].as_str().unwrap().to_owned())
            .collect();
        let mut expected = operations;
        listed.sort();
        expected.sort();
        assert!(!listed.is_empty());
        assert_eq!(listed, expected);
        assert!(answer["data"]["outputs"].as_array().is_some_and(|o| !o.is_empty()), "{answer}");

        // The first commit compares with nothing: every file is added.
        let root = changes(&f, json!({"from":"Empty","to":{"Commit":parent}})).await?;
        let flow = root["files"].as_array().unwrap().iter().find(|f| f["path"] == "flow.tlane").cloned();
        assert_eq!(flow.map(|f| f["status"].clone()), Some(json!("A")), "{root}");
        assert!(root["data"].is_null());
        Ok(())
    })
}

#[test]
fn local_changes_compare_the_checkout_with_the_head() -> Result<()> {
    on_worker_stack(async {
        let f = fixture()?;
        write(&f, "flow.tlane", FIRST);
        let head = f.run("first").await?;
        write(&f, "flow.tlane", SECOND);
        let planned = f.plans(None).await?;
        let answer = changes(&f, json!({"from":{"Commit":head},"to":planned["source"]})).await?;
        assert_eq!(answer["files"][0]["path"], "flow.tlane", "{answer}");
        assert_eq!(answer["files"][0]["added"], 2);
        assert!(answer["to"].is_null());
        // The checkout's data has not been computed: the plan describes it.
        assert!(answer["data"].is_null());
        let page = changes(
            &f,
            json!({"from":{"Commit":head},"to":planned["source"],
        "file":{"path":"flow.tlane"}}),
        )
        .await?;
        assert_eq!(page["before"]["text"], FIRST);
        assert_eq!(page["after"]["text"], SECOND);
        // Local changes are only ever the new side.
        let reversed = changes(&f, json!({"from":planned["source"],"to":{"Commit":head}})).await;
        assert!(reversed.is_err());
        Ok(())
    })
}

#[test]
fn unknown_revisions_are_rejected() -> Result<()> {
    on_worker_stack(async {
        let f = fixture()?;
        write(&f, "flow.tlane", FIRST);
        let head = f.run("first").await?;
        let unknown = changes(&f, json!({"from":{"Commit":"0".repeat(64)},"to":{"Commit":head}})).await;
        assert!(unknown.is_err());
        // A branch name is not a revision here: the view names commits.
        let named = changes(&f, json!({"from":"Empty","to":{"Commit":"main"}})).await.unwrap_err();
        assert!(named.to_string().contains("unknown commit"), "{named}");
        let escape =
            changes(&f, json!({"from":"Empty","to":{"Commit":head},"file":{"path":"../etc/passwd"}})).await;
        assert!(escape.is_err());
        Ok(())
    })
}

/// Which changed files can change results is the compiler's call: the
/// project lock can, a README cannot, whatever their names suggest.
#[test]
fn changed_files_say_whether_they_can_change_results() -> Result<()> {
    on_worker_stack(async {
        let f = fixture()?;
        write(&f, "flow.tlane", FIRST);
        write(&f, "README.md", "docs\n");
        write(&f, "tl.lock", "[deps]\n");
        let parent = f.run("first").await?;
        write(&f, "tl.lock", "# reviewed\n[deps]\n");
        write(&f, "README.md", "more docs\n");
        let commit = f.run("second").await?;
        let answer = changes(&f, json!({"from":{"Commit":parent},"to":{"Commit":commit}})).await?;
        let file = |path: &str| {
            let files = answer["files"].as_array().unwrap();
            files.iter().find(|f| f["path"] == path).cloned().unwrap_or_else(|| panic!("{path}: {answer}"))
        };
        assert_eq!(file("tl.lock")["affects"], true, "{answer}");
        assert_eq!(file("tl.lock")["roles"], json!(["lock", "lock"]));
        assert_eq!(file("README.md")["affects"], false);
        assert_eq!(file("README.md")["roles"], json!(["other", "other"]));
        assert_eq!(answer["roles_errors"], json!([null, null]));
        Ok(())
    })
}
