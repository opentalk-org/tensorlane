mod actors;
mod origins;
mod pairs;
mod spreads;
use super::*;
use serde_json::{Value, json};

const FILE: &str = "pipeline.tlane";
const TABLE: &str = "pipeline.tlane:samples";

fn output(cmd: &mut Command) -> Vec<u8> {
    let result = cmd.output().unwrap();
    assert!(result.status.success(), "{cmd:?} {result:?}");
    result.stdout
}

fn starter() -> Host {
    let host = Host::new();
    // Test roots sit under a guard marker that forbids implicit nested
    // repositories, so initialize Git explicitly before `tl init`.
    output(Command::new("git").current_dir(host.project.path()).args(["init", "-q"]));
    output(host.cli().arg("init"));
    host
}

fn preview(cmd: &mut Command) -> Value {
    serde_json::from_slice(&output(cmd.arg("--json"))).unwrap()
}

pub(super) fn plan(host: &Host, args: &[&str]) -> Value {
    preview(host.cli().args(["plan"]).args(args))
}

fn reject(cmd: &mut Command) -> String {
    let result = cmd.arg("--json").output().unwrap();
    assert!(!result.status.success(), "{cmd:?} {result:?}");
    let error: Value = serde_json::from_slice(&result.stdout).unwrap();
    error["error"].as_str().unwrap().to_owned()
}

fn git(host: &Host, args: &[&str]) -> Vec<u8> {
    output(Command::new("git").current_dir(host.project.path()).args(args))
}

#[tokio::test]
async fn preview_never_captures_or_mutates_git() -> Result<()> {
    let mut host = starter();
    let first = plan(&host, &[TABLE]);
    host.connect().await?;
    let hash = &first["plan_hash"];
    assert_eq!(hash.as_str().unwrap().len(), 64);
    assert_eq!(first["nodes"][0]["name"], TABLE);
    assert_eq!(first["stages"][0]["volume"]["Exact"]["rows_upper_bound"], 3);
    assert!(first["seed"].is_null() && first["destination"].is_null());
    assert_eq!(hash, &plan(&host, &[FILE])["plan_hash"]);
    let text = String::from_utf8(output(host.cli().args(["plan", FILE, "samples"]))).unwrap();
    assert!(text.contains(hash.as_str().unwrap()) && text.contains("New"));
    let root = host.project.path().to_path_buf();
    assert!(!root.join(".git/index").exists());
    assert!(git(&host, &["for-each-ref"]).is_empty());
    git(&host, &["add", "."]);
    git(&host, &["-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-qm", "initial"]);
    let refs = git(&host, &["for-each-ref"]);
    let index = fs::read(root.join(".git/index")).unwrap();
    assert_eq!(hash, &plan(&host, &[FILE, "samples"])["plan_hash"]);
    fs::write(root.join(FILE), "// comment\nlet samples = [1, 2, 3]\n").unwrap();
    assert_eq!(hash, &plan(&host, &[TABLE])["plan_hash"]);
    fs::write(root.join(FILE), "let samples = [1, 2, 4]\n").unwrap();
    assert_ne!(hash, &plan(&host, &[TABLE])["plan_hash"]);
    assert_eq!(refs, git(&host, &["for-each-ref"]));
    assert_eq!(index, fs::read(root.join(".git/index")).unwrap());
    assert!(!root.join("tl.lock").exists());
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn presets_overrides_and_ignored_config_use_the_frozen_selection() -> Result<()> {
    let mut host = starter();
    let root = host.project.path().to_path_buf();
    fs::write(
        root.join("tl.toml"),
        r#"
[project]
branch = "project"
[run.quick]
targets = ["pipeline.tlane:samples"]
branch = "preset"
cache = "REFRESH pipeline.tlane:samples"
"#,
    )
    .unwrap();
    assert_eq!(plan(&host, &[FILE])["branch"], "project");
    host.connect().await?;
    fs::write(root.join("tl.local.toml"), "branch = 'local'").unwrap();
    assert_eq!(plan(&host, &[FILE])["branch"], "local");
    let preset = plan(&host, &["quick"]);
    assert_eq!(preset["branch"], "preset");
    assert_eq!(preset["nodes"][0]["reasons"], json!(["RefreshSlice"]));
    let explicit = preview(host.cli().env("TL_BRANCH", "environment").args([
        "plan",
        "quick",
        "--branch",
        "explicit",
        "--cache",
        "UNREFRESH *",
    ]));
    assert_eq!(explicit["branch"], "explicit");
    assert_ne!(explicit["plan_hash"], preset["plan_hash"]);
    fs::remove_file(root.join("tl.local.toml")).unwrap();
    fs::write(root.join(".gitignore"), "tl.toml\n.tensorlane/\n").unwrap();
    assert_eq!(plan(&host, &[FILE])["branch"], "main");
    assert!(reject(host.cli().args(["plan", "quick"])).contains("preset"));
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn ordered_cache_validation_and_session_recovery() -> Result<()> {
    let mut host = starter();
    let a = "REFRESH pipeline.tlane:samples WHERE _pos = 1";
    let b = "UNREFRESH pipeline.tlane:samples WHERE _pos = 2";
    let ab = plan(&host, &[TABLE, "--cache", &format!("{a}; {b}")]);
    host.connect().await?;
    let ba = plan(&host, &[TABLE, "--cache", &format!("{b}; {a}")]);
    assert_ne!(ab["plan_hash"], ba["plan_hash"]);
    for predicate in [
        r#""pipeline.tlane:samples".value = 1"#,
        r#"value IN (WITH "x:y" AS (SELECT 2 AS value) SELECT value FROM "x:y")"#,
    ] {
        plan(&host, &[TABLE, "--cache", &format!("REFRESH {TABLE} WHERE {predicate}")]);
    }
    for args in [
        vec![FILE, "--cache", "REFRESH pipeline.tlane:samples WHERE value IN (SELECT value FROM __target)"],
        vec!["unknown"],
        vec!["../pipeline.tlane"],
        vec![FILE, "bad"],
        vec![TABLE, "samples"],
        vec![FILE, "--from", "missing"],
        vec![FILE, "--branch", "../bad"],
        vec![FILE, "--cache", "REFRESH pipeline.tlane:samples WHERE absent = 0"],
        vec![FILE, "--cache", "REFRESH pipeline.tlane:samples WHERE _pos >"],
        vec![FILE, "--cache", "REFRESH pipeline.tlane:samples WHERE true) LIMIT (1"],
        vec![
            FILE,
            "--cache",
            r#"REFRESH pipeline.tlane:samples WHERE value IN (SELECT value FROM "pipeline.tlane:samples")"#,
        ],
        vec![FILE, "--cache", "REFRESH missing"],
        vec![TABLE, "--cache", "KEEP "],
    ] {
        assert!(!reject(host.cli().arg("plan").args(args)).is_empty());
    }
    assert_eq!(ab, plan(&host, &[TABLE, "--cache", &format!("{a}; {b}")]));
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn nested_pipeline_dynamic_edges_and_custom_store_isolation() -> Result<()> {
    let mut host = starter();
    let dir = host.project.path().join("nested");
    fs::create_dir(&dir).unwrap();
    fs::write(
        dir.join("ops.py"),
        r#"from typing import Iterator
def expand(x: int) -> list[int]:
    return [x, x]
def serve(rows: Iterator[int]) -> Iterator[int]:
    yield from rows
"#,
    )
    .unwrap();
    fs::write(
        dir.join("ops.tlane"),
        r#"from "nested/ops.py" import expand, serve
let inputs = [1,2,3]
let more = expand(inputs.value)
let delivered = serve(more.value group all, @order="ready")
"#,
    )
    .unwrap();
    host.root = host.project.path().join("custom");
    let run = || {
        preview(host.cli().current_dir(&dir).arg("--store").arg(&host.root).args([
            "plan",
            "ops.tlane",
            "more",
            "delivered",
        ]))
    };
    let first = run();
    assert_eq!(first["targets"], json!(["nested/ops.tlane:more", "nested/ops.tlane:delivered"]));
    assert!(
        first["stages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["volume"]["Dynamic"]["blocked_by"] == json!(["nested/ops.tlane:more"]))
    );
    assert_eq!(first, run());
    host.connect().await?;
    let other = starter();
    let message = reject(other.cli().arg("--store").arg(&host.root).args(["plan", FILE]));
    assert!(message.contains("different project"), "{message}");
    host.terminate().await;
    Ok(())
}

#[test]
fn store_path_cannot_write_into_git_or_through_a_link() {
    let host = starter();
    let root = host.project.path();
    let destination = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(destination.path(), &host.root).unwrap();
    for store in [".git/new", ".", ".tensorlane/nested"] {
        reject(host.cli().args(["--store", store, "plan", FILE]));
    }
    assert!(!root.join(".git/new").exists());
    assert!(!root.join("host.lock").exists());
    assert!(!destination.path().join("nested").exists());
}

#[tokio::test]
async fn editable_starts_empty_and_file_versions_are_dynamic_and_selected() -> Result<()> {
    let mut host = starter();
    let root = host.project.path().to_owned();
    fs::write(
        root.join(FILE),
        r#"
external rows: { key id: str, amount: float }
let numbers: int = jsonl("data.jsonl")
let absent: int = parquet("absent.parquet")
"#,
    )
    .unwrap();
    host.update_lock();
    let empty = plan(&host, &[FILE, "rows"]);
    assert_eq!(empty["stages"][0]["volume"]["Exact"]["rows_upper_bound"], 0);
    assert_eq!(empty["cached"], 0);
    host.connect().await?;
    assert!(reject(host.cli().args(["plan", FILE, "absent"])).contains("verified external input"));
    fs::write(root.join("data.jsonl"), "{\"value\":1}\n").unwrap();
    let file = plan(&host, &[FILE, "numbers"]);
    assert!(file["est_usd"].is_null() && file["est_worker_s"].is_null());
    assert_eq!(file["stages"][0]["volume"], json!({"Dynamic":{"blocked_by":[]}}));
    fs::write(root.join("data.jsonl"), "{\"value\":2}\n").unwrap();
    assert_ne!(file["plan_hash"], plan(&host, &[FILE, "numbers"])["plan_hash"]);
    assert_eq!(empty, plan(&host, &[FILE, "rows"]));
    let numbers = plan(&host, &[FILE, "numbers"]);
    fs::write(root.join(FILE), r#"let numbers: str = jsonl("data.jsonl")"#).unwrap();
    host.update_lock();
    assert_ne!(numbers["plan_hash"], plan(&host, &[FILE, "numbers"])["plan_hash"]);
    fs::write(root.join(FILE), r#"let trial = loop(max_iters=2){ let a=jsonl("data.jsonl") }"#).unwrap();
    host.update_lock();
    let trial = plan(&host, &[FILE]);
    fs::write(root.join("data.jsonl"), "{\"value\":3}\n").unwrap();
    assert_ne!(trial["plan_hash"], plan(&host, &[FILE])["plan_hash"]);
    fs::remove_file(root.join("data.jsonl")).unwrap();
    assert!(reject(host.cli().args(["plan", FILE])).contains("verified external input"));
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn large_summary_streams_across_the_credit_window() -> Result<()> {
    let mut host = starter();
    let source: String = (0..640).map(|i| format!("let out{i}{} = [{i}]\n", "x".repeat(900))).collect();
    fs::write(host.project.path().join(FILE), source).unwrap();
    let result = plan(&host, &[FILE]);
    host.connect().await?;
    assert_eq!(result["nodes"].as_array().unwrap().len(), 640);
    assert!(serde_json::to_vec(&result).unwrap().len() > tl_api::FRAME_BYTES);
    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn locked_rust_preview_rechecks_pins_without_updating_them() -> Result<()> {
    let mut host = starter();
    let dir = host.project.path().to_owned();
    fs::write(dir.join("tl.toml"), "[rust]\n").unwrap();
    fs::write(dir.join("Cargo.toml"), "[package]\nname='demo'\nversion='1.0.0'\nedition='2024'").unwrap();
    fs::create_dir(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "pub fn twice(x:i64)->i64 {x*2}").unwrap();
    fs::write(dir.join(FILE), "from \"src/lib.rs\" import twice\nlet a=[1,2] let b=twice(a.value)").unwrap();
    let offline = |host: &Host| {
        let mut cmd = host.cli();
        cmd.env("CARGO_NET_OFFLINE", "true").env("GIT_ALLOW_PROTOCOL", "file");
        cmd
    };
    let args = ["--locked", "plan", FILE, "b"];
    reject(offline(&host).args(args));
    host.connect().await?;
    assert!(!dir.join("tl.lock").exists());
    output(offline(&host).args(["check", "--update-lock"]));
    let before = fs::read_to_string(dir.join("tl.lock")).unwrap();
    let result = preview(offline(&host).args(args));
    assert_eq!(result["stages"].as_array().unwrap().len(), 2);
    assert_eq!(before, fs::read_to_string(dir.join("tl.lock")).unwrap());
    fs::write(dir.join("Cargo.lock"), "version=4").unwrap();
    reject(offline(&host).args(args));
    assert_eq!(fs::read_to_string(dir.join("Cargo.lock")).unwrap(), "version=4");
    assert_eq!(before, fs::read_to_string(dir.join("tl.lock")).unwrap());
    assert!(!dir.join("target").exists());
    host.terminate().await;
    Ok(())
}

/// A predicate refresh of one tuple port republishes both aligned ports.
/// Their sealed change must name a real port, or planning reports PlanStale.
#[tokio::test]
async fn predicate_refresh_of_a_tuple_port_reseals_both_ports() -> Result<()> {
    let mut host = starter();
    let root = host.project.path();
    let source = |n: u32| {
        let code = format!("def f(x: int) -> tuple[int, int]:\n    return x + {n}, x * {n}\n");
        fs::write(root.join("pair.py"), code).unwrap();
        output(host.cli().args(["check", "--update-lock", "--codegen"]));
    };
    let flow = "from \"pair.py\" import f\nlet input = [2, 0, 3, 2]\nlet (a, b) = f(input.value)\n";
    fs::write(root.join("pair.tlane"), flow).unwrap();
    source(0);
    assert_eq!(preview(host.cli().args(["run", "pair.tlane", "a", "b"]))["status"], "succeeded");
    source(2);
    let cache = "KEEP pair.tlane:a; REFRESH pair.tlane:a WHERE _pos = 0";
    let refreshed = preview(host.cli().args(["run", "pair.tlane:a", "--cache", cache]));
    assert_eq!(refreshed["status"], "succeeded", "{refreshed}");
    for (port, expected) in [("a", [4, 0, 3, 2]), ("b", [4, 0, 0, 0])] {
        let sql = format!(r#"SELECT value FROM "pair.tlane:{port}" ORDER BY _pos"#);
        let rows = preview(host.cli().args(["sql", &sql]));
        let values: Vec<i64> =
            rows.as_array().unwrap().iter().map(|r| r["value"].as_i64().unwrap()).collect();
        assert_eq!(values, expected, "{port}");
    }
    host.connect().await?;
    host.terminate().await;
    Ok(())
}

/// UNREFRESH restores a base that was never published. The refreshed run
/// must not report a change relative to it, or the planner rejects the seal.
#[tokio::test]
async fn refresh_with_a_partial_undo_seals_against_the_published_prior() -> Result<()> {
    let mut host = starter();
    let root = host.project.path();
    let source = |n: u32| {
        fs::write(root.join("undo.py"), format!("def f(x: int) -> int:\n    return x + {n}\n")).unwrap();
        output(host.cli().args(["check", "--update-lock", "--codegen"]));
    };
    fs::write(
        root.join("undo.tlane"),
        "from \"undo.py\" import f\nlet input = [2, 0, 3, 2]\nlet out = f(input.value)\n",
    )
    .unwrap();
    source(10);
    assert_eq!(preview(host.cli().args(["run", "undo.tlane:out"]))["status"], "succeeded");
    source(20);
    for (cache, expected) in [
        ("KEEP undo.tlane:out; REFRESH undo.tlane:out WHERE _pos = 3", [12, 10, 13, 22]),
        ("REFRESH undo.tlane:out WHERE _pos = 0; UNREFRESH undo.tlane:out WHERE _pos = 3", [22, 10, 13, 12]),
    ] {
        let run = preview(host.cli().args(["run", "undo.tlane:out", "--cache", cache]));
        assert_eq!(run["status"], "succeeded", "{run}");
        let rows = preview(host.cli().args(["sql", r#"SELECT value FROM "undo.tlane:out" ORDER BY _pos"#]));
        let values: Vec<i64> =
            rows.as_array().unwrap().iter().map(|r| r["value"].as_i64().unwrap()).collect();
        assert_eq!(values, expected, "{cache}");
    }
    host.connect().await?;
    host.terminate().await;
    Ok(())
}

mod branches;
mod loop_keep;
#[path = "observation.rs"]
mod observation;
mod refresh;
