//! Pipelines on this machine, with SQL, Python and Rust.
use serde_json::json;

use crate::desk::{Desk, LEAF, PYTHON, SQL, python};

#[test]
fn a_query_runs_once_and_its_versions_are_kept() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    let plan = desk.tl("plan q.tlane:big").ok();
    assert!(plan.contains("q.tlane:big") && plan.contains("0 cached, 2 stages"), "{plan}");
    let cold = desk.run("q.tlane:big");
    assert_eq!((&cold["status"], &cold["leases"]), (&json!("succeeded"), &json!(2)));
    let warm = desk.run("q.tlane:big");
    assert_eq!((&warm["leases"], &warm["completed_rows"]), (&json!(0), &json!(0)), "{warm}");
    assert_eq!(warm["commit"], cold["commit"]);
    let rows = desk.sql("SELECT id, m FROM \"q.tlane:big\"", &[]);
    assert_eq!(rows, json!([{"id": 2, "m": 50}]));

    let commit = cold["commit"].as_str().unwrap();
    assert!(desk.tl("log").ok().contains(commit));
    desk.tl("tag v1").ok();
    assert!(desk.tl("tag").ok().contains("v1"));
    let pin = desk.tl("pin q.tlane:big").ok();
    let pin = pin.split_whitespace().next().unwrap();
    assert!(desk.tl("pin ls").ok().contains(pin));
    desk.tl("--branch exp/a run q.tlane:big").ok();
    let branches = desk.tl("branch").ok();
    assert!(branches.contains("main") && branches.contains("exp/a"), "{branches}");
    let share = desk.tl("share q.tlane:big").ok();
    desk.tl(&format!("share revoke {}", share.trim())).ok();
    desk.tl("gc").ok();
    let rows = desk.sql("SELECT m FROM \"q.tlane:big\" FOR VERSION AS OF 'v1'", &[]);
    assert_eq!(rows, json!([{"m": 50}]), "collection keeps what is in use");
    desk.tl(&format!("unpin {pin}")).ok();
}

#[test]
fn a_detached_run_goes_on_by_itself() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.tl("run q.tlane:big --detach").ok();
    desk.tl("wait --timeout 20s").ok();
    assert_eq!(desk.sql("SELECT m FROM \"q.tlane:big\"", &[]), json!([{"m": 50}]));
}

#[test]
fn external_rows_are_edited_from_outside() {
    let desk = Desk::new();
    let source = "external notes: { key id: str, n: int }\n\
         let twice = sql`SELECT id, n * 2 AS n FROM ${notes}`\n";
    desk.write("n.tlane", source);
    desk.tl("check --update-lock").ok();
    desk.run("n.tlane:twice");
    desk.feed("edit n.tlane:notes append", "{\"id\":\"a\",\"n\":4}\n{\"id\":\"b\",\"n\":1}\n").ok();
    desk.feed("edit n.tlane:notes upsert", "{\"id\":\"a\",\"n\":5}").ok();
    desk.feed("edit n.tlane:notes delete", "{\"id\":\"b\"}").ok();
    desk.run("n.tlane:twice");
    assert_eq!(desk.sql("SELECT id, n FROM \"n.tlane:twice\"", &[]), json!([{"id": "a", "n": 10}]));
}

#[test]
fn python_functions_run_fail_and_are_retried() {
    let Some(python) = python() else { return };
    let desk = Desk::new();
    desk.write("leaf.py", LEAF);
    desk.write("p.tlane", PYTHON);
    desk.tl("check --codegen --update-lock").ok();
    let cold = desk.run("p.tlane:answer");
    assert_eq!((&cold["status"], &cold["completed_rows"]), (&json!("succeeded"), &json!(9)));
    assert_eq!(desk.run("p.tlane:answer")["leases"], 0);
    let rows = desk.sql("SELECT value FROM \"p.tlane:answer\" ORDER BY _pos", &[]);
    assert_eq!(rows, json!([{"value": 4}, {"value": 8}, {"value": 12}]));

    let broken = desk.folder().join("broken");
    std::fs::write(&broken, "").unwrap();
    let check = format!(
        "from pathlib import Path\ndef check(x: int) -> int:\n    \
         if x == 2 and Path({:?}).exists():\n        raise ValueError(\"two is broken\")\n    return x\n",
        broken.to_str().unwrap()
    );
    desk.write("check.py", &check);
    desk.write("c.tlane", "from \"check.py\" import check\nlet n = [1, 2, 3]\nlet ok = check(n.value)\n");
    desk.tl("run c.tlane:ok").failed();
    assert_eq!(
        desk.sql("SELECT message FROM errors", &[]),
        json!([{"message": "ValueError: two is broken"}])
    );
    std::fs::remove_file(broken).unwrap();
    assert_eq!(desk.tl("--json retry").json()["leases"], 1, "only the failed row runs again");
    // Without the setting the worker uses the environment of this checkout, and it finds the same results.
    let mut named = desk.command("--json run c.tlane:ok");
    named.env("TL_WORKER_PYTHON", python);
    assert_eq!(crate::desk::finish(named, "").json()["leases"], 0);
}

#[test]
fn actors_keep_their_state_between_calls() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.write(
        "a.py",
        "class Sum:\n    def __init__(self, start: float):\n        self.total = start\n\
         \x20   def __call__(self, x: float) -> float:\n        self.total += x\n        return self.total\n",
    );
    desk.write(
        "a.tlane",
        "from \"a.py\" import Sum\ndeterministic actor acc = Sum(start = 10.0)\n\
         let first = [1.0, 2.0]\nlet second = [5.0]\nlet one = acc(first.value)\nlet two = acc(second.value)\n",
    );
    desk.tl("check --codegen --update-lock").ok();
    desk.run("a.tlane:two");
    let rows = desk.sql("SELECT value FROM \"a.tlane:one\" ORDER BY _pos", &[]);
    assert_eq!(rows, json!([{"value": 11.0}, {"value": 13.0}]));
    assert_eq!(desk.sql("SELECT value FROM \"a.tlane:two\"", &[]), json!([{"value": 18.0}]));
}

#[test]
fn rust_functions_are_built_and_run() {
    let desk = Desk::new();
    desk.write("ops.rs", "pub fn triple(x: i64) -> i64 { if x == 9 { panic!(\"nine\") } x * 3 }\n");
    desk.write("r.tlane", "from \"ops.rs\" import triple\nlet n = [1, 2]\nlet r = triple(n.value)\n");
    assert_eq!(desk.run("r.tlane:r")["status"], "succeeded");
    assert_eq!(desk.run("r.tlane:r")["leases"], 0);
    let rows = desk.sql("SELECT value FROM \"r.tlane:r\" ORDER BY _pos", &[]);
    assert_eq!(rows, json!([{"value": 3}, {"value": 6}]));
    desk.write("r.tlane", "from \"ops.rs\" import triple\nlet n = [1, 9]\nlet r = triple(n.value)\n");
    desk.tl("run r.tlane:r").failed();
    assert_eq!(desk.sql("SELECT message FROM errors", &[]), json!([{"message": "nine"}]));
}

#[test]
fn a_build_of_rust_sees_no_credentials() {
    let desk = Desk::new();
    desk.write(
        "ops/Cargo.toml",
        "[package]\nname = \"ops\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    );
    desk.write("ops/Cargo.lock", "version = 4\n\n[[package]]\nname = \"ops\"\nversion = \"0.1.0\"\n");
    let build = "fn main() {\n    for (name, _) in std::env::vars() {\n        \
                 assert!(!name.starts_with(\"AWS_\") && name != \"DATABASE_URL\", \"{name} leaked\");\n    }\n}\n";
    desk.write("ops/build.rs", build);
    desk.write("ops/src/lib.rs", "pub fn triple(x: i64) -> i64 { x * 3 }\n");
    desk.write("r.tlane", "from \"ops/src/lib.rs\" import triple\nlet n = [1, 2]\nlet r = triple(n.value)\n");
    let run = || {
        let mut command = desk.command("--json run r.tlane:r");
        command.env("AWS_SECRET_ACCESS_KEY", "hush").env("DATABASE_URL", "postgres://hush");
        crate::desk::finish(command, "").json()
    };
    assert_eq!(run()["status"], "succeeded");
    assert_eq!(
        desk.sql("SELECT value FROM \"r.tlane:r\" ORDER BY _pos", &[]),
        json!([{"value": 3}, {"value": 6}])
    );
}
