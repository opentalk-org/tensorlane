//! Plans and runs on a local store.
use serde_json::{Value, json};

use crate::tl::Desk;

fn values(desk: &Desk, table: &str) -> Value {
    desk.sql(&format!("SELECT value FROM \"a.tlane:{table}\" ORDER BY value"))
}

#[test]
fn a_run_follows_its_plan_and_the_next_one_is_cached() {
    let desk = Desk::started();
    desk.append(&[("a", 1), ("b", 2)]);
    let plan = desk.tl("--json plan a.tlane:b").json();
    let hash = plan["plan_hash"].as_str().unwrap();
    assert!(desk.tl("plan a.tlane b").ok().contains(&format!("plan_hash {hash}")));
    let stale = desk.tl(&format!("--json run a.tlane:b --plan {}", "0".repeat(64)));
    assert!(stale.code == 1 && stale.out.contains("PlanStale"), "{}", stale.out);

    let ran = desk.tl(&format!("--json run a.tlane:b --plan {hash} -m why")).json();
    assert_eq!((&ran["status"], &ran["plan_hash"]), (&json!("succeeded"), &json!(hash)));
    assert_eq!(values(&desk, "b"), json!([{"value": 3}, {"value": 5}]));
    assert_eq!(desk.tl("--json log -n 1").json()[0]["run_message"], "why");

    let again = desk.tl("--json run a.tlane:b").json();
    assert_ne!(again["run_id"], ran["run_id"]);
    assert_eq!((&again["leases"], &again["status"]), (&json!(0), &json!("succeeded")), "no work is left");
    assert_eq!(desk.tl("--json status").json()["status"], "succeeded");
    assert!(desk.tl("status").ok().contains("succeeded"));

    // The source of an earlier version is still known.
    let commit = ran["commit"].as_str().unwrap();
    let schema = desk.tl(&format!("--json schema --commit {commit}")).json();
    assert!(schema["tables"].as_array().unwrap().iter().any(|table| table["target"] == "a.tlane:late"));
    assert!(desk.tl("run a.tlane:nothing").failed().contains("a.tlane:nothing"));
    assert!(desk.tl("run missing").failed().contains("[run.missing]"));
    assert!(desk.tl("run a.tlane:b --continuous").failed().contains("not available"));
    assert!(desk.tl("plan a.tlane:b --from main").failed().contains("not available"));
}

#[test]
fn a_run_tries_a_few_rows_or_starts_from_another_version() {
    let desk = Desk::started();
    desk.append(&[("a", 1), ("b", 2)]);
    let first = desk.tl("--json run a.tlane:a").json()["commit"].as_str().unwrap().to_owned();
    desk.append(&[("c", 3)]);
    let count = |branch: &str| desk.sql(&format!("SELECT count(*) AS n FROM \"{branch}\".\"a.tlane:a\""));

    let tried = desk.tl("--json run a.tlane:a --try 1").json();
    assert_eq!((&tried["branch"], &tried["status"]), (&json!("try/main"), &json!("succeeded")));
    assert_eq!(count("main"), json!([{"n": 2}]), "it leaves its own branch alone");
    let named = desk.tl("--json --branch try/other run a.tlane:a --try 1").json();
    assert_eq!(named["branch"], "try/other");
    assert!(desk.tl("--branch other run a.tlane:a --try 1").failed().contains("try/ branch"));
    for target in ["quick", "a.tlane"] {
        assert!(desk.tl(&format!("run {target} --try 1")).failed().contains("--try needs"), "{target}");
    }

    let from = desk.tl(&format!("--json --branch copy run a.tlane:a --from {first}")).json();
    assert_eq!((&from["branch"], &from["status"]), (&json!("copy"), &json!("succeeded")));
    assert_eq!(count("copy"), json!([{"n": 2}]), "without the row that came later");
}

#[test]
fn a_failed_run_says_why_and_can_be_repeated() {
    let desk = Desk::started();
    desk.append(&[("a", 1), ("b", -2)]);
    let failed = desk.tl("--json run a.tlane:odd");
    let info: Value = serde_json::from_str(&failed.out).unwrap();
    let code = match info["status"].as_str().unwrap() {
        "failed" => 1,
        "partial" => 3,
        other => panic!("{other}"),
    };
    assert_eq!(failed.code, code);
    assert_eq!(desk.tl("wait").code, code);
    assert!(desk.tl("status --errors").ok().contains("cannot take -2"));
    let grouped = desk.tl("--json status --errors --group-by message").json();
    assert!(!grouped["groups"].as_object().unwrap().is_empty(), "{grouped}");

    let retried = desk.tl("--json retry");
    let info: Value = serde_json::from_str(&retried.out).unwrap();
    assert_eq!((retried.code, info["retry_of"].is_string()), (code, true), "{info}");
    assert!(desk.tl("retry --workers 2").failed().contains("not available"));
}

#[test]
fn a_detached_run_can_be_watched_waited_for_and_stopped() {
    let desk = Desk::started();
    desk.append(&[("a", 1500)]);
    let started = desk.tl("--json run a.tlane:late --detach").json();
    let run = started["run_id"].as_str().unwrap();
    assert_eq!(started["status"], "running", "{started}");
    let early = desk.tl(&format!("--json wait {run} --timeout 1ms"));
    let info: Value = serde_json::from_str(&early.out).unwrap();
    assert_eq!((early.code, &info["timed_out"]), (2, &json!(true)));
    assert_eq!(desk.tl(&format!("wait {run} --timeout 60s")).code, 0);
    let seen = desk.tl(&format!("--json status -w {run}")).ok();
    let last: Value = serde_json::from_str(seen.lines().last().unwrap()).unwrap();
    assert_eq!(last["status"], "succeeded");
    assert_eq!(values(&desk, "late"), json!([{"value": 1500}]));

    let started = desk.tl("--json run a.tlane:stuck --detach").json();
    let run = started["run_id"].as_str().unwrap();
    assert_eq!(desk.tl(&format!("--json cancel {run}")).json(), json!({"cancelled": true}));
    assert_eq!(desk.tl(&format!("wait {run} --timeout 60s")).code, 1);
    assert_eq!(desk.tl(&format!("--json status {run}")).json()["status"], "cancelled");

    // What kept it from starting reaches the one who asked.
    assert!(desk.tl("run a.tlane:nothing --detach").failed().contains("a.tlane:nothing"));
    let refused = desk.tl("--json run a.tlane:nothing --detach");
    let error: Value = serde_json::from_str(&refused.out).unwrap();
    assert_eq!((refused.code, &error["code"]), (1, &json!("NotFound")));
}

#[test]
fn ctrl_c_stops_a_run_of_this_terminal() {
    let desk = Desk::started();
    desk.append(&[("a", 1)]);
    let child = desk.command(&["--json", "run", "a.tlane:stuck"]).spawn().unwrap();
    // The run is on record once it works.
    let running = || {
        let said = desk.tl("--json status");
        said.code == 0 && said.json()["status"] == "running"
    };
    let began = std::time::Instant::now();
    while !running() {
        assert!(began.elapsed().as_secs() < 30, "it never started");
    }
    let id = i32::try_from(child.id()).unwrap();
    assert!(std::process::Command::new("kill").args(["-INT", &id.to_string()]).status().unwrap().success());
    let done = child.wait_with_output().unwrap();
    let info: Value = serde_json::from_slice(&done.stdout).unwrap();
    assert_eq!((done.status.code(), &info["status"]), (Some(1), &json!("cancelled")));
}
