//! Plans and runs on a local store.
use std::{
    io::{BufRead, BufReader, Read},
    process::{Child, Command},
    sync::mpsc,
    time::{Duration, Instant},
};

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
    assert!(desk.tl("run a.tlane:b --continuous --from main").failed().contains("cannot be used with"));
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

    // The plan of such a run is that of the version, and not of the head.
    let hash = |line: &str| desk.tl(line).json()["plan_hash"].as_str().unwrap().to_owned();
    let planned = hash(&format!("--json --branch copy plan a.tlane:a --from {first}"));
    assert_ne!(planned, hash("--json --branch copy plan a.tlane:a --from main"));
    assert!(desk.tl("plan a.tlane:a --from nothing").failed().contains("nothing"));
    let from = desk.tl(&format!("--json --branch copy run a.tlane:a --from {first} --plan {planned}")).json();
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
    let limited = desk.tl("--json retry --workers 1");
    let info: Value = serde_json::from_str(&limited.out).unwrap();
    assert_eq!((limited.code, info["retry_of"].is_string()), (code, true), "{info}");
    let run = info["run_id"].as_str().unwrap();
    let options = desk.sql(&format!("SELECT options FROM jobs WHERE id = '{run}'"));
    assert!(options.to_string().contains("max_workers"), "{options}");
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

fn interrupt(child: &Child) {
    let id = child.id().to_string();
    assert!(Command::new("kill").args(["-INT", &id]).status().unwrap().success());
}

/// Ask until it is so.
fn until(what: &str, so: impl Fn() -> bool) {
    let began = Instant::now();
    while !so() {
        assert!(began.elapsed() < Duration::from_secs(60), "{what}");
    }
}

/// Lines of a command that stays, as they come.
struct Lines(mpsc::Receiver<String>);

impl Lines {
    fn of(from: impl Read + Send + 'static) -> Self {
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            BufReader::new(from).lines().map_while(Result::ok).try_for_each(|line| send.send(line))
        });
        Self(lines)
    }

    fn next(&self) -> String {
        self.0.recv_timeout(Duration::from_secs(60)).expect("a line in time")
    }

    /// Skip to a line with this text.
    fn until(&self, text: &str) -> String {
        std::iter::repeat_with(|| self.next()).find(|line| line.contains(text)).unwrap()
    }
}

#[test]
fn a_continuous_run_follows_its_inputs_and_its_source_until_ctrl_c() {
    let desk = Desk::started();
    desk.append(&[("a", 1)]);
    let line = ["--json", "run", "a.tlane:b", "--continuous", "--debounce", "20ms"];
    let mut child = desk.command(&line).spawn().unwrap();
    let told = Lines::of(child.stderr.take().unwrap());
    told.until(" succeeded ");
    assert_eq!(values(&desk, "b"), json!([{"value": 3}]));
    told.until("up to date");
    desk.append(&[("b", 2)]);
    told.until(" succeeded ");
    assert_eq!(values(&desk, "b"), json!([{"value": 3}, {"value": 5}]));
    told.until("up to date");

    // Broken code does not end it, and the repaired one runs.
    let source = std::fs::read_to_string(desk.root().join("a.tlane")).unwrap();
    assert!(source.contains("inc(a.value)"), "{source}");
    desk.write("a.tlane", "let let");
    let broken = told.until("waiting for a change");
    assert!(!broken.contains("up to date"), "{broken}");
    desk.write("a.tlane", &source.replace("inc(a.value)", "double(a.value)"));
    told.until(" succeeded ");
    assert_eq!(values(&desk, "b"), json!([{"value": 4}, {"value": 8}]));
    interrupt(&child);
    let done = child.wait_with_output().unwrap();
    assert_eq!(done.status.code(), Some(0));
    let last: Value = serde_json::from_slice(&done.stdout).unwrap();
    assert_eq!(last["status"], "succeeded");

    // With nothing to do it waits, and Ctrl-C ends that too.
    let mut idle = desk.command(&line).spawn().unwrap();
    Lines::of(idle.stderr.take().unwrap()).until("up to date");
    assert!(idle.try_wait().unwrap().is_none());
    interrupt(&idle);
    assert_eq!(idle.wait().unwrap().code(), Some(1), "no run succeeded");
}

/// A project whose table `keyed` needs a secret for `operation`.
fn keyed(operation: &str) -> Desk {
    let desk = Desk::started();
    desk.append(&[("a", 1)]);
    let read = |name: &str| std::fs::read_to_string(desk.root().join(name)).unwrap();
    let plain = format!("def {operation}(x: int)");
    desk.write("ops.py", &read("ops.py").replace(&plain, &format!("def {operation}(x: int, token: str)")));
    // Nothing else calls it, since each call needs the token now.
    let kept: String = read("a.tlane")
        .lines()
        .filter(|line| !line.contains(&format!("= {operation}(")))
        .fold(String::new(), |text, line| text + line + "\n");
    desk.write("a.tlane", &format!("{kept}let keyed = {operation}(numbers.x, token = secret(\"KEY\"))\n"));
    desk.tl("check --codegen --update-lock").ok();
    desk
}

#[test]
fn a_continuous_run_tries_again_what_may_go_away() {
    let desk = keyed("slow");
    let line = ["--json", "run", "a.tlane:keyed", "--continuous", "--debounce", "20ms"];
    let mut child = desk.command(&line).spawn().unwrap();
    let told = Lines::of(child.stderr.take().unwrap());
    let missing = told.until("trying again");
    assert!(missing.contains("missing declared secret KEY"), "{missing}");
    // The plan stays the same.
    desk.feed("secret set KEY", "value").ok();
    told.until(" succeeded ");
    interrupt(&child);
    assert_eq!(child.wait_with_output().unwrap().status.code(), Some(0));
}

#[test]
fn ctrl_c_counts_whenever_it_comes() {
    let desk = keyed("never");
    // First while the vault does not answer, and then while the run is on its way to what never ends.
    for vault in ["hangs", "value"] {
        desk.feed("secret set KEY", vault).ok();
        for more in [&[][..], &["--continuous", "--debounce", "20ms"]] {
            let line = [&["--json", "run", "a.tlane:keyed"], more].concat();
            let mut child = desk.command(&line).spawn().unwrap();
            let told = Lines::of(child.stderr.take().unwrap());
            told.until("asked for KEY");
            interrupt(&child);
            let done = child.wait_with_output().unwrap();
            let info: Value = serde_json::from_slice(&done.stdout).unwrap();
            assert_eq!(
                (done.status.code(), &info["status"]),
                (Some(1), &json!("cancelled")),
                "{vault} {more:?}"
            );
        }
    }
}

#[test]
fn a_watched_table_says_what_each_version_changed() {
    let desk = Desk::started();
    let first = desk.append(&[("a", 1), ("b", 2)]);
    let mut child = desk.command(&["watch", "a.tlane:numbers"]).spawn().unwrap();
    let lines = Lines::of(child.stdout.take().unwrap());
    let next = || -> Value { serde_json::from_str(&lines.next()).unwrap() };
    let counts = |delta: &Value| {
        ["rows_added", "rows_updated", "rows_deleted"].map(|name| delta[name].as_u64().unwrap())
    };
    let mut delta = next();
    // The version that made the table has no rows yet.
    while delta["commit_id"] != json!(first) {
        assert_eq!(counts(&delta), [0, 0, 0], "{delta}");
        delta = next();
    }
    assert_eq!((counts(&delta), &delta["table"]), ([2, 0, 0], &json!("a.tlane:numbers")));
    assert_eq!(delta["lagged"], false);

    // Versions that come while it watches, without those that only change other tables.
    desk.tl("run a.tlane:a").ok();
    let changed =
        desk.feed("--json edit a.tlane:numbers upsert", "{\"id\":\"b\",\"x\":5}\n{\"id\":\"c\",\"x\":3}\n");
    let changed = changed.json()["commit"].take();
    let delta = next();
    assert_eq!((&delta["commit_id"], counts(&delta)), (&changed, [1, 1, 0]), "{delta}");
    child.kill().unwrap();
    child.wait().unwrap();

    let mut later = desk.command(&["watch", "a.tlane:numbers", "--since", &first]).spawn().unwrap();
    let line = Lines::of(later.stdout.take().unwrap()).next();
    assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["commit_id"], changed);
    later.kill().unwrap();
    later.wait().unwrap();
    assert!(desk.tl("watch a.tlane:nothing").failed().contains("has no table"));
    let gone = desk.tl(&format!("--branch other watch a.tlane:numbers --since {first}"));
    assert!(gone.failed().contains("other"));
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
    until("it never started", running);
    interrupt(&child);
    let done = child.wait_with_output().unwrap();
    let info: Value = serde_json::from_slice(&done.stdout).unwrap();
    assert_eq!((done.status.code(), &info["status"]), (Some(1), &json!("cancelled")));
}
