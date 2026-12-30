//! The commands that editors, the Workbench and the Python tests start.
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Stdio},
};

use serde_json::{Value, json};

use crate::tl::Desk;

/// Answers of one editor process to these requests, in order.
fn editor(desk: &Desk, requests: &[Value]) -> Vec<Value> {
    let numbered = requests.iter().enumerate().map(|(id, request)| {
        let mut request = request.clone();
        request["id"] = json!(id);
        format!("{request}\n")
    });
    let out = desk.feed("__editor", &numbered.collect::<String>()).ok();
    let answers: Vec<Value> = out.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    assert_eq!(answers.len(), requests.len(), "{out}");
    assert!(answers.iter().enumerate().all(|(id, answer)| answer["id"] == json!(id)), "{out}");
    answers
}

/// A command that stays until its standard input closes, and the first line it prints.
fn staying(desk: &Desk, args: &[&str], input: &str) -> (Child, Value) {
    let mut child = desk.command(args).stdin(Stdio::piped()).spawn().unwrap();
    child.stdin.as_mut().unwrap().write_all(input.as_bytes()).unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.as_mut().unwrap()).read_line(&mut line).unwrap();
    if line.is_empty() {
        panic!("{}", String::from_utf8(child.wait_with_output().unwrap().stderr).unwrap());
    }
    (child, serde_json::from_str(&line).unwrap())
}

#[test]
fn an_editor_reads_a_project_over_one_process() {
    let desk = Desk::started();
    desk.append(&[("a", 1), ("b", 2)]);
    let empty = editor(&desk, &[json!({"method": "failures", "prefix": ""}), json!({"method": "tags"})]);
    assert_eq!((&empty[0]["result"]["entries"], &empty[1]["result"]["entries"]), (&json!([]), &json!([])));

    let ran = desk.tl("--json run a.tlane:b").json();
    let (run, commit) = (ran["run_id"].clone(), ran["commit"].clone());
    let sql = "SELECT _pos, _id, * FROM \"a.tlane:b\" ORDER BY _pos LIMIT 251";
    let read = json!({"commit": commit, "live": false, "block": 0});
    let trace = json!({"commit": commit, "live": false, "block": 0, "trace": true});
    let traced = json!({"commit": commit, "live": false, "block": 0, "position": 1, "trace": true});
    let answers = editor(
        &desk,
        &[
            json!({"method": "project"}),
            json!({"method": "history_page", "start": commit}),
            json!({"method": "history", "branches": ["main"]}),
            json!({"method": "status", "run": run}),
            json!({"method": "plan", "target": "a.tlane:b"}),
            json!({"method": "tables", "commit": commit}),
            json!({"method": "source", "run": run}),
            json!({"method": "source", "run": run, "file": "ops.py"}),
            json!({"method": "source", "run": run, "failure": true}),
            json!({"method": "inspect", "statement": sql, "read": read}),
            json!({"method": "inspect", "statement": sql, "read": trace}),
            json!({"method": "source", "run": run, "file": "tl.toml"}),
            json!({"method": "status", "run": "nothing"}),
            json!({"method": "inspect", "statement": sql, "read": traced}),
        ],
    );
    let of = |at: usize| {
        assert_eq!(answers[at]["error"], Value::Null, "{at}");
        &answers[at]["result"]
    };
    let project = of(0);
    assert_eq!((&project["branch"], &project["refs"][0]["name"]), (&json!("main"), &json!("main")));
    assert_eq!((&project["status"]["progress"]["run"], &project["capacity"]["execution"]), (&run, &json!(1)));
    assert_eq!(project["history"][0]["commit"], commit);
    assert_eq!((&of(1)[0]["commit"], &of(2)[0]["commit"]), (&commit, &commit));
    assert_eq!(of(3)["progress"]["state"]["Succeeded"], commit);
    assert_eq!(of(4)["branch"], "main");
    assert_eq!((&of(5)["run_id"], &of(5)["next"]), (&run, &Value::Null));
    assert!(of(5)["names"].as_array().unwrap().contains(&json!("a.tlane:b")));
    assert!(of(6)["files"].as_array().unwrap().contains(&json!("a.tlane")));
    assert!(of(7).as_str().unwrap().contains("def double") && of(8).is_null());

    let page = of(9);
    let table = &page["snapshot"]["tables"]["a.tlane:b"];
    assert_eq!(
        (&page["snapshot"]["commit"], &table["rows"], &table["blocks"]),
        (&commit, &json!(2), &json!(1))
    );
    assert_eq!(page["rows"].as_array().unwrap().iter().map(|row| &row["value"]).collect::<Vec<_>>(), [3, 5]);
    assert_eq!(page["columns"][0]["name"], "_pos");
    assert!(table["columns"]["value"]["display_type"].as_str().unwrap().starts_with("int"), "{table}");

    let lineage = &of(13)["snapshot"]["lineage"];
    assert_eq!(
        (&lineage[0]["table"], &lineage[0]["position"]),
        (&json!("a.tlane:a"), &json!(1)),
        "{lineage}"
    );
    assert_eq!((&lineage[1]["table"], &lineage[1]["id"].is_string()), (&json!("a.tlane:numbers"), &true));

    for refused in [10, 11, 12] {
        assert!(answers[refused]["error"].is_string(), "{refused}");
        assert_eq!(answers[refused]["reconnect"], false, "{}", answers[refused]);
    }
    let wrong = desk.feed("__editor", "{\"id\":1,\"method\":\"drop\"}\n");
    assert!(wrong.failed().contains("invalid editor request"));
}

#[test]
fn an_editor_sees_small_blobs_and_the_addresses_of_stored_files() {
    let desk = Desk::empty();
    desk.tl("init").ok();
    desk.write("a.tlane", "external files: { key id: str, body: blob }\n");
    desk.tl("check --codegen --update-lock").ok();
    desk.tl("run a.tlane:files").ok();
    let row = json!({"id": "a", "body": "QUJD"});
    let commit = desk.feed("--json edit a.tlane:files append", &format!("{row}\n")).json()["commit"].take();
    // The address of a stored file has 52 bytes.
    let address = "arrow_cast(arrow_cast(repeat('AB', 26), 'Binary'), 'FixedSizeBinary(52)')";
    let sql =
        format!("SELECT _pos, _id, body, {address} AS file FROM \"a.tlane:files\" ORDER BY _pos LIMIT 251");
    let read = json!({"commit": commit, "live": false, "block": 0});
    let answer = editor(&desk, &[json!({"method": "inspect", "statement": sql, "read": read})]).remove(0);
    assert_eq!(answer["error"], Value::Null);
    let page = &answer["result"];
    assert_eq!(
        (&page["rows"][0]["body"], &page["rows"][0]["file"]),
        (&json!("414243"), &json!("4142".repeat(26)))
    );
    assert_eq!(page["columns"][3], json!({"name": "file", "type": "File"}), "{}", page["columns"]);
}

#[test]
fn exactly_the_listed_tag_is_made_and_removed() {
    let desk = Desk::started();
    let ran = desk.tl("--json status").json();
    let (run, commit) = (ran["run_id"].as_str().unwrap(), ran["commit"].as_str().unwrap());
    let applied = json!({ "applied": true });
    assert_eq!(desk.tl(&format!("--json __tag -- v1 {commit} {run}")).json(), applied);
    let tags = editor(&desk, &[json!({"method": "tags"})]).remove(0)["result"].take();
    assert_eq!((&tags["entries"][0]["name"], &tags["entries"][0]["commit"]), (&json!("v1"), &json!(commit)));
    assert_ne!(desk.tl(&format!("--json __untag -- v1 {commit} other")).code, 0, "the page is stale");
    let version = tags["version"].as_str().unwrap();
    assert_eq!(desk.tl(&format!("--json __untag -- v1 {commit} {version}")).json(), applied);
    assert_eq!(desk.tl("--json tag").json(), json!([]));
}

#[test]
fn a_preview_runs_on_a_few_rows_in_a_checkout_of_its_own() {
    let desk = Desk::started();
    let rows: Vec<(String, i64)> = (0..8).map(|at| (format!("r{at}"), at)).collect();
    let commit = desk.append(&rows.iter().map(|(id, x)| (id.as_str(), *x)).collect::<Vec<_>>());
    let mut owner = desk.command(&["__scratch", "a.tlane:b"]).stdin(Stdio::piped()).spawn().unwrap();
    let open = owner.stdin.take();
    let missing = owner.wait_with_output().unwrap();
    drop(open);
    assert!(!missing.status.success() && missing.stdout.is_empty());
    assert!(String::from_utf8(missing.stderr).unwrap().contains("saved version"));

    let args = ["__scratch", "--branch", "main", "--from", &commit, "--", "a.tlane:b"];
    let (mut owner, ready) = staying(&desk, &args, "");
    assert_eq!(ready["inputs"], 1);
    let root = ready["root"].as_str().unwrap().to_owned();
    let store = format!("{root}/.tensorlane");
    let own = |rest: &[&str]| {
        let mut command =
            desk.command(&[&["--store", &store, "--branch", "scratch", "--json"], rest].concat());
        command.current_dir(&root);
        Desk::finish(command, "").json()
    };
    let plan = own(&["plan", "a.tlane:b"]);
    assert_eq!((&plan["branch"], plan["destination"].is_string()), (&json!("scratch"), true));
    own(&["run", "a.tlane:b", "--plan", plan["plan_hash"].as_str().unwrap()]);
    let values = own(&["sql", "SELECT value FROM \"a.tlane:b\" ORDER BY value"]);
    assert_eq!(values, json!([{"value": 1}, {"value": 3}, {"value": 5}, {"value": 7}, {"value": 9}]));

    drop(owner.stdin.take());
    assert!(owner.wait().unwrap().success());
    assert!(!Path::new(&root).exists(), "nothing of it stays");
    assert_eq!(desk.sql("SELECT count(*) AS n FROM \"a.tlane:numbers\"")[0]["n"], 8);
}

#[test]
fn an_actor_stays_open_with_its_standard_input() {
    let desk = Desk::new();
    let life = "0123456789abcdef0123456789abcdef";
    for (kind, resume) in [("N", false), ("R", true)] {
        let (mut owner, peer) =
            staying(&desk, &["__actor", "a.tlane:echo", "--json"], &format!("{kind}{life}"));
        assert_eq!(
            peer,
            json!({"address": "/run/rig.sock", "ticket": format!("a.tlane:echo {life} {resume}")})
        );
        assert!(owner.try_wait().unwrap().is_none(), "it holds the actor open");
        drop(owner.stdin.take());
        assert!(owner.wait().unwrap().success());
    }
    assert!(desk.feed("__actor a.tlane:echo --json", "Nshort").failed().contains("lifetime"));
}
