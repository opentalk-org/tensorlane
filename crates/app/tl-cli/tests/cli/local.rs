//! Versions, names and sharing on a local store.
use serde_json::{Value, json};

use crate::tl::Desk;

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_else(|| panic!("no text: {value}"))
}

#[test]
fn rows_are_edited_by_key_and_read_in_every_format() {
    let desk = Desk::started();
    desk.append(&[("a", 1), ("b", 2)]);
    desk.feed("edit a.tlane:numbers upsert", "[{\"id\":\"b\",\"x\":5},{\"id\":\"c\",\"x\":3}]").ok();
    desk.feed("edit a.tlane:numbers delete", "{\"id\":\"a\"}").ok();
    let all = "SELECT id, x FROM \"a.tlane:numbers\" ORDER BY id";
    assert_eq!(desk.sql(all), json!([{"id": "b", "x": 5}, {"id": "c", "x": 3}]));
    let print = |format: &str| desk.args(&["sql", all, "--format", format]).ok();
    assert_eq!(print("csv"), "id,x\nb,5\nc,3\n");
    assert_eq!(print("ndjson"), "{\"id\":\"b\",\"x\":5}\n{\"id\":\"c\",\"x\":3}\n");
    assert!(print("table").contains("| b  | 5 |"));
    let one = "SELECT id FROM \"a.tlane:numbers\" WHERE x = ?";
    assert_eq!(desk.args(&["--json", "sql", one, "--params", "[3]"]).json(), json!([{"id": "c"}]));

    assert!(desk.feed("edit a.tlane:a append", "{\"value\":1}").failed().contains("computed"));
    assert!(desk.feed("edit a.tlane:numbers append", "").failed().contains("no rows"));
    assert!(desk.args(&["sql", "DROP TABLE x"]).code != 0);
}

#[test]
fn branches_tags_and_pins_name_versions() {
    let desk = Desk::started();
    let first = desk.append(&[("a", 1)]);
    let ran = desk.tl("--json run a.tlane:b").json();
    let second = desk.append(&[("b", 2)]);

    let log = desk.tl("--json log").json();
    let commits: Vec<_> = log.as_array().unwrap().iter().map(|entry| text(&entry["commit"])).collect();
    assert_eq!(commits[..3], [&second, text(&ran["commit"]), &first]);
    assert_eq!(desk.tl("log -n 1").ok().lines().count(), 1);
    let changed = desk.tl(&format!("--json diff {first}..{second}")).json();
    assert!(!changed.as_array().unwrap().is_empty());
    assert!(desk.tl("diff main").failed().contains("BEFORE..AFTER"));

    // A branch that a run makes moves on to the head of another, and back.
    desk.tl(&format!("reset {first}")).ok();
    assert_eq!(desk.tl("--json branch").json()[0]["commit"], *first);
    let moved = desk.tl(&format!("--json branch main --fast-forward {second}")).json();
    assert_eq!(moved, json!({"branch": "main", "commit": second}));

    let run = text(&ran["run_id"]);
    desk.tl(&format!("tag v1 --run {run}")).ok();
    let tags = desk.tl("--json tag").json();
    assert_eq!((&tags[0]["name"], &tags[0]["commit"]), (&json!("v1"), &ran["commit"]));
    desk.tl("tag -d v1").ok();
    assert_eq!(desk.tl("--json tag").json(), json!([]));
    assert!(desk.tl("tag -d v1").failed().contains("v1"));

    let pinned = desk.tl("--json pin a.tlane:b --ref main").json();
    let id = text(&pinned[0]["Pin"]["id"]).to_owned();
    assert!(desk.tl("pin ls").ok().contains(&id));
    desk.tl(&format!("pin rm {id}")).ok();
    assert!(desk.tl(&format!("unpin {id}")).failed().contains("no pin"));
    assert_eq!(desk.tl("--json pin ls").json(), json!([]));

    // The preset makes a second branch.
    desk.tl("run quick").ok();
    assert!(desk.tl("branch").ok().contains("experiment"));
    assert_eq!(desk.tl("branch -d experiment").ok(), "Deleted experiment\n");
    assert!(!desk.tl("branch").ok().contains("experiment"));
}

#[test]
fn a_share_shows_only_what_it_was_made_for() {
    let desk = Desk::started();
    desk.append(&[("a", 1), ("b", -2)]);
    let args = ["--json", "share", "a.tlane:numbers", "--where", "x > 0", "--columns", "x"];
    let made = desk.args(&args).json();
    assert_eq!((&made["columns"], &made["filter_sql"]), (&json!(["x"]), &json!("x > 0")));
    let id = text(&made["share_id"]);
    assert_eq!(desk.tl(&format!("share revoke {id}")).ok(), "Revoked\n");
    let again = desk.tl(&format!("--json revoke-share {id}"));
    assert_eq!((again.code, again.out.as_str()), (1, "{\"revoked\":false}\n"));
    assert!(desk.tl("share a.tlane:numbers extra").failed().contains("share revoke"));
}

#[test]
fn collection_follows_a_stored_policy() {
    let desk = Desk::started();
    desk.append(&[("a", 1)]);
    assert!(desk.tl("gc --dry-run").ok().starts_with("Would delete "));
    assert_eq!(desk.tl("--json gc").json()[0]["Collection"]["dry_run"], false);
    let mut policy = desk.tl("--json gc --config get").json()[0]["Policy"].take();
    policy["orphan_grace_s"] = json!(172_800);
    desk.args(&["gc", "--config", "set", &policy.to_string()]).ok();
    assert_eq!(desk.tl("--json gc --config get").json()[0]["Policy"], policy);
    assert!(desk.args(&["gc", "--config", "set", "{\"nonsense\":1}"]).failed().contains("invalid policy"));
}

#[test]
fn a_collection_follows_its_mode_and_says_what_went() {
    let desk = Desk::started();
    desk.append(&[("a", -1)]);
    // Edits only add to what is there, but a run leaves records of its own.
    desk.tl("run a.tlane:a").ok();
    desk.append(&[("b", -2)]);
    assert_ne!(desk.tl("run a.tlane:odd").code, 0);
    let policy = json!({"mode": "ttl", "ttl": 3600, "keep_failed": 3600}).to_string();
    desk.args(&["gc", "--config", "set", &policy]).ok();
    desk.age();
    let gc = |line: &str| desk.tl(line).json()[0]["Collection"].take();
    let manual = gc("--json gc --dry-run");
    assert_eq!((&manual["mode"], &manual["evicted_commits"]), (&json!("manual"), &json!(0)));
    assert_eq!(manual["expired_failures"], 1, "{manual}");
    for mode in ["compact", "full"] {
        let dry = gc(&format!("--json gc --dry-run --mode {mode}"));
        assert_eq!(dry["mode"], mode);
        assert_eq!(dry["evicted_commits"].as_u64().unwrap() > 0, mode == "full", "{dry}");
        assert!(dry["compacted_packs"].is_u64(), "{dry}");
    }
    let said = desk.tl("gc --dry-run --mode auto").ok();
    assert!(said.contains(" old versions, 1 failed runs"), "{said}");
    let done = gc("--json gc --mode auto");
    assert_eq!((&done["mode"], &done["expired_failures"]), (&json!("auto"), &json!(1)));
    let [evicted, deleted] = ["evicted_bytes", "deleted_bytes"].map(|part| done[part].as_u64().unwrap());
    assert!(done["evicted_commits"].as_u64().unwrap() > 0 && evicted > 0 && evicted <= deleted, "{done}");
    assert_eq!(desk.sql("SELECT count(*) AS n FROM \"a.tlane:numbers\""), json!([{"n": 2}]));
}

#[test]
fn a_computed_table_can_be_given_up_and_comes_back() {
    let desk = Desk::started();
    desk.append(&[("a", 1)]);
    desk.tl("run a.tlane:a").ok();
    let count = "SELECT count(*) AS n FROM \"a.tlane:a\"";
    assert!(desk.tl("gc --drop a.tlane:a --dry-run").ok().starts_with("Would withdraw a.tlane:a, "));
    assert_eq!(desk.sql(count), json!([{"n": 1}]));
    let done = desk.tl("--json gc --drop a.tlane:a").json()[0]["Collection"].take();
    assert_eq!((&done["target"], &done["dry_run"]), (&json!("a.tlane:a"), &json!(false)));
    assert!(done["retired_bytes"].as_u64().unwrap() > 0, "{done}");
    desk.args(&["sql", count]).failed();
    assert!(desk.tl("gc --drop a.tlane:numbers").failed().contains("a source"));
    desk.tl("run a.tlane:a").ok();
    assert_eq!(desk.sql(count), json!([{"n": 1}]));
}

#[test]
fn branches_move_between_two_stores() {
    let (up, here) = (Desk::started(), Desk::new());
    // Both are checkouts of one project, whose tables have the same identity.
    here.write("tl.lock", &std::fs::read_to_string(up.root().join("tl.lock")).unwrap());
    up.append(&[("a", 1), ("b", -2)]);
    let url = format!("file://{}", up.root().display());
    let fetched = here.tl(&format!("--json fetch {url}")).json();
    let branch = text(&fetched["reference"]);
    assert_eq!(fetched["branch"], "main");
    assert_eq!(fetched["objects_copied"], 0, "tracking copies no data");
    let from = format!("SELECT x FROM \"{branch}\".\"a.tlane:numbers\" ORDER BY x");
    assert_eq!(here.sql(&from), json!([{"x": -2}, {"x": 1}]));

    here.tl(&format!("pull {url}")).ok();
    assert_eq!(here.sql("SELECT count(*) AS n FROM \"a.tlane:numbers\""), json!([{"n": 2}]));
    here.append(&[("c", 3)]);
    here.tl(&format!("push --to {url}")).ok();
    assert_eq!(up.sql("SELECT count(*) AS n FROM \"a.tlane:numbers\""), json!([{"n": 3}]));

    assert!(here.tl(&format!("push main --to {url} --branch stage")).failed().contains("keeps its name"));
    assert!(here.tl(&format!("push remote:x/main --to {url}")).failed().contains("alias:project/branch"));
    assert!(here.tl("fetch nobody:demo").failed().contains("no saved login"));
}

#[test]
fn refs_migrate_and_the_store_can_be_removed() {
    let desk = Desk::started();
    desk.append(&[("a", 1)]);
    let moved = desk.tl("--json store migrate-refs --to postgres").json();
    assert_eq!((&moved["from"], &moved["to"]), (&json!("object"), &json!("postgres")));

    assert!(desk.tl("store rm").failed().contains("--yes work"));
    assert!(desk.tl("store rm --yes other").failed().contains("does not match"));
    assert!(desk.root().join(".tensorlane").is_dir());
    assert!(desk.tl("store rm --yes work").ok().contains("Removed the Tensorlane data of work"));
    assert_eq!(desk.tl("--json store rm --yes work").json(), json!({"project": "work", "removed": false}));
}

#[test]
fn a_store_says_what_it_has() {
    let desk = Desk::started();
    let commit = desk.append(&[("a", 1)]);
    let schema = desk.tl("--json schema").json();
    let tables = schema["tables"].as_array().unwrap();
    let numbers = tables.iter().find(|table| table["target"] == "a.tlane:numbers").unwrap();
    assert_eq!((&numbers["external"], &numbers["columns"][0]["is_key"]), (&json!(true), &json!(true)));
    assert_eq!(schema["apps"][0]["name"], "rater");
    assert!(desk.tl("schema").ok().contains("external  a.tlane:numbers"));
    assert!(desk.tl(&format!("schema --commit {commit}")).ok().contains(&format!("Commit {commit}")));

    let health = desk.tl("--json doctor").json();
    assert_eq!(health["ok"], true, "{health}");
    // The rig says nothing about recovery, and that is no reason to call it fine.
    let checks = health["checks"].as_array().unwrap();
    let stale = checks.iter().find(|check| check["name"] == "stale_commits").unwrap();
    assert_eq!(stale["status"], "untested", "{health}");
    assert!(desk.tl("doctor").ok().contains("payload_access"));
    let secrets = |said: &crate::tl::Said| {
        let health: Value = serde_json::from_str(&said.out).unwrap();
        let check = health["checks"].as_array().unwrap().iter().find(|check| check["name"] == "secrets");
        (check.unwrap()["status"].as_str().unwrap().to_owned(), said.out.clone())
    };
    desk.feed("secret set GOOD", "value\n").ok();
    let opened = desk.tl("--json doctor");
    assert_eq!((opened.code, secrets(&opened).0.as_str()), (0, "ok"));
    // One that is still listed, but was sealed with another key.
    desk.feed("secret set LOST", "sealed").ok();
    let failed = desk.tl("--json doctor");
    let (status, report) = secrets(&failed);
    assert_eq!((failed.code, status.as_str()), (1, "fail"));
    assert!(report.contains("1 of 2 do not open") && !report.contains("LOST"), "{report}");
    for name in ["GOOD", "LOST"] {
        desk.tl(&format!("secret rm {name}")).ok();
    }
    let api = desk.tl("--branch dev api").json();
    assert_eq!((&api["project"], &api["branch"]), (&json!("work"), &json!("dev")));
    assert!(text(&api["url"]).starts_with("unix:/"));

    assert_eq!(desk.feed("--json secret set KEY", "value\n").json(), json!({ "applied": true }));
    assert_eq!(desk.tl("secret ls").ok(), "KEY\n");
    assert_eq!(desk.feed("secret set KEY", "other\n").ok(), "");
    assert_eq!(desk.tl("--json secret rm KEY").json(), json!({ "applied": true }));
    assert_eq!(desk.tl("--json secret ls").json(), json!([]));
    assert_eq!(desk.tl("--json auth token ls").json(), json!([]));
}

#[test]
fn flags_come_before_variables_and_settings() {
    let desk = Desk::new();
    desk.write("tl.local.toml", "store = \"state\"\nbranch = \"mine\"\n");
    desk.tl("run a.tlane:numbers").ok();
    desk.append(&[("a", 1)]);
    assert!(desk.root().join("state").is_dir());
    assert!(desk.tl("branch").ok().starts_with("mine  "));
    let mut other = desk.command(&["branch"]);
    other.env("TL_STORE", "elsewhere");
    assert_eq!(Desk::finish(other, "").ok(), "");
    assert!(desk.tl("branch --store state").ok().starts_with("mine  "));
}
