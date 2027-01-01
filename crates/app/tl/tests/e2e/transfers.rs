//! Branches that move between the stores of two projects.
use serde_json::json;

use crate::desk::{Desk, SQL};
use crate::server::{CONFIG, hosted};

#[test]
fn a_pulled_branch_is_worked_on_and_pushed_back() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big --branch exp/a");
    let store = format!("file://{}", desk.root().join(".tensorlane").display());
    let other = desk.beside("other");
    other.tl(&format!("pull {store} exp/a")).ok();
    let source = format!("{SQL}let more = sql`SELECT id, m + 1 AS m FROM ${{big}}`\n");
    std::fs::write(other.root.join("q.tlane"), source).unwrap();
    let run = other.tl("--json run q.tlane:more --branch exp/a").json();
    assert_eq!(run["leases"], 1, "what was pulled is not computed again: {run}");
    other.tl(&format!("push exp/a --to {store}")).ok();
    let rows = desk.sql("SELECT m FROM \"q.tlane:more\"", &["--branch", "exp/a"]);
    assert_eq!(rows, json!([{"m": 51}]));

    other.tl(&format!("fetch {store} exp/a")).ok();
    assert!(other.tl("fetch https://example.com/x").code != 0);
}

#[test]
fn a_push_may_copy_only_the_rows_of_a_query() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big --branch exp/a");
    let other = desk.beside("other");
    other.tl("branch").ok();
    let push = |slice: &str| {
        let mut command = desk.command(&format!("push exp/a --to file://{}", other.root.display()));
        command.args(["--slice", slice]);
        crate::desk::finish(command, "")
    };
    let rows = |query: &str| {
        let mut command = desk.command("--json --branch exp/a sql");
        command.arg(query).current_dir(&other.root);
        crate::desk::finish(command, "")
    };
    push("SELECT id, n FROM \"q.tlane:raw\" WHERE n < 3").ok();
    assert_eq!(rows("SELECT id, n FROM \"q.tlane:raw\"").json(), json!([{ "id": 1, "n": 2 }]));
    rows("SELECT id FROM \"q.tlane:big\"").failed();
    assert!(push("SELECT 1").failed().contains("has to read a table"));
}

#[test]
fn a_branch_of_a_server_is_fetched_without_its_data() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let server = hosted(&desk, CONFIG, &[]);
    let run = desk.run("q.tlane:big --store c:audio");
    let other = desk.beside("other");
    let fetched = other.tl("--json fetch c:audio").json();
    assert_eq!((&fetched["branch"], &fetched["commit"]), (&json!("main"), &run["commit"]));
    assert_eq!(fetched["git"], run["git_sha"]);
    let store = other.root.join(".tensorlane");
    assert!(!store.join("packs").exists(), "the data stays where it is");
    let mirror = std::fs::read_dir(store.join("origins")).unwrap().next().unwrap().unwrap().path();
    let shown = format!("{}:q.tlane", run["git_sha"].as_str().unwrap());
    assert_eq!(desk.git(&["--git-dir", mirror.to_str().unwrap(), "show", &shown]), SQL);
    assert_eq!(other.tl("--json branch").json(), json!([]), "it is no branch of this store");

    // Another process reads the rows through the server.
    let mut query = desk.command("--json sql");
    query.arg("SELECT m FROM \"remote:c-audio/main\".\"q.tlane:big\"").current_dir(&other.root);
    assert_eq!(crate::desk::finish(query, "").json(), json!([{ "m": 50 }]));
    assert!(other.tl("fetch c:audio missing").failed().contains("no branch missing"));
    assert_eq!(other.tl("--json fetch c:audio").json(), fetched);
    assert!(other.tl("push main --to c:audio").code != 0, "a server takes no objects");
    assert_eq!(server.stop(), Some(0));
}

#[test]
fn the_address_of_a_server_stands_for_one_store() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let server = hosted(&desk, CONFIG, &[]);
    desk.run("q.tlane:big --store c:audio");
    let ask = |root: &std::path::Path, line: &str, last: &str| {
        let mut command = desk.command(line);
        command.arg(last).current_dir(root);
        crate::desk::finish(command, "")
    };
    let other = desk.beside("other");
    other.tl("fetch c:audio").ok();
    let query = "SELECT m FROM \"remote:c-audio/main\".\"q.tlane:big\"";
    assert_eq!(ask(&other.root, "--json sql", query).json(), json!([{ "m": 50 }]));

    // The store behind the server, opened where it is.
    let behind = desk.folder().join("state/stores/audio");
    let pull = format!("--store {} pull c:audio main --slice", behind.display());
    let refused = ask(desk.root(), &pull, "SELECT * FROM \"q.tlane:raw\" WHERE n > 3").failed();
    assert!(refused.contains("cannot use --slice when pulling within the same store"), "{refused}");
    let rows = desk.sql("SELECT n FROM \"q.tlane:raw\" ORDER BY n", &["--store", "c:audio"]);
    assert_eq!(rows, json!([{ "n": 2 }, { "n": 5 }]));

    let address = server.said["url"].as_str().unwrap().trim_start_matches("http://").to_owned();
    assert_eq!(server.stop(), Some(0));
    std::fs::rename(&behind, desk.folder().join("before")).unwrap();
    let server = hosted(&desk, &CONFIG.replace("127.0.0.1:0", &address), &[]);
    desk.run("q.tlane:big --store c:audio");
    for refused in [ask(&other.root, "sql", query), other.tl("fetch c:audio")] {
        let refused = refused.failed();
        assert!(refused.contains("another store"), "{refused}");
    }
    assert_eq!(server.stop(), Some(0));
}

#[test]
fn a_hosted_project_never_uses_the_logins_of_its_server() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    // The server has the home of the desk, and with it a login that opens both projects.
    let server = hosted(&desk, &format!("{CONFIG}[project.other]\nsource = \"work\"\n"), &[]);
    desk.run("q.tlane:big --store c:other");
    desk.beside("here").tl("fetch c:other").ok();
    for command in ["fetch c:other", "pull c:other", "push main --to c:other"] {
        let refused = desk.tl(&format!("{command} --store c:audio")).failed();
        assert!(refused.contains("a hosted project has no login"), "{command}: {refused}");
    }
    assert_eq!(server.stop(), Some(0));
}
