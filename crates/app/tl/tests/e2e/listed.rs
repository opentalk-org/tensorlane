//! A window over a folder: projects that use each other, and their apps and data.
use serde_json::{Value, json};

use crate::desk::{Desk, SQL, Service};
use crate::soon;

/// Ask the window, and return the status with the first record.
pub async fn ask(window: &Service, route: &str, body: Value) -> (u16, Value) {
    let url = format!("{}v1/{route}", window.said["url"].as_str().unwrap());
    let sent = reqwest::Client::new().post(url).body(body.to_string()).send();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(60), sent).await.unwrap().unwrap();
    let (status, text) = (answer.status().as_u16(), answer.text().await.unwrap());
    let first = text.lines().next().unwrap_or("null");
    (status, serde_json::from_str(first).unwrap_or_else(|_| json!(text)))
}

/// `work` uses the operation of `lib`, which it pins. Then `lib` gets another commit.
fn folder(desk: &Desk) {
    let lib = desk.beside("lib");
    let git = |args: &[&str]| {
        let mut command = std::process::Command::new("git");
        command.args(["-c", "user.name=t", "-c", "user.email=t@example.com"]).args(args);
        let done = command.current_dir(&lib.root).output().unwrap();
        assert!(done.status.success(), "{args:?} {}", String::from_utf8_lossy(&done.stderr));
    };
    std::fs::write(lib.root.join("ops.py"), "def double(x: int) -> int: return x * 2\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-qm", "first"]);
    let branch = desk.git(&["-C", lib.root.to_str().unwrap(), "branch", "--show-current"]);
    // Git takes the checkout for the repository that a dependency has to name.
    let url = "https://github.com/acme/lib";
    let instead = format!("[url \"file://{}\"]\n\tinsteadOf = {url}\n", lib.root.display());
    std::fs::write(desk.home().join(".gitconfig"), instead).unwrap();
    let manifest = std::fs::read_to_string(desk.root().join("tl.toml")).unwrap();
    let pin = format!("{manifest}\n[deps.lib]\ngit = \"{url}\"\nrev = \"{}\"\n", branch.trim());
    desk.write("tl.toml", &pin);
    desk.write("q.tlane", SQL);
    desk.write(
        "b.tlane",
        "from \"@lib/ops.py\" import double\nlet n = [1, 2]\nlet twice = double(n.value)\n",
    );
    desk.tl("check --codegen --update-lock").ok();
    desk.run("q.tlane:big");
    desk.run("b.tlane");
    std::fs::write(lib.root.join("ops.py"), "def double(x: int) -> int: return x + x\n").unwrap();
    git(&["commit", "-qam", "second"]);
    lib.tl("run pipeline.tlane").ok();
}

fn scan(desk: &Desk) -> Service {
    let mut command = desk.command("--json ui --port 0 --scan");
    command.arg(desk.folder());
    desk.serve(command)
}

#[tokio::test(flavor = "multi_thread")]
async fn projects_of_a_scan_know_how_they_use_each_other() {
    let desk = Desk::new();
    folder(&desk);
    let window = scan(&desk);
    let (_, found) = ask(&window, "projects/dependencies", json!({})).await;
    let edge = &found["edges"][0];
    assert_eq!((&edge["from"], &edge["to"], &edge["alias"]), (&json!("work"), &json!("lib"), &json!("lib")));
    let kinds = (&edge["kind"], &edge["lag"], &edge["newer"], &edge["store"]);
    assert_eq!(kinds, (&json!("pin"), &json!("behind"), &json!(1), &json!(false)), "{found}");
    let of = |name: &str| found["projects"].as_array().unwrap().iter().find(|p| p["name"] == name).unwrap();
    assert_eq!((&of("work")["behind"], &of("lib")["used_by"]), (&json!(1), &json!(1)), "{found}");

    let (_, impact) = ask(&window, "projects/impact", json!({ "project": "lib" })).await;
    let consumer = &impact["projects"][0];
    assert_eq!((&consumer["project"], &consumer["error"]), (&json!("work"), &Value::Null), "{impact}");
    let plans = consumer["plans"].as_array().unwrap();
    let file = plans.iter().find(|plan| plan["file"] == "b.tlane").unwrap_or_else(|| panic!("{impact}"));
    assert!(file["summary"].is_object() && file["error"].is_null(), "{impact}");

    let plan = |file: &str| {
        json!({ "source": "Current", "branch": "main",
            "selection": { "target": { "File": { "path": file, "names": [] } } } })
    };
    let inputs = async |file| ask(&window, "work/PlanInputs", plan(file)).await.1["Sources"].clone();
    assert_eq!((inputs("b.tlane").await, inputs("q.tlane").await), (json!(["lib"]), json!([])));

    // A checkout in place of the pin.
    desk.write("tl.local.toml", "[deps.override.lib]\npath = \"../lib\"\n");
    let (_, found) = ask(&window, "projects/dependencies", json!({})).await;
    assert_eq!((&found["edges"][0]["kind"], &found["edges"][0]["to"]), (&json!("dev"), &json!("lib")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_reads_the_last_version_and_counts_lines_from_zero() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    desk.write("q.tlane", &format!("let later = [1]\n{SQL}"));
    let window = scan(&desk);
    let find = async |query| ask(&window, "projects/search", json!({ "query": query })).await.1;
    let found = find("big").await;
    let hit = found["results"].as_array().unwrap().iter().find(|hit| hit["name"] == "q.tlane:big");
    assert_eq!(hit.unwrap_or_else(|| panic!("{found}"))["line"], 1, "{found}");
    assert_eq!(find("later").await["results"], json!([]), "no run had it");
}

#[tokio::test(flavor = "multi_thread")]
async fn projects_without_data_are_listed_and_stay_as_they_are() {
    let desk = Desk::new();
    let fresh = desk.beside("fresh");
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let window = scan(&desk);
    let list = async |fingerprints: Value| {
        let (status, list) = ask(&window, "projects", json!({ "fingerprints": fingerprints })).await;
        assert_eq!(status, 200, "{list}");
        let named = list["projects"].as_array().unwrap().iter();
        named
            .map(|item| (item["name"].as_str().unwrap().to_owned(), item.clone()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let shown = list(json!(["work"])).await;
    assert_eq!((&shown["fresh"]["state"], &shown["work"]["state"]), (&json!("empty"), &json!("open")));
    assert!(shown["work"]["summary"]["run"].is_object(), "{shown:?}");
    assert!(shown["work"]["overview"]["head"].is_string(), "{shown:?}");
    assert!(
        shown["work"]["fingerprint"].is_string() || shown["work"]["fingerprint"].is_object(),
        "{shown:?}"
    );
    let (status, said) = ask(&window, "fresh/Branches", json!(null)).await;
    assert!(status == 404 && said.to_string().contains("no store yet"), "{status} {said}");
    assert!(!fresh.root.join(".tensorlane").exists(), "looking makes no store");

    // Its data goes while another process owns it.
    let (_, seen) = ask(&window, "work/Remove", json!({})).await;
    let token = seen["Removal"]["token"].as_str().unwrap_or_else(|| panic!("{seen}")).to_owned();
    let confirmed = |name: &str| json!({ "confirm": name, "token": token, "force": false });
    assert_eq!(ask(&window, "work/Remove", confirmed("other")).await.0, 400);
    let (status, gone) = ask(&window, "work/Remove", confirmed("work")).await;
    assert_eq!((status, &gone["Removal"]), (200, &Value::Null), "{gone}");
    assert_eq!(list(json!([])).await["work"]["state"], "empty");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_runs_the_apps_of_its_project_and_removes_its_data() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let manifest = std::fs::read_to_string(desk.root().join("tl.toml")).unwrap();
    desk.write(
        "tl.toml",
        &format!("{manifest}\n[app.page]\nentry = \"page.py\"\nread = [\"q.tlane:big\"]\n[app.broken]\nentry = \"broken.py\"\n"),
    );
    let page = "import os, sys\nserver = [sys.executable, \"-m\", \"http.server\", \"--bind\"]\n\
        os.execv(sys.executable, [*server, os.environ[\"HOST\"], os.environ[\"PORT\"]])\n";
    desk.write("page.py", page);
    desk.write("broken.py", "raise SystemExit(\"it cannot start\")\n");
    let window = desk.serve(desk.command("--json ui --port 0"));
    let url = window.said["url"].as_str().unwrap().to_owned();
    let page = soon("the page", reqwest::get(&url)).await.unwrap();
    let policy = page.headers()["content-security-policy"].to_str().unwrap().to_owned();
    assert!(policy.contains("frame-src") && policy.contains("http://localhost:*"), "{policy}");
    let mode = soon("the mode", reqwest::get(format!("{url}mode.json"))).await.unwrap().text().await.unwrap();
    assert_eq!(serde_json::from_str::<Value>(&mode).unwrap()["apps"], true);

    let program = |name: &str, change: &str| json!({ "branch": "main", "name": name, "change": change });
    let state =
        async |name, change| ask(&window, "work/Program", program(name, change)).await.1["Program"].clone();
    assert_eq!(state("page", "Status").await["port"], Value::Null);
    let started = state("page", "Start").await;
    let port = started["port"].as_u64().unwrap_or_else(|| panic!("{started}"));
    assert_eq!(state("page", "Start").await["port"], port, "it runs once");
    let shown = soon("the app", reqwest::get(format!("http://127.0.0.1:{port}/q.tlane"))).await.unwrap();
    assert!(shown.text().await.unwrap().contains("let big"));
    let broken = state("broken", "Start").await;
    assert!(broken["port"].is_null() && broken["output"].to_string().contains("it cannot start"), "{broken}");

    let (_, seen) = ask(&window, "work/Remove", json!({})).await;
    let confirmed = json!({ "confirm": "work", "token": seen["Removal"]["token"], "force": false });
    let (status, gone) = ask(&window, "work/Remove", confirmed).await;
    assert_eq!((status, &gone["Removal"]), (200, &Value::Null), "{gone}");
    assert!(reqwest::get(format!("http://127.0.0.1:{port}/")).await.is_err(), "its apps ended before");
    let (status, said) = ask(&window, "work/Branches", json!(null)).await;
    assert!(status == 404 && said.to_string().contains("was removed"), "{said}");
    // The seat is free, so another server can own a new store.
    desk.run("q.tlane:big");
    assert!(desk.tl("--json api").json()["url"].as_str().unwrap().starts_with("unix:"));
    assert_eq!(window.stop(), Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_and_changes_tell_what_versions_have() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let first = desk.run("q.tlane:big")["commit"].clone();
    desk.write("q.tlane", &SQL.replace("n * 10", "n * 20"));
    desk.write("notes.md", "nothing\n");
    let second = desk.run("q.tlane:big")["commit"].clone();
    let window = desk.serve(desk.command("--json ui --port 0"));
    let (_, usage) = ask(&window, "work/Storage", json!({ "Usage": { "branch": "main" } })).await;
    let usage = &usage["Storage"];
    assert_eq!((&usage["can_delete"], &usage["truncated"]), (&json!(true), &json!(false)), "{usage}");
    // Other code makes another version of the table with the same name.
    let tables = usage["tables"].as_array().unwrap().iter().filter(|table| table["name"] == "q.tlane:big");
    let tables: Vec<_> = tables.collect();
    let [table] = &tables[..] else { panic!("{usage}") };
    assert_eq!(
        (&table["in_code"], table["versions"].as_array().unwrap().len()),
        (&json!(true), 2),
        "{usage}"
    );
    let old = &table["versions"][1];
    assert_eq!((&table["versions"][0]["commit"], &old["commit"]), (&second, &first));
    assert_eq!(table["versions"][0]["keep"][0], json!({ "kind": "branch", "name": "main", "path": null }));
    assert_eq!(old["current"], false, "{old}");
    assert!(table["bytes"].as_u64().unwrap() > 0 && usage["free"]["stamp"].is_u64(), "{usage}");
    let (_, evicted) = ask(&window, "work/Storage", json!({ "Evicted": { "commit": second } })).await;
    assert_eq!(evicted["Storage"], json!({ "evicted": [], "truncated": false }));

    let between =
        json!({ "branch": "main", "from": { "Commit": first }, "to": { "Commit": second }, "file": null });
    let (_, changes) = ask(&window, "work/Changes", between).await;
    let changes = &changes["Changes"];
    let of = |path: &str| {
        let files = changes["files"].as_array().unwrap();
        files.iter().find(|file| file["path"] == path).unwrap_or_else(|| panic!("{changes}"))
    };
    assert_eq!((&of("q.tlane")["affects"], &of("notes.md")["affects"]), (&json!(true), &json!(false)));
    assert_eq!(changes["roles_errors"], json!([null, null]));
    assert!(!of("q.tlane")["roles"][0].is_null(), "{changes}");
    let data = &changes["data"];
    assert!(!data["operations"].as_array().unwrap().is_empty(), "{changes}");
    let blocks = &data["outputs"][0]["blocks"];
    assert_eq!(
        (blocks, &data["truncated"]),
        (&json!({ "added": 1, "removed": 1, "changed": 0 }), &json!(false))
    );
    // The head of a branch is a version as well.
    let head = json!({ "branch": "main", "from": { "Commit": first }, "to": "Head", "file": null });
    let (_, latest) = ask(&window, "work/Changes", head).await;
    assert_eq!(latest["Changes"]["data"], *data, "{latest}");
    let (_, telemetry) = ask(&window, "work/Telemetry", json!(null)).await;
    let telemetry = &telemetry["Telemetry"];
    assert!(telemetry["total_commits"].as_u64().unwrap() >= 2, "{telemetry}");
    assert!(telemetry["last_commit_age_s"].as_u64().unwrap() < 600, "it is in seconds: {telemetry}");
}
