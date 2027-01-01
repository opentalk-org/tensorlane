//! `tl ui`, with a tab that behaves like the one in a browser.
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};

#[cfg(target_os = "linux")]
use rustix::fs::inotify;
use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value, json};

use crate::desk::{Desk, SQL};
use crate::soon;

async fn post(url: &str, route: &str, body: Value) -> Value {
    let sent = reqwest::Client::new().post(format!("{url}screen/{route}")).body(body.to_string()).send();
    let answer = soon("the answer", sent).await.unwrap();
    assert_eq!(answer.status(), 200);
    serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap()
}

fn report(answers: Value) -> Value {
    let tab = json!({"id": "t1", "idle_ms": 5, "project": "work", "view": "tables"});
    json!({"client": "c1", "browser": "Firefox", "name": "Ada", "label": "laptop", "tabs": [tab],
        "answers": answers})
}

#[tokio::test(flavor = "multi_thread")]
async fn the_workbench_shows_the_project_and_its_tabs_obey() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let window = desk.serve(desk.command("--json ui --port 0"));
    let url = window.said["url"].as_str().unwrap().to_owned();
    let get = async |path: &str| {
        let answer = soon("the answer", reqwest::get(format!("{url}{path}"))).await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    };
    let (status, page) = get("").await;
    assert!(status == 200 && page.contains("<!doctype html>"), "{page}");
    let mode: Value = serde_json::from_str(&get("mode.json").await.1).unwrap();
    assert_eq!((&mode["project"], &mode["hosted"]), (&json!("work"), &json!(false)));
    assert_eq!(mode["projects"], false, "a window with one project opens on it: {mode}");
    let query = json!({"branch": "main"}).to_string();
    let print = reqwest::Client::new().post(format!("{url}v1/work/PlanFingerprint")).body(query);
    let print = soon("the answer", print.send()).await.unwrap().text().await.unwrap();
    assert!(print.contains("\"local\":false"), "the checkout is what ran: {print}");

    // Other programs make the directory of all caches too, and with the usual permissions.
    let cache = desk.home().join(".cache/tensorlane");
    std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o755)).unwrap();
    let machine = reqwest::Client::new().post(format!("{url}v1/work/Resources")).send();
    assert_eq!(soon("the answer", machine).await.unwrap().status(), 200);

    assert!(desk.tl("ui tabs").failed().contains("No Workbench tab is open"));
    post(&url, "report", report(json!([]))).await;
    assert!(desk.tl("ui tabs --all").ok().contains("t1"));
    let asked = desk.command("--json ui state --all");
    let asked = tokio::task::spawn_blocking(move || crate::desk::finish(asked, ""));
    let polled = post(&url, "poll", json!({"client": "c1", "received": 0})).await;
    let command = &polled["commands"][0];
    assert_eq!(command["ask"]["kind"], "state");
    post(&url, "report", report(json!([[command["id"], {"table": "q.tlane:big"}]]))).await;
    assert!(asked.await.unwrap().ok().contains("q.tlane:big"));

    // SDKs share the window instead of a server of their own.
    assert!(desk.tl("api").json()["url"].as_str().unwrap().starts_with("unix:"));
    assert!(desk.tl("store rm --yes work").failed().contains("tl ui"));
    assert_eq!(window.stop(), Some(0));
    desk.tl("store rm --yes work").ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scan_serves_projects_that_have_a_store() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let mut single = desk.command("--json ui --port 0 --scan");
    single.arg(desk.root());
    let single = desk.serve(single);
    let mode = reqwest::get(format!("{}mode.json", single.said["url"].as_str().unwrap()));
    let mode = soon("the answer", mode).await.unwrap().text().await.unwrap();
    assert_eq!(serde_json::from_str::<Value>(&mode).unwrap()["projects"], true, "{mode}");
    drop(single);
    let other = desk.beside("other");
    other.tl("run pipeline.tlane").ok();
    let running = other.tl("--json api").json();
    let fresh = desk.beside("fresh");
    let mut command = desk.command("--json ui --port 0 --scan");
    command.arg(desk.folder());
    let window = desk.serve(command);
    let url = window.said["url"].as_str().unwrap().to_owned();
    let mode =
        soon("the answer", reqwest::get(format!("{url}mode.json"))).await.unwrap().text().await.unwrap();
    assert_eq!(serde_json::from_str::<Value>(&mode).unwrap()["projects"], true, "{mode}");
    for (project, status) in [("work", 200), ("other", 200), ("fresh", 404)] {
        let asked = reqwest::Client::new().post(format!("{url}v1/{project}/Telemetry")).send();
        assert_eq!(soon("the answer", asked).await.unwrap().status(), status, "{project}");
    }
    assert_eq!(other.tl("--json api").json(), running, "a store keeps the server that it has");
    assert!(!fresh.root.join(".tensorlane").exists(), "looking creates no store");
}

/// Requests that find the background server of another build at the same time get one new server, not one each.
#[tokio::test(flavor = "multi_thread")]
async fn requests_together_replace_the_server_of_another_build_once() {
    let desk = Desk::new();
    let other = desk.beside("other");
    other.tl("run pipeline.tlane").ok();
    // The same program under another name counts as another build.
    let binary = std::path::Path::new(env!("CARGO_BIN_EXE_tl"));
    let builds = tempfile::tempdir_in(binary.parent().unwrap()).unwrap();
    let before = builds.path().join("tl");
    std::fs::hard_link(binary, &before).unwrap();
    let window = desk.serve({
        let mut command = desk.command("--json ui --port 0 --scan");
        command.arg(desk.folder());
        command
    });
    let url = window.said["url"].as_str().unwrap().to_owned();
    for _ in 0..3 {
        let mut old = Command::new(&before);
        old.args(["--json", "api"]).current_dir(&other.root).env_clear();
        old.envs(desk.command("api").get_envs().filter_map(|(name, value)| Some((name, value?))));
        old.stdout(Stdio::piped()).stderr(Stdio::piped());
        crate::desk::finish(old, "").ok();
        let asked = (0..12).map(|_| {
            let sent = reqwest::Client::new().post(format!("{url}v1/other/Telemetry")).send();
            tokio::spawn(async move {
                let answer = sent.await.unwrap();
                (answer.status().as_u16(), answer.text().await.unwrap())
            })
        });
        for answer in asked.collect::<Vec<_>>() {
            let (status, said) = soon("the answer", answer).await.unwrap();
            assert_eq!(status, 200, "{said}");
        }
    }
}

/// An owner that ends before it serves anybody leaves its place to the next one.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_outlives_an_owner_that_never_started() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    desk.tl("api").ok();
    let owners = desk.home().join(".cache/tensorlane/owners");
    let files: Vec<_> = std::fs::read_dir(owners).unwrap().map(|entry| entry.unwrap().path()).collect();
    let kind =
        |kind: &str| files.iter().find(|path| path.extension().is_some_and(|end| end == kind)).unwrap();
    let record: Value = serde_json::from_slice(&std::fs::read(kind("json")).unwrap()).unwrap();
    let pid = Pid::from_raw(i32::try_from(record["pid"].as_i64().unwrap()).unwrap()).unwrap();
    kill_process(pid, Signal::KILL).unwrap();
    let lock = std::fs::OpenOptions::new().write(true).open(kind("lock")).unwrap();
    lock.lock().unwrap();
    std::fs::remove_file(kind("json")).unwrap();

    let asked = desk.command("--json api");
    let asked = tokio::task::spawn_blocking(move || crate::desk::finish(asked, ""));
    #[cfg(target_os = "linux")]
    {
        // It looks at the lock again and again.
        let seen = inotify::init(inotify::CreateFlags::NONBLOCK).unwrap();
        inotify::add_watch(&seen, kind("lock"), inotify::WatchFlags::OPEN).unwrap();
        let looked = async {
            let (mut looks, mut room) = (0, [std::mem::MaybeUninit::uninit(); 4096]);
            while looks < 100 {
                match inotify::Reader::new(&seen, &mut room).next() {
                    Ok(_) => looks += 1,
                    Err(_) => tokio::task::yield_now().await,
                }
            }
        };
        soon("the lock", looked).await;
    }
    #[cfg(not(target_os = "linux"))]
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    drop(lock);
    let said = soon("the answer", asked).await.unwrap().json();
    assert!(said["url"].as_str().unwrap().starts_with("unix:"), "{said}");
}

/// SQL reads the last version of a branch, so its schema describes that version and not the checkout.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_belongs_to_the_rows_of_its_branch() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    let manifest = std::fs::read_to_string(desk.root().join("tl.toml")).unwrap();
    let app = |name: &str| {
        let text = format!("{manifest}\n[app.{name}]\nentry = \"app.py\"\nread = [\"q.tlane:big\"]\n");
        desk.write("tl.toml", &text);
    };
    desk.write("app.py", "");
    app("before");
    let window = desk.serve(desk.command("--json ui --port 0"));
    let url = window.said["url"].as_str().unwrap().to_owned();
    let name = async || {
        let asked = reqwest::Client::new().post(format!("{url}v1/work/Schema"));
        let answer =
            soon("the answer", asked.body(json!({"branch": "main"}).to_string()).send()).await.unwrap();
        let said = answer.text().await.unwrap();
        let schema: Value = serde_json::from_str(said.lines().next().unwrap()).unwrap();
        schema["Schema"]["apps"][0]["name"].as_str().unwrap_or_else(|| panic!("{said}")).to_owned()
    };
    assert_eq!(name().await, "before", "a branch without a version has the checkout");
    desk.run("q.tlane:big");
    app("after");
    assert_eq!(name().await, "before");
    desk.run("q.tlane:big");
    assert_eq!(name().await, "before", "a run that changes nothing makes no version");
}
