//! `tl ui`, with a tab that behaves like the one in a browser.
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
    let query = json!({"branch": "main"}).to_string();
    let print = reqwest::Client::new().post(format!("{url}v1/work/PlanFingerprint")).body(query);
    let print = soon("the answer", print.send()).await.unwrap().text().await.unwrap();
    assert!(print.contains("\"local\":false"), "the checkout is what ran: {print}");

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
    let other = desk.beside("other");
    other.tl("run pipeline.tlane").ok();
    let running = other.tl("--json api").json();
    let fresh = desk.beside("fresh");
    let mut command = desk.command("--json ui --port 0 --scan");
    command.arg(desk.folder());
    let window = desk.serve(command);
    let url = window.said["url"].as_str().unwrap().split('?').next().unwrap().to_owned();
    for (project, status) in [("work", 200), ("other", 200), ("fresh", 401)] {
        let asked = reqwest::Client::new().post(format!("{url}v1/{project}/Telemetry")).send();
        assert_eq!(soon("the answer", asked).await.unwrap().status(), status, "{project}");
    }
    assert_eq!(other.tl("--json api").json(), running, "a store keeps the server that it has");
    assert!(!fresh.root.join(".tensorlane").exists(), "looking creates no store");
}
