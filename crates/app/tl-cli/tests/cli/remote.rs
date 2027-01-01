//! The same commands on `tl-server`, over HTTP and HTTPS.
use serde_json::{Value, json};
use tl_api::Visitors;

use crate::{
    host::{Host, OPERATOR, Options},
    tl::{Desk, Said, exists},
};

/// Commands block, and the server answers them from this process.
async fn on<T: Send + 'static>(
    desk: &std::sync::Arc<Desk>,
    work: impl FnOnce(&Desk) -> T + Send + 'static,
) -> T {
    let desk = desk.clone();
    tokio::task::spawn_blocking(move || work(&desk)).await.unwrap()
}

fn login(desk: &Desk, address: &str, ca: Option<&[u8]>) -> Said {
    let mut line = format!("auth --name up login {address}");
    if let Some(ca) = ca {
        desk.write("ca.pem", std::str::from_utf8(ca).unwrap());
        line += " --ca ca.pem";
    }
    desk.feed(&line, OPERATOR)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_project_on_a_server_answers_like_a_local_one() {
    for tls in [false, true] {
        let host = Host::with(Options { tls, ..Options::default() }).await;
        let (address, ca) = (host.address.clone(), host.ca.clone());
        let desk = std::sync::Arc::new(Desk::empty());
        on(&desk, move |desk| {
            login(desk, &address, ca.as_deref()).ok();
            let tl = |line: &str| desk.tl(&format!("--store up:demo {line}"));
            let feed = |line: &str, text: &str| desk.feed(&format!("--store up:demo {line}"), text);
            tl("run a.tlane:numbers").ok();
            let edited = feed("--json edit a.tlane:numbers append", "{\"x\":1}\n{\"x\":2}\n").json();
            assert_eq!(tl("--json log").json()[0]["commit"], edited["commit"]);

            let plan = tl("--json plan a.tlane:a").json();
            let hash = plan["plan_hash"].as_str().unwrap();
            let ran = tl(&format!("--json run a.tlane:a --plan {hash}")).json();
            assert_eq!(ran["status"], "succeeded");
            let run = ran["run_id"].as_str().unwrap();
            assert_eq!(tl(&format!("wait {run} --timeout 60s")).code, 0);
            assert_eq!(tl("--json status").json()["run_id"], run);
            let detached = tl("--json run a.tlane:b --detach").json();
            assert_eq!(tl(&format!("wait {}", detached["run_id"].as_str().unwrap())).code, 0);

            let sql = "SELECT value FROM \"a.tlane:a\" ORDER BY value";
            let query =
                |format: &str| desk.args(&["--store", "up:demo", "sql", sql, "--format", format]).ok();
            assert_eq!(query("csv"), "value\n2\n4\n");
            assert_eq!(query("ndjson"), "{\"value\":2}\n{\"value\":4}\n");
            assert_eq!(query("json"), "[{\"value\":2},{\"value\":4}]\n");
            assert!(query("table").contains("| 4     |"));

            tl(&format!("tag v1 --run {run}")).ok();
            assert_eq!(tl("--json tag").json()[0]["name"], "v1");
            tl("tag -d v1").ok();
            let pins = tl("--json pin a.tlane:a").json();
            tl(&format!("unpin {}", pins[0]["Pin"]["id"].as_str().unwrap())).ok();
            assert!(tl("branch").ok().starts_with("main  "));
            let shared = tl("--json share a.tlane:a --where value>2").json();
            assert_eq!(
                tl(&format!("share revoke {}", shared["share_id"].as_str().unwrap())).ok(),
                "Revoked\n"
            );
            assert!(tl("gc --dry-run").ok().starts_with("Would delete"));
            assert_eq!(feed("--json secret set KEY", "v").json(), json!({ "applied": true }));
            assert_eq!(tl("--json secret ls").json(), json!(["KEY"]));
            tl("secret rm KEY").ok();
            assert_eq!(tl("--json secret ls").json(), json!([]));
            assert!(tl("schema").ok().contains("a.tlane:numbers"));
            assert_eq!(tl("--json run a.tlane:a --from main").json()["status"], "succeeded");
            assert_eq!(tl("--json run a.tlane:a --try 1").json()["branch"], "try/main");
            assert!(tl("gc --drop a.tlane:a --dry-run").ok().starts_with("Would withdraw a.tlane:a, "));
            assert!(tl("store rm --yes demo").failed().contains("is on a server"));

            let api = tl("api").json();
            assert_eq!((&api["url"], &api["project"]), (&json!(address), &json!("demo")));
            assert_eq!(api["token"], OPERATOR);
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_of_a_server_moves_another_one_there() {
    let host = Host::new().await;
    let address = host.address.clone();
    let desk = std::sync::Arc::new(Desk::empty());
    on(&desk, move |desk| {
        login(desk, &address, None).ok();
        let up = |line: &str| desk.tl(&format!("--store up:demo {line}"));
        up("run a.tlane:numbers").ok();
        desk.feed("--store up:demo edit a.tlane:numbers append", "{\"x\":1}\n").ok();
        let ran = up("--json --branch exp run a.tlane:a --from main").json();
        // The selected store is another one, and has nothing to do with it.
        let pushed = desk.tl("--json push up:demo/exp --to up:demo --branch main").json();
        assert_eq!(pushed, json!({"branch": "main", "commit": ran["commit"], "objects_copied": 0}));
        assert_eq!(up("--json log").json()[0]["commit"], ran["commit"]);
        assert!(desk.tl("push up:demo/exp --to up:demo").failed().contains("has exp already"));
        assert!(desk.tl("push no:demo/exp --to up:demo").failed().contains("no saved login"));
        // Only the store of the source is opened, and none is made here.
        let elsewhere = desk.tl("push up:demo/exp --to file:///nowhere").failed();
        assert!(!elsewhere.contains("no saved login"), "{elsewhere}");
        assert!(!exists(&desk.root().join(".tensorlane")));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_does_only_what_it_allows() {
    let host = Host::new().await;
    let address = host.address.clone();
    let desk = std::sync::Arc::new(Desk::empty());
    on(&desk, move |desk| {
        let refused = desk.feed(&format!("auth login {address}"), "not-a-token-of-this-server");
        assert_ne!(refused.code, 0);
        assert!(desk.tl("--store default:demo log").failed().contains("no saved login"), "it was not saved");

        login(desk, &address, None).ok();
        let logins = desk.home().join(".config/tensorlane/logins");
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &std::path::Path| path.metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&logins), 0o700);
        for entry in std::fs::read_dir(&logins).unwrap() {
            assert_eq!(mode(&entry.unwrap().path()), 0o600);
        }

        desk.tl("--store up:demo run a.tlane:numbers").ok();
        // The operator may use both projects, so a token command has to say which.
        assert!(desk.tl("auth --name up token ls").failed().contains("--store up:"));
        let made = desk.tl("--store up:demo auth token create reader --role viewer").ok();
        let record: Value = serde_json::from_str(&made).unwrap();
        assert_eq!((&record["url"], &record["project"]), (&json!(address), &json!("demo")));
        desk.feed(&format!("auth --name reader login {address} --token-file -"), &made).ok();
        assert!(
            desk.feed("auth --name x login http://127.0.0.1:1", &made).failed().contains("another server")
        );
        desk.tl("--store reader:demo log").ok();
        let edited = desk.feed("--json --store reader:demo edit a.tlane:numbers append", "{\"x\":1}");
        assert!(edited.code == 1 && edited.out.contains("PermissionDenied"), "{}", edited.out);

        assert!(desk.tl("auth --name reader token ls").code != 0, "a viewer lists no tokens");
        assert!(desk.tl("--store up:demo token ls").ok().contains("reader"));
        assert_eq!(desk.tl("--store up:demo token revoke reader").ok(), "Revoked\n");
        assert_ne!(desk.tl("--store reader:demo log").code, 0);
        // As an older version left them. A command finds them there, and a logout deletes every copy.
        let older = desk.home().join(".config/tl/logins");
        std::fs::create_dir_all(older.parent().unwrap()).unwrap();
        std::fs::rename(&logins, &older).unwrap();
        desk.tl("--store up:demo log").ok();
        let count = |dir| std::fs::read_dir(dir).unwrap().count();
        let (before, kept) = (count(&older), count(&logins));
        desk.tl("auth --name up logout").ok();
        assert_eq!((count(&older), count(&logins)), (before - 1, kept - 1));
        assert!(desk.tl("--store up:demo log").failed().contains("no saved login"));

        let mut variables = desk.command(&["--store", "any:demo", "log"]);
        variables.env("TL_SERVER", &address).env("TL_AUTH_TOKEN", OPERATOR);
        Desk::finish(variables, "").ok();
        let mut half = desk.command(&["--store", "any:demo", "log"]);
        half.env("TL_AUTH_TOKEN", OPERATOR);
        assert!(Desk::finish(half, "").failed().contains("together"));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn screen_commands_reach_the_tabs_of_a_window() {
    let host = Host::with(Options { visitors: Some(Visitors::default()), ..Options::default() }).await;
    let tab = json!({"id": "t1", "idle_ms": 5, "project": "demo", "view": "tables"});
    let report = |answers: Value| {
        json!({"client": "c1", "browser": "Firefox", "name": "Ada", "label": "laptop", "tabs": [tab],
            "answers": answers})
        .to_string()
    };
    let desk = std::sync::Arc::new(Desk::empty());
    let url = host.address.clone();
    let none = on(&desk, move |desk| desk.tl(&format!("ui state --url {url}"))).await;
    assert!(none.code == 1 && none.out.contains("No Workbench tab is open"), "{}", none.out);

    host.post(None, "/screen/report", report(json!([]))).await;
    let url = host.address.clone();
    let tabs = on(&desk, move |desk| desk.tl(&format!("--json ui tabs --url {url}")).json()).await;
    assert_eq!((&tabs["tabs"][0]["tab"], &tabs["tabs"][0]["person"]), (&json!("t1"), &json!("Ada")));

    let url = host.address.clone();
    let show = on(&desk, move |desk| desk.tl(&format!("--json ui show a.tlane:a --row 3 --url {url}")));
    let answer = async {
        let poll = json!({"client": "c1", "received": 0}).to_string();
        let polled: Value = serde_json::from_str(&host.post(None, "/screen/poll", poll).await.1).unwrap();
        let command = polled["commands"][0].clone();
        host.post(None, "/screen/report", report(json!([[command["id"], {"table": "a.tlane:a"}]]))).await;
        command["ask"].clone()
    };
    let (shown, asked) = crate::rig::soon(async { tokio::join!(show, answer) }).await;
    assert_eq!(asked, json!({"kind": "show", "target": "a.tlane:a", "row": "3"}));
    assert_eq!(shown.json()["table"], "a.tlane:a");

    let gone = on(&desk, |desk| desk.tl("ui tabs --url http://127.0.0.1:1")).await;
    assert!(gone.failed().contains("no `tl ui` answers"));
}
