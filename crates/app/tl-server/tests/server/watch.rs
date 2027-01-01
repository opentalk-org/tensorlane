//! Tables and runs that somebody follows, and runs that follow their inputs.
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use serde_json::{Value, json};
use tl_api::Permission;

use crate::host::{Host, OPERATOR, may};
use crate::rig::soon;

const TABLE: &str = "a.tlane:numbers";

/// The records of an answer as they come.
pub async fn records(
    host: &Host,
    token: &str,
    route: &str,
    ask: impl ToString,
) -> (u16, std::pin::Pin<Box<dyn Stream<Item = Value> + Send>>) {
    let request = reqwest::Client::new().post(format!("{}/v1/demo/{route}", host.address));
    let answer = soon(request.bearer_auth(token).body(ask.to_string()).send()).await.unwrap();
    let status = answer.status().as_u16();
    let lines = futures_util::stream::unfold((answer, Vec::new()), |(mut answer, mut held)| async move {
        loop {
            if let Some(end) = held.iter().position(|byte| *byte == b'\n') {
                let rest = held.split_off(end + 1);
                return Some((serde_json::from_slice(&held).unwrap(), (answer, rest)));
            }
            held.extend_from_slice(&answer.chunk().await.unwrap()?);
        }
    });
    (status, Box::pin(lines))
}

pub async fn next(records: &mut (impl Stream<Item = Value> + Unpin)) -> Value {
    soon(records.next()).await.expect("another record")
}

fn counts(delta: &Value) -> [u64; 3] {
    ["rows_added", "rows_updated", "rows_deleted"].map(|name| delta[name].as_u64().unwrap())
}

async fn append(db: &tl_client::Project, rows: &[i64]) {
    let rows: Vec<Value> = rows.iter().map(|x| json!({ "x": x })).collect();
    db.table(TABLE).append(&rows).await.unwrap();
}

async fn head(host: &Host) -> Value {
    let ask = json!({ "branch": "main", "limit": 1 }).to_string();
    let (_, answer) = host.post(Some(OPERATOR), "/v1/demo/Log", ask).await;
    serde_json::from_str::<Value>(answer.lines().next().unwrap()).unwrap()["History"]["commit"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watched_table_says_every_change_in_order() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    append(&db, &[1, 2, 3]).await;
    let first = head(&host).await;
    // A run changes other tables only.
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    let since = head(&host).await;
    let ask = |since: Option<&Value>| json!({ "branch": "main", "table": TABLE, "since": since });
    let (status, mut all) = records(&host, OPERATOR, "Subscribe", ask(None)).await;
    assert_eq!(status, 200);
    let delta = next(&mut all).await["Delta"].clone();
    assert_eq!((&delta["commit_id"], counts(&delta)), (&first, [3, 0, 0]));
    append(&db, &[4]).await;
    let second = head(&host).await;
    let delta = next(&mut all).await["Delta"].clone();
    assert_eq!((&delta["commit_id"], counts(&delta)), (&second, [1, 0, 0]));
    append(&db, &[5, 6]).await;
    // One that comes back catches up, also after a version that changed something else.
    for since in [&since, &first] {
        let (_, mut later) = records(&host, OPERATOR, "Subscribe", ask(Some(since))).await;
        let deltas = [next(&mut later).await, next(&mut later).await];
        assert_eq!(deltas.each_ref().map(|delta| counts(&delta["Delta"])), [[1, 0, 0], [2, 0, 0]]);
        assert_eq!(deltas[0]["Delta"]["commit_id"], second);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn one_watcher_that_is_refused_leaves_the_others() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    append(&db, &[1, 2, 3]).await;
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    let table = |name: &str| json!({ "Subscribe": { "branch": "main", "table": name } });
    let latest = json!({ "Observe": { "branch": "main", "run": null, "mode": "Watch" } });
    let ask = json!([table("a.tlane:absent"), table(TABLE), latest]);
    let (status, mut events) = records(&host, OPERATOR, "Watch", ask).await;
    assert_eq!(status, 200);
    let mut seen = [Value::Null, Value::Null, Value::Null];
    while seen.iter().any(Value::is_null) {
        let event = next(&mut events).await["Event"].clone();
        let of = event["of"].as_u64().unwrap() as usize;
        if seen[of].is_null() {
            seen[of] = event["reply"].clone();
        }
    }
    assert_eq!(seen[0]["Failed"]["code"], "NotFound", "{}", seen[0]);
    assert_eq!(counts(&seen[1]["Delta"]), [3, 0, 0]);
    assert!(seen[2]["Run"]["progress"]["state"]["Succeeded"].is_string(), "{}", seen[2]);

    // A token for some tables watches those and no others.
    let mut access = may(&[]);
    access.grant(Permission::Read, Some(TABLE.into()));
    let limited = host.token(access).await;
    let (_, mut own) = records(&host, &limited, "Subscribe", table(TABLE)["Subscribe"].clone()).await;
    assert_eq!(counts(&next(&mut own).await["Delta"]), [3, 0, 0]);
    let (status, _) = records(&host, &limited, "Subscribe", table("a.tlane:a")["Subscribe"].clone()).await;
    assert_eq!(status, 403);
}

fn continuous(options: Value) -> Value {
    let plan = json!({ "source": "Current", "branch": "main",
        "selection": { "target": { "File": { "path": "a.tlane", "names": [] } } } });
    let run = json!({ "plan": plan, "expected_plan_hash": null, "message": "", "detach": true });
    json!({ "run": run, "options": options })
}

async fn ask(host: &Host, token: &str, route: &str, ask: Value) -> (u16, Value) {
    let (status, answer) = host.post(Some(token), &format!("/v1/demo/{route}"), ask.to_string()).await;
    (status, serde_json::from_str(answer.lines().next().unwrap()).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_run_follows_its_inputs_until_it_is_stopped() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    append(&db, &[1, 2]).await;
    let (status, answer) =
        ask(&host, OPERATOR, "RunContinuous", continuous(json!({ "debounce_ms": 10 }))).await;
    assert_eq!(status, 200, "{answer}");
    let run = answer["Run"]["progress"]["run"].clone();
    let observe = json!({ "branch": "main", "run": run, "mode": "Once" });
    let state = async || ask(&host, OPERATOR, "Observe", observe.clone()).await.1["Run"].clone();
    assert_eq!(state().await["progress"]["state"], "Running");
    let rows = |count: u64| {
        let db = &db;
        async move {
            let query = "SELECT count(*) AS n FROM \"a.tlane:a\"";
            // The table is not there before the first run.
            while db.sql(query).first::<Value>().await.ok().flatten() != Some(json!({ "n": count })) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    soon(rows(2)).await;
    append(&db, &[3]).await;
    soon(rows(3)).await;
    assert_eq!(state().await["progress"]["state"], "Running");

    // Work that fails is tried again only when something changed.
    host.rig.calls.set("double", |_| Err(tl_core::Error::Call("ValueError: not now".into())));
    append(&db, &[4]).await;
    soon(async {
        while state().await["error"].is_null() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(state().await["progress"]["state"], "Running");
    host.rig.calls.set("double", |x| Ok(vec![x * 2]));
    append(&db, &[5]).await;
    soon(rows(5)).await;

    let viewer = host.token(may(&[Permission::Read])).await;
    assert_eq!(ask(&host, &viewer, "CancelRun", run.clone()).await.0, 403);
    assert_eq!(ask(&host, OPERATOR, "CancelRun", run.clone()).await.1, json!({ "Cancelled": true }));
    assert_eq!(state().await["progress"]["state"], "Cancelled");
    assert_eq!(ask(&host, OPERATOR, "CancelRun", run.clone()).await.1, json!({ "Cancelled": false }));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_run_ends_with_its_token_or_when_nothing_happens() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    append(&db, &[1]).await;
    let everything = tl_api::Access::everything();
    let (token, secret) =
        host.server.registry().create(&crate::host::demo(), "ci", everything).await.unwrap();
    let options = json!({ "debounce_ms": 10 });
    let run = ask(&host, &secret, "RunContinuous", continuous(options)).await.1["Run"].clone();
    let idle = json!({ "debounce_ms": 10, "idle_ttl_s": 1 });
    let short = ask(&host, OPERATOR, "RunContinuous", continuous(idle)).await.1["Run"].clone();
    let end = async |run: &Value| {
        let wait = json!({ "branch": "main", "run": run["progress"]["run"], "mode": { "Wait": {} } });
        soon(ask(&host, OPERATOR, "Observe", wait)).await.1["Run"].clone()
    };
    let ended = end(&short).await["progress"]["state"].clone();
    assert!(ended["Succeeded"].is_string() || ended == "Cancelled", "{ended}");
    host.server.registry().revoke(&crate::host::demo(), &token.id).await.unwrap();
    let ended = end(&run).await;
    assert_eq!(ended["progress"]["state"], "Cancelled");
    assert!(ended["error"].to_string().contains("revoked"), "{ended}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_some_branches_goes_on_only_in_their_history() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    append(&db, &[1]).await;
    let first = head(&host).await;
    append(&db, &[2]).await;
    let row = [json!({ "x": 9 })];
    db.on("hidden").table(TABLE).append(&row).await.unwrap();
    let hidden = db.log(Some("hidden"), 1).await.unwrap()[0].commit.clone();
    let branches = Some(["main".to_owned()].into());
    let token = host.token(tl_api::Access { branches, ..may(&[Permission::Read]) }).await;
    let ask = |branch: &str, since: Value| json!({ "branch": branch, "table": TABLE, "since": since });
    let (status, mut own) = records(&host, &token, "Subscribe", ask("main", first)).await;
    assert_eq!((status, counts(&next(&mut own).await["Delta"])), (200, [1, 0, 0]));
    // It cannot tell a version of another branch from one that does not exist.
    let mut said = Vec::new();
    for since in [hidden.clone(), "0".repeat(hidden.len())] {
        let body = ask("main", json!(since)).to_string();
        let (status, answer) = soon(host.post(Some(&token), "/v1/demo/Subscribe", body)).await;
        assert!(status != 200 && !answer.contains("Delta"), "{status} {answer}");
        said.push((status, answer.replace(&since, "")));
    }
    assert_eq!(said[0], said[1]);
    // Close the earlier `main` subscription so its background poll cannot race with the 403 check below.
    drop(own);
    tokio::time::sleep(Duration::from_millis(50)).await;
    host.reached();
    let (status, _) = records(&host, &token, "Subscribe", ask("hidden", json!(hidden))).await;
    assert_eq!((status, host.reached()), (403, vec![]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tag_with_the_name_of_an_allowed_branch_is_not_watched() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    append(&db, &[1]).await;
    let mut run = db.run("a.tlane").start().await.unwrap();
    run.wait().await.unwrap();
    db.tag("feature", &run).await.unwrap();
    let branches = Some(["feature".to_owned()].into());
    let token = host.token(tl_api::Access { branches, ..may(&[Permission::Read]) }).await;
    for since in [Value::Null, head(&host).await] {
        let ask = json!({ "branch": "feature", "table": TABLE, "since": since }).to_string();
        let (status, answer) = soon(host.post(Some(&token), "/v1/demo/Subscribe", ask)).await;
        assert!(status == 404 && !answer.contains("Delta"), "{status} {answer}");
    }
    db.on("feature").table(TABLE).append(&[json!({ "x": 5 }), json!({ "x": 6 })]).await.unwrap();
    let ask = json!({ "branch": "feature", "table": TABLE });
    let (_, mut own) = records(&host, &token, "Subscribe", ask).await;
    assert_eq!(counts(&next(&mut own).await["Delta"]), [2, 0, 0], "now there is such a branch");
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_follows_a_preset_needs_the_right_to_all_that_it_ran() {
    let host = Host::new().await;
    append(&host.client(OPERATOR).await, &[1]).await;
    let mut request = continuous(json!({ "debounce_ms": 10 }));
    request["run"]["plan"]["selection"]["target"] = json!({ "Preset": "quick" });
    let run = ask(&host, OPERATOR, "RunContinuous", request).await.1["Run"]["progress"]["run"].clone();
    let limited = |permission, table: &str| {
        let mut access = may(&[]);
        access.grant(permission, Some(table.into()));
        access
    };
    let reads = host.token(limited(Permission::Read, "a.tlane:a")).await;
    let runs = host.token(limited(Permission::Run, "a.tlane:a")).await;
    let observe = json!({ "branch": "main", "run": run, "mode": "Once" });
    let seen = async |token: &str| ask(&host, token, "Observe", observe.clone()).await.0;
    assert_eq!(seen(&reads).await, 200);
    host.code.lock().unwrap().presets.get_mut("quick").unwrap().targets = vec!["a.tlane:b".into()];
    soon(async {
        while seen(&reads).await != 404 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    // Nor does it show what it ran before to those who may only see what it runs now.
    assert_eq!(seen(&host.token(limited(Permission::Read, "a.tlane:b")).await).await, 404);
    assert_eq!(ask(&host, &runs, "CancelRun", run.clone()).await.1, json!({ "Cancelled": false }));
    assert_eq!(seen(OPERATOR).await, 200);
    assert_eq!(ask(&host, OPERATOR, "CancelRun", run).await.1, json!({ "Cancelled": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn those_who_watch_the_health_are_no_queries() {
    let host = Host::new().await;
    let mut watching = Vec::new();
    for _ in 0..3 {
        let (_, mut samples) = records(&host, OPERATOR, "Health", json!({ "watch": true })).await;
        assert_eq!(next(&mut samples).await["Health"]["active_queries"], 0);
        watching.push(samples);
    }
    let (_, mut events) = records(&host, OPERATOR, "Watch", json!([{ "Health": { "watch": true } }])).await;
    assert_eq!(next(&mut events).await["Event"]["reply"]["Health"]["active_queries"], 0);
    assert_eq!(
        ask(&host, OPERATOR, "Health", json!({ "watch": false })).await.1["Health"]["active_queries"],
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_run_can_be_followed_and_stopped_before_it_does_anything() {
    let host = Host::new().await;
    append(&host.client(OPERATOR).await, &[1]).await;
    let long = json!({ "debounce_ms": 3_600_000 });
    let run = ask(&host, OPERATOR, "RunContinuous", continuous(long)).await.1["Run"].clone();
    let id = run["progress"]["run"].clone();
    let watch = json!([{ "Observe": { "branch": "main", "run": id, "mode": "Watch" } }]);
    let (_, mut events) = records(&host, OPERATOR, "Watch", watch).await;
    let first = next(&mut events).await["Event"]["reply"]["Run"]["progress"].clone();
    assert_eq!((&first["state"], &first["sequence"]), (&json!("Running"), &json!(1)));
    assert_eq!(soon(ask(&host, OPERATOR, "CancelRun", id)).await.1, json!({ "Cancelled": true }));
    assert_eq!(next(&mut events).await["Event"]["reply"]["Run"]["progress"]["state"], "Cancelled");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_latest_run_that_is_over_is_not_followed() {
    let host = Host::new().await;
    host.client(OPERATOR).await.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    host.reached();
    let watch = json!([{ "Observe": { "branch": "main", "run": null, "mode": "Watch" } }]);
    let (_, mut events) = records(&host, OPERATOR, "Watch", watch).await;
    let state = next(&mut events).await["Event"]["reply"]["Run"]["progress"]["state"].clone();
    assert!(state["Succeeded"].is_string(), "{state}");
    assert!(!host.reached().contains(&"subscribe_run"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_that_is_revoked_while_changes_gather_starts_nothing() {
    let host = Host::new().await;
    append(&host.client(OPERATOR).await, &[1]).await;
    let all = tl_api::Access::everything();
    let (token, secret) = host.server.registry().create(&crate::host::demo(), "ci", all).await.unwrap();
    let options = json!({ "debounce_ms": 2000 });
    let run = ask(&host, &secret, "RunContinuous", continuous(options)).await.1["Run"].clone();
    host.server.registry().revoke(&crate::host::demo(), &token.id).await.unwrap();
    let wait = json!({ "branch": "main", "run": run["progress"]["run"], "mode": { "Wait": {} } });
    let ended = soon(ask(&host, OPERATOR, "Observe", wait)).await.1["Run"].clone();
    assert_eq!(ended["progress"]["state"], "Cancelled");
    assert!(ended["error"].to_string().contains("revoked"), "{ended}");
    assert!(!host.reached().contains(&"run_with"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_ends_stops_its_continuous_runs() {
    let mut host = Host::new().await;
    append(&host.client(OPERATOR).await, &[1]).await;
    let replica = host.replica().await;
    let mut started = host.rig.calls.hang("double");
    let options = json!({ "debounce_ms": 1 });
    assert_eq!(ask(&host, OPERATOR, "RunContinuous", continuous(options)).await.0, 200);
    soon(started.recv()).await.unwrap();
    host.stop();
    let latest = json!({ "branch": "main", "run": null, "mode": { "Wait": {} } });
    let ended = soon(ask(&replica, OPERATOR, "Observe", latest)).await.1["Run"].clone();
    assert_eq!(ended["progress"]["state"], "Cancelled", "{ended}");
}
