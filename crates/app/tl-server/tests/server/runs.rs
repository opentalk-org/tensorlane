//! Runs that end in other ways than success, and requests that arrive twice.
mod details;

use serde_json::{Value, json};
use tl_client::{Kind, RunState};

use crate::host::{Host, OPERATOR};
use crate::rig::soon;

async fn filled(host: &Host) -> tl_client::Project {
    let db = host.client(OPERATOR).await;
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    db.table("a.tlane:numbers").append(&[json!({"x": 1}), json!({"x": 2})]).await.unwrap();
    db
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_can_be_cancelled() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let mut started = host.rig.calls.hang("slow");
    let mut run = db.run("a.tlane").start().await.unwrap();
    assert_eq!(run.info.progress.state, RunState::Running);
    soon(started.recv()).await.unwrap();
    assert_eq!(run.status().await.unwrap().progress.state, RunState::Running);
    assert_eq!(db.health().await.unwrap().active_runs, 1);
    assert!(run.cancel().await.unwrap());
    let ended = soon(run.wait()).await.unwrap_err();
    assert!(ended.to_string().contains("cancelled"), "{ended}");
    assert_eq!(run.info.progress.state, RunState::Cancelled);
    assert!(!run.cancel().await.unwrap(), "it is over");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_run_says_why_and_can_be_repeated() {
    let host = Host::new().await;
    let db = filled(&host).await;
    host.rig.calls.set("double", |_| Err(tl_core::Error::Call("ValueError: not now".into())));
    let mut run = db.run("a.tlane:a").start().await.unwrap();
    assert!(soon(run.wait()).await.is_err());
    let why = format!("{:?}", run.info);
    assert!(why.contains("not now"), "{why}");
    let failed = db.runs().failed(None).await.unwrap();
    assert_eq!(failed.latest.unwrap().run_id, *run.id());
    host.rig.calls.set("double", |x| Ok(vec![x * 2]));
    let again = run.retry(false, None, None).await.unwrap();
    assert!(matches!(again.info.progress.state, RunState::Succeeded(_)), "{:?}", again.info);
    assert_eq!(again.info.retry_of.as_ref(), Some(run.id()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_has_a_limit_of_workers() {
    let host = Host::new().await;
    let retry =
        |workers: u32| json!({"branch": "main", "run": null, "workers": workers, "only_errors": false});
    let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/Retry", retry(65_537).to_string()).await;
    assert!(status == 400 && answer.contains("up to 65536 workers"), "{status} {answer}");
    assert!(!host.reached().contains(&"retry_with"));
    let (_, answer) = host.post(Some(OPERATOR), "/v1/demo/Retry", retry(65_536).to_string()).await;
    assert!(!answer.contains("65536"), "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_work_ends_with_the_version_that_is_there() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let mut run = db.run("a.tlane").start().await.unwrap();
    let state = run.wait().await.unwrap().progress.state.clone();
    let mut again = db.run("a.tlane").start().await.unwrap();
    assert_eq!(again.wait().await.unwrap().progress.state, state);
    assert_ne!(again.id(), run.id());
    db.tag("same", &again).await.expect("its result is a version, even if another run made it");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attached_run_streams_its_states() {
    let host = Host::new().await;
    filled(&host).await;
    let plan = json!({"source": "Current", "selection": {"target": {"File": {"path": "a.tlane", "names": []}}},
        "branch": "main"});
    let run = json!({"plan": plan, "expected_plan_hash": null, "message": "", "detach": false});
    let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/Run", run.to_string()).await;
    assert_eq!(status, 200, "{answer}");
    let records: Vec<Value> = answer.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    let state = |record: &Value| record["Run"]["progress"]["state"].clone();
    assert_eq!(state(&records[0]), json!("Running"));
    assert!(state(&records[records.len() - 2])["Succeeded"].is_string(), "{answer}");
    assert_eq!(records.last(), Some(&json!("Done")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_edit_happens_once() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let head = json!({"source": "Current", "path": "a.tlane", "name": "numbers", "branch": "main",
        "action": "Append", "data_only": true});
    let send = async |rows: &str| {
        let request = reqwest::Client::new().post(format!("{}/v1/demo/Edit", host.address));
        let request = request.bearer_auth(OPERATOR).header("idempotency-key", "0123456789abcdef");
        let answer = request.body(format!("{head}\n{rows}")).send().await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    };
    let first = send("{\"x\":7}\n").await;
    assert_eq!(first.0, 200, "{}", first.1);
    assert_eq!(send("{\"x\":7}\n").await, first);
    assert_eq!(send("{\"x\":8}\n").await.0, 400, "a key belongs to one request");
    let count = "SELECT count(*) AS n FROM \"a.tlane:numbers\"";
    assert_eq!(db.sql(count).first::<Value>().await.unwrap(), Some(json!({"n": 3})));
    let bad = db.table("a.tlane:numbers").append(&[json!({"y": 1})]).await.unwrap_err();
    assert_eq!(bad.kind, Kind::Definition, "{bad}");
    assert!(db.table("a.tlane:a").append(&[json!({"value": 1})]).await.is_err(), "it is computed");
}

/// Send a change with its key, and return the status and the answer.
async fn keyed(host: &Host, route: &str, key: &str, body: String) -> (u16, String) {
    let request = reqwest::Client::new().post(format!("{}/v1/demo/{route}", host.address));
    let answer =
        request.bearer_auth(OPERATOR).header("idempotency-key", key).body(body).send().await.unwrap();
    (answer.status().as_u16(), answer.text().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_happens_once_on_all_replicas() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let replica = host.replica().await;
    let head = json!({"source": "Current", "path": "a.tlane", "name": "numbers", "branch": "main",
        "action": "Append", "data_only": true});
    let edit = |x: u32| format!("{head}\n{{\"x\":{x}}}\n");
    let first = keyed(&host, "Edit", "edit-0123456789abcdef", edit(7)).await;
    assert_eq!(first.0, 200, "{}", first.1);
    assert_eq!(keyed(&replica, "Edit", "edit-0123456789abcdef", edit(7)).await, first);
    assert_eq!(keyed(&replica, "Edit", "edit-0123456789abcdef", edit(8)).await.0, 400);
    let count = "SELECT count(*) AS n FROM \"a.tlane:numbers\"";
    assert_eq!(db.sql(count).first::<Value>().await.unwrap(), Some(json!({"n": 3})));

    let run = |message: &str| {
        let plan = json!({"source": "Current", "branch": "main",
            "selection": {"target": {"File": {"path": "a.tlane", "names": []}}}});
        json!({"plan": plan, "expected_plan_hash": null, "message": message, "detach": false}).to_string()
    };
    let last = |(status, answer): (u16, String)| {
        assert_eq!(status, 200, "{answer}");
        let lines: Vec<Value> = answer.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        let progress = &lines[lines.len() - 2]["Run"]["progress"];
        (progress["run"].clone(), progress["state"].clone())
    };
    let first = last(keyed(&host, "Run", "run-0123456789abcdef", run("m")).await);
    assert!(first.1["Succeeded"].is_string(), "{first:?}");
    host.rig.calls.take("double");
    // Another replica, and this one after it started again.
    for replica in [&replica, &host.replica().await] {
        assert_eq!(last(keyed(replica, "Run", "run-0123456789abcdef", run("m")).await), first);
        assert_eq!(keyed(replica, "Run", "run-0123456789abcdef", run("other")).await.0, 400);
    }
    assert!(host.rig.calls.take("double").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_fails_or_gets_lost_is_never_a_success() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let replica = host.replica().await;
    let mut started = host.rig.calls.hang("double");
    let run = db.run("a.tlane").start().await.unwrap();
    soon(started.recv()).await.unwrap();
    let observe = |id: &str| tl_api::Operation::Observe {
        branch: "main".into(),
        run: Some(id.into()),
        mode: tl_api::Observe::Wait { timeout_ms: Some(50) },
    };
    let (status, answer) = replica.ask(Some(OPERATOR), "demo", &observe(run.id())).await;
    assert!(status == 200 && answer.contains("\"state\":\"Running\""), "{answer}");
    // Both the run and its record disappear, as with a replica that broke.
    assert!(run.cancel().await.unwrap());
    let state = async || replica.ask(Some(OPERATOR), "demo", &observe(run.id())).await;
    soon(async {
        while !state().await.1.contains("Cancelled") {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let refs = tl_refs::ObjectRefs::new(crate::rig::objects(host.rig.dir.path()));
    let lose = async |key: String| {
        let known = tl_refs::Refs::get(&refs, &key).await.unwrap();
        assert!(known.body.is_some(), "{key}");
        assert!(tl_refs::Refs::cas(&refs, &key, known.token.as_ref(), None).await.unwrap());
    };
    lose(tl_refs::RefKeys::failed(run.id())).await;
    // It said a moment ago that it began, so for now it may be going on.
    assert!(state().await.1.contains("\"state\":\"Running\""));
    lose(format!("refs/control/once/r-{}", run.id())).await;
    for host in [&host, &replica] {
        let (status, answer) = host.ask(Some(OPERATOR), "demo", &observe(run.id())).await;
        assert!(status == 404 && !answer.contains("Succeeded"), "{status} {answer}");
        assert_eq!(host.ask(Some(OPERATOR), "demo", &observe("0123")).await.0, 404);
    }
}

/// The version that a run of everything makes.
async fn ran(db: &tl_client::Project) -> String {
    let mut run = db.run("a.tlane").start().await.unwrap();
    let RunState::Succeeded(commit) = &run.wait().await.unwrap().progress.state else { panic!("it failed") };
    commit.clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_tries_a_few_rows_or_starts_from_another_version() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let first = ran(&db).await;
    db.table("a.tlane:numbers").append(&[json!({"x": 3})]).await.unwrap();
    let run = async |more: Value, trial: Value| {
        let mut plan = json!({"source": "Current", "branch": "main",
            "selection": {"target": {"File": {"path": "a.tlane", "names": ["a"]}}}});
        plan["branch"] = more["branch"].clone();
        plan["selection"]["from_ref"] = more["from"].clone();
        let run = json!({"plan": plan, "expected_plan_hash": null, "message": "", "detach": false,
            "trial": trial});
        let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/Run", run.to_string()).await;
        assert_eq!(status, 200, "{answer}");
        let runs: Vec<Value> = answer.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        let last = runs[runs.len() - 2]["Run"].clone();
        assert!(last["progress"]["state"]["Succeeded"].is_string(), "{answer}");
        last["branch"].as_str().unwrap().to_owned()
    };
    let rows = async |branch: &str| {
        let ask = json!({"branch": branch, "query": {"statement": "SELECT count(*) AS n FROM \"a.tlane:a\"", "parameters": {"positional": [], "named": {}}}});
        host.post(Some(OPERATOR), "/v1/demo/Sql", ask.to_string()).await.1
    };
    let tried = run(json!({"branch": "main"}), json!({"rows": 1})).await;
    assert_eq!(tried, "try/main", "it leaves its own branch alone");
    let from = run(json!({"branch": "exp/copy", "from": first}), Value::Null).await;
    assert_eq!(from, "exp/copy");
    assert!(rows("exp/copy").await.contains("{\"n\":2}"), "{}", rows("exp/copy").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inspection_says_where_its_rows_are() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let commit = ran(&db).await;
    let ask = |position: u64| {
        json!({"branch": "main", "query": {"statement": "SELECT count(*) AS n FROM \"a.tlane:a\"", "parameters": {"positional": [], "named": {}}},
        "read": {"commit": commit, "live": false, "block": 0, "position": position, "trace": true}})
        .to_string()
    };
    let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/Inspect", ask(0)).await;
    assert_eq!(status, 200, "{answer}");
    let first: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
    assert_eq!(first["Snapshot"]["commit"], json!(commit));
    assert_eq!(first["Snapshot"]["tables"]["a.tlane:a"]["rows"], 2, "{answer}");
    let lineage = first["Snapshot"]["lineage"].to_string();
    assert!(lineage.contains("a.tlane:numbers"), "{lineage}");
    assert!(answer.lines().count() > 2, "the rows follow: {answer}");
    assert_eq!(host.post(Some(OPERATOR), "/v1/demo/Inspect", ask(99)).await.0, 404);
}
