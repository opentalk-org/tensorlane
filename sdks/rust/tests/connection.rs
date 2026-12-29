//! What the client does about its connection, against a server that answers by script.
mod scripted;

use scripted::{Asked, kind, listen, project, refused, seen};
use serde_json::{Value, json};
use tl_client::{Kind, Target, anonymous, connect, server};

#[tokio::test]
async fn calls_share_one_connection_and_send_the_token() {
    let (db, asked) =
        project(|_, _| Some((200, vec![json!({ "Permissions": ["read"] }), json!("Done")]))).await;
    for _ in 0..5 {
        assert_eq!(db.permissions().await.unwrap().len(), 1);
    }
    let asked = seen(&asked);
    assert!(
        asked
            .iter()
            .all(|asked| asked.connection == 0 && asked.token == "Bearer right" && asked.key.is_none())
    );
    assert_eq!((asked.len(), asked[0].operation.as_str()), (5, "Permissions"));
}

#[tokio::test]
async fn an_answer_without_its_end_is_an_error() {
    let (db, _) = project(|_, _| Some((200, vec![json!({ "Permissions": ["read"] })]))).await;
    assert_eq!(kind(db.permissions().await), (Kind::ConnectionLost, false));
    assert_eq!(kind(db.secrets().set("A", "b").await), (Kind::ConnectionLost, true));
}

#[tokio::test]
async fn a_change_is_sent_again_only_where_it_happens_once() {
    let (db, asked) = project(|count, asked| match (asked.operation.as_str(), count) {
        ("Remove", _) | (_, 1) => None,
        (_, 2) => Some((503, vec![refused("Runtime")])),
        _ => Some((200, vec![json!("Done")])),
    })
    .await;
    db.secrets().set("A", "b").await.unwrap();
    let sent = seen(&asked);
    assert!(sent.len() == 3 && sent[0].key.is_some() && sent.iter().all(|asked| asked.key == sent[0].key));
    let preview = json!({ "project": "demo", "store": "", "store_id": "", "bytes": 0, "files": 0, "runs": 0,
        "branches": 0, "commits": 0, "live": false, "active_runs": [], "active_count": 0, "consumers": [], "token": "t" });
    let preview = serde_json::from_value(preview).unwrap();
    assert_eq!(kind(db.delete(Some(("demo", &preview)), false).await), (Kind::ConnectionLost, true));
    assert_eq!(seen(&asked).len(), 4);
}

#[tokio::test]
async fn an_actor_whose_session_ended_while_idle_is_opened_again() {
    let (db, asked) = project(|count, asked| {
        let next = json!({ "Continue": "s" });
        Some(match (asked.operation.as_str(), count) {
            ("OpenActor", _) => (200, vec![json!({ "Actor": { "methods": {} } }), next]),
            (_, 3) => (404, vec![refused("NotFound")]),
            _ => (200, vec![json!({ "Returned": 7 }), next]),
        })
    })
    .await;
    let echo = db.actor("flow.tlane:echo");
    assert_eq!(echo.call::<i64>("add", (1,)).await.unwrap(), 7);
    assert_eq!(echo.call::<i64>("add", (2,)).await.unwrap(), 7);
    let opened: Vec<_> = seen(&asked).into_iter().filter(|asked| asked.operation == "OpenActor").collect();
    let resume = |asked: &Asked| serde_json::from_str::<Value>(&asked.body).unwrap()["resume"].clone();
    assert_eq!(opened.iter().map(resume).collect::<Vec<_>>(), [false, true]);
}

#[tokio::test]
async fn watching_goes_on_after_the_last_change_seen() {
    let (db, asked) = project(|count, _| {
        let change = |commit: &str| {
            let delta = json!({ "commit_id": commit, "table": "t", "rows_added": 1, "rows_updated": 0, "rows_deleted": 0 });
            json!({ "Event": { "index": 0, "position": commit, "reply": { "Delta": delta } } })
        };
        // The first answer is cut after its first change.
        Some((200, if count == 1 { vec![change("c1")] } else { vec![change("c1"), change("c2")] }))
    })
    .await;
    let mut changes = db.table("flow.tlane:t").watch(None).await.unwrap();
    for commit in ["c1", "c2"] {
        assert_eq!(changes.next().await.unwrap().unwrap().commit_id, commit);
    }
    assert!(seen(&asked)[1].body.contains("\"since\":\"c1\""));
}

#[tokio::test]
async fn an_anonymous_window_gets_no_token_and_a_page_as_html() {
    let (address, asked) = listen(|_, _| Some((200, vec![json!({ "tabs": [], "page": 1 })]))).await;
    let window = anonymous(&address, None).unwrap();
    window.screen().tabs().await.unwrap();
    window.screen().window("page", "<p>hi</p>").await.unwrap();
    server(&address, &["mine"], None).unwrap().screen().tabs().await.unwrap();
    let asked = seen(&asked);
    let tokens: Vec<_> = asked.iter().map(|asked| asked.token.as_str()).collect();
    assert_eq!(tokens, ["", "", "Bearer mine"]);
    assert_eq!((asked[0].content.as_str(), asked[0].body.as_str()), ("application/json", "{}"));
    assert_eq!(
        (asked[1].content.as_str(), asked[1].body.as_str()),
        ("text/html; charset=utf-8", "<p>hi</p>")
    );
}

#[tokio::test]
async fn a_window_says_why_it_refused() {
    let (address, _) = listen(|count, _| {
        let status = [400, 401, 403, 404, 429, 500][count - 1];
        Some((status, vec![json!({ "error": "refused" })]))
    })
    .await;
    let window = anonymous(&address, None).unwrap();
    for expected in [
        Kind::Definition,
        Kind::PermissionDenied,
        Kind::PermissionDenied,
        Kind::NotFound,
        Kind::RateLimited,
        Kind::Execution,
    ] {
        let error = window.screen().tabs().await.unwrap_err();
        assert_eq!((error.kind, error.message.as_str()), (expected, "refused"));
    }
}

#[tokio::test]
async fn a_run_names_its_file_exactly_and_leaves_an_unknown_branch_to_the_server() {
    let (address, asked) = listen(|_, _| Some((400, vec![refused("Planning")]))).await;
    let db = connect(address + "/demo").token("right").open().await.unwrap();
    let file = Target::File { path: "my flow.tlane".into(), names: vec!["a".into()] };
    assert_eq!(kind(db.run_target(file.clone()).start().await).0, Kind::Planning);
    assert_eq!(kind(db.on("dev").run_target(file).start().await).0, Kind::Planning);
    assert_eq!(kind(db.run("a.tlane:x b.tlane:y").start().await).0, Kind::Definition);
    let sent = seen(&asked);
    let plan = |at: usize| serde_json::from_str::<Value>(&sent[at].body).unwrap()["plan"].clone();
    assert_eq!(
        (sent.len(), plan(0)["branch"].clone(), plan(1)["branch"].clone()),
        (2, json!(null), json!("dev"))
    );
    assert_eq!(plan(0)["selection"]["target"]["File"]["path"], "my flow.tlane", "{}", sent[0].body);
}

#[tokio::test]
async fn a_tag_on_a_later_page_is_removed_too() {
    let (db, asked) = project(|_, asked| {
        let page = |name: &str| {
            let tag = json!({ "name": name, "commit": "c", "run_id": "r", "created_at": 0 });
            json!({ "Tags": { "version": "v1", "entries": [tag] } })
        };
        let page = match (asked.operation.as_str(), asked.body.as_str()) {
            ("ChangeTag", _) => return Some((200, vec![json!("Done")])),
            (_, body) if body.contains("\"b\"") => json!({ "Tags": { "version": "v1", "entries": [] } }),
            (_, body) if body.contains("\"a\"") => page("b"),
            _ => page("a"),
        };
        Some((200, vec![page, json!("Done")]))
    })
    .await;
    db.untag("b").await.unwrap();
    let change: Value = serde_json::from_str(&seen(&asked)[2].body).unwrap();
    assert_eq!((change["name"].as_str(), change["commit"].as_str()), (Some("b"), Some("c")));
    assert_eq!(kind(db.untag("c").await), (Kind::NotFound, false));
}

#[tokio::test]
async fn a_trace_a_file_and_a_list_take_their_options() {
    let (address, asked) = listen(|_, asked| {
        let snapshot = json!({ "commit": "c", "git_sha": "", "run_id": "r", "tables": {} });
        Some((
            200,
            match asked.operation.as_str() {
                "Log" => vec![json!("Done")],
                "BlobPut" => vec![
                    json!({ "Blob": { "descriptor": vec![0; 52], "length": 1, "hash": "h" } }),
                    json!("Done"),
                ],
                "Inspect" => vec![json!({ "Snapshot": snapshot }), json!({ "Columns": [] }), json!("Done")],
                _ => vec![json!({ "projects": [{ "name": "demo" }] }), json!("Done")],
            },
        ))
    })
    .await;
    let db = connect(format!("{address}/demo")).token("right").branch("dev").open().await.unwrap();
    let (table, version) = (db.table("a.tlane:x"), "a".repeat(64));
    // A branch without a version has nothing to trace.
    assert_eq!(kind(table.trace(3, None).at("exp/x").await).0, Kind::NotFound);
    assert_eq!(table.trace(3, Some("n")).at(&version).await.unwrap().commit, "c");
    db.files().put("a").await.unwrap();
    db.files().put("a").ttl_s(60).await.unwrap();
    let window = anonymous(&address, None).unwrap();
    assert_eq!(window.projects().await.unwrap().len(), 1);
    window.projects().fingerprints(["demo"]).await.unwrap();
    let bodies: Vec<Value> = seen(&asked)
        .iter()
        .map(|asked| serde_json::from_str(asked.body.lines().next().unwrap()).unwrap())
        .collect();
    assert_eq!(bodies[0]["branch"], "exp/x");
    assert_eq!((&bodies[1]["branch"], &bodies[1]["read"]["commit"]), (&json!("dev"), &json!(version)));
    assert_eq!(
        (&bodies[1]["read"]["position"], &bodies[1]["read"]["trace_column"]),
        (&json!(3), &json!("n"))
    );
    assert_eq!((&bodies[2]["ttl_s"], &bodies[3]["ttl_s"]), (&Value::Null, &json!(60)));
    assert_eq!((&bodies[4]["fingerprints"], &bodies[5]["fingerprints"]), (&json!([]), &json!(["demo"])));
}
