//! What the client refuses to send, and answers it must not take for whole.
mod scripted;

use scripted::{Asked, kind, listen, project, refused, seen};
use serde_json::{Value, json};
use tl_client::{Change, Gc, Kind, anonymous, connect, server};

#[tokio::test]
async fn a_token_never_crosses_a_network_in_plain_text() {
    for host in ["example.com", "localhost.example.com", "localhost@example.com", "127.0.0.1.example.com"] {
        let address = format!("http://{host}");
        let opened = connect(format!("{address}/demo")).token("t").open().await;
        assert_eq!(kind(opened.map(drop)), (Kind::Definition, false), "{host}");
        let window = server(&address, &["t"], None).unwrap();
        assert_eq!(kind(window.projects().await).0, Kind::Definition);
        assert_eq!(kind(window.screen().tabs().await).0, Kind::Definition);
        assert_eq!(kind(window.project("demo").await.unwrap().health().await).0, Kind::Definition);
    }
    for address in ["https://example.com", "http://localhost:1", "http://127.0.0.1:1", "http://[::1]:1"] {
        connect(format!("{address}/demo")).token("t").open().await.unwrap();
    }
    connect("http://example.com/demo").token("").open().await.unwrap();
}

#[test]
fn a_server_has_a_web_address() {
    for address in
        ["httpfoo", "httpfoo://host", "http", "https:foo", "http:/host", "ftp://host", "://host", ""]
    {
        assert_eq!(kind(anonymous(address, None).map(drop)).0, Kind::Definition, "{address}");
    }
    for address in ["http://host", "https://host", "HTTPS://host"] {
        assert!(anonymous(address, None).is_ok(), "{address}");
    }
}

#[tokio::test]
async fn an_empty_token_is_none() {
    let (address, asked) = listen(|_, _| Some((200, vec![json!({ "projects": [] }), json!("Done")]))).await;
    server(&address, &[""], None).unwrap().projects().await.unwrap();
    assert_eq!(seen(&asked)[0].token, "");
}

#[tokio::test]
async fn a_server_is_read_to_the_end_of_its_answer() {
    let (address, asked) = listen(|_, asked| {
        Some((
            200,
            match asked.operation.as_str() {
                "search" => vec![refused("NotFound")],
                "impact" => vec![json!({ "upstream": "demo", "projects": [] })],
                _ => vec![json!({ "projects": [1], "edges": [2] }), json!("Done")],
            },
        ))
    })
    .await;
    let window = anonymous(&address, None).unwrap();
    for _ in 0..2 {
        assert_eq!(window.dependencies().await.unwrap(), json!({ "projects": [1], "edges": [2] }));
    }
    assert!(seen(&asked).iter().all(|asked| asked.connection == 0));
    assert_eq!(kind(window.search("x").await), (Kind::NotFound, false));
    assert_eq!(kind(window.impact("demo").await), (Kind::ConnectionLost, false));
}

/// What two tokens of a hosted server see: each its own project, and both the one they share.
fn spanning(_: usize, asked: &Asked) -> Option<(u16, Vec<Value>)> {
    let (mine, upstream) =
        if asked.token == "Bearer b" { ("two", json!("two")) } else { ("one", Value::Null) };
    let names = json!([{ "name": "shared" }, { "name": mine }]);
    let down = match mine {
        "two" => json!({ "project": "down", "error": "may not see its code" }),
        _ => json!({ "project": "down", "plans": [] }),
    };
    let answer = match asked.operation.as_str() {
        "search" => json!({ "results": names, "failed": [], "matches": 2, "projects": 2, "pending": 0 }),
        "projects" => json!({ "projects": names }),
        "dependencies" => {
            json!({ "projects": names, "edges": [{ "from": "shared", "alias": "up", "to": upstream }] })
        }
        _ if asked.body.contains("shared") => json!({ "upstream": "shared", "projects": [down] }),
        _ if asked.body.contains(mine) => json!({ "upstream": mine, "projects": [{ "project": "shared" }] }),
        _ => return Some((200, vec![refused("NotFound")])),
    };
    Some((200, vec![answer, json!("Done")]))
}

#[tokio::test]
async fn what_spans_projects_asks_every_token() {
    let (address, _) = listen(spanning).await;
    let both = server(&address, &["a", "b"], None).unwrap();
    let all = json!([{ "name": "shared" }, { "name": "one" }, { "name": "two" }]);
    let found = both.search("x").await.unwrap();
    assert_eq!((&found["results"], &found["matches"], &found["projects"]), (&all, &json!(3), &json!(3)));
    let twice = server(&address, &["a", "a"], None).unwrap().search("x").await.unwrap();
    assert_eq!((&twice["matches"], &twice["projects"]), (&json!(2), &json!(2)));
    let edges = json!([{ "from": "shared", "alias": "up", "to": "two" }]);
    assert_eq!(both.dependencies().await.unwrap(), json!({ "projects": all, "edges": edges }));
    let impact = json!({ "upstream": "two", "projects": [{ "project": "shared" }] });
    assert_eq!(both.impact("two").await.unwrap(), impact);
    assert_eq!(kind(both.impact("absent").await), (Kind::NotFound, false));
    // A token that fails on a project never hides the answer of another.
    for tokens in [["a", "b"], ["b", "a"]] {
        let answer = server(&address, &tokens, None).unwrap().impact("shared").await.unwrap();
        assert_eq!(answer["projects"], json!([{ "project": "down", "plans": [] }]));
    }
}

/// 700 pipelines, of which one is wrong. The answer to the third request is one short.
fn pipelines(count: usize, asked: &Asked) -> Option<(u16, Vec<Value>)> {
    let ask: Value = serde_json::from_str(&asked.body).ok()?;
    let answer = |one: &Value| match (one["method"].as_str()?, one["path"].as_str()?) {
        ("tensorlane/files", _) => {
            Some(json!({ "result": (0..700).map(|at| format!("p{at}.tlane")).collect::<Vec<_>>() }))
        }
        (_, "p600.tlane") => Some(json!({ "result": { "items": [{ "message": "wrong" }] } })),
        _ => Some(json!({ "result": { "items": [] } })),
    };
    let mut answers: Vec<_> = ask["Editor"]["requests"]
        .as_array()
        .or_else(|| ask["requests"].as_array())?
        .iter()
        .filter_map(answer)
        .collect();
    if count == 6 {
        answers.pop();
    }
    Some((200, vec![json!({ "Editor": answers }), json!("Done")]))
}

#[tokio::test]
async fn a_check_asks_for_at_most_512_files_at_once_and_never_leaves_one_out() {
    let (db, asked) = project(pipelines).await;
    let found = db.code().check().await.unwrap();
    assert_eq!(found, [("p600.tlane".to_owned(), vec![json!({ "message": "wrong" })])]);
    assert_eq!(seen(&asked).len(), 3);
    assert_eq!(kind(db.code().check().await).0, Kind::Schema);
}

#[tokio::test]
async fn a_dry_run_keeps_its_candidates_and_a_summary_is_still_the_collection() {
    let (db, asked) = project(|_, _| {
        let collection = json!({ "Change": { "Collection": {
            "dry_run": true, "target": null, "protected": false, "retired_bytes": 0, "expired_failures": 0,
            "reclaimable_bytes": 7, "deleted_bytes": 0, "selected": 0, "selected_bytes": 0, "stamp": 5 } } });
        let candidate = json!({ "Change": { "Candidate": {
            "execution": "e", "port": "p", "bytes": 7, "rebuild_usd": null, "break_even_days": null,
            "selected": true, "reason": "replaced", "eligible_at": 1 } } });
        Some((200, vec![collection, candidate, json!("Done")]))
    })
    .await;
    let gc = |brief| Gc { dry_run: true, brief, ..Gc::default() };
    assert_eq!(db.storage().collected(gc(false)).await.unwrap().len(), 2);
    let summary = db.storage().collect(Gc { branch: "exp".into(), ..gc(false) }).await.unwrap();
    assert!(matches!(summary, Some(Change::Collection { stamp: 5, .. })), "{summary:?}");
    let brief = |asked: &Asked| asked.body.contains("\"brief\":true");
    assert_eq!(seen(&asked).iter().map(brief).collect::<Vec<_>>(), [false, true]);
    // A branch that the caller names is the one that is looked at.
    let branches =
        seen(&asked).iter().map(|asked| asked.body.contains("\"branch\":\"exp\"")).collect::<Vec<_>>();
    assert_eq!(branches, [false, true]);
}

#[tokio::test]
async fn only_done_ends_an_answer() {
    const ENDS: [&str; 4] = ["Don", "Done ", "Other", ""];
    let (db, asked) = project(|count, _| {
        Some((200, vec![json!({ "Permissions": ["read"] }), json!(ENDS[count - 1]), json!("Done")]))
    })
    .await;
    for end in ENDS {
        assert_eq!(kind(db.permissions().await), (Kind::Schema, false), "{end}");
    }
    assert_eq!(seen(&asked).len(), ENDS.len());
}

#[tokio::test]
async fn a_trace_is_read_to_its_end() {
    let (db, asked) = project(|count, _| {
        let snapshot = json!({ "commit": "c", "git_sha": "", "run_id": "r", "tables": {} });
        let mut lines = vec![json!({ "Snapshot": snapshot }), json!({ "Columns": [] })];
        if count < 3 {
            lines.push(json!("Done"));
        }
        Some((200, lines))
    })
    .await;
    let (table, version) = (db.table("a.tlane:x"), "a".repeat(64));
    for _ in 0..2 {
        assert_eq!(table.trace(0, None).at(&version).await.unwrap().commit, "c");
    }
    assert!(seen(&asked).iter().all(|asked| asked.connection == 0));
    assert_eq!(kind(table.trace(0, None).at(&version).await), (Kind::ConnectionLost, false));
}

/// A hosted edit whose rows go to storage at this same server, in grants of these lengths.
fn storage(asked: &Asked, lengths: &[u64]) -> Option<(u16, Vec<Value>)> {
    let grant =
        |len: &u64| json!({ "len": len, "url": format!("http://{}/storage/put", asked.host), "headers": {} });
    let lines = match asked.operation.as_str() {
        "Permissions" => vec![json!({ "Permissions": ["edit"] }), json!("Done")],
        "Edit" => {
            let grants: Vec<_> = lengths.iter().map(grant).collect();
            vec![json!({ "Grants": grants }), json!({ "Continue": "s" })]
        }
        "Continue" => vec![json!({ "Edited": { "commit_id": "c", "rows": 1 } }), json!("Done")],
        _ => vec![],
    };
    Some((200, lines))
}

#[tokio::test]
async fn rows_go_to_storage_with_the_client_of_the_project() {
    let (address, asked) = listen(|_, asked| storage(asked, &[3, 5])).await;
    let db = connect(address + "/direct").token("right").branch("dev").open().await.unwrap();
    assert_eq!(db.table("a.tlane:x").append(&[json!({ "a": 1 })]).await.unwrap().rows, 1);
    let asked = seen(&asked);
    let mut puts: Vec<_> = asked.iter().filter(|asked| asked.operation == "put").collect();
    puts.sort_by_key(|asked| asked.body.len());
    assert_eq!(puts.iter().map(|put| put.body.as_str()).collect::<Vec<_>>(), ["{\"a", "\":1}\n"]);
    assert!(puts.iter().all(|put| put.token.is_empty()), "storage gets no token");
    assert!(puts.iter().any(|put| put.connection == 0), "a connection is used again");
}

#[tokio::test]
async fn grants_that_do_not_fit_the_rows_are_an_error() {
    let scripts: [fn(usize, &Asked) -> _; 4] = [
        |_, asked| storage(asked, &[9]),
        |_, asked| storage(asked, &[1, u64::MAX]),
        |_, asked| storage(asked, &[3, 4]),
        |_, asked| storage(asked, &[]),
    ];
    for script in scripts {
        let (address, asked) = listen(script).await;
        let db = connect(address + "/direct").token("right").branch("dev").open().await.unwrap();
        assert_eq!(kind(db.table("a.tlane:x").append(&[json!({ "a": 1 })]).await).0, Kind::Execution);
        assert!(seen(&asked).iter().all(|asked| asked.operation != "put"));
    }
}

#[tokio::test]
async fn an_actor_takes_a_branch_and_the_code_of_a_version_or_git_commit() {
    let (db, asked) = project(|_, asked| {
        let next = json!({ "Continue": "s" });
        Some(match asked.operation.as_str() {
            "OpenActor" => (200, vec![json!({ "Actor": { "methods": {} } }), next]),
            _ => (200, vec![json!({ "Returned": 7 }), next]),
        })
    })
    .await;
    let (version, git) = ("a".repeat(64), "b".repeat(40));
    let echo = db.actor("flow.tlane:echo");
    for actor in [echo.clone(), echo.clone().at("exp/x").commit(&version), echo.commit(&git)] {
        assert_eq!(actor.call::<i64>("add", (1,)).await.unwrap(), 7);
    }
    assert_eq!(kind(db.actor("x").commit("main").call::<i64>("add", (1,)).await).0, Kind::Definition);
    let opened: Vec<Value> = seen(&asked)
        .iter()
        .filter(|asked| asked.operation == "OpenActor")
        .map(|asked| serde_json::from_str(&asked.body).unwrap())
        .collect();
    let named = |at: usize| (opened[at]["branch"].clone(), opened[at]["source"].clone());
    assert_eq!(opened.len(), 3);
    assert_eq!(named(0).0, "dev");
    assert_eq!(named(1), (json!("exp/x"), json!({ "Recorded": version })));
    assert_eq!(named(2), (json!("dev"), json!({ "Commit": git })));
    assert_ne!(opened[0]["lifetime"], opened[1]["lifetime"]);
}

#[tokio::test]
async fn a_try_that_names_its_branch_goes_there() {
    let (db, asked) = project(|_, _| Some((200, vec![refused("NotFound")]))).await;
    let one = std::num::NonZeroU64::MIN;
    for launch in [
        db.run("a.tlane:x").branch("try/x").try_rows(one),
        db.on("try/x").run("a.tlane:x").try_rows(one),
        db.run("a.tlane:x").branch("main").try_rows(one),
        db.run("a.tlane:x").branch("try/x"),
    ] {
        assert!(launch.start().await.is_err());
    }
    let sent = |asked: &Asked| {
        let run: Value = serde_json::from_str(&asked.body).unwrap();
        (run["plan"]["branch"].clone(), run["trial"]["into"].clone())
    };
    let sent: Vec<_> = seen(&asked).iter().map(sent).collect();
    let into = json!("try/x");
    assert_eq!(sent[0], (json!("dev"), into.clone()), "it tries the branch of the project");
    assert_eq!(sent[1].1, into);
    assert_ne!(sent[1].0, into, "it tries another branch than its own");
    assert_eq!(sent[2], (json!("main"), Value::Null));
    assert_eq!(sent[3], (into, Value::Null), "it is no try");
}
