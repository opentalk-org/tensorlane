//! Routes that look at all projects, for somebody who may not see everything.
use serde_json::{Value, json};
use tl_api::{Access, Permission};

use crate::host::{Host, OPERATOR, may};
use crate::least::filled;

async fn ask(host: &Host, token: &str, route: &str, body: Value) -> Value {
    let (status, answer) = host.post(Some(token), &format!("/v1/{route}"), body.to_string()).await;
    assert_eq!(status, 200, "{answer}");
    serde_json::from_str(answer.lines().next().unwrap()).unwrap()
}

async fn limited(host: &Host, branch: &str) -> String {
    let branches = Some([branch.to_owned()].into());
    host.token(Access { branches, ..may(&[Permission::Read]) }).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_some_branches_learns_of_no_other() {
    let host = Host::new().await;
    let db = filled(&host).await;
    db.on("exp/a").run("a.tlane").start().await.unwrap().wait().await.unwrap();
    let branch = async |token: &str| {
        let listed = ask(&host, token, "projects", json!({})).await;
        let demo = listed["projects"].as_array().unwrap().iter().find(|project| project["name"] == "demo");
        demo.unwrap()["branch"].clone()
    };
    assert_eq!(branch(OPERATOR).await, "main");
    assert_eq!(branch(&limited(&host, "exp/*").await).await, "exp/a");
    let nowhere = limited(&host, "none/*").await;
    assert_eq!(branch(&nowhere).await, Value::Null, "the usual one is not theirs");

    // Without a branch there is no code to find something in, which is no failure.
    let found = ask(&host, &nowhere, "projects/search", json!({"query": "a"})).await;
    assert_eq!((&found["results"], &found["failed"]), (&json!([]), &json!([])), "{found}");
    let used = ask(&host, &nowhere, "projects/dependencies", json!({})).await;
    assert_eq!((&used["edges"], &used["projects"][0]["error"]), (&json!([]), &Value::Null), "{used}");
    let changed = json!({"project": "demo"}).to_string();
    let (status, answer) = host.post(Some(&nowhere), "/v1/projects/impact", changed).await;
    assert_eq!(status, 404, "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_goes_back_to_the_last_run_and_reads_nothing_for_no_words() {
    let host = Host::new().await;
    let db = filled(&host).await;
    // More changes of data than the first look at the history covers.
    for x in 0..20 {
        db.table("a.tlane:numbers").append(&[json!({ "x": x })]).await.unwrap();
    }
    host.frozen.lock().unwrap().clear();
    let reader = host.token(may(&[Permission::Read])).await;
    let find = async |query: &str| ask(&host, &reader, "projects/search", json!({ "query": query })).await;
    let nothing = find("  ").await;
    assert_eq!((&nothing["results"], &nothing["matches"]), (&json!([]), &json!(0)), "{nothing}");
    assert!(host.frozen.lock().unwrap().is_empty(), "no code was read");
    let found = find("numbers").await;
    let names: Vec<_> = found["results"].as_array().unwrap().iter().map(|hit| hit["name"].clone()).collect();
    assert!(names.contains(&json!("a.tlane:numbers")), "{found}");
    assert_eq!(found["failed"], json!([]), "{found}");
}
