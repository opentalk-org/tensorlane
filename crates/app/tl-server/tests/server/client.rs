//! Everything that `tl-client` asks of a server, over HTTP and over HTTPS.
use serde::Deserialize;
use serde_json::{Value, json};
use tl_api::{Change, CollectionMode};
use tl_client::{Gc, RunState};

use crate::host::{Host, OPERATOR, Options};

#[derive(Debug, Deserialize, PartialEq)]
struct Row {
    value: i64,
}

fn rows(values: &[i64]) -> Vec<Row> {
    values.iter().map(|value| Row { value: *value }).collect()
}

const A: &str = "SELECT value FROM \"a.tlane:a\" ORDER BY value";

#[tokio::test(flavor = "multi_thread")]
async fn a_client_does_everything_over_http() {
    tour(Host::new().await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_does_everything_over_https() {
    let host = Host::with(Options { tls: true, ..Options::default() }).await;
    assert!(host.address.starts_with("https://"));
    // A client that does not know the certificate gets nothing.
    let stranger = tl_client::connect(format!("{}/demo", host.address)).token(OPERATOR).open().await.unwrap();
    assert!(stranger.permissions().await.is_err());
    tour(host).await;
}

async fn tour(host: Host) {
    let (db, all) = (host.client(OPERATOR).await, host.all(OPERATOR));
    let names: Vec<_> = all.projects().await.unwrap().iter().map(|item| item["name"].clone()).collect();
    assert_eq!(names, [json!("demo"), json!("other")]);
    assert_eq!(db.permissions().await.unwrap().len(), tl_api::Permission::ALL.len());

    // The first run makes the source, and edits and the next run fill it.
    let mut run = db.run("a.tlane").start().await.unwrap();
    let first = run.wait().await.unwrap().clone();
    let edited = db.table("a.tlane:numbers").append(&[json!({"x": 1}), json!({"x": 2})]).await.unwrap();
    assert_eq!(edited.rows, 2);
    let plan = db.plan("quick").show().await.unwrap();
    assert!(!plan.plan_hash.is_empty());
    let mut run = db.run("a.tlane").message("two rows").expect(&db.plan("a.tlane").show().await.unwrap());
    run = run.branch("main");
    let mut run = run.start().await.unwrap();
    let RunState::Succeeded(commit) = run.wait().await.unwrap().progress.state.clone() else { panic!() };
    assert_eq!(run.info.run_message, "two rows");
    let mut states = run.watch();
    let last = states.next().await.unwrap().unwrap();
    assert_eq!(last.progress.state, RunState::Succeeded(commit.clone()));

    // Rows as JSON and as Arrow, of now and of before.
    assert_eq!(db.sql(A).all::<Row>().await.unwrap(), rows(&[2, 4]));
    let RunState::Succeeded(before) = first.progress.state else { panic!() };
    assert_eq!(db.sql(A).at(&before).all::<Row>().await.unwrap(), rows(&[]));
    let empty = db.sql(A).at(&before).rows::<Row>().await.unwrap();
    assert_eq!(empty.columns()[0].name, "value", "an empty result has its columns too");
    let mut batches =
        db.sql("SELECT value FROM \"a.tlane:a\" WHERE value > ?").bind(2_i64).arrow().await.unwrap();
    let mut count = 0;
    while let Some(batch) = batches.next().await {
        let batch = batch.unwrap();
        assert_eq!(batch.schema().field(0).name(), "value");
        count += batch.num_rows();
    }
    assert_eq!(count, 1);
    let page = db.table("a.tlane:numbers").rows::<Value>(Default::default()).await.unwrap();
    assert_eq!(page.rows, [json!({"x": 1}), json!({"x": 2})]);
    assert!(db.sql("SELECT nothing FROM nowhere").all::<Value>().await.is_err());

    // Versions.
    let schema = db.schema(None).await.unwrap();
    assert!(schema.tables.iter().any(|table| table.target == "a.tlane:numbers" && table.external));
    assert_eq!(schema.actors[0].target, "a.tlane:counter");
    let log = db.log(None, 10).await.unwrap();
    assert_eq!((log[0].commit.clone(), log[0].run_message.as_str()), (commit.clone(), "two rows"));
    assert_eq!(log.last().unwrap().commit, before);
    let changes = db.diff(&before, &commit).await.unwrap();
    let outputs = changes.iter().filter(|change| matches!(change, Change::Output { .. })).count();
    assert_eq!(outputs, 3, "{changes:?}");
    assert!(changes.iter().any(|change| matches!(change, Change::Metrics { .. })), "{changes:?}");
    db.tag("good", &run).await.unwrap();
    assert_eq!(db.tags(None).await.unwrap().entries[0].commit, commit);
    assert_eq!(db.sql(A).at("good").all::<Row>().await.unwrap(), rows(&[2, 4]));
    db.untag("good").await.unwrap();
    assert!(db.untag("good").await.is_err());
    let main = db.branch("main");
    assert_eq!(main.reset(&before).await.unwrap(), Some(before.clone()));
    assert_eq!(main.fast_forward(&commit).await.unwrap(), Some(commit.clone()));
    assert_eq!(db.branches().await.unwrap()[0].commit, commit);
    let heads = db.compare_branches("main").await.unwrap();
    assert_eq!((heads[0].ahead, heads[0].behind, heads[0].protected), (Some(0), Some(0), false));

    // Storage.
    let pin = db.pin("a.tlane:a", None).await.unwrap();
    let [Change::Pin { id, commit: pinned, .. }] = &pin[..] else { panic!("{pin:?}") };
    assert_eq!(pinned, &commit);
    assert_eq!(db.pins().await.unwrap().len(), 1);
    db.unpin(id).await.unwrap();
    assert!(db.pins().await.unwrap().is_empty());
    let dry = db.storage().collect(Gc { dry_run: true, ..Gc::default() }).await.unwrap();
    let Some(Change::Collection { dry_run: true, stamp, .. }) = dry else { panic!("{dry:?}") };
    let mode = CollectionMode::Auto;
    let done = db.storage().collect(Gc { stamp: Some(stamp), mode, ..Gc::default() }).await.unwrap();
    let auto = matches!(done, Some(Change::Collection { dry_run: false, mode: CollectionMode::Auto, .. }));
    assert!(auto, "{done:?}");
    assert!(db.storage().collect(Gc { stamp: Some(stamp ^ 1), ..Gc::default() }).await.is_err());
    assert_eq!(db.storage().policy().await.unwrap().len(), 1);
    assert_eq!(db.sql(A).all::<Row>().await.unwrap(), rows(&[2, 4]), "collection takes nothing in use");
    assert_eq!(db.health().await.unwrap().active_runs, 0);

    // What spans projects.
    let found = all.search("numb").await.unwrap();
    assert_eq!(found["results"][0]["name"], "a.tlane:numbers");
    let pins = all.dependencies().await.unwrap();
    assert!(pins.to_string().contains("\"lib\""), "{pins}");
    let impact = all.impact("other").await.unwrap();
    assert!(impact.to_string().contains("demo"), "{impact}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_share_can_be_made_and_withdrawn() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    db.table("a.tlane:numbers").append(&[json!({"x": 1}), json!({"x": 2})]).await.unwrap();
    let ask = json!({"at": "main", "table": "a.tlane:numbers", "columns": ["x"], "filter": "x > 1"});
    let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/share", ask.to_string()).await;
    assert_eq!(status, 200, "{answer}");
    let share: Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
    let revoke = json!({"share_id": share["Share"]["share_id"]}).to_string();
    for known in [true, false] {
        let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/revoke_share", revoke.clone()).await;
        assert_eq!((status, answer.lines().next()), (200, Some(&*format!("{{\"Revoked\":{known}}}"))));
    }
    let missing = json!({"at": "main", "table": "a.tlane:nothing"}).to_string();
    assert_eq!(host.post(Some(OPERATOR), "/v1/demo/share", missing).await.0, 404);
    // This engine cannot open other stores, and says so.
    let transfer = json!({"remote": "there", "url": "s3://bucket/x", "branch": "main"}).to_string();
    for command in ["fetch", "pull", "push"] {
        let (status, answer) =
            host.post(Some(OPERATOR), &format!("/v1/demo/{command}"), transfer.clone()).await;
        assert!(status == 400 && answer.contains("cannot open other stores"), "{answer}");
    }
    let (status, _) = host.post(Some(OPERATOR), "/v1/demo/migrate_refs", "{\"to\":\"elsewhere\"}").await;
    assert_eq!(status, 400);
}
