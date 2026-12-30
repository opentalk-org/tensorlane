//! Tokens that allow one thing: they do all of it, and nothing else.
use serde_json::{Value, json};
use tl_api::{Access, BranchChange, Change, Maintenance, Operation, Permission, TagChange};
use tl_client::{Gc, Kind};

use crate::access::sql;
use crate::host::{Host, OPERATOR, may};
use crate::rig::soon;

/// A token that allows one thing, for some items only if there are any.
pub fn only(permission: Permission, items: &[&str]) -> Access {
    let mut access = Access::default();
    match items {
        [] => access.grant(permission, None),
        items => items.iter().for_each(|item| access.grant(permission, Some((*item).into()))),
    }
    access
}

/// A project with rows in its source, results in `main`, and a client of its operator.
pub async fn filled(host: &Host) -> tl_client::Project {
    let db = host.client(OPERATOR).await;
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    db.table("a.tlane:numbers").append(&[json!({"x": 1}), json!({"x": 2})]).await.unwrap();
    db
}

async fn refused(host: &Host, token: &str, operations: &[Operation]) {
    for operation in operations {
        let (status, answer) = host.ask(Some(token), "demo", operation).await;
        assert_eq!(status, 403, "{}: {answer}", serde_json::to_string(operation).unwrap());
    }
}

pub fn maintain(work: Maintenance) -> Operation {
    Operation::Maintenance(work)
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_alone_collects_and_withdraws_shares() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let ask = json!({"at": "main", "table": "a.tlane:numbers", "share_id": "s1"}).to_string();
    assert_eq!(host.post(Some(OPERATOR), "/v1/demo/share", ask.clone()).await.0, 200);
    let token = host.token(only(Permission::Storage, &[])).await;
    let limited = host.client(&token).await;
    let dry = limited.on("main").storage().collect(Gc { dry_run: true, ..Gc::default() }).await.unwrap();
    let Some(Change::Collection { stamp, .. }) = dry else { panic!("{dry:?}") };
    let gc = Gc { stamp: Some(stamp), ..Gc::default() };
    limited.on("main").storage().collect(gc).await.unwrap();
    let revoke = r#"{"share_id":"s1"}"#;
    let (status, answer) = host.post(Some(&token), "/v1/demo/revoke_share", revoke).await;
    assert!(status == 200 && answer.starts_with("{\"Revoked\":true}"), "{status} {answer}");

    assert_eq!(host.post(Some(&token), "/v1/demo/share", ask).await.0, 403, "it may not read the rows");
    let pin = maintain(Maintenance::Pin { target: "main".into(), reference: None });
    let delete = Operation::ChangeBranch { branch: "main".into(), change: BranchChange::Delete };
    refused(&host, &token, &[sql("main", "SELECT 1"), Operation::Branches, pin, delete]).await;
    assert_eq!(db.log(None, 10).await.unwrap().len(), 2, "nothing of this changed the branch");
}

#[tokio::test(flavor = "multi_thread")]
async fn edit_alone_changes_the_rows_of_its_tables() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let row = [json!({"x": 3})];
    let blind = host.client(&host.token(only(Permission::Edit, &[])).await).await;
    blind.on("main").table("a.tlane:numbers").append(&row).await.unwrap();
    // What it reads and what it changes are two different things.
    let mut access = only(Permission::Edit, &["a.tlane:numbers"]);
    access.grant(Permission::Read, Some("a.tlane:a".into()));
    let other = host.client(&host.token(access).await).await;
    let numbers = other.on("main").table("a.tlane:numbers");
    numbers.append(&row).await.unwrap();
    assert!(other.sql("SELECT * FROM \"a.tlane:a\"").all::<Value>().await.is_ok());
    let hidden = other.sql("SELECT * FROM \"a.tlane:numbers\"").all::<Value>().await.unwrap_err();
    assert_eq!(hidden.kind, Kind::PermissionDenied);
    let count = "SELECT count(*) AS n FROM \"a.tlane:numbers\"";
    assert_eq!(db.sql(count).first::<Value>().await.unwrap(), Some(json!({"n": 4})));

    // Reading a table is no right to change it, nor is changing another one.
    let mut access = only(Permission::Edit, &["a.tlane:a"]);
    access.grant(Permission::Read, None);
    let wrong = host.client(&host.token(access).await).await;
    let error = wrong.on("main").table("a.tlane:numbers").append(&row).await.unwrap_err();
    assert_eq!(error.kind, Kind::PermissionDenied);
    let token = host.token(only(Permission::Edit, &[])).await;
    let run = json!({"Run": {"plan": {"source": "Current", "branch": "main",
        "selection": {"target": {"Preset": "quick"}}}, "message": "", "detach": true}});
    let run = serde_json::from_value(run).unwrap();
    let gc = maintain(Maintenance::Gc(Gc { branch: "main".into(), ..Gc::default() }));
    refused(&host, &token, &[sql("main", "SELECT 1"), run, gc]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_alone_starts_and_follows_its_targets() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let token = host.token(only(Permission::Run, &["a.tlane:a"])).await;
    let limited = host.client(&token).await;
    // Observing a run needs the right to read, but whoever starts one hears how it goes.
    let target = json!({"File": {"path": "a.tlane", "names": ["a"]}});
    let plan = json!({"source": "Current", "branch": "main", "selection": {"target": target}});
    let run = json!({"Run": {"plan": plan, "message": "", "detach": false}});
    let (status, answer) = host.ask(Some(&token), "demo", &serde_json::from_value(run).unwrap()).await;
    assert!(status == 200 && answer.contains("\"Succeeded\":"), "{status} {answer}");
    let a = "SELECT count(*) AS n FROM \"a.tlane:a\"";
    assert_eq!(db.sql(a).first::<Value>().await.unwrap(), Some(json!({"n": 2})));
    host.rig.calls.set("slow", |_| Err(tl_core::Error::Call("ValueError: no".into())));
    let other = limited.run("a.tlane:b").branch("main").start().await.err().unwrap();
    assert_eq!(other.kind, Kind::PermissionDenied);
    // Of runs of other targets it learns nothing, and it stops none of them.
    let mut others = db.run("a.tlane:b").start().await.unwrap();
    assert!(others.wait().await.is_err());
    let run = json!({"Retry": {"branch": "main", "run": others.id(), "only_errors": false}});
    assert_eq!(host.ask(Some(&token), "demo", &serde_json::from_value(run).unwrap()).await.0, 404);
    let mut started = host.rig.calls.hang("slow");
    let going = db.run("a.tlane:b").start().await.unwrap();
    soon(started.recv()).await.unwrap();
    refused(&host, &token, &[Operation::CancelRun(going.id().clone()), sql("main", "SELECT 1")]).await;
    // A run that does not exist is just not stopped.
    let (status, answer) = host.ask(Some(&token), "demo", &Operation::CancelRun("0123".into())).await;
    assert!(status == 200 && answer.starts_with("{\"Cancelled\":false}"), "{status} {answer}");
    assert!(going.cancel().await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn branches_alone_moves_names_and_pins() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let mut run = db.run("a.tlane").start().await.unwrap();
    run.wait().await.unwrap();
    let before = db.log(None, 2).await.unwrap()[1].commit.clone();
    let after = db.log(None, 1).await.unwrap()[0].commit.clone();
    let token = host.token(only(Permission::Branches, &[])).await;
    let limited = host.client(&token).await;
    // Without the right to read it learns nothing of a table, not even whether there is one.
    for name in ["a.tlane:a", "a.tlane:unknown"] {
        assert_eq!(limited.pin(name, Some("main")).await.unwrap_err().kind, Kind::PermissionDenied);
    }
    let pin = limited.pin("main", None).await.unwrap();
    let [Change::Pin { id, commit, .. }] = &pin[..] else { panic!("{pin:?}") };
    assert_eq!(*commit, after);
    limited.unpin(id).await.unwrap();
    assert!(db.pins().await.unwrap().is_empty());
    limited.tag("good", &run).await.unwrap();
    let tags = db.tags(None).await.unwrap();
    let remove = |version: &str| Operation::ChangeTag {
        name: "good".into(),
        commit: after.clone(),
        change: TagChange::Remove { version: version.into() },
    };
    assert_eq!(host.ask(Some(&token), "demo", &remove("an earlier list")).await.0, 409);
    assert_eq!(host.ask(Some(&token), "demo", &remove(&tags.version)).await.0, 200);
    let main = limited.branch("main");
    assert_eq!(main.reset(&before).await.unwrap(), Some(before));
    assert_eq!(main.fast_forward(&after).await.unwrap(), Some(after));

    let gc = maintain(Maintenance::Gc(Gc { branch: "main".into(), ..Gc::default() }));
    refused(&host, &token, &[sql("main", "SELECT 1"), gc, Operation::Branches]).await;
    assert_eq!(host.post(Some(&token), "/v1/demo/revoke_share", r#"{"share_id":"s1"}"#).await.0, 403);
    let viewer = host.token(may(&[Permission::Read])).await;
    let pin = maintain(Maintenance::Pin { target: "main".into(), reference: None });
    refused(&host, &viewer, &[pin, maintain(Maintenance::Unpin("x".into()))]).await;
}
