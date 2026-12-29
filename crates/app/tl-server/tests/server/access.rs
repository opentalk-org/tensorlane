//! Requests that are refused, and that none of them reaches an engine.
use serde_json::{Value, json};
use tl_api::{
    Access, BranchChange, Maintenance, Observe, Operation, Permission, Query, Secrets, TagChange, Tokens,
};
use tl_client::Kind;
use tl_run::StoreId;

use crate::host::{Host, OPERATOR, Options, demo, may};
use crate::least::{filled, maintain, only};

const NOTHING: [&str; 0] = [];

pub fn sql(branch: &str, statement: &str) -> Operation {
    let query = Query { statement: statement.into(), parameters: Default::default() };
    Operation::Sql { branch: branch.into(), query, pin: None }
}

/// One operation for each kind of permission.
fn operations() -> Vec<Operation> {
    let plan: Value = json!({"source": "Current", "selection": {"target": {"Preset": "quick"}}});
    let run = json!({"Run": {"plan": plan, "message": "", "detach": true}});
    let actor = json!({"OpenActor": {"lifetime": "x", "name": "a.tlane:counter", "source": "Current"}});
    vec![
        sql("main", "SELECT 1"),
        Operation::Branches,
        Operation::Observe { branch: "main".into(), run: None, mode: Observe::Once },
        serde_json::from_value(json!({ "Plan": plan })).unwrap(),
        serde_json::from_value(run).unwrap(),
        serde_json::from_value(actor).unwrap(),
        Operation::CancelRun("x".into()),
        Operation::ChangeBranch { branch: "main".into(), change: BranchChange::Delete },
        Operation::Maintenance(Maintenance::Unpin("x".into())),
        Operation::Secrets(Secrets::Get { name: "x".into() }),
        Operation::Secrets(Secrets::Set { name: "x".into(), value: "y".into() }),
        Operation::Tokens(Tokens::List),
    ]
}

const COMMANDS: [&str; 6] = ["share", "revoke_share", "fetch", "pull", "push", "migrate_refs"];

#[tokio::test(flavor = "multi_thread")]
async fn a_stranger_reaches_nothing_and_learns_nothing() {
    let host = Host::new().await;
    let viewer = Access::preset("viewer").unwrap();
    let registry = host.server.registry();
    let (_, elsewhere) = registry.create(&StoreId("other".into()), "x", Access::everything()).await.unwrap();
    let expired = host.token(Access { expires_at_s: Some(1), ..viewer.clone() }).await;
    let revoked = host.token(viewer).await;
    assert_eq!(host.ask(Some(&revoked), "demo", &Operation::Permissions).await.0, 200);
    registry.revoke(&demo(), "test").await.unwrap();
    let nearly = format!("{}x", &OPERATOR[..OPERATOR.len() - 1]);
    let (_, expected) = host.ask(None, "demo", &Operation::Branches).await;
    for token in
        [None, Some(""), Some("tl_00"), Some(&*nearly), Some(&elsewhere), Some(&expired), Some(&revoked)]
    {
        for operation in operations() {
            assert_eq!(host.ask(token, "demo", &operation).await, (401, expected.clone()));
        }
        for command in COMMANDS {
            assert_eq!(host.post(token, &format!("/v1/demo/{command}"), "{}").await, (401, expected.clone()));
        }
        assert_eq!(host.post(token, "/v1/demo/Continue", "\"00\"\n\"Close\"").await.0, 401);
    }
    // A project that does not exist looks the same, also to somebody with a token.
    let own = host.token(may(&[Permission::Read])).await;
    assert_eq!(host.ask(Some(&own), "nothing", &Operation::Branches).await, (401, expected));
    assert_eq!(host.reached(), NOTHING);
    for token in [None, Some(&*elsewhere), Some(&*revoked)] {
        let (status, answer) = host.post(token, "/v1/projects", "{}").await;
        assert!(status == 200 && !answer.contains("demo"), "{answer}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_does_only_what_it_allows() {
    let host = Host::new().await;
    let nothing = host.token(Access::default()).await;
    let calls = host.token(may(&[Permission::Call])).await;
    let viewer = host.token(may(&[Permission::Read])).await;
    let storage = host.token(may(&[Permission::Storage])).await;
    host.reached();
    for operation in operations() {
        let (status, answer) = host.ask(Some(&nothing), "demo", &operation).await;
        assert!(status == 403 && answer.contains("Failed"), "{status} {answer}");
    }
    for operation in &operations()[..5] {
        assert_eq!(host.ask(Some(&calls), "demo", operation).await.0, 403);
    }
    for operation in &operations()[4..] {
        assert_eq!(host.ask(Some(&viewer), "demo", operation).await.0, 403);
    }
    for (token, commands) in [(&viewer, &COMMANDS[..]), (&storage, &["share", "fetch", "migrate_refs"])] {
        for command in commands {
            assert_eq!(
                host.post(Some(token), &format!("/v1/demo/{command}"), "{}").await.0,
                403,
                "{command}"
            );
        }
    }
    assert_eq!(host.reached(), NOTHING);
    assert_eq!(host.ask(Some(&viewer), "demo", &sql("main", "SELECT 1")).await.0, 200);
    assert_eq!(host.reached(), ["sql"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_to_branches_and_tables_hold() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    db.run("a.tlane").start().await.unwrap().wait().await.unwrap();
    db.run("a.tlane").branch("hidden").start().await.unwrap().wait().await.unwrap();
    let hidden = db.log(Some("hidden"), 1).await.unwrap()[0].commit.clone();

    let branch = Access { branches: Some(["main".to_owned()].into()), ..may(&[Permission::Read]) };
    let token = host.token(branch).await;
    host.reached();
    assert_eq!(host.ask(Some(&token), "demo", &sql("hidden", "SELECT 1")).await.0, 403);
    let log = Operation::Log { branch: "hidden".into(), start: None, limit: 1 };
    assert_eq!(host.ask(Some(&token), "demo", &log).await.0, 403);
    assert_eq!(host.reached(), NOTHING);
    let limited = host.client(&token).await;
    let names: Vec<_> = limited.branches().await.unwrap().into_iter().map(|head| head.name).collect();
    assert_eq!(names, ["main"]);
    // A commit could be of any branch.
    let pinned = limited.sql("SELECT 1 AS x").at(&hidden).all::<Value>().await.unwrap_err();
    assert_eq!(pinned.kind, Kind::PermissionDenied);
    let around = limited.sql("SELECT * FROM \"hidden\".\"a.tlane:a\"").all::<Value>().await.unwrap_err();
    assert_eq!(around.kind, Kind::PermissionDenied);

    let mut table = Access::default();
    table.grant(Permission::Read, Some("a.tlane:a".into()));
    let limited = host.client(&host.token(table).await).await;
    assert!(limited.sql("SELECT * FROM \"a.tlane:a\"").all::<Value>().await.is_ok());
    let other = limited.sql("SELECT * FROM \"a.tlane:numbers\"").all::<Value>().await.unwrap_err();
    assert_eq!(other.kind, Kind::PermissionDenied);
    let tables = limited.schema(None).await.unwrap().tables;
    assert_eq!(tables.iter().map(|table| &*table.target).collect::<Vec<_>>(), ["a.tlane:a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn tokens_are_managed_by_the_client_and_end_at_once() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    let (token, secret) = db.tokens().create("ci", Some("viewer"), Access::default()).await.unwrap();
    assert_eq!(db.tokens().list().await.unwrap(), std::slice::from_ref(&token));
    let viewer = host.client(&secret).await;
    assert_eq!(viewer.permissions().await.unwrap(), [Permission::Read].into());
    assert_eq!(viewer.tokens().list().await.unwrap_err().kind, Kind::PermissionDenied);
    let stored = format!("{:?}", host.tokens.0.lock().unwrap());
    assert!(!stored.contains(&secret) && !stored.contains(&token.id) && !stored.contains("viewer"));
    db.tokens().revoke(&token.id).await.unwrap();
    assert_eq!(host.ask(Some(&secret), "demo", &Operation::Permissions).await.0, 401);
    assert_eq!(db.tokens().revoke(&token.id).await.unwrap_err().kind, Kind::NotFound);
}

#[tokio::test(flavor = "multi_thread")]
async fn pages_of_other_sites_need_a_token_that_names_them() {
    let visitors = Some(serde_json::from_value(json!({"hosts": []})).unwrap());
    let host = Host::with(Options { visitors, ..Options::default() }).await;
    let send = async |headers: &[(&'static str, &str)]| {
        let mut request = reqwest::Client::new().post(format!("{}/v1/demo/Permissions", host.address));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.send().await.unwrap().status().as_u16()
    };
    assert_eq!(send(&[]).await, 200, "this machine may enter");
    assert_eq!(send(&[("origin", "https://evil.example")]).await, 401);
    // A site can point its own name here.
    assert_eq!(send(&[("host", "evil.example")]).await, 401);
    // An image or a link has no origin, but the browser says where it is.
    assert_eq!(send(&[("sec-fetch-site", "cross-site")]).await, 401);
    assert_eq!(send(&[("sec-fetch-site", "none")]).await, 200);
    // The same name without TLS is another site.
    let own = host.address.trim_start_matches("http://");
    assert_eq!(send(&[("origin", &format!("http://{own}"))]).await, 200);
    assert_eq!(send(&[("origin", &format!("https://{own}"))]).await, 401);
    let origins = [("https://good.example".to_owned())].into();
    let token = host.token(Access { origins, ..may(&[Permission::Read]) }).await;
    let bearer = format!("Bearer {token}");
    assert_eq!(send(&[("authorization", &bearer), ("origin", "https://good.example")]).await, 200);
    assert_eq!(send(&[("authorization", &bearer), ("origin", "https://evil.example")]).await, 403);
}

#[tokio::test(flavor = "multi_thread")]
async fn names_lead_nowhere_else() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let mut run = db.run("a.tlane").start().await.unwrap();
    run.wait().await.unwrap();
    db.tag("feature", &run).await.unwrap();
    // A tag is a version of another branch, even if it has the name of the one that the token allows.
    let access = |permission| Access { branches: Some(["feature".to_owned()].into()), ..may(&[permission]) };
    let reader = host.token(access(Permission::Read)).await;
    let rows = "SELECT * FROM \"a.tlane:a\"";
    let around = "SELECT * FROM \"feature\".\"a.tlane:a\"";
    for statement in [rows, around] {
        let (status, answer) = host.ask(Some(&reader), "demo", &sql("feature", statement)).await;
        assert!(status == 404 || status == 400, "{status} {answer}");
        assert!(!answer.contains("Rows"), "{answer}");
    }
    assert_eq!(host.ask(Some(OPERATOR), "demo", &sql("feature", rows)).await.0, 200);
    let mover = host.token(access(Permission::Branches)).await;
    let change = BranchChange::Reset("feature".into());
    let (status, answer) =
        host.ask(Some(&mover), "demo", &Operation::ChangeBranch { branch: "feature".into(), change }).await;
    assert_eq!(status, 404, "{answer}");

    let head = db.log(None, 1).await.unwrap()[0].commit.clone();
    for name in ["../heads/main", "a/b", "", ".x", "a\\b", "a:b", "a\nb", &head, &"x".repeat(300)] {
        let create = TagChange::Create { run: run.id().clone() };
        for change in [create, TagChange::Remove { version: "v".into() }] {
            let tag = Operation::ChangeTag { name: name.into(), commit: head.clone(), change };
            assert_eq!(host.ask(Some(OPERATOR), "demo", &tag).await.0, 400, "{name:?}");
        }
        if name == head {
            continue;
        }
        let unpin = maintain(Maintenance::Unpin(name.into()));
        assert_eq!(host.ask(Some(OPERATOR), "demo", &unpin).await.0, 400, "{name:?}");
        let revoke = json!({"share_id": name}).to_string();
        assert_eq!(host.post(Some(OPERATOR), "/v1/demo/revoke_share", revoke).await.0, 400, "{name:?}");
    }
    assert_eq!(db.log(None, 1).await.unwrap()[0].commit, head);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_token_does_not_see_has_no_trace() {
    let host = Host::new().await;
    let db = filled(&host).await;
    let mut run = db.run("a.tlane").message("about b").start().await.unwrap();
    run.wait().await.unwrap();
    let mut started = host.rig.calls.hang("slow");
    db.table("a.tlane:numbers").append(&[json!({"x": 5})]).await.unwrap();
    let going = db.run("a.tlane").start().await.unwrap();
    crate::rig::soon(started.recv()).await.unwrap();
    let limited = host.client(&host.token(only(Permission::Read, &["a.tlane:a"])).await).await;
    let log = serde_json::to_string(&limited.log(None, 10).await.unwrap()).unwrap();
    assert!(!log.contains("about b") && !log.contains(run.id()), "{log}");
    assert_eq!(limited.health().await.unwrap().active_runs, 0);
    assert_eq!(db.health().await.unwrap().active_runs, 1);
    for id in [going.id(), run.id(), &"0".repeat(32)] {
        assert_eq!(limited.runs().get(id).await.err().unwrap().kind, Kind::NotFound, "{id}");
    }
    let latest = limited.runs().latest().await.err().unwrap();
    assert!(latest.kind == Kind::NotFound && !latest.to_string().contains(going.id()), "{latest}");
    assert!(going.cancel().await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_reads_only_branches_that_the_token_allows() {
    let host = Host::new().await;
    let db = filled(&host).await;
    db.run("a.tlane").branch("feature").start().await.unwrap().wait().await.unwrap();
    let access = Access { branches: Some(["feature".to_owned()].into()), ..may(&[Permission::Read]) };
    let token = host.token(access).await;
    let all = host.all(&token);
    assert_eq!(all.projects().await.unwrap()[0]["summary"]["branches"], 1);
    host.frozen.lock().unwrap().clear();
    assert_eq!(all.search("numb").await.unwrap()["results"][0]["name"], "a.tlane:numbers");
    assert_eq!(*host.frozen.lock().unwrap(), ["feature"]);
}
