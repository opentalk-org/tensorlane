//! Budgets, grants, and the backend over a real engine.
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use async_trait::async_trait;
use tl_api::Query;
use tl_core::{Error, Result, Set};
use tl_engine::Engine;
use tl_gateway::{
    EngineGatewayBackend, GatewayBackend, PgWireConfig, QueryPermit, TokenAuthenticator, TokenGrant,
    serve_pgwire,
};
use tl_run::{Caller, Scope};

use crate::support::store::{Store, caller};
use crate::support::wire::{Client, row, sqlstate};
use crate::support::{anywhere, eventually};

const COUNT: &str = "SELECT count(*) FROM \"a.tlane:numbers\"";

fn only(tables: &[&str]) -> Set<String> {
    tables.iter().map(|table| (*table).to_owned()).collect()
}

/// A scope with these branches only.
fn on(branches: &[&str]) -> Arc<Scope> {
    Arc::new(Scope { branches: Some(only(branches)), ..(*Scope::everything()).clone() })
}

fn query(statement: &str) -> Query {
    Query { statement: statement.into(), parameters: Default::default() }
}

async fn ask(backend: &EngineGatewayBackend, token: &str, sql: &str) -> Result<Vec<RecordBatch>> {
    let session = backend.authorize(token, "demo").await?;
    backend.execute_sql(&session, &query(sql), QueryPermit::default()).await
}

async fn int(backend: &EngineGatewayBackend, token: &str, sql: &str) -> i64 {
    let batches = ask(backend, token, sql).await.unwrap_or_else(|error| panic!("{sql}: {error}"));
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

#[test]
fn token_grant_of_an_app_reads_the_tables_of_the_app() {
    let tables = only(&["main.tlane:events", "main.tlane:metrics"]);
    let scope = Scope { tables: Some(tables.clone()), ..(*Scope::everything()).clone() };
    let app = Caller { principal: "app".into(), scope: Arc::new(scope), ..caller() };
    let grant = TokenGrant::of_app(&app, "demo", "dev");
    assert_eq!((grant.principal.as_str(), grant.default_branch.as_str()), ("app", "dev"));
    assert_eq!((grant.allowed_tables, grant.scope), (Some(tables), app.scope));
    assert!(!grant.allow_telemetry);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_token_reads_its_version_until_it_is_revoked() {
    let store = Store::new().await;
    store.token("live", |_| {});
    store.token("pinned", |grant| grant.pinned_commit = Some(store.old.clone()));
    let backend = store.backend();
    let qualified = "SELECT count(*) FROM \"main\".\"a.tlane:numbers\"";
    for sql in [COUNT, qualified] {
        assert_eq!(int(&backend, "live", sql).await, 3, "{sql}");
        assert_eq!(int(&backend, "pinned", sql).await, 2, "{sql}");
    }
    let old = format!("{COUNT} FOR VERSION AS OF '{}'", store.old);
    assert_eq!(int(&backend, "live", &old).await, 2);

    assert!(backend.authorize("live", "demo@dev").await.is_ok());
    assert!(backend.authorize("pinned", "demo@main").await.is_ok());
    let switched = backend.authorize("pinned", "demo@dev").await;
    assert!(matches!(switched, Err(Error::PermissionDenied(_))), "{switched:?}");

    assert!(store.tokens.revoke("pinned"));
    assert!(!store.tokens.revoke("pinned"));
    assert!(matches!(backend.authorize("pinned", "demo").await, Err(Error::PermissionDenied(_))));
    assert_eq!(int(&backend, "live", COUNT).await, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_and_a_branch_limit_work_together() {
    let store = Store::new().await;
    store.token("pinned", |grant| {
        grant.pinned_commit = Some(store.old.clone());
        grant.scope = on(&["main"]);
    });
    let backend = store.backend();
    let commit = format!("SELECT count(*) FROM \"{}\".\"a.tlane:numbers\"", store.old);
    let alias = "SELECT count(main.x) FROM \"main\".\"a.tlane:numbers\" AS main";
    for sql in [COUNT, &commit, alias] {
        assert_eq!(int(&backend, "pinned", sql).await, 2, "{sql}");
    }
    for live in ["refs", "pins", "workers", "versions", "jobs"] {
        let refused = ask(&backend, "pinned", &format!("SELECT * FROM {live}")).await;
        assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{live}: {refused:?}");
    }

    // To the engine, a commit is one of any branch. A caller reads it only if its scope names it.
    let version = format!("main@{}", store.old);
    let query = |sql: &str| Query { statement: sql.into(), parameters: Default::default() };
    let engine = &store.engine;
    let main = "SELECT count(*) FROM \"main\".\"a.tlane:numbers\"";
    for (allowed, version, sql) in [
        ("main", &version, COUNT),
        ("main*", &version, COUNT),
        ("main", &store.old, COUNT),
        ("main", &"main".into(), &commit),
        (version.as_str(), &"main".into(), COUNT),
        (version.as_str(), &store.old, COUNT),
        (version.as_str(), &version, "SELECT * FROM \"dev\".\"a.tlane:numbers\""),
        (version.as_str(), &version, "SELECT * FROM jobs"),
    ] {
        let limited = Caller { scope: on(&[allowed]), ..caller() };
        let refused = Engine::sql(&**engine, &limited, version, &query(sql)).await.err();
        assert!(
            matches!(refused, Some(Error::PermissionDenied(_))),
            "{allowed} {version} {sql}: {refused:?}"
        );
    }
    let named = Caller { scope: on(&[&version]), ..caller() };
    assert!(Engine::sql(&**engine, &named, &version, &query(main)).await.is_ok());
}

/// Knows one grant, which it does not check.
struct Careless(TokenGrant);

#[async_trait]
impl TokenAuthenticator for Careless {
    async fn grant(&self, _: &str) -> Result<Option<TokenGrant>> {
        Ok(Some(self.0.clone()))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_that_is_no_commit_never_reads_a_branch() {
    let store = Store::new().await;
    for pin in ["main", "", "abc123", &store.old[1..], &store.old.to_uppercase()] {
        let grant =
            TokenGrant { pinned_commit: Some(pin.into()), ..TokenGrant::full_access("tester", "demo") };
        let refused = store.tokens.register("pinned", grant.clone());
        assert!(matches!(refused, Err(Error::Definition(_))), "{pin}: {refused:?}");
        let backend = store.backend_with(Arc::new(Careless(grant)));
        let refused = backend.authorize("pinned", "demo").await;
        assert!(matches!(refused, Err(Error::Definition(_))), "{pin}: {refused:?}");
    }
    store.token("live", |_| {});
    let backend = store.backend();
    let live = backend.authorize("live", "demo").await.unwrap();
    let pinned = tl_gateway::GatewaySession { pinned_commit: Some("main".into()), ..live };
    let refused = backend.execute_sql(&pinned, &query(COUNT), QueryPermit::default()).await;
    assert!(matches!(refused, Err(Error::Definition(_))), "{refused:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_connects_only_to_branches_of_its_token() {
    let store = Store::new().await;
    store.token("exp", |grant| {
        grant.scope = on(&["exp/*"]);
        grant.default_branch = "exp/a".into();
    });
    let server = serve_pgwire(anywhere(), None, Arc::new(store.backend()), PgWireConfig::default());
    let server = server.await.unwrap();
    for database in ["demo@main", "demo@dev"] {
        let mut client = Client::knock(server.local_addr(), database, "exp").await;
        assert_eq!(sqlstate(&client.frame().await), "28P01", "{database}");
        assert!(client.closed().await);
    }
    let mut client = Client::sign_in(server.local_addr(), "demo@exp/b", "exp").await;
    let database = client.query("SELECT current_database()").await;
    assert_eq!(row(&database[1]), [Some("demo@exp/b".into())]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_token_limits_open_connections() {
    let store = Store::new().await;
    store.token("app", |_| {});
    let server = serve_pgwire(anywhere(), None, Arc::new(store.backend()), PgWireConfig::default());
    let server = server.await.unwrap();
    let mut client = Client::sign_in(server.local_addr(), "demo@main", "app").await;
    let secrets = "SELECT count(*) FROM \"a.tlane:secrets\"";
    let count = |frames: Vec<_>| row(&frames[1])[0].clone().unwrap();
    assert_eq!(count(client.query(secrets).await), "0");
    assert_eq!(count(client.query(COUNT).await), "3");

    store.token("app", |grant| grant.allowed_tables = Some(only(&["a.tlane:numbers"])));
    assert_eq!(client.refused(secrets).await, "42501");
    assert_eq!(count(client.query(COUNT).await), "3");
    store.token("app", |grant| grant.pinned_commit = Some(store.old.clone()));
    assert_eq!(count(client.query(COUNT).await), "2");
    store.token("app", |grant| grant.quotas.max_query_rows = 2);
    assert_eq!(client.refused("SELECT x FROM \"a.tlane:numbers\"").await, "54000");
    // Without its branch, the client has to connect again.
    store.token("app", |grant| grant.scope = on(&["dev"]));
    assert_eq!(client.refused(COUNT).await, "28P01");
    assert!(client.closed().await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tokens_belong_to_one_project_and_are_never_empty() {
    let store = Store::new().await;
    store.token("live", |_| {});
    store.token("foreign", |grant| grant.project = "other".into());
    let backend = store.backend();
    for (token, database) in [("foreign", "demo"), ("foreign", "other"), ("unknown", "demo"), ("", "demo")] {
        let refused = backend.authorize(token, database).await;
        assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{token} {database}: {refused:?}");
    }
    assert!(matches!(backend.authorize("live", "other").await, Err(Error::NotFound(_))));
    assert_eq!(backend.authorize("live", "").await.unwrap().branch, "main");
    assert!(store.tokens.register("", TokenGrant::full_access("nobody", "demo")).is_err());
    assert!(store.tokens.grant("").await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn limited_tokens_read_only_their_tables() {
    let store = Store::new().await;
    store.token("named", |grant| grant.allowed_tables = Some(only(&["a.tlane:numbers"])));
    // The engine checks the scope of a token, whatever the gateway thinks of it.
    store.token("scoped", |grant| {
        let tables = Some(only(&["a.tlane:numbers"]));
        grant.scope = Arc::new(Scope { tables, ..(*Scope::everything()).clone() });
    });
    let backend = store.backend();
    for token in ["named", "scoped"] {
        assert_eq!(int(&backend, token, COUNT).await, 3);
        for hidden in ["SELECT * FROM \"a.tlane:secrets\"", "SELECT * FROM jobs"] {
            let refused = ask(&backend, token, hidden).await;
            assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{token} {hidden}: {refused:?}");
        }
        let write = ask(&backend, token, "DELETE FROM \"a.tlane:numbers\"").await;
        assert!(matches!(write, Err(Error::PermissionDenied(_))), "{write:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn queries_keep_their_columns_and_budgets() {
    let store = Store::new().await;
    store.token("live", |_| {});
    store.token("capped", |grant| grant.quotas.max_query_rows = 2);
    let backend = store.backend();
    let empty = ask(&backend, "live", "SELECT x FROM \"a.tlane:secrets\"").await.unwrap();
    assert_eq!((empty.len(), empty[0].num_rows()), (1, 0));
    assert_eq!(empty[0].schema().field(0).name(), "x");

    let error = ask(&backend, "capped", "SELECT x FROM \"a.tlane:numbers\"").await.unwrap_err();
    assert!(error.to_string().contains("row budget exceeded"), "{error}");
    let plan =
        ask(&backend, "live", "EXPLAIN (FORMAT TEXT) SELECT x FROM \"a.tlane:numbers\"").await.unwrap();
    assert!(plan[0].num_rows() > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_does_not_wait_for_a_busy_engine() {
    let store = Store::new().await;
    store.token("hurried", |grant| grant.quotas.query_timeout_ms = 100);
    let backend = store.backend().with_max_concurrent_queries(1);
    // This computes for seconds before any timer of its task can fire.
    let busy = "SELECT count(*) FROM generate_series(1, 40000) a, generate_series(1, 40000) b";
    let started = Instant::now();
    let error = ask(&backend, "hurried", busy).await.unwrap_err();
    assert!(error.to_string().contains("query timed out"), "{error}");
    // It still takes the only place.
    let error = ask(&backend, "hurried", COUNT).await.unwrap_err();
    assert!(error.to_string().contains("query queue timed out"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_counts_for_its_token_until_it_stops() {
    let store = Store::new().await;
    store.token("greedy", |grant| {
        grant.quotas.query_timeout_ms = 100;
        grant.quotas.max_concurrent_queries = 1;
    });
    store.token("other", |_| {});
    let backend = Arc::new(store.backend().with_max_concurrent_queries(2));
    let server = serve_pgwire(anywhere(), None, backend, PgWireConfig::default()).await.unwrap();
    let mut greedy = Client::sign_in(server.local_addr(), "demo", "greedy").await;
    let computing = store.hold();
    assert_eq!(greedy.refused(COUNT).await, "57014");
    // The engine still computes, so neither this connection nor a new one can take the second place.
    assert_eq!(greedy.refused(COUNT).await, "53300");
    let mut again = Client::sign_in(server.local_addr(), "demo", "greedy").await;
    assert_eq!(again.refused(COUNT).await, "53300");
    let mut other = Client::sign_in(server.local_addr(), "demo", "other").await;
    assert_eq!(other.query(COUNT).await[0].0, b'T');
    drop(computing);
    // The place is free again once the query stopped.
    eventually("a free place", async || greedy.query(COUNT).await[0].0 == b'T').await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn telemetry_needs_a_token_that_allows_it() {
    let store = Store::new().await;
    store.token("owner", |_| {});
    store.token("app", |grant| grant.allow_telemetry = false);
    let open = store.backend();
    assert_eq!(open.telemetry(None).await.unwrap().active_runs, 3);
    let closed = store.backend().with_require_telemetry_token(true);
    assert_eq!(closed.telemetry(Some("owner")).await.unwrap().active_runs, 3);
    for refused in [
        open.telemetry(Some("app")).await,
        open.telemetry(Some("unknown")).await,
        closed.telemetry(None).await,
        closed.telemetry(Some("")).await,
    ] {
        assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
    }
}
