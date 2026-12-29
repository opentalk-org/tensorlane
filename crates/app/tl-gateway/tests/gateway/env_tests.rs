//! All gateways of an app, over a real engine.
use std::sync::Arc;
use std::time::Duration;

use hyper::StatusCode;
use tl_api::GatewayConfig;
use tl_gateway::{AppGateway, start};
use tl_run::{Caller, Scope};

use crate::support::store::{Counters, Store, caller};
use crate::support::wire::{Client, columns, row};

fn app(store: &Store) -> AppGateway {
    let tables = Some(["a.tlane:secrets".to_owned()].into());
    let scope = Scope { tables, ..(*Scope::everything()).clone() };
    AppGateway {
        engine: store.engine.clone(),
        telemetry: Arc::new(Counters),
        project: "my demo".into(),
        caller: Caller { scope: Arc::new(scope), ..caller() },
        token: "app".into(),
        branch: "main".into(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_starts_the_gateways_it_is_configured_with() {
    let store = Store::new().await;
    let token = GatewayConfig { token: Some("admin".into()), ..Default::default() };
    assert!(start(token.clone(), app(&store), None).await.unwrap().is_none());
    let wrong = GatewayConfig { sql: Some("nowhere".into()), ..token.clone() };
    assert!(start(wrong, app(&store), None).await.is_err());

    // One token cannot be both, and other machines do not read metrics without one.
    let sql = Some("127.0.0.1:0".to_owned());
    let same = GatewayConfig { sql, token: Some("app".into()), ..Default::default() };
    assert!(start(same, app(&store), None).await.is_err());
    let open = |listen: &str| GatewayConfig { metrics: Some(listen.into()), ..Default::default() };
    assert!(start(open("0.0.0.0:0"), app(&store), None).await.is_err());
    assert!(start(open("127.0.0.1:0"), app(&store), None).await.unwrap().is_some());

    let anywhere = || Some("127.0.0.1:0".to_owned());
    let collector = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let otlp = Some(format!("http://{}", collector.local_addr().unwrap()));
    let config = GatewayConfig { sql: anywhere(), metrics: anywhere(), otlp, ..token };
    let gateways = start(config, app(&store), None).await.unwrap().unwrap();

    let sql = gateways.pgwire.as_ref().unwrap().local_addr();
    let mut client = Client::sign_in(sql, "my_demo", "app").await;
    let empty = client.query("SELECT x FROM \"a.tlane:secrets\"").await;
    assert_eq!(columns(&empty[0]), [("x".into(), 20)]);
    assert_eq!(empty[1], (b'C', b"SELECT 0\0".to_vec()));
    let numbers = "SELECT x FROM \"a.tlane:numbers\" ORDER BY x";
    assert_eq!(client.refused(numbers).await, "42501");
    let mut admin = Client::sign_in(sql, "my_demo", "admin").await;
    let rows = admin.query(numbers).await;
    let values: Vec<_> = rows[1..4].iter().flat_map(row).flatten().collect();
    assert_eq!(values, ["1", "2", "3"]);

    let metrics = format!("http://{}/metrics", gateways.metrics.as_ref().unwrap().local_addr());
    let http = reqwest::Client::new();
    let status = async |token| http.get(&metrics).bearer_auth(token).send().await.unwrap().status();
    assert_eq!(http.get(&metrics).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(status("app").await, StatusCode::UNAUTHORIZED);
    assert_eq!(status("admin").await, StatusCode::OK);

    // The counters of the app reach the collector without anyone asking.
    let export = tokio::time::timeout(Duration::from_secs(20), collector.accept()).await;
    export.expect("nothing was exported").unwrap();

    // Without an owner, nothing listens any more.
    drop(gateways);
    assert!(client.closed().await);
}
