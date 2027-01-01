//! Objects for workers without storage credentials.
mod nodes;
mod revoked;

use tl_api::{Access, Operation, Permission};
use tl_server::ObjectScope;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::host::{Host, OPERATOR, demo};
use crate::rig::soon;

const NEVER: u64 = u64::MAX;

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_reaches_the_objects_below_its_prefix_only() {
    let host = Host::new().await;
    for key in ["jobs/7/in", "jobs/8/in", "jobs/77/in", "secret"] {
        host.shelf.objects.lock().unwrap().insert(key.into(), "0123456789".into());
    }
    let registry = host.server.registry();
    let scope = |write| ObjectScope { prefix: "jobs/7".into(), write };
    let (token, writer) = registry.grant(&demo(), "worker", scope(true), NEVER).await.unwrap();
    let (_, reader) = registry.grant(&demo(), "reader", scope(false), NEVER).await.unwrap();
    let url = |key: &str| format!("{}/v1/demo/objects/{key}", host.address);
    let http = reqwest::Client::new();
    let answer =
        http.get(url("jobs/7/in")).bearer_auth(&reader).header("range", "bytes=2-4").send().await.unwrap();
    assert_eq!(
        (answer.status().as_u16(), &answer.headers()["content-range"]),
        (206, &"bytes 2-4/10".parse().unwrap())
    );
    assert_eq!(answer.text().await.unwrap(), "234");
    let put = |token: &str, key: &str| http.put(url(key)).bearer_auth(token).body("new").send();
    assert_eq!(put(&writer, "jobs/7/out").await.unwrap().status().as_u16(), 204);
    assert_eq!(host.shelf.objects.lock().unwrap()["jobs/7/out"], "new");
    let (status, answer) = host.raw("GET", "/v1/demo/objects/jobs/7/out", Some(&reader)).await;
    assert!(status == 200 && answer.contains("new"), "{answer}");
    assert_eq!(host.raw("GET", "/v1/demo/objects/jobs/7/none", Some(&reader)).await.0, 404);

    host.shelf.asked.lock().unwrap().clear();
    assert_eq!(put(&reader, "jobs/7/out").await.unwrap().status().as_u16(), 403);
    assert_eq!(put(&writer, "jobs/8/out").await.unwrap().status().as_u16(), 403);
    for key in [
        "jobs/8/in",
        "jobs/77/in",
        "secret",
        "jobs/7",
        "jobs/7/",
        "jobs/7/../8/in",
        "jobs/7/%2e%2e/8/in",
        "jobs/7%2F..%2F8/in",
        "jobs/7/%252e%252e/8/in",
        "/jobs/7/in",
        "jobs/7//in",
        "jobs/7/..%5c8/in",
        "%00",
    ] {
        assert_eq!(host.raw("GET", &format!("/v1/demo/objects/{key}"), Some(&writer)).await.0, 403, "{key}");
    }
    // Every kind of token has its own routes.
    assert_eq!(host.raw("GET", "/v1/demo/objects/jobs/7/in", Some(OPERATOR)).await.0, 403);
    assert_eq!(host.ask(Some(&writer), "demo", &Operation::Permissions).await.0, 401);
    assert_eq!(host.raw("GET", "/v1/other/objects/jobs/7/in", Some(&writer)).await.0, 401);
    registry.revoke(&demo(), &token.id).await.unwrap();
    assert_eq!(host.raw("GET", "/v1/demo/objects/jobs/7/in", Some(&writer)).await.0, 401);
    assert_eq!(put(&writer, "jobs/7/out").await.unwrap().status().as_u16(), 401);
    assert_eq!(host.raw("GET", "/v1/demo/objects/jobs/7/in", None).await.0, 401);
    assert!(host.shelf.asked.lock().unwrap().is_empty(), "none of these reached the store");
    assert!(host.reached().is_empty());
    for prefix in ["", "/", "../x", "a/../b"] {
        let scope = ObjectScope { prefix: prefix.into(), write: false };
        assert!(registry.grant(&demo(), "bad", scope, NEVER).await.is_err(), "{prefix}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn another_store_reads_versions_with_a_token_for_all_data() {
    let host = Host::new().await;
    for key in ["commits/0a.cbor", "refs/heads/main", "store.toml", "refs/control/secrets"] {
        host.shelf.objects.lock().unwrap().insert(key.into(), "data".into());
    }
    let access = |permissions: &[Permission]| Access {
        allow: permissions.iter().map(|permission| (*permission, None)).collect(),
        ..Access::default()
    };
    let registry = host.server.registry();
    let reads = access(&[Permission::Read, Permission::Storage]);
    let (token, all) = registry.create(&demo(), "all", reads.clone()).await.unwrap();
    let (_, viewer) = registry.create(&demo(), "viewer", access(&[Permission::Read])).await.unwrap();
    let branches = Some(["main".to_owned()].into());
    let (_, limited) = registry.create(&demo(), "limited", Access { branches, ..reads }).await.unwrap();
    let get = async |key: &str, token: &str| {
        host.raw("GET", &format!("/v1/demo/objects/{key}"), Some(token)).await.0
    };
    for key in ["commits/0a.cbor", "refs/heads/main", "store.toml"] {
        assert_eq!((get(key, &all).await, get(key, OPERATOR).await), (200, 200), "{key}");
        assert_eq!((get(key, &viewer).await, get(key, &limited).await), (403, 403), "{key}");
        for method in ["PUT", "DELETE"] {
            let refused = host.raw(method, &format!("/v1/demo/objects/{key}"), Some(&all)).await.0;
            assert_eq!(refused, 403, "{method} {key}");
        }
    }
    assert_eq!(get("commits/0b.cbor", &all).await, 404);
    assert_eq!(get("refs/control/secrets", OPERATOR).await, 403);
    registry.revoke(&demo(), &token.id).await.unwrap();
    assert_eq!(get("commits/0a.cbor", &all).await, 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transfer_has_limits_and_ends_with_its_token() {
    let host = Host::new().await;
    host.shelf.objects.lock().unwrap().insert("jobs/7/in".into(), "0123456789".into());
    let scope = ObjectScope { prefix: "jobs/7".into(), write: true };
    let (token, secret) = host.server.registry().grant(&demo(), "worker", scope, NEVER).await.unwrap();
    let get = reqwest::Client::new().get(format!("{}/v1/demo/objects/jobs/7/in", host.address));
    let answer = get.bearer_auth(&secret).header("range", "bytes=10-19").send().await.unwrap();
    assert_eq!(
        (answer.status().as_u16(), &answer.headers()["content-range"]),
        (416, &"bytes */10".parse().unwrap())
    );

    let send = async |headers: &str, body: &str| {
        let mut socket =
            tokio::net::TcpStream::connect(host.address.trim_start_matches("http://")).await.unwrap();
        let head = "PUT /v1/demo/objects/jobs/7/out HTTP/1.1\r\nhost: localhost\r\nconnection: close";
        let request = format!("{head}\r\nauthorization: Bearer {secret}\r\n{headers}\r\n\r\n{body}");
        socket.write_all(request.as_bytes()).await.unwrap();
        socket
    };
    let answer = async |mut socket: tokio::net::TcpStream| {
        let mut answer = Vec::new();
        soon(socket.read_to_end(&mut answer)).await.unwrap();
        String::from_utf8(answer).unwrap()
    };
    let huge = answer(send("content-length: 9999999999999", "").await).await;
    assert!(huge.starts_with("HTTP/1.1 400") && huge.contains("an object may have up to"), "{huge}");
    assert!(host.shelf.asked.lock().unwrap().iter().all(|key| key != "jobs/7/out"));

    // An upload that is under way stops when its token is revoked, even if nothing comes any more.
    let socket = send("transfer-encoding: chunked", "3\r\nabc\r\n").await;
    soon(async {
        while host.shelf.asked.lock().unwrap().iter().all(|key| key != "jobs/7/out") {
            tokio::task::yield_now().await;
        }
    })
    .await;
    host.server.registry().revoke(&demo(), &token.id).await.unwrap();
    let ended = answer(socket).await;
    assert!(ended.starts_with("HTTP/1.1 403"), "{ended}");
    assert!(!host.shelf.objects.lock().unwrap().contains_key("jobs/7/out"));
}
