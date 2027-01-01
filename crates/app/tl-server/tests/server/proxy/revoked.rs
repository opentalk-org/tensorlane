//! Tokens that are revoked in the middle of a request.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use tl_core::Result;
use tl_engine::ProjectStore;
use tl_server::{ObjectBody, ObjectProxy};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::nodes::Cluster;
use crate::host::demo;
use crate::rig::soon;

/// A store that answers only once it may, and says what it was asked for.
struct Slow {
    store: ProjectStore,
    asked: tokio::sync::mpsc::UnboundedSender<String>,
    open: tokio::sync::watch::Receiver<bool>,
}

impl Slow {
    async fn wait(&self, what: &str) {
        self.asked.send(what.to_owned()).unwrap();
        self.open.clone().wait_for(|open| *open).await.unwrap();
    }
}

#[async_trait]
impl ObjectProxy for Slow {
    async fn get(&self, key: &str, range: Option<std::ops::Range<u64>>) -> Result<Option<ObjectBody>> {
        let found = self.store.get(key, range).await;
        self.wait(key).await;
        found
    }

    async fn put(&self, key: &str, size: Option<u64>, body: BoxStream<'static, Result<Bytes>>) -> Result<()> {
        self.store.put(key, size, body).await
    }

    async fn create(
        &self,
        key: &str,
        size: Option<u64>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        // The store takes a while to get to the body.
        self.wait(key).await;
        self.store.create(key, size, body).await
    }

    async fn time_ms(&self) -> Result<u64> {
        let found = self.store.time_ms().await;
        self.wait("time").await;
        found
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_that_is_revoked_while_the_store_works_gets_nothing() {
    let (asked, mut waiting) = tokio::sync::mpsc::unbounded_channel();
    let (gate, open) = tokio::sync::watch::channel(false);
    let cluster = Cluster::with(|store| Arc::new(Slow { store, asked, open })).await;
    cluster.store.objects().put_if_absent("commits/0a.cbor", "secret".into()).await.unwrap().unwrap();
    let (id, token) = cluster.token().await;
    let http = reqwest::Client::new();
    let ask = |method: reqwest::Method, path: &str| {
        let url = format!("{}/v1/demo/objects{path}", cluster.address);
        tokio::spawn(http.request(method, url).bearer_auth(&token).body("new").send())
    };
    use reqwest::Method;
    let late = [
        ask(Method::GET, "/commits/0a.cbor"),
        ask(Method::HEAD, "/commits/0a.cbor"),
        ask(Method::GET, "?limit=0"),
        ask(Method::PUT, "/commits/0b.cbor"),
    ];
    for _ in &late {
        soon(waiting.recv()).await.unwrap();
    }
    // One more starts its body, and sends the rest only after the end of the token.
    let mut socket =
        tokio::net::TcpStream::connect(cluster.address.trim_start_matches("http://")).await.unwrap();
    let head = "PUT /v1/demo/objects/refs/runs/r HTTP/1.1\r\nhost: localhost\r\nconnection: close";
    let head = format!(
        "{head}\r\nauthorization: Bearer {token}\r\nif-none-match: *\r\ncontent-length: 6\r\nexpect: 100-continue\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    // The server says so once it waits for the body.
    let mut started = [0; 25];
    soon(socket.read_exact(&mut started)).await.unwrap();
    assert_eq!(&started, b"HTTP/1.1 100 Continue\r\n\r\n");
    socket.write_all(b"new").await.unwrap();
    cluster.server.registry().revoke(&demo(), &id).await.unwrap();
    // The last check is too old by then.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    gate.send(true).unwrap();
    for late in late {
        let said = soon(late).await.unwrap().unwrap();
        assert_eq!(said.status().as_u16(), 403);
        assert!(!said.headers().contains_key("etag") && !said.headers().contains_key("tl-store-time"));
        assert!(!said.text().await.unwrap().contains("secret"));
    }
    // It may have been refused already.
    let _refused = socket.write_all(b"est").await;
    let mut answer = Vec::new();
    soon(socket.read_to_end(&mut answer)).await.unwrap();
    assert!(answer.starts_with(b"HTTP/1.1 403"), "{}", String::from_utf8_lossy(&answer));
    for key in ["commits/0b.cbor", "refs/runs/r"] {
        assert!(cluster.store.objects().head(key).await.unwrap().is_none(), "{key}");
    }
}

/// A store that has all of a body, and then needs a while to show the object.
struct Late(Slow);

impl Late {
    async fn taken(
        &self,
        key: &str,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<BoxStream<'static, Result<Bytes>>> {
        let parts: Vec<_> = body.try_collect().await?;
        self.0.wait(key).await;
        Ok(stream::iter(parts.into_iter().map(Ok)).boxed())
    }
}

#[async_trait]
impl ObjectProxy for Late {
    async fn get(&self, key: &str, range: Option<std::ops::Range<u64>>) -> Result<Option<ObjectBody>> {
        self.0.store.get(key, range).await
    }

    async fn put(&self, key: &str, size: Option<u64>, body: BoxStream<'static, Result<Bytes>>) -> Result<()> {
        let body = self.taken(key, body).await?;
        self.0.store.put(key, size, body).await
    }

    async fn create(
        &self,
        key: &str,
        size: Option<u64>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        let body = self.taken(key, body).await?;
        self.0.store.create(key, size, body).await
    }

    async fn swap(
        &self,
        key: &str,
        expected: Option<&str>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        let body = self.taken(key, body).await?;
        self.0.store.swap(key, expected, body).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.0.wait(key).await;
        self.0.store.delete(key).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_that_is_revoked_after_the_upload_publishes_nothing() {
    let (asked, mut waiting) = tokio::sync::mpsc::unbounded_channel();
    let (gate, open) = tokio::sync::watch::channel(false);
    let cluster = Cluster::with(|store| Arc::new(Late(Slow { store, asked, open }))).await;
    let old = "refs/runs/old";
    cluster.store.objects().put_if_absent(old, "old".into()).await.unwrap().unwrap();
    let (id, token) = cluster.token().await;
    let http = reqwest::Client::new();
    let ask = |method: reqwest::Method, key: &str, new: bool| {
        let url = format!("{}/v1/demo/objects/{key}", cluster.address);
        let request = http.request(method, url).bearer_auth(&token).body("new");
        tokio::spawn(if new { request.header("if-none-match", "*") } else { request }.send())
    };
    use reqwest::Method;
    let created = ["packs/main/0a.pk", "commits/0a.cbor", "refs/runs/new"];
    let late = [
        ask(Method::PUT, created[0], false),
        ask(Method::PUT, created[1], true),
        ask(Method::PUT, created[2], true),
        ask(Method::DELETE, old, false),
    ];
    for _ in &late {
        soon(waiting.recv()).await.unwrap();
    }
    cluster.server.registry().revoke(&demo(), &id).await.unwrap();
    // The store is still busy, and nobody waits for it.
    for late in late {
        assert_eq!(soon(late).await.unwrap().unwrap().status().as_u16(), 403);
    }
    // It was told to stop, so it does nothing when it could go on.
    let _nobody_waits = gate.send(true);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for key in created {
        assert!(cluster.store.objects().head(key).await.unwrap().is_none(), "{key}");
    }
    assert!(cluster.store.objects().head(old).await.unwrap().is_some());
}
