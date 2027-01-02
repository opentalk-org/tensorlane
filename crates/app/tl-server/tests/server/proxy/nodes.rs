//! Nodes that open the store through the server.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use tl_api::{Access, Source};
use tl_core::{Error, Map, Result};
use tl_engine::{Place, ProjectStore, StoreHost};
use tl_objects::{HttpObjects, Objects, Payload};
use tl_refs::RefKeys;
use tl_run::Preview;
use tl_server::{
    Admission, Door, Frozen, Kek, ObjectProxy, Project, Registry, Server, ServerConfig, Sources, Vault,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::host::{Host, KEY, Memory, OPERATOR, demo};
use crate::rig::soon;

struct Open;

#[async_trait]
impl Admission for Open {
    async fn welcome(&self, _: &str, _: Option<&str>) -> Result<Value> {
        Ok(json!({}))
    }
}

struct NoCode;

#[async_trait]
impl Sources for NoCode {
    async fn freeze(&self, _: &str, _: &Source, _: &Map<String, Preview>) -> Result<Frozen> {
        Err(Error::NotFound("this project has no code".into()))
    }
}

/// A server with a cluster whose project `demo` keeps its objects in a real store.
pub struct Cluster {
    host: Host,
    pub server: Arc<Server>,
    pub address: String,
    pub store: ProjectStore,
    dir: tempfile::TempDir,
}

impl Cluster {
    async fn new() -> Self {
        Self::with(|store| Arc::new(store)).await
    }

    /// With `objects` in front of the store.
    pub async fn with(objects: impl FnOnce(ProjectStore) -> Arc<dyn ObjectProxy>) -> Self {
        let (host, dir) = (Host::new().await, tempfile::tempdir().unwrap());
        let here = StoreHost { cache: dir.path().join("cache"), postgres: None };
        let store = ProjectStore::open(Place::Disk(dir.path().join("store")), &here).await.unwrap();
        let (tokens, secrets) = (Arc::<Memory>::default(), Arc::<Memory>::default());
        let project = Project {
            name: "demo".into(),
            branch: "main".into(),
            engine: Arc::new(host.rig.engine.clone()),
            sources: Arc::new(NoCode),
            vault: Vault::new(secrets, Kek::new(&KEY), &demo()),
            store: demo(),
            retention: Arc::new(crate::shelf::Rules::default()),
            hosted: true,
            extension: None,
            objects: Some(objects(store.clone())),
        };
        let server = Server::new(ServerConfig {
            kek: Kek::new(&KEY),
            registry: Registry::new(tokens, &Kek::new(&KEY), Some(OPERATOR)).unwrap(),
            projects: vec![project],
            listed: Vec::new(),
            catalog: None,
            admission: Some(Arc::new(Open)),
            visitors: None,
            assets: None,
            url: None,
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(server.clone().serve(Door::Tcp(listener, None), std::future::pending()));
        Self { host, server, address, store, dir }
    }

    /// The ID and the secret of a token for nodes.
    pub async fn token(&self) -> (String, String) {
        let worker = Access::preset("worker").unwrap();
        let (token, secret) = self.server.registry().create(&demo(), "node", worker).await.unwrap();
        (token.id, secret)
    }

    fn objects(&self, token: &str) -> HttpObjects {
        HttpObjects::new(&self.address, "demo", token, None).unwrap()
    }
}

fn denied<T>(said: Result<T>) -> bool {
    matches!(said, Err(Error::PermissionDenied(_)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_opens_the_store_through_the_server() {
    let cluster = Cluster::new().await;
    let (id, token) = cluster.token().await;
    let far = StoreHost { cache: cluster.dir.path().join("far-cache"), postgres: None };
    let dir = cluster.dir.path().join("far");
    let store = ProjectStore::on_server(&cluster.address, "demo", &token, None, &dir, &far).await.unwrap();
    assert_eq!(store.id, cluster.store.id);

    // Both see one branch, and only one of two writers wins.
    let head = RefKeys::head("main");
    assert!(store.refs().cas(&head, None, Some("a".into())).await.unwrap());
    assert!(!store.refs().cas(&head, None, Some("b".into())).await.unwrap());
    let known = store.refs().get(&head).await.unwrap();
    // Each side names versions in its own way.
    let near = cluster.store.refs().get(&head).await.unwrap();
    assert_eq!(near.body, known.body);
    assert!(cluster.store.refs().cas(&head, near.token.as_ref(), Some("c".into())).await.unwrap());
    assert!(!store.refs().cas(&head, known.token.as_ref(), Some("d".into())).await.unwrap());
    assert_eq!(store.refs().get(&head).await.unwrap().body.unwrap(), "c");

    let (objects, key) = (store.objects(), "refs/runs/r");
    assert!(objects.head(key).await.unwrap().is_none() && objects.get(key).await.unwrap().is_none());
    let first = objects.put_if_absent(key, "first".into()).await.unwrap().unwrap();
    assert!(objects.put_if_absent(key, "again".into()).await.unwrap().is_none());
    let meta = objects.head(key).await.unwrap().unwrap();
    assert_eq!((meta.len, &meta.token), (5, &first));
    let second = objects.put_if_match(key, &first, "second".into()).await.unwrap().unwrap();
    assert!(objects.put_if_match(key, &first, "third".into()).await.unwrap().is_none());
    assert_eq!(objects.get(key).await.unwrap().unwrap(), (Bytes::from("second"), second.clone()));
    assert_eq!(objects.get_ranges(key, &[1..3, 4..6], Some(&second)).await.unwrap(), ["ec", "nd"]);
    assert!(matches!(objects.get_ranges(key, &[1..3, 4..6], Some(&first)).await, Err(Error::PlanStale)));

    // Small, and too large to be kept for a second attempt.
    for (key, count) in [("packs/main/0a.pk", 1), ("packs/main/0b.pk", 33)] {
        let len = (count as u64) << 20;
        let filled = |byte: u8| {
            let part = Bytes::from(vec![byte; 1 << 20]);
            Payload::Stream { len, stream: stream::iter(vec![Ok(part); count]).boxed() }
        };
        objects.put(key, filled(7)).await.unwrap();
        // Whoever sends it again has it there, and nobody gets another content in.
        objects.put(key, filled(7)).await.unwrap();
        let error = objects.put(key, filled(8)).await.unwrap_err();
        assert!(error.to_string().contains("another object"), "{error}");
        assert!(objects.put_payload_if_absent(key, filled(8)).await.unwrap().is_none());
        assert!(objects.put(key, Payload::Bytes("other".into())).await.is_err());
        let (stored, _) = cluster.store.objects().get(key).await.unwrap().unwrap();
        assert!(stored.len() as u64 == len && stored.iter().all(|byte| *byte == 7), "{key}");
    }
    let listed = objects.list("packs/", None, 10).await.unwrap();
    let found: Vec<_> = listed.iter().map(|entry| (entry.key.as_str(), entry.len)).collect();
    assert_eq!(found, [("packs/main/0a.pk", 1 << 20), ("packs/main/0b.pk", 33 << 20)]);
    assert_eq!(objects.list("packs/", Some("packs/main/0a.pk"), 10).await.unwrap().len(), 1);
    assert_eq!(objects.delete_batch(&[key.into(), "refs/runs/none".into()]).await.unwrap(), 2);
    assert!(cluster.store.objects().head(key).await.unwrap().is_none());

    // It keeps what it builds to itself.
    store.put_build("target", "key", "binary".into()).await.unwrap();
    assert!(!cluster.store.has_build("target", "key").await.unwrap());
    cluster.store.put_build("target", "key", "binary".into()).await.unwrap();
    assert_eq!(store.get_build("target", "key").await.unwrap().unwrap(), "binary");
    assert!(objects.server_time_ms().await.unwrap() > 0);

    cluster.server.registry().revoke(&demo(), &id).await.unwrap();
    assert!(denied(objects.get("refs/heads/main").await) && denied(objects.list("", None, 1).await));
    assert!(denied(objects.put_if_absent(key, "late".into()).await));
    assert!(denied(objects.delete_batch(&["refs/heads/main".into()]).await));
    assert!(cluster.store.refs().get(&head).await.unwrap().body.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_never_reaches_what_the_server_keeps_for_itself() {
    let cluster = Cluster::new().await;
    let secret = RefKeys::control("secrets");
    for key in [secret.as_str(), "refs/heads/main"] {
        cluster.store.objects().put_if_absent(key, "data".into()).await.unwrap().unwrap();
    }
    let (_, token) = cluster.token().await;
    for token in [token.as_str(), OPERATOR] {
        let objects = cluster.objects(token);
        assert!(denied(objects.get(&secret).await) && denied(objects.head(&secret).await));
        assert!(denied(objects.put(&secret, Payload::Bytes("x".into())).await));
        assert!(denied(objects.put_if_absent(&RefKeys::control("new"), "x".into()).await));
        assert!(denied(objects.delete_batch(std::slice::from_ref(&secret)).await));
        for prefix in ["refs/control/", "refs/control", "refs/control/sec"] {
            assert!(denied(objects.list(prefix, None, 10).await), "{prefix}");
        }
        // It may read which store this is, but not change that.
        assert!(objects.get("store.toml").await.unwrap().is_some());
        assert!(denied(objects.put("store.toml", Payload::Bytes("x".into())).await));
        for prefix in ["", "refs/", "refs/c"] {
            let listed = objects.list(prefix, None, 1000).await.unwrap();
            assert!(listed.iter().all(|entry| !entry.key.starts_with("refs/control")), "{prefix}");
            assert_eq!(listed.iter().any(|entry| entry.key == "refs/heads/main"), prefix != "refs/c");
        }
    }
    let http = reqwest::Client::new();
    let ask = async |method: reqwest::Method, path: &str| {
        let url = format!("{}/v1/demo/objects{path}", cluster.address);
        http.request(method, url).bearer_auth(&token).send().await.unwrap()
    };
    use reqwest::Method;
    for path in
        ["/refs/heads/%2e%2e%2fcontrol/secrets", "/refs%2Fcontrol%2Fsecrets", "/refs//control/secrets"]
    {
        assert_eq!(ask(Method::GET, path).await.status().as_u16(), 403, "{path}");
    }
    assert_eq!(ask(Method::GET, "?prefix=refs%2F..%2Frefs").await.status().as_u16(), 403);
    assert_eq!(ask(Method::POST, "?prefix=refs%2F").await.status().as_u16(), 400);
    let head = ask(Method::HEAD, "/refs/heads/main").await;
    assert_eq!((head.status().as_u16(), &head.headers()["content-length"]), (200, &"4".parse().unwrap()));
    assert!(head.headers().contains_key("etag"));
    assert_eq!(ask(Method::HEAD, "/refs/heads/none").await.status().as_u16(), 404);
    // Without that permission there is no more than before.
    let registry = cluster.server.registry();
    let (_, viewer) = registry.create(&demo(), "viewer", Access::preset("viewer").unwrap()).await.unwrap();
    assert!(denied(cluster.objects(&viewer).get("refs/heads/main").await));
    assert!(denied(cluster.objects(&viewer).list("", None, 1).await));
    assert!(denied(cluster.objects("unknown").get("refs/heads/main").await));
    assert!(cluster.host.reached().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_cannot_change_what_others_rely_on() {
    let cluster = Cluster::new().await;
    let (_, token) = cluster.token().await;
    let build = "builds/rust/x86_64-unknown-linux-gnu/0a";
    let head = RefKeys::head("main");
    assert!(cluster.store.refs().cas(&head, None, Some("a".into())).await.unwrap());
    let immutable = ["packs/main/0a.pk", "commits/0a.cbor", "manifests/0a.mpk", "blobs/main/0a.blob"];
    let immutable = [&immutable[..], &["git/packs/0a.pack", "inbox/0a/p-1.cbor"]].concat();
    let kept = ["refs/tags/v1", "refs/pins/p", "refs/shares/s"];
    for key in immutable.iter().chain(&kept).chain(&[build]) {
        cluster.store.objects().put_if_absent(key, "data".into()).await.unwrap().unwrap();
    }
    // The server closes the connection of a large upload that it refused, so none is used again.
    let http = reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap();
    let ask = async |method: &str, key: &str, condition: Option<(&str, &str)>, body: Vec<u8>| {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let asked = http.request(method, format!("{}/v1/demo/objects/{key}", cluster.address));
        let asked = asked.bearer_auth(&token).body(body);
        let asked = match condition {
            Some((name, value)) => asked.header(name, value),
            None => asked,
        };
        asked.send().await.unwrap()
    };
    let etag = async |key: &str| {
        let said = ask("HEAD", key, None, Vec::new()).await;
        said.headers()["etag"].to_str().unwrap().to_owned()
    };
    let put = async |key: &str, condition: Option<(&str, &str)>, body: &[u8]| {
        ask("PUT", key, condition, body.to_vec()).await.status().as_u16()
    };
    const NEW: Option<(&str, &str)> = Some(("if-none-match", "*"));

    // Executables that other peers run, and the refs that a user sets.
    for key in [&kept[..], &[build]].concat() {
        let known = etag(key).await;
        for condition in [None, NEW, Some(("if-match", known.as_str()))] {
            assert_eq!(put(key, condition, b"poison").await, 403, "{key} {condition:?}");
        }
    }
    for key in
        ["builds/rust/x86_64-unknown-linux-gnu/0b", "refs/tags/new", "refs/pins/new", "refs/shares/new"]
    {
        assert_eq!((put(key, None, b"x").await, put(key, NEW, b"x").await), (403, 403), "{key}");
    }
    // What is written once stays.
    for key in &immutable {
        let known = etag(key).await;
        assert_eq!(put(key, None, b"poison").await, 412, "{key}");
        assert_eq!(put(key, NEW, b"poison").await, 412, "{key}");
        assert_eq!(put(key, Some(("if-match", &known)), b"poison").await, 403, "{key}");
    }
    let new = [("packs/main/0b.pk", None), ("commits/0b.cbor", NEW)];
    for (key, condition) in new {
        assert_eq!(put(key, condition, b"new").await, 204, "{key}");
    }

    // Refs change under a condition only, and are small.
    assert_eq!(put(&head, None, b"x").await, 403);
    assert_eq!(put("refs/runs/r", None, b"x").await, 403);
    assert_eq!(put("refs/runs/r", NEW, &vec![0; (1 << 20) + 1]).await, 400);
    // Also without a length.
    let mut socket =
        tokio::net::TcpStream::connect(cluster.address.trim_start_matches("http://")).await.unwrap();
    let lines = "PUT /v1/demo/objects/refs/runs/r HTTP/1.1\r\nhost: localhost\r\nconnection: close";
    let lines = format!(
        "{lines}\r\nauthorization: Bearer {token}\r\nif-none-match: *\r\ntransfer-encoding: chunked\r\n\r\n"
    );
    socket.write_all(lines.as_bytes()).await.unwrap();
    socket.write_all(&[b"100001\r\n", &[0; (1 << 20) + 1][..], b"\r\n0\r\n\r\n"].concat()).await.unwrap();
    let mut answer = Vec::new();
    soon(socket.read_to_end(&mut answer)).await.unwrap();
    assert!(answer.starts_with(b"HTTP/1.1 400"), "{}", String::from_utf8_lossy(&answer));
    assert_eq!(ask("HEAD", "refs/runs/r", None, Vec::new()).await.status().as_u16(), 404);
    assert_eq!(put("refs/runs/r", NEW, &vec![0; 1 << 20]).await, 204);

    // A branch moves, but it never goes away.
    let far = StoreHost { cache: cluster.dir.path().join("far-cache"), postgres: None };
    let dir = cluster.dir.path().join("far");
    let store = ProjectStore::on_server(&cluster.address, "demo", &token, None, &dir, &far).await.unwrap();
    let known = store.refs().get(&head).await.unwrap();
    assert!(denied(store.refs().cas(&head, known.token.as_ref(), None).await));
    assert!(store.refs().cas(&head, known.token.as_ref(), Some("b".into())).await.unwrap());
    let known = etag(&head).await;
    assert_eq!(put(&head, Some(("if-match", &known)), b"no envelope").await, 403);

    let lasting: Vec<_> = immutable.iter().filter(|key| !key.starts_with("inbox/")).copied().collect();
    let refs = [head.as_str(), "refs/git/r", "refs/failed/r", "refs/control/secrets", "store.toml"];
    for key in [&lasting[..], &kept, &[build], &refs].concat() {
        assert_eq!(ask("DELETE", key, None, Vec::new()).await.status().as_u16(), 403, "{key}");
    }
    for key in ["inbox/0a/p-1.cbor", "refs/runs/r", "refs/peers/node-1"] {
        assert_eq!(ask("DELETE", key, None, Vec::new()).await.status().as_u16(), 204, "{key}");
    }
    for key in [&lasting[..], &kept, &[build]].concat() {
        let (stored, _) = cluster.store.objects().get(key).await.unwrap().unwrap();
        assert_eq!(stored, "data", "{key}");
    }
    assert_eq!(cluster.store.refs().get(&head).await.unwrap().body.unwrap(), "b");
}
