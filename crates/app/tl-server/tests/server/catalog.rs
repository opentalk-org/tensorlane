//! Projects that a server finds and makes while it runs, and who may do that.
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use tl_api::{Access, Permission, Source, Visitors};
use tl_core::{Map, Result, Set, invalid};
use tl_engine::LocalEngine;
use tl_run::{Preview, StoreId};
use tl_server::{Frozen, Kek, Project, ProjectCatalog, Registry, Server, ServerConfig, Sources, Vault};

use crate::host::{Host, KEY, Memory, OPERATOR, listen, may};
use crate::shelf::Rules;

const CREATE: &str = "/v1/projects/create";

struct NoCode;

#[async_trait]
impl Sources for NoCode {
    async fn freeze(&self, _: &str, _: &Source, _: &Map<String, Preview>) -> Result<Frozen> {
        Err(invalid("there is no code"))
    }
}

/// A storage whose projects have their names as stores. It counts what the server asks for.
struct Storage {
    engine: LocalEngine,
    names: Mutex<Set<String>>,
    asked: AtomicUsize,
    opened: AtomicUsize,
    /// Looks for all names.
    scans: AtomicUsize,
}

impl Storage {
    async fn open(&self, name: &str) -> Result<Project> {
        // Others come meanwhile.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        self.opened.fetch_add(1, SeqCst);
        let store = StoreId(name.into());
        Ok(Project {
            name: name.into(),
            branch: "main".into(),
            engine: Arc::new(self.engine.clone()),
            sources: Arc::new(NoCode),
            vault: Vault::new(Arc::new(Memory::default()), Kek::new(&KEY), &store),
            store,
            retention: Arc::new(Rules::default()),
            hosted: true,
            extension: None,
            objects: None,
        })
    }
}

#[async_trait]
impl ProjectCatalog for Storage {
    async fn create(&self, name: &str, bucket: Option<&str>) -> Result<(Project, Option<String>)> {
        self.asked.fetch_add(1, SeqCst);
        if !self.names.lock().unwrap().insert(name.into()) {
            return Err(invalid("there already is one"));
        }
        Ok((self.open(name).await?, bucket.map(str::to_owned)))
    }

    async fn names(&self) -> Result<Set<String>> {
        self.scans.fetch_add(1, SeqCst);
        self.asked.fetch_add(1, SeqCst);
        Ok(self.names.lock().unwrap().clone())
    }

    async fn find(&self, name: &str, store: Option<&StoreId>) -> Result<Option<Project>> {
        self.asked.fetch_add(1, SeqCst);
        let known = self.names.lock().unwrap().contains(name);
        if !known || store.is_some_and(|store| store.0 != name) {
            return Ok(None);
        }
        if name == "broken" {
            return Err(invalid("it is in two places"));
        }
        self.open(name).await.map(Some)
    }
}

/// A server over a storage, without any project that it knows from the start.
struct Found {
    host: Host,
    server: Arc<Server>,
    storage: Arc<Storage>,
    _stop: tokio::sync::oneshot::Sender<()>,
}

async fn server(names: &[&str], visitors: Option<Visitors>) -> Found {
    let mut host = Host::new().await;
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    let storage = Arc::new(Storage {
        engine: host.rig.engine.clone(),
        names: Mutex::new(names),
        asked: AtomicUsize::default(),
        opened: AtomicUsize::default(),
        scans: AtomicUsize::default(),
    });
    let server = Server::new(ServerConfig {
        kek: Kek::new(&KEY),
        registry: Registry::new(Arc::new(Memory::default()), &Kek::new(&KEY), Some(OPERATOR)).unwrap(),
        projects: Vec::new(),
        listed: Vec::new(),
        catalog: Some(storage.clone()),
        admission: None,
        visitors,
        assets: None,
        url: None,
    })
    .unwrap();
    // Requests of the helpers go to this one.
    let (address, _, stop) = listen(&server, false).await;
    host.address = address;
    Found { host, server, storage, _stop: stop }
}

impl Found {
    async fn token(&self, store: &str, access: Access) -> String {
        self.server.registry().create(&StoreId(store.into()), "t", access).await.unwrap().1
    }

    async fn listed(&self, token: &str) -> Value {
        let (status, answer) = self.host.post(Some(token), "/v1/projects", "{}").await;
        assert_eq!(status, 200, "{answer}");
        serde_json::from_str(answer.lines().next().unwrap()).unwrap()
    }
}

fn names(listed: &Value) -> Vec<&str> {
    listed["projects"].as_array().unwrap().iter().map(|one| one["name"].as_str().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_credential_for_the_whole_server_makes_projects() {
    let found = server(&["audio"], None).await;
    let body = r#"{"name":"new"}"#;
    let everything = found.token("audio", Access::everything()).await;
    for token in [None, Some(""), Some("tl_00")] {
        assert_eq!(found.host.post(token, CREATE, body).await.0, 401, "{token:?}");
    }
    let (status, answer) = found.host.post(Some(&everything), CREATE, body).await;
    assert!(status == 403 && answer.contains("for one project"), "{status} {answer}");
    assert_eq!(found.storage.asked.load(SeqCst), 0, "nobody of them reaches the storage");
    assert!(found.listed(&everything).await.get("create").is_none());
    assert_eq!(found.listed(OPERATOR).await["create"], true);

    let made = found.host.all(OPERATOR).create_project("new", Some("alpha")).await.unwrap();
    assert_eq!((&*made.name, &*made.store, made.bucket.as_deref()), ("new", "new", Some("alpha")));
    assert_eq!(found.host.post(Some(OPERATOR), "/v1/new/Permissions", "").await.0, 200);
    let (status, answer) = found.host.post(Some(OPERATOR), CREATE, body).await;
    assert!(status == 400 && answer.contains("already"), "{status} {answer}");
    assert_eq!(found.host.post(Some(OPERATOR), CREATE, r#"{"name":"x","more":1}"#).await.0, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn visitors_make_no_projects_and_hear_nothing_about_broken_ones() {
    for preset in ["viewer", "client", "editor", "developer", "admin", "worker"] {
        let visitors = Visitors { open: Some(preset.into()), ..Visitors::default() };
        let found = server(&["audio", "broken"], Some(visitors)).await;
        let (status, answer) = found.host.post(None, CREATE, r#"{"name":"new"}"#).await;
        assert!(status == 403 && answer.contains("a visitor"), "{preset}: {status} {answer}");
        assert_eq!(found.storage.asked.load(SeqCst), 0, "{preset}");
        let (status, answer) = found.host.post(None, "/v1/projects", "{}").await;
        assert!(status == 200 && answer.contains("audio") == (preset != "worker"), "{preset}: {answer}");
        assert!(!answer.contains("broken") && !answer.contains("create"), "{preset}: {answer}");
        let (_, answer) = found.host.post(None, "/v1/broken/Permissions", "").await;
        assert!(!answer.contains("two places"), "{preset}: {answer}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_share_one_look_at_the_storage() {
    let found = server(&["audio"], None).await;
    let post = |path: &'static str, body: &'static str| found.host.post(Some(OPERATOR), path, body);
    assert_eq!(post("/v1/projects/none", "{}").await.0, 404);
    assert_eq!(post("/v1/projects/search", r#"{"query":" "}"#).await.0, 200);
    assert_eq!(found.storage.asked.load(SeqCst), 0, "neither needs the storage");
    let search = || post("/v1/projects/search", r#"{"query":"a"}"#);
    for (status, _) in futures_util::future::join_all((0..6).map(|_| search())).await {
        assert_eq!(status, 200);
    }
    assert_eq!(found.storage.scans.load(SeqCst), 1);
    assert_eq!(post(CREATE, r#"{"name":"new"}"#).await.0, 200);
    found.storage.names.lock().unwrap().insert("other".into());
    assert_eq!(names(&found.listed(OPERATOR).await), ["audio", "new", "other"]);
    assert_eq!(found.storage.scans.load(SeqCst), 2, "a new project ends what was known");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_whose_projects_are_fixed_makes_none() {
    let host = Host::new().await;
    let (status, answer) = host.post(Some(OPERATOR), CREATE, r#"{"name":"new"}"#).await;
    assert!(status == 404 && answer.contains("names all its projects"), "{status} {answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn projects_of_the_storage_open_once_and_only_for_those_who_have_them() {
    let found = server(&["audio", "video"], None).await;
    let audio = found.token("audio", may(&[Permission::Read])).await;
    let ask = |token: Option<&str>, project: &str| {
        let (token, path) = (token.map(str::to_owned), format!("/v1/{project}/Permissions"));
        let host = &found.host;
        async move { host.post(token.as_deref(), &path, "").await.0 }
    };
    for stranger in [None, Some("tl_00")] {
        assert_eq!(ask(stranger, "audio").await, 401);
    }
    assert_eq!(found.storage.asked.load(SeqCst), 0, "a stranger reaches no storage");
    assert_eq!((ask(Some(&audio), "video").await, ask(Some(&audio), "none").await), (401, 401));
    assert_eq!(found.storage.opened.load(SeqCst), 0);

    let many = futures_util::future::join_all((0..8).map(|_| ask(Some(&audio), "audio"))).await;
    assert_eq!(many, [200; 8]);
    assert_eq!(found.storage.opened.load(SeqCst), 1);
    assert_eq!(names(&found.listed(&audio).await), ["audio"]);
    assert_eq!(found.storage.opened.load(SeqCst), 1, "nobody asked for the other one");
    assert_eq!(names(&found.listed(OPERATOR).await), ["audio", "video"]);
    // Another server made this one.
    found.storage.names.lock().unwrap().insert("later".into());
    assert_eq!(ask(Some(OPERATOR), "later").await, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_project_that_does_not_open_says_why_to_the_operator_only() {
    let found = server(&["audio", "broken"], None).await;
    let listed = found.listed(OPERATOR).await;
    let broken = &listed["projects"][1];
    assert_eq!((names(&listed), &broken["state"]), (vec!["audio", "broken"], &json!("failed")));
    assert!(broken["overview"]["error"].as_str().unwrap().contains("two places"), "{broken}");
    let (status, answer) = found.host.post(Some(OPERATOR), "/v1/broken/Permissions", "").await;
    assert!(status == 400 && answer.contains("two places"), "{status} {answer}");
    let own = found.token("broken", may(&[Permission::Read])).await;
    assert_eq!(names(&found.listed(&own).await), [""; 0]);
    let (_, answer) = found.host.post(Some(&own), "/v1/broken/Permissions", "").await;
    assert!(!answer.contains("two places"), "{answer}");
}
