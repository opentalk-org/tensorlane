//! A window over projects that other processes of the same user serve.
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;
use tl_api::{Access, Operation, Reply, Visitors};
use tl_core::{Error, Result, Set};
use tl_run::{Caller, StoreId};
use tl_server::{
    Dependency, Door, Kek, Listed, Neighbour, Owner, Presence, Project, Registry, Server, ServerConfig,
};
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::Notify;

use crate::host::{Host, KEY, OPERATOR, demo};
use crate::rig::soon;

/// A project whose process is `socket`.
#[derive(Default)]
struct Beside {
    socket: PathBuf,
    /// Its store, if that is not the usual one.
    store: Option<StoreId>,
    /// It has no store.
    empty: bool,
    looks: AtomicU32,
    /// How often somebody read its dependencies.
    read: AtomicU32,
    /// What those who were sent on may do.
    sent: Mutex<Vec<Access>>,
    /// What the owner gets as their token.
    token: &'static str,
    rejected: Mutex<Vec<String>>,
    /// A removal has begun, and may end.
    removes: Notify,
    removed: Notify,
}

#[async_trait]
impl Neighbour for Beside {
    fn store(&self) -> Result<Presence> {
        Ok(if self.empty { Presence::Empty } else { Presence::Here(self.store.clone().unwrap_or_else(demo)) })
    }

    async fn dependencies(&self, _: &Set<String>) -> Result<Vec<Dependency>> {
        self.read.fetch_add(1, SeqCst);
        Ok(Vec::new())
    }

    async fn look(&self) -> Result<Project> {
        self.looks.fetch_add(1, SeqCst);
        Err(Error::NotFound("its store is broken".into()))
    }

    async fn owner(&self, _: &str, access: &Access) -> Result<Owner> {
        self.sent.lock().unwrap().push(access.clone());
        Ok(Owner { socket: self.socket.clone(), token: self.token.into(), project: "demo".into() })
    }

    fn rejected(&self, token: &str) {
        self.rejected.lock().unwrap().push(token.into());
    }

    async fn answer(&self, _: &Caller, _: Operation) -> Result<Option<Vec<Reply>>> {
        self.removes.notify_one();
        self.removed.notified().await;
        Ok(Some(vec![Reply::Removal(None)]))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_reach_the_process_that_owns_the_project() {
    let host = Host::new().await;
    let socket = host.rig.dir.path().join("owner.sock");
    let door = Door::Unix(UnixListener::bind(&socket).unwrap());
    tokio::spawn(host.server.clone().serve(door, std::future::pending()));
    let beside = Arc::new(Beside { socket: socket.clone(), token: OPERATOR, ..Beside::default() });
    let listed = Listed { name: "my demo".into(), branch: "main".into(), host: beside.clone() };
    let empty = Arc::new(Beside { empty: true, ..Beside::default() });
    let fresh = Listed { name: "fresh".into(), branch: "main".into(), host: empty };
    let stranger = Arc::new(Beside {
        socket,
        token: "revoked",
        store: Some(StoreId("expired".into())),
        ..Beside::default()
    });
    let expired = Listed { name: "expired".into(), branch: "main".into(), host: stranger.clone() };
    let window = Server::new(ServerConfig {
        kek: Kek::new(&KEY),
        registry: Registry::new(Arc::<crate::host::Memory>::default(), &Kek::new(&KEY), None).unwrap(),
        projects: Vec::new(),
        listed: vec![listed, fresh, expired],
        catalog: None,
        admission: None,
        visitors: Some(Visitors { open: Some("admin".into()), ..Visitors::default() }),
        assets: None,
        url: None,
    })
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(window.clone().serve(Door::Tcp(listener, None), std::future::pending()));
    assert_eq!(beside.looks.load(SeqCst), 0, "nothing is open before somebody asks");

    let http = reqwest::Client::new();
    let post = |path: &str| http.post(format!("{address}/v1/{path}")).send();
    let answer = post("my%20demo/Permissions").await.unwrap();
    assert_eq!(answer.status().as_u16(), 200);
    let said = answer.text().await.unwrap();
    assert!(said.contains("Permissions") && said.ends_with("\"Done\"\n"), "{said}");
    let sent = beside.sent.lock().unwrap().clone();
    assert_eq!(sent, [Access::preset("admin").unwrap()], "the owner decides what a visitor may do");
    assert_eq!(post("demo/Permissions").await.unwrap().status().as_u16(), 401, "it has another name here");
    assert_eq!(post("my%20demo/Nothing").await.unwrap().status().as_u16(), 404);
    assert_eq!(beside.looks.load(SeqCst), 0);

    // Somebody who asks what a removal would delete learns that there is nothing.
    let remove = |body: &str| http.post(format!("{address}/v1/fresh/Remove")).body(body.to_owned()).send();
    let answer = remove("{}").await.unwrap();
    assert_eq!(answer.status().as_u16(), 200);
    assert!(answer.text().await.unwrap().starts_with("{\"Removal\":null}"));
    let confirmed = r#"{"confirm":"fresh","token":"0","force":false}"#;
    assert_eq!(remove(confirmed).await.unwrap().status().as_u16(), 404);

    // One project that does not open hides none of the others.
    let all = post("projects").await.unwrap().text().await.unwrap();
    let first: Value = serde_json::from_str(all.lines().next().unwrap()).unwrap();
    let state = |name: &str| {
        let all = first["projects"].as_array().unwrap();
        all.iter().find(|project| project["name"] == name).unwrap()["state"].clone()
    };
    assert_eq!((state("my demo"), state("fresh")), ("failed".into(), "empty".into()), "{first}");
    assert!(beside.looks.load(SeqCst) > 0);

    // A token that the owner does not know is not used again. One that may not do something is still good.
    assert_eq!(post("expired/Permissions").await.unwrap().status().as_u16(), 401);
    assert_eq!(*stranger.rejected.lock().unwrap(), ["revoked"]);
    assert!(beside.rejected.lock().unwrap().is_empty());

    // During a removal nobody wakes the owner or opens the store. Later there may be a new one.
    let (looks, sent) = (beside.looks.load(SeqCst), beside.sent.lock().unwrap().len());
    let remove = http.post(format!("{address}/v1/my%20demo/Remove"));
    let removal = tokio::spawn(remove.body(r#"{"confirm":"my demo","token":"0","force":false}"#).send());
    soon(beside.removes.notified()).await;
    for route in ["my%20demo/Branches", "my%20demo/Remove"] {
        let refused = http.post(format!("{address}/v1/{route}")).body("{}").send().await.unwrap();
        assert_eq!(refused.status().as_u16(), 400, "{route}");
        assert!(refused.text().await.unwrap().contains("is being removed"), "{route}");
    }
    assert_eq!(post("projects").await.unwrap().status().as_u16(), 200);
    assert_eq!((beside.looks.load(SeqCst), beside.sent.lock().unwrap().len()), (looks, sent));
    beside.removed.notify_one();
    assert_eq!(soon(removal).await.unwrap().unwrap().status().as_u16(), 200);
    assert_eq!(post("my%20demo/Permissions").await.unwrap().status().as_u16(), 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_enters_no_branch_learns_no_dependency() {
    let registry = Registry::new(Arc::<crate::host::Memory>::default(), &Kek::new(&KEY), None).unwrap();
    let access = |branch: &str| Access {
        branches: Some([branch.to_owned()].into()),
        ..crate::host::may(&[tl_api::Permission::Read])
    };
    let inside = registry.create(&demo(), "in", access("main")).await.unwrap().1;
    let outside = registry.create(&demo(), "out", access("exp/*")).await.unwrap().1;
    let beside = Arc::new(Beside::default());
    let window = Server::new(ServerConfig {
        kek: Kek::new(&KEY),
        registry,
        projects: Vec::new(),
        listed: vec![Listed { name: "p".into(), branch: "main".into(), host: beside.clone() }],
        catalog: None,
        admission: None,
        visitors: None,
        assets: None,
        url: None,
    })
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/projects/dependencies", listener.local_addr().unwrap());
    tokio::spawn(window.serve(Door::Tcp(listener, None), std::future::pending()));
    for (token, read) in [(&outside, 0), (&inside, 1)] {
        let answer = reqwest::Client::new().post(&url).bearer_auth(token).body("{}").send().await.unwrap();
        assert_eq!(answer.status().as_u16(), 200);
        assert_eq!(beside.read.load(SeqCst), read);
    }
}
