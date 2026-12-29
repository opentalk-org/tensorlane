//! A window over projects that other processes of the same user serve.
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;
use tl_api::{Access, Visitors};
use tl_core::{Error, Result};
use tl_server::{Door, Kek, Listed, Neighbour, Owner, Project, Registry, Server, ServerConfig};
use tokio::net::{TcpListener, UnixListener};

use crate::host::{Host, KEY, OPERATOR, demo};

/// A project whose process is `socket`.
#[derive(Default)]
struct Beside {
    socket: PathBuf,
    looks: AtomicU32,
    /// What those who were sent on may do.
    sent: Mutex<Vec<Access>>,
}

#[async_trait]
impl Neighbour for Beside {
    async fn look(&self) -> Result<Project> {
        self.looks.fetch_add(1, SeqCst);
        Err(Error::NotFound("its store is broken".into()))
    }

    async fn owner(&self, access: &Access) -> Result<Owner> {
        self.sent.lock().unwrap().push(access.clone());
        Ok(Owner { socket: self.socket.clone(), token: OPERATOR.into(), project: "demo".into() })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_reach_the_process_that_owns_the_project() {
    let host = Host::new().await;
    let socket = host.rig.dir.path().join("owner.sock");
    let door = Door::Unix(UnixListener::bind(&socket).unwrap());
    tokio::spawn(host.server.clone().serve(door, std::future::pending()));
    let beside = Arc::new(Beside { socket, ..Beside::default() });
    let listed =
        Listed { name: "my demo".into(), branch: "main".into(), store: demo(), host: beside.clone() };
    let window = Server::new(ServerConfig {
        kek: Kek::new(&KEY),
        registry: Registry::new(Arc::<crate::host::Memory>::default(), &Kek::new(&KEY), None).unwrap(),
        projects: Vec::new(),
        listed: vec![listed],
        admission: None,
        visitors: Some(Visitors { open: Some("viewer".into()), ..Visitors::default() }),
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
    assert_eq!(sent, [Access::preset("viewer").unwrap()], "the owner decides what a visitor may do");
    assert_eq!(post("demo/Permissions").await.unwrap().status().as_u16(), 401, "it has another name here");
    assert_eq!(post("my%20demo/Nothing").await.unwrap().status().as_u16(), 404);
    assert_eq!(beside.looks.load(SeqCst), 0);

    // One project that does not open hides none of the others.
    let all = post("projects").await.unwrap().text().await.unwrap();
    let first: Value = serde_json::from_str(all.lines().next().unwrap()).unwrap();
    assert_eq!(first["projects"][0]["name"], "my demo");
    assert!(beside.looks.load(SeqCst) > 0);
}
