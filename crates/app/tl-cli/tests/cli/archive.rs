//! The source of a run on a server, for an editor whose folder is no checkout of it.
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use tl_api::{Health, Operation, Reply, Resources, Revision, Source};
use tl_core::{Error, Map, Result};
use tl_run::{Caller, Preview};
use tl_server::{Door, Extension, Frozen, Kek, Project, Registry, Server, ServerConfig, Sources, Vault};

use crate::{
    host::{Host, KEY, Memory, OPERATOR, demo},
    shelf::Rules,
    tl::Desk,
};

struct NoCode;

#[async_trait]
impl Sources for NoCode {
    async fn freeze(&self, _: &str, _: &Source, _: &Map<String, Preview>) -> Result<Frozen> {
        Err(Error::NotFound("nothing here is compiled".into()))
    }
}

fn idle() -> Resources {
    let health = Health { store: demo(), owner_term: 0, active_queries: 0, active_runs: 0 };
    Resources {
        recovery: None,
        nodes: Map::new(),
        health,
        execution_slots: 1,
        available_slots: 1,
        query_slots: 1,
        available_queries: 1,
    }
}

/// Two files of every version, and the versions that it was asked for.
#[derive(Default)]
struct Archive(Mutex<Vec<String>>);

#[async_trait]
impl Extension for Archive {
    async fn answer(&self, _: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>> {
        let (commit, requests) = match operation {
            Operation::Editor { at: Revision::Commit(commit), requests, .. } => (commit, requests),
            Operation::Doctor { .. } => return Ok(Some(vec![Reply::Resources(Box::new(idle()))])),
            _ => return Ok(None),
        };
        self.0.lock().unwrap().push(commit);
        let answer = |request: tl_api::EditorRequest| match (request.method.as_str(), request.path.as_str()) {
            ("tensorlane/files", _) => json!({"result": ["a.tlane", "ops.py", "tl.toml"]}),
            ("tensorlane/source", "ops.py") => json!({"result": "def double(x)"}),
            (_, path) => json!({"error": format!("no file {path}")}),
        };
        let answers = requests.into_iter().map(|request| serde_json::from_value(answer(request)).unwrap());
        Ok(Some(vec![Reply::Editor(answers.collect())]))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_reads_the_source_of_a_run_from_its_server_and_doctor_says_what_it_cannot_see() {
    let host = Host::new().await;
    let archive = Arc::new(Archive::default());
    let kek = || Kek::new(&KEY);
    let server = Server::new(ServerConfig {
        kek: kek(),
        registry: Registry::new(Arc::new(Memory::default()), &kek(), Some(OPERATOR)).unwrap(),
        projects: vec![Project {
            name: "demo".into(),
            branch: "main".into(),
            engine: Arc::new(host.rig.engine.clone()),
            sources: Arc::new(NoCode),
            vault: Vault::new(Arc::new(Memory::default()), kek(), &demo()),
            store: demo(),
            retention: Arc::new(Rules::default()),
            hosted: false,
            extension: Some(archive.clone()),
            objects: None,
        }],
        listed: Vec::new(),
        catalog: None,
        admission: None,
        visitors: None,
        assets: None,
        url: None,
    })
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(server.serve(Door::Tcp(listener, None), std::future::pending()));

    let made = host.address.clone();
    let (commit, answers) = tokio::task::spawn_blocking(move || {
        let desk = Desk::empty();
        desk.feed(&format!("auth --name made login {made}"), OPERATOR).ok();
        desk.feed(&format!("auth --name up login {address}"), OPERATOR).ok();
        let ran = desk.tl("--store made:demo --json run a.tlane:numbers").json();
        let run = &ran["run_id"];
        let requests = [
            json!({"id": 0, "method": "source", "run": run}),
            json!({"id": 1, "method": "source", "run": run, "file": "ops.py"}),
            json!({"id": 2, "method": "source", "run": run, "failure": true}),
            json!({"id": 3, "method": "source", "run": run, "file": "gone.py"}),
        ];
        let requests: String = requests.iter().map(|request| format!("{request}\n")).collect();
        let out = desk.feed("--store up:demo __editor", &requests).ok();
        let answers: Vec<Value> = out.lines().map(|line| serde_json::from_str(line).unwrap()).collect();

        // Nobody here can say whether the secrets of a server open.
        let health = desk.tl("--store up:demo --json doctor").json();
        let checks = health["checks"].as_array().unwrap();
        let secrets = checks.iter().find(|check| check["name"] == "secrets").unwrap();
        assert_eq!(secrets["status"], "untested", "{health}");
        (ran["commit"].as_str().unwrap().to_owned(), answers)
    })
    .await
    .unwrap();
    assert_eq!(answers[0]["result"], json!({"files": ["a.tlane", "ops.py"], "next": null}), "{answers:?}");
    assert_eq!(answers[1]["result"], "def double(x)");
    assert_eq!((&answers[2]["result"], &answers[2]["error"]), (&Value::Null, &Value::Null), "nothing failed");
    assert!(answers[3]["error"].as_str().unwrap().contains("gone.py"), "{}", answers[3]);
    assert_eq!(*archive.0.lock().unwrap(), [commit.clone(), commit.clone(), commit]);
}
