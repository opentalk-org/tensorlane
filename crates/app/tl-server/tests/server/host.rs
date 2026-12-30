//! A server on a port of its own, with two projects and everything that a host supplies.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::Value;
use tl_api::{Access, Operation, Permission, Source, Visitors};
use tl_core::{Error, Map, Result, invalid};
use tl_engine::{ActorOutcome, ActorTurn, Feed, LocalEngine, SecretGrants, UnitExecutor, UnitRequest};
use tl_refs::ObjectRefs;
use tl_run::{GitRevision, GitRun, Preview, StoreId};
use tl_server::{
    Admission, Assets, ControlStore, Dependency, Door, Extension, Frozen, Held, Kek, Method, Preset, Project,
    Registry, Server, ServerConfig, Sources, Stored, Tls, Vault,
};
use tl_types::PackReceipt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::rig::{OPS, Rig, compile_with, engine_config, objects, stores};
use crate::shelf::{Rules, Shelf};
use crate::spy::Spy;
use crate::worker::{Calls, Worker};

pub const OPERATOR: &str = "the-operator-chose-this-long-secret";
pub const KEY: [u8; 32] = [7; 32];
const SHA: &str = "c0de00000000000000000000000000000000c0de";
const SOURCE: &str = "from \"ops.py\" import Counter
external numbers: { x: int }
let a = double(numbers.x)
let b = slow(a.value)
actor counter = Counter()
";
const COUNTER: &str = "def signed(x: int, token: str) -> int: return x
class Signer:
    def __init__(self, token: str): self.token = token
    def add(self, by: int) -> int: return by
class Counter:
    def add(self, by: int) -> int: return by
    def up(self, by: int) -> Iterator[int]: yield by
";

/// Control documents in memory. It sees what a real store would.
#[derive(Default)]
pub struct Memory(pub Mutex<BTreeMap<String, (u64, Bytes)>>);

#[async_trait]
impl ControlStore for Memory {
    async fn read(&self, name: &str, known: Option<&str>) -> Result<Option<Stored>> {
        let found = self.0.lock().unwrap().get(name).cloned();
        let found = found.map_or_else(Stored::default, |(version, body)| Stored {
            body: Some(body),
            version: Some(version.to_string()),
        });
        Ok((known.is_none() || found.version.as_deref() != known).then_some(found))
    }

    async fn swap(&self, name: &str, version: Option<&str>, body: Bytes) -> Result<bool> {
        let mut all = self.0.lock().unwrap();
        let known = all.get(name).map(|(version, _)| *version);
        if known.map(|version| version.to_string()).as_deref() != version {
            return Ok(false);
        }
        all.insert(name.into(), (known.unwrap_or_default() + 1, body));
        Ok(true)
    }
}

/// The same code for every request, and the branches that were asked for. Only in a tree that somebody sends does
/// `quick` run something else, and only that of a version has an app with the name of the version.
struct Code(Arc<Mutex<Frozen>>, Arc<Mutex<Vec<String>>>);

#[async_trait]
impl Sources for Code {
    async fn freeze(&self, branch: &str, source: &Source, _: &Map<String, Preview>) -> Result<Frozen> {
        self.1.lock().unwrap().push(branch.into());
        let mut code = self.0.lock().unwrap().clone();
        match source {
            Source::Tree(_) => {
                code.edited = true;
                code.presets.get_mut("quick").unwrap().targets = vec!["a.tlane:b".into()];
                Ok(code)
            }
            Source::Commit(commit) if *commit != GitRevision::parse(SHA)? => {
                Err(Error::NotFound("the project has no such commit".into()))
            }
            Source::Recorded(id) => Ok(Frozen { apps: vec![crate::project::app(id)], ..code }),
            _ => Ok(code),
        }
    }
}

struct Kept;

#[async_trait]
impl Held for Kept {
    async fn keep(&self) -> Result<GitRun> {
        Ok(GitRun { git_sha: SHA.into(), ..GitRun::default() })
    }
}

/// The worker of the engine's tests, with an actor that takes and returns JSON like one in Python.
struct Actors {
    worker: Worker,
    /// Values of the secrets that units and calls got.
    granted: Arc<Mutex<Vec<String>>>,
}

impl Actors {
    fn note(&self, secrets: &SecretGrants) {
        self.granted.lock().unwrap().extend(secrets.values().map(|grant| grant.value().to_owned()));
    }
}

#[async_trait]
impl UnitExecutor for Actors {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        self.note(&request.secrets);
        self.worker.execute(request).await
    }

    fn fuses(&self) -> bool {
        self.worker.fuses()
    }

    async fn execute_fused(&self, chain: Vec<UnitRequest>) -> Result<Vec<PackReceipt>> {
        chain.iter().for_each(|request| self.note(&request.secrets));
        self.worker.execute_fused(chain).await
    }

    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        self.note(&turn.secrets);
        let bad = |error: serde_json::Error| invalid(error.to_string());
        let (args, named): (Vec<i64>, Map<String, i64>) =
            serde_json::from_slice(&turn.payload).map_err(bad)?;
        let by = args.first().or_else(|| named.get("by")).copied();
        let by = by.ok_or_else(|| Error::Call("TypeError: by is missing".into()))?;
        let before: i64 = turn.state.as_deref().map_or(Ok(0), serde_json::from_slice).map_err(bad)?;
        let reply = match turn.method.as_str() {
            "up" => (1..=by).map(|step| before + step).collect::<Vec<_>>().into(),
            _ => Value::from(before + by),
        };
        Ok(ActorOutcome { state: (before + by).to_string().into(), reply: reply.to_string().into() })
    }

    /// Yields the sum so far for each value.
    async fn feed_actor(&self, turn: ActorTurn, mut feed: Feed) -> Result<ActorOutcome> {
        let bad = |error: serde_json::Error| invalid(error.to_string());
        let mut sum: i64 = turn.state.as_deref().map_or(Ok(0), serde_json::from_slice).map_err(bad)?;
        while let Some(value) = feed.values.next().await {
            let value: i64 = serde_json::from_slice(&value?)
                .map_err(|_| Error::Call(format!("TypeError: {} takes integers", feed.field)))?;
            sum += value;
            (feed.yields)(sum.to_string().into()).await?;
        }
        Ok(ActorOutcome { state: sum.to_string().into(), reply: "null".into() })
    }

    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.worker.cancel_run(run_id).await
    }
}

#[derive(Clone, Default)]
pub struct Options {
    /// More of `a.tlane`.
    pub source: &'static str,
    pub tls: bool,
    pub visitors: Option<Visitors>,
    pub assets: Option<PathBuf>,
    pub admission: Option<Arc<dyn Admission>>,
    /// The address that clients use.
    pub url: Option<String>,
    pub hosted: bool,
    pub extension: Option<Arc<dyn Extension>>,
}

pub struct Host {
    pub rig: Rig,
    pub server: Arc<Server>,
    pub address: String,
    pub ca: Option<Vec<u8>>,
    pub tokens: Arc<Memory>,
    pub secrets: Arc<Memory>,
    pub shelf: Arc<Shelf>,
    /// Methods of the engine that requests reached.
    pub reached: Arc<Mutex<Vec<&'static str>>>,
    /// The code of the project, which a test may change.
    pub code: Arc<Mutex<Frozen>>,
    /// Branches whose code requests read.
    pub frozen: Arc<Mutex<Vec<String>>>,
    /// Values of secrets that code got.
    pub granted: Arc<Mutex<Vec<String>>>,
    options: Options,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

pub fn demo() -> StoreId {
    StoreId("store".into())
}

fn code(engine: &LocalEngine, more: &str) -> Frozen {
    let source = format!("{SOURCE}{more}");
    let compilation = compile_with(engine, &source, &format!("{OPS}{COUNTER}"));
    let method = |yields| Method { params: vec![("by".into(), "int".into(), None)], yields };
    let methods = Map::from([("add".into(), method(false)), ("up".into(), method(true))]);
    let actors = compilation.names.actors.keys().map(|name| (name.clone(), methods.clone())).collect();
    let preset = Preset { targets: vec!["a.tlane:a".into()], ..Preset::default() };
    let nightly = Preset { branch: Some("exp/nightly".into()), ..preset.clone() };
    let shared = Dependency { alias: "lib".into(), project: Some("other".into()), ..Dependency::default() };
    Frozen {
        compilation: Arc::new(compilation),
        preview: Preview::Commit(GitRevision::parse(SHA).unwrap()),
        edited: false,
        held: Arc::new(Kept),
        presets: Map::from([("quick".into(), preset), ("nightly".into(), nightly)]),
        apps: Vec::new(),
        actors,
        dependencies: vec![shared],
        file: Arc::new(move |_| Ok(source.clone())),
    }
}

impl Host {
    pub async fn new() -> Self {
        Self::with(Options::default()).await
    }

    pub async fn with(options: Options) -> Self {
        let calls = Calls::usual();
        calls.set("signed", |x| Ok(vec![x]));
        let dir = Arc::new(tempfile::tempdir().unwrap());
        Self::start(dir, calls, Arc::default(), Arc::default(), options).await
    }

    /// Another server over the same store, or this one after a restart. They share no memory.
    pub async fn replica(&self) -> Self {
        let rig = &self.rig;
        let (tokens, secrets) = (self.tokens.clone(), self.secrets.clone());
        Self::start(rig.dir.clone(), rig.calls.clone(), tokens, secrets, self.options.clone()).await
    }

    async fn start(
        dir: Arc<tempfile::TempDir>,
        calls: Calls,
        tokens: Arc<Memory>,
        secrets: Arc<Memory>,
        options: Options,
    ) -> Self {
        let refs = Arc::new(ObjectRefs::new(objects(dir.path())));
        let stores = stores(dir.path(), objects(dir.path()), refs, None);
        let [granted, frozen] = [(); 2].map(|()| Arc::<Mutex<Vec<String>>>::default());
        let worker = Worker::new("local", &stores, &calls, dir.path());
        let worker = Arc::new(Actors { worker, granted: granted.clone() });
        let engine = LocalEngine::builder(engine_config(), stores, worker).build().unwrap();
        let rig = Rig { dir, calls, engine };
        let (shelf, reached, rules) =
            (Arc::new(Shelf::default()), Arc::default(), Arc::new(Rules::default()));
        let code = Arc::new(Mutex::new(code(&rig.engine, options.source)));
        let host = |tokens: &Arc<Memory>, secrets: &Arc<Memory>| {
            let project = |name: &str, store: StoreId, secrets: Arc<Memory>| Project {
                name: name.into(),
                branch: "main".into(),
                engine: Arc::new(Spy { engine: rig.engine.clone(), reached: Arc::clone(&reached) }),
                sources: Arc::new(Code(code.clone(), frozen.clone())),
                vault: Vault::new(secrets, Kek::new(&KEY), &store),
                store,
                retention: rules.clone(),
                hosted: options.hosted,
                extension: options.extension.clone(),
                objects: Some(shelf.clone()),
            };
            Server::new(ServerConfig {
                kek: Kek::new(&KEY),
                registry: Registry::new(tokens.clone(), &Kek::new(&KEY), Some(OPERATOR)).unwrap(),
                projects: vec![
                    project("demo", demo(), secrets.clone()),
                    project("other", StoreId("other".into()), Arc::default()),
                ],
                listed: Vec::new(),
                admission: options.admission.clone(),
                visitors: options.visitors.clone(),
                assets: options.assets.as_deref().map(Assets::of),
                url: options.url.clone(),
            })
        };
        let server = host(&tokens, &secrets).unwrap();
        let (address, ca, stop) = listen(&server, options.tls).await;
        Self {
            rig,
            server,
            address,
            ca,
            tokens,
            secrets,
            shelf,
            reached,
            code,
            frozen,
            granted,
            options,
            stop: Some(stop),
        }
    }

    /// The project as somebody with this token sees it.
    pub async fn client(&self, token: &str) -> tl_client::Project {
        let connect = tl_client::connect(format!("{}/demo", self.address)).token(token);
        let connect = match &self.ca {
            Some(ca) => connect.ca(ca.clone()),
            None => connect,
        };
        connect.open().await.unwrap()
    }

    pub fn all(&self, token: &str) -> tl_client::Server {
        tl_client::server(&self.address, &[token], self.ca.as_deref()).unwrap()
    }

    /// A token of the project `demo`.
    pub async fn token(&self, access: Access) -> String {
        self.server.registry().create(&demo(), "test", access).await.unwrap().1
    }

    /// Send one request, and return the status and the whole answer.
    pub async fn post(&self, token: Option<&str>, path: &str, body: impl Into<String>) -> (u16, String) {
        let request = reqwest::Client::new().post(format!("{}{path}", self.address)).body(body.into());
        let request = match token {
            Some(token) => request.bearer_auth(token),
            None => request,
        };
        let answer = request.send().await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    }

    pub async fn ask(&self, token: Option<&str>, project: &str, operation: &Operation) -> (u16, String) {
        let (name, body) = match serde_json::to_value(operation).unwrap() {
            Value::Object(tagged) => tagged.into_iter().next().unwrap(),
            name => (name.as_str().unwrap().to_owned(), Value::Null),
        };
        let body = if body.is_null() { String::new() } else { body.to_string() };
        self.post(token, &format!("/v1/{project}/{name}"), body).await
    }

    /// Send a request line as it is, which no client library would. Returns the status and all that follows.
    pub async fn raw(&self, method: &str, path: &str, token: Option<&str>) -> (u16, String) {
        let mut socket = TcpStream::connect(self.address.trim_start_matches("http://")).await.unwrap();
        let token = token.map(|token| format!("authorization: Bearer {token}\r\n")).unwrap_or_default();
        let request =
            format!("{method} {path} HTTP/1.1\r\nhost: localhost\r\n{token}connection: close\r\n\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut answer = Vec::new();
        socket.read_to_end(&mut answer).await.unwrap();
        let answer = String::from_utf8(answer).unwrap();
        (answer.split(' ').nth(1).unwrap().parse().unwrap(), answer)
    }

    /// Tell the server to end, as a signal does.
    pub fn stop(&mut self) {
        self.stop.take();
    }

    pub fn reached(&self) -> Vec<&'static str> {
        std::mem::take(&mut self.reached.lock().unwrap())
    }
}

async fn listen(
    server: &Arc<Server>,
    tls: bool,
) -> (String, Option<Vec<u8>>, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (tls, ca) = if tls {
        let made =
            rcgen::generate_simple_self_signed(["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
        let (certificate, key) = (made.cert.pem().into_bytes(), made.signing_key.serialize_pem());
        (Some(Tls::from_pem(&certificate, key.as_bytes()).unwrap()), Some(certificate))
    } else {
        (None, None)
    };
    let scheme = if tls.is_some() { "https" } else { "http" };
    tokio::spawn(server.clone().serve(Door::Tcp(listener, tls), async {
        let _dropped = stopped.await;
    }));
    (format!("{scheme}://127.0.0.1:{port}"), ca, stop)
}

/// What a token may do, everywhere.
pub fn may(permissions: &[Permission]) -> Access {
    let mut access = Access::default();
    for permission in permissions {
        access.grant(*permission, None);
    }
    access
}
