//! A real engine over a store in a temporary directory. Its tables are external, so it needs no worker.
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tempfile::TempDir;
use tl_api::TelemetryReport;
use tl_core::{Result, invalid};
use tl_engine::{
    ActorOutcome, ActorTurn, EditSource, Engine, EngineConfig, EngineStores, LocalEngine, RunSubmission,
    StoresConfig, UnitExecutor, UnitRequest,
};
use tl_gateway::{EngineGatewayBackend, TelemetryProvider, TokenAuthenticator, TokenGrant, TokenRegistry};
use tl_objects::{InputFiles, LocalObjects, LocalObjectsConfig};
use tl_refs::{ObjectRefs, RefListEntry, RefState, Refs, RefsBackend};
use tl_run::{Caller, GitRun, StoreId};
use tl_source::InMemoryVfs;
use tl_storage::{SlabConfig, StorageConfig};
use tl_tables::EditOp;
use tl_types::{CasToken, PackReceipt};

use super::{report::sample_report, scripted::numbers};

struct NoWorker;

#[async_trait]
impl UnitExecutor for NoWorker {
    async fn execute(&self, _: UnitRequest) -> Result<PackReceipt> {
        Err(invalid("this engine has no worker"))
    }
    async fn invoke_actor(&self, _: ActorTurn) -> Result<ActorOutcome> {
        Err(invalid("this engine has no worker"))
    }
    async fn cancel_run(&self, _: &str) -> u64 {
        0
    }
}

/// Refs whose next reader can be made to hold its thread, as a query does that computes without a pause. No timer
/// or cancellation reaches it there.
struct Gated {
    refs: ObjectRefs,
    gate: Arc<Mutex<Option<Receiver<()>>>>,
}

#[async_trait]
impl Refs for Gated {
    async fn get(&self, key: &str) -> Result<RefState> {
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            // Ends when the test drops the other half. The runtime lends the other tasks of this thread to another
            // one, since a task that it was about to run would wait here as well.
            let _open = tokio::task::block_in_place(|| gate.recv());
        }
        self.refs.get(key).await
    }

    async fn swap(&self, key: &str, old: Option<&CasToken>, new: Option<Bytes>) -> Result<Option<CasToken>> {
        self.refs.swap(key, old, new).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.refs.list(prefix, after, limit).await
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        self.refs.batch_get(keys).await
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        self.refs.batch_put(entries).await
    }
}

pub struct Counters;

#[async_trait]
impl TelemetryProvider for Counters {
    async fn telemetry(&self) -> Result<TelemetryReport> {
        Ok(sample_report())
    }
}

fn store_id() -> StoreId {
    StoreId("store".into())
}

pub fn caller() -> Caller {
    Caller::unlimited("tester", store_id())
}

/// `a.tlane:numbers` with the rows 1, 2 and 3, and `a.tlane:secrets` without any.
pub struct Store {
    pub engine: Arc<LocalEngine>,
    pub tokens: Arc<TokenRegistry>,
    /// The version before 3 was added.
    pub old: String,
    gate: Arc<Mutex<Option<Receiver<()>>>>,
    _dir: TempDir,
}

impl Store {
    pub async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        std::fs::create_dir_all(path("project")).unwrap();
        let config = LocalObjectsConfig { root: path("store"), lock_dir: path("locks") };
        let objects = Arc::new(LocalObjects::open(config).unwrap());
        let slab = SlabConfig {
            dir: path("slab"),
            store_id: store_id(),
            max_bytes: 0,
            ring_files: 4,
            segment_bytes: 4 << 20,
        };
        let project = Arc::new(LocalObjects::read_only(&path("project")).unwrap());
        let gate = Arc::<Mutex<Option<Receiver<()>>>>::default();
        let stores = EngineStores::open(StoresConfig {
            refs: Arc::new(Gated { refs: ObjectRefs::new(objects.clone()), gate: gate.clone() }),
            objects,
            storage: StorageConfig { slab },
            peers: None,
            inputs: InputFiles::default().allow("", project),
            scratch: path("scratch"),
        })
        .unwrap();
        let config = EngineConfig {
            store_id: store_id(),
            refs_backend: RefsBackend::Object,
            local_socket_dir: "sockets".into(),
        };
        let engine = LocalEngine::builder(config, stores, Arc::new(NoWorker)).build().unwrap();

        let mut source = InMemoryVfs::default();
        source.add("a.tlane", "external numbers: { x: int }\nexternal secrets: { x: int }\n");
        let root = |table: &str, id: &str| {
            let id = id.repeat(4);
            format!("[roots.\"a.tlane:{table}\"]\nid = \"{id}\"\nschema = \"{id}\"\n")
        };
        source.add("tl.lock", root("numbers", "0123456789abcdef") + &root("secrets", "fedcba9876543210"));
        let source = engine.compile(&source).unwrap();
        let submission = RunSubmission {
            caller: caller(),
            branch: "main".into(),
            targets: Vec::new(),
            git: GitRun::default(),
            cache: None,
            expected_plan_hash: None,
            detach: false,
            force_commit_on_hit: false,
            secrets: Default::default(),
        };
        engine.run(submission, &source).await.unwrap();
        let table = EditSource::find(&source.names, "a.tlane:numbers").unwrap();
        let add = async |values: &[i64]| {
            let rows = [EditOp::Append(numbers(values.iter().copied()))];
            Engine::edit(&engine, &caller(), "main", &table, &rows).await.unwrap()
        };
        let old = add(&[1, 2]).await;
        add(&[3]).await;
        Self { old, engine: Arc::new(engine), tokens: Arc::default(), gate, _dir: dir }
    }

    /// Let the next query compute until the returned half is dropped.
    pub fn hold(&self) -> Sender<()> {
        let (open, gate) = channel();
        *self.gate.lock().unwrap() = Some(gate);
        open
    }

    pub fn token(&self, token: &str, change: impl FnOnce(&mut TokenGrant)) {
        let mut grant = TokenGrant::full_access(token, "demo");
        change(&mut grant);
        self.tokens.register(token, grant).unwrap();
    }

    pub fn backend(&self) -> EngineGatewayBackend {
        self.backend_with(self.tokens.clone())
    }

    pub fn backend_with(&self, tokens: Arc<dyn TokenAuthenticator>) -> EngineGatewayBackend {
        EngineGatewayBackend::new("demo", store_id(), self.engine.clone(), tokens, Arc::new(Counters))
    }
}
