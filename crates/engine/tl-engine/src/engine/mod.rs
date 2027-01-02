//! `LocalEngine`: the services of one store, and the builder that wires them.
mod door;

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tl_core::{Map, Result, invalid};
use tl_graph::Compilation;
use tl_lang::Frontend;
use tl_mesh::{LocalRunOwner, Mesh, PeerMesh};
use tl_plan::Pricing;
use tl_run::RunId;
use tl_source::Vfs;
use tl_types::RunRecord;
use tokio::sync::{Mutex as AsyncMutex, Semaphore, watch};

use crate::EngineConfig;
use crate::actor::Actors;
use crate::plan::Costs;
use crate::progress::Live;
use crate::seams::{RefsOpener, RemoteOpener, RunArchive, UnitExecutor};
use crate::stores::EngineStores;

/// Compilations of recent runs. `KEEP` compares with the one that produced the branch.
const COMPILATIONS: usize = 16;
const HEARTBEAT: Duration = Duration::from_secs(5);

/// Everything that a `LocalEngine` works with.
pub(crate) struct Services {
    pub config: EngineConfig,
    pub stores: EngineStores,
    pub executor: Arc<dyn UnitExecutor>,
    pub cluster: Option<Cluster>,
    pub remotes: Option<Arc<dyn RemoteOpener>>,
    pub refs_opener: Option<Arc<dyn RefsOpener>>,
    pub archive: Option<Arc<dyn RunArchive>>,
    pub mirrors: Option<PathBuf>,
    /// Whether others send the code of its runs.
    pub hosted: bool,
    pub pricing: Pricing,
    /// Units that run in this process at once.
    pub slots: Arc<Semaphore>,
    pub actors: Actors,
    /// Runs that this process drives.
    pub runs: Mutex<Map<RunId, Active>>,
    pub costs: Costs,
    /// Units of other peers whose owners do not know yet what became of them.
    pub guests: watch::Sender<usize>,
    /// Time between two signs of life of a run.
    pub heartbeat: Duration,
    compilations: Mutex<VecDeque<(RunId, Arc<Compilation>)>>,
    sql: AsyncMutex<Option<Arc<tl_sql::DataFusion>>>,
    limits: Limits,
}

/// A run in progress. Sending `true` stops it.
pub(crate) struct Active {
    pub record: RunRecord,
    pub stop: watch::Sender<bool>,
    pub live: Arc<Live>,
}

impl Active {
    pub fn now(&self) -> RunRecord {
        RunRecord { cancel_requested: *self.stop.borrow(), ..self.record.clone() }
    }
}

#[derive(Clone)]
pub(crate) struct Cluster {
    pub mesh: Arc<PeerMesh>,
    pub owner: Arc<LocalRunOwner>,
}

#[derive(Clone, Copy)]
struct Limits {
    parallelism: usize,
    sql_memory: usize,
}

/// The engine of one store. Cheap to clone.
#[derive(Clone)]
pub struct LocalEngine {
    services: Arc<Services>,
}

/// Collects the services of a [`LocalEngine`]. Only an operation that needs a missing one fails.
pub struct EngineBuilder {
    config: EngineConfig,
    stores: EngineStores,
    executor: Arc<dyn UnitExecutor>,
    cluster: Option<Cluster>,
    remotes: Option<Arc<dyn RemoteOpener>>,
    refs_opener: Option<Arc<dyn RefsOpener>>,
    archive: Option<Arc<dyn RunArchive>>,
    mirrors: Option<PathBuf>,
    hosted: bool,
    pricing: Pricing,
    heartbeat: Duration,
    limits: Limits,
}

impl EngineBuilder {
    /// Hand units to the peers of `mesh`. `stores` must have been opened with it.
    pub fn cluster(mut self, mesh: Arc<PeerMesh>, owner: Arc<LocalRunOwner>) -> Self {
        self.cluster = Some(Cluster { mesh, owner });
        self
    }

    /// Open other stores for `fetch`, `pull` and `push`.
    pub fn remotes(mut self, opener: Arc<dyn RemoteOpener>) -> Self {
        self.remotes = Some(opener);
        self
    }

    /// Open both refs backends for `migrate_refs`.
    pub fn refs_opener(mut self, opener: Arc<dyn RefsOpener>) -> Self {
        self.refs_opener = Some(opener);
        self
    }

    /// Keep the sources of runs, and compile them again.
    pub fn archive(mut self, archive: Arc<dyn RunArchive>) -> Self {
        self.archive = Some(archive);
        self
    }

    /// Keep the sources of fetched versions in this directory, one bare repository for each other store.
    pub fn mirrors(mut self, dir: PathBuf) -> Self {
        self.mirrors = Some(dir);
        self
    }

    /// Serve people who send code from elsewhere. Then `main` and `v*` take only what somebody committed.
    pub fn hosted(mut self, hosted: bool) -> Self {
        self.hosted = hosted;
        self
    }

    /// Measured costs, from which plans decide what to keep.
    pub fn pricing(mut self, pricing: Pricing) -> Self {
        self.pricing = pricing;
        self
    }

    /// Units that may run in this process at once, over all runs. The executor may admit fewer.
    pub fn parallelism(mut self, units: usize) -> Self {
        self.limits.parallelism = units;
        self
    }

    /// Time between two signs of life of a run. One that misses six of them does not publish any more.
    pub fn heartbeat(mut self, every: Duration) -> Self {
        self.heartbeat = every;
        self
    }

    /// Memory of all SQL queries together.
    pub fn sql_memory(mut self, bytes: usize) -> Self {
        self.limits.sql_memory = bytes;
        self
    }

    pub fn build(self) -> Result<LocalEngine> {
        if self.limits.parallelism == 0 {
            return Err(invalid("an engine must be able to run at least one unit"));
        }
        let services = Services {
            config: self.config,
            stores: self.stores,
            executor: self.executor,
            cluster: self.cluster,
            remotes: self.remotes,
            refs_opener: self.refs_opener,
            archive: self.archive,
            mirrors: self.mirrors,
            hosted: self.hosted,
            pricing: self.pricing,
            slots: Arc::new(Semaphore::new(self.limits.parallelism)),
            actors: Actors::default(),
            runs: Mutex::default(),
            costs: Costs::default(),
            guests: watch::Sender::default(),
            heartbeat: self.heartbeat,
            compilations: Mutex::default(),
            sql: AsyncMutex::default(),
            limits: self.limits,
        };
        Ok(LocalEngine { services: Arc::new(services) })
    }
}

impl LocalEngine {
    pub fn builder(
        config: EngineConfig,
        stores: EngineStores,
        executor: Arc<dyn UnitExecutor>,
    ) -> EngineBuilder {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        EngineBuilder {
            config,
            stores,
            executor,
            cluster: None,
            remotes: None,
            refs_opener: None,
            archive: None,
            mirrors: None,
            hosted: false,
            pricing: Pricing::default(),
            heartbeat: HEARTBEAT,
            limits: Limits { parallelism: cores * 2, sql_memory: 512 << 20 },
        }
    }

    /// Compile a source snapshot, with SQL checked by the engine that later runs it.
    pub fn compile(&self, vfs: &dyn Vfs) -> Result<Compilation> {
        compile(vfs)
    }

    pub fn config(&self) -> &EngineConfig {
        &self.services.config
    }

    pub fn stores(&self) -> &EngineStores {
        &self.services.stores
    }

    pub(crate) fn services(&self) -> &Services {
        &self.services
    }

    /// Name of this process as the owner of runs.
    pub(crate) fn peer_id(&self) -> &str {
        self.services.cluster.as_ref().map_or("local", |cluster| cluster.mesh.peer_id())
    }

    pub(crate) fn remember_compilation(&self, run_id: &str, compilation: &Compilation) {
        let mut known = self.services.compilations.lock().unwrap_or_else(PoisonError::into_inner);
        known.retain(|(id, _)| id != run_id);
        known.push_back((run_id.to_owned(), Arc::new(compilation.clone())));
        if known.len() > COMPILATIONS {
            known.pop_front();
        }
    }

    pub(crate) fn known_compilation(&self, run_id: &str) -> Option<Arc<Compilation>> {
        let known = self.services.compilations.lock().unwrap_or_else(PoisonError::into_inner);
        known.iter().find(|(id, _)| id == run_id).map(|(_, compilation)| compilation.clone())
    }

    /// The SQL engine, which starts with the first query.
    pub(crate) async fn datafusion(&self) -> Result<Arc<tl_sql::DataFusion>> {
        let mut slot = self.services.sql.lock().await;
        if let Some(engine) = &*slot {
            return Ok(engine.clone());
        }
        let Limits { parallelism, sql_memory } = self.services.limits;
        let engine = Arc::new(tl_sql::DataFusion::new(sql_memory, parallelism)?);
        *slot = Some(engine.clone());
        Ok(engine)
    }
}

pub(crate) fn compile(vfs: &dyn Vfs) -> Result<Compilation> {
    Frontend::new(tl_sql::validate_view).compile(vfs)
}

/// Milliseconds since 1970.
pub(crate) fn now_ms() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.map_or(0, |time| u64::try_from(time.as_millis()).unwrap_or(u64::MAX))
}
