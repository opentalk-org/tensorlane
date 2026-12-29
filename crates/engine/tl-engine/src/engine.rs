//! `LocalEngine`: the services of one store, and the builder that wires them.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use tl_api::{Permission, Query};
use tl_core::{Map, Result, invalid};
use tl_graph::Compilation;
use tl_lang::Frontend;
use tl_mesh::{LocalRunOwner, Mesh, PeerMesh, RunOwner};
use tl_plan::Pricing;
use tl_refs::RefsBackend;
use tl_run::{Caller, CommitId, GcPolicy, RunId};
use tl_source::Vfs;
use tl_tables::{BatchStream, EditOp, ShareRequest};
use tl_types::{GcMode, GcReport, ShareSpec, TargetKey, WorkUnit};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, watch};

use crate::actor::Actors;
use crate::plan::Order;
use crate::seams::{RefsOpener, RemoteOpener, RunArchive, UnitExecutor};
use crate::stores::EngineStores;
use crate::{
    ActorInvoke, ActorReply, Engine, EngineConfig, MigrateRefsResult, PlanOutcome, RetryRequest, RunOutcome,
    RunSubmission, TransferOutcome, TransferRequest, access,
};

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
    pub pricing: Pricing,
    /// Units that run in this process at once.
    pub slots: Arc<Semaphore>,
    pub actors: Actors,
    /// Runs that this process drives.
    pub runs: Mutex<Map<RunId, Active>>,
    /// Time between two signs of life of a run.
    pub heartbeat: Duration,
    compilations: Mutex<VecDeque<(RunId, Arc<Compilation>)>>,
    sql: AsyncMutex<Option<Arc<tl_sql::DataFusion>>>,
    limits: Limits,
}

/// A run in progress. Sending `true` stops it.
pub(crate) struct Active {
    pub branch: String,
    pub stop: watch::Sender<bool>,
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
            pricing: self.pricing,
            slots: Arc::new(Semaphore::new(self.limits.parallelism)),
            actors: Actors::default(),
            runs: Mutex::default(),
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

/// The work of an operation is in the module that it belongs to, under the same name.
#[async_trait]
impl Engine for LocalEngine {
    async fn plan(
        &self,
        caller: &Caller,
        compilation: &Compilation,
        branch: &str,
        targets: &[TargetKey],
        cache: Option<&str>,
    ) -> Result<PlanOutcome> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        access.branch(branch)?;
        let order =
            Order { access: &access, compilation, branch, targets, cache, expected: None, retry: None };
        let prepared = self.prepare(order).await?;
        // A caller limited to some tables plans only those. A whole file is more than that.
        prepared.paths.iter().try_for_each(|path| access.table(path).map(drop))?;
        prepared.outcome(branch)
    }

    async fn run(&self, sub: RunSubmission, compilation: &Compilation) -> Result<RunOutcome> {
        Self::run(self, sub, compilation).await
    }

    async fn retry(&self, req: RetryRequest, compilation: &Compilation) -> Result<RunOutcome> {
        Self::retry(self, req, compilation).await
    }

    async fn cancel(&self, caller: &Caller, run_id: &str) -> Result<bool> {
        Self::cancel(self, caller, run_id).await
    }

    async fn edit(
        &self,
        caller: &Caller,
        branch: &str,
        target: &TargetKey,
        ops: &[EditOp],
    ) -> Result<CommitId> {
        Self::edit(self, caller, branch, target, ops).await
    }

    async fn sql(&self, caller: &Caller, branch: &str, query: &Query) -> Result<BatchStream> {
        Self::sql(self, caller, branch, query).await
    }

    async fn invoke_actor(&self, caller: &Caller, req: ActorInvoke) -> Result<ActorReply> {
        Self::invoke_actor(self, caller, req).await
    }

    async fn share(&self, caller: &Caller, req: ShareRequest) -> Result<ShareSpec> {
        Self::share(self, caller, req).await
    }

    async fn revoke_share(&self, caller: &Caller, share_id: &str) -> Result<bool> {
        Self::revoke_share(self, caller, share_id).await
    }

    async fn fetch(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        Self::fetch(self, caller, req).await
    }

    async fn pull(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        Self::pull(self, caller, req).await
    }

    async fn push(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        Self::push(self, caller, req).await
    }

    async fn gc(&self, caller: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport> {
        Self::gc(self, caller, mode, dry_run, policy).await
    }

    async fn migrate_refs(&self, caller: &Caller, target: RefsBackend) -> Result<MigrateRefsResult> {
        Self::migrate_refs(self, caller, target).await
    }

    /// The mesh reports losses by itself. This is for hosts that learn of one earlier.
    async fn handle_peer_crash(&self, peer_id: &str) -> Result<Vec<WorkUnit>> {
        match &self.services().cluster {
            Some(cluster) => cluster.owner.on_peer_lost(peer_id).await,
            None => Ok(Vec::new()),
        }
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
