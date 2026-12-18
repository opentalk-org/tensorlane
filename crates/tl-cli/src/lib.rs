//! Typed command inputs, application wiring and presentation for the library workspace.
//! Connects supplied services. The coordinator owns admission and the node owns worker sessions.
#![forbid(unsafe_code)]
use std::{net::SocketAddr, path::PathBuf};
use tl_api::Query;
use tl_core::{Hash, Result};
use tl_run::{RunId, StoreId};

#[cfg(feature = "assembly")]
use {
    tl_coord::{Coordinator, Dispatch, GcResult, RunState},
    tl_core::Map,
    tl_exec::{Driver, Progress, Report, Task, WorkerCall},
    tl_gc::{ActiveRuns, RetentionPolicy},
    tl_graph::{Compilation, Schema},
    tl_job::JobAssignment,
    tl_lang::{Frontend, SqlLogicalValidator},
    tl_node::{ComputeHost, WorkerEvents, WorkerPool, WorkerProfile},
    tl_run::{Caller, Retention},
    tl_server::CompilerHook,
    tl_source::Vfs,
    tl_sql::CatalogView,
    tl_sql::{Engine, Logical, View},
    tl_store::Catalog,
    tl_store::{ArtifactReader, Maintenance, apply_gc},
};

/// Local and hosted projects bind the same schema-only SQL capability.
/// Only the assembly layer depends on both the compiler and SQL provider.
#[cfg(feature = "assembly")]
pub fn project<C: Catalog, D: Dispatch>(
    store: StoreId,
    catalog: C,
    workers: D,
    sql: impl Logical,
) -> (Coordinator<C, D>, impl CompilerHook) {
    let compiler =
        Frontend::new(move |query: &str, inputs: &Map<String, Schema>| sql.validate_view(query, inputs));
    let owner = Coordinator::new(store, catalog, workers);
    (owner, ProjectCompiler(compiler))
}

/// Bind the progress path before advertising either a local or a joined node.
/// The returned host is itself a dispatch endpoint.
#[cfg(feature = "assembly")]
pub async fn node<N: ComputeHost + Dispatch>(
    mut host: N,
    events: impl WorkerEvents + Clone + 'static,
) -> Result<N> {
    host.bind(events.clone())?;
    events.heartbeat(host.capabilities()).await?;
    Ok(host)
}

#[cfg(feature = "assembly")]
struct ProjectCompiler<S>(Frontend<S>);
#[cfg(feature = "assembly")]
impl<S: SqlLogicalValidator> CompilerHook for ProjectCompiler<S> {
    fn compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation> {
        self.0.compile(snapshot)
    }
}

/// Acquire and use the session for the same assignment. The session cannot
/// escape to a later job. Pool selection and validation stay with the node.
#[cfg(feature = "assembly")]
pub async fn execute_compute<P: WorkerPool>(
    job: &JobAssignment,
    abi: String,
    pool: &P,
    driver: &impl Driver,
    sql: &impl View,
    progress: &mut impl Progress,
) -> Result<Report>
where
    P::Session: WorkerCall,
{
    let (profile, work) = WorkerProfile::from_compute(job, abi)?;
    let mut worker = pool.acquire(&job.lease, profile).await?;
    let task = Task {
        execution: &work.execution,
        dependencies: &work.dependencies,
        attempt: job.lease.generation,
        operation: &work.operation,
        stage: &work.stage,
        units: &work.units,
    };
    driver.execute(task, |spec, inputs| sql.view(spec, inputs), &mut worker, progress).await
}

/// Bind a lazy scan to the SQL engine for this request. The owner checks store identities.
#[cfg(feature = "assembly")]
pub async fn query<E: Engine>(
    owner: &Coordinator<impl Catalog, impl Dispatch>,
    caller: &Caller,
    query: Query,
    views: &[CatalogView],
    engine: &E,
    reader: &(impl ArtifactReader + Clone + Send + 'static),
) -> Result<E::Output> {
    owner
        .query(caller, reader.store(), query, views, async |query, views| {
            let reader = reader.clone();
            engine.query(query, views, move |scan| reader.scan(scan)).await
        })
        .await
}

#[cfg(feature = "assembly")]
pub async fn collect<P: RetentionPolicy>(
    owner: &Coordinator<impl Catalog, impl Dispatch>,
    caller: &Caller,
    store: &impl Maintenance,
    dry_run: bool,
    active: &ActiveRuns,
    policy: &Retention,
    now_s: u64,
) -> Result<GcResult> {
    owner
        .collect(
            caller,
            store.store(),
            dry_run,
            || store.inventory(),
            |inventory| P::plan_gc(inventory, active, policy, now_s),
            |plan| apply_gc(store, plan),
        )
        .await
}

// Client presentation and typed command inputs

/// A nonterminal snapshot has no exit code unless the caller timed out.
#[cfg(feature = "assembly")]
pub fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8> {
    match state {
        RunState::Succeeded(_) => Some(0),
        RunState::Failed | RunState::Cancelled => Some(1),
        RunState::Partial(_) => Some(3),
        RunState::Queued | RunState::Running => timed_out.then_some(2),
    }
}

pub use tl_api::{Selection, Target};

pub enum Format {
    Table,
    Json,
    Csv,
    Ndjson,
}

pub enum PinCommand {
    List,
    Add { target: String, reference: Option<String> },
    Remove(String),
}

pub enum SecretCommand {
    SetFromStdin(String),
    List,
    Remove(String),
}

pub enum Role {
    Client,
    Node,
    Owner,
}

pub enum AuthCommand {
    Login { url: String, alias: Option<String> },
    Logout,
    CreateToken(Role),
    Share { audience: String, revoke: bool },
}

pub enum NodeCommand {
    Join { server: Option<String>, token_file: Option<PathBuf> },
    Scale { operation: String, count: u32 },
    Drain,
}

pub enum GcCommand {
    Collect { dry_run: bool, drop_target: Option<String> },
    ConfigGet(String),
    ConfigSet { key: String, value: String },
}

/// Parsed client intent only. Host paths, display choices and credentials
/// never enter the planner or job assignment.
pub enum Command {
    Init { directory: Option<PathBuf> },
    Check { codegen: bool, update_lock: bool, locked: bool, deny_warnings: bool, allow: Vec<String> },
    Fmt { files: Vec<String>, check: bool },
    Lsp,
    Fetch { remote: StoreId, branch: Option<String> },
    Pull { remote: StoreId, branch: Option<String>, slice: Option<Query> },
    Push { remote: StoreId, source: Option<String>, destination: Option<String> },
    Branch { delete: Option<String> },
    Reset { reference: String },
    Log { limit: Option<u32> },
    Diff { left: String, right: String },
    Pin(PinCommand),
    Gc(GcCommand),
    Plan(Selection),
    Run { selection: Selection, expected_plan_hash: Option<Hash>, message: Option<String>, detach: bool },
    Retry { run: Option<RunId>, only_errors: bool, workers: Option<u32>, filter: Option<String> },
    Cancel(RunId),
    Wait { run: Option<RunId>, timeout_ms: Option<u64> },
    Status { run: Option<RunId>, watch: bool, errors: bool, group_by: Option<String>, workers: bool },
    Sql(Query),
    Ui { listen: SocketAddr },
    Doctor,
    Secret(SecretCommand),
    Auth(AuthCommand),
    Server { listen: SocketAddr, config: Option<PathBuf> },
    Node(NodeCommand),
}

pub struct Invocation {
    pub store: Option<StoreId>,
    pub branch: Option<String>,
    pub format: Format,
    pub command: Command,
}

mod tools;
/// Run the local repository tools. A diagnostic failure returns status 1.
pub fn repository_tool(command: Command, json: bool) -> Result<u8> {
    tools::run(command, json)
}

mod client;
mod session;
pub use client::{local_plan, local_sql};
pub use session::{Session, SqlRows, Subscription};
